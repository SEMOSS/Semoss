/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.usertracking.geoip2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.maxmind.db.InvalidDatabaseException;
import com.maxmind.geoip2.DatabaseReader;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.JdbcTestDatabase;

/**
 * How logins get their location: from the GeoIP2 city database once the file is
 * there, and without a location until then.
 */
class Geoip2UserTrackingUtilsUnitTests {

	private static final String CREATE_USER_TRACKING = """
			CREATE TABLE USER_TRACKING (SESSIONID VARCHAR, USERID VARCHAR, TYPE VARCHAR, CREATED_ON TIMESTAMP, \
			ENDED_ON TIMESTAMP, IP_ADDR VARCHAR, IP_LAT VARCHAR, IP_LONG VARCHAR, IP_COUNTRY VARCHAR, \
			IP_STATE VARCHAR, IP_CITY VARCHAR)""";
	/** An address kept for documentation, which belongs to nobody. */
	private static final String IP = "203.0.113.7";
	private static final int LOGINS_AT_ONCE = 16;

	@TempDir
	Path baseFolder;

	private final Logger trackerLogger = (Logger) LogManager.getLogger(Geoip2UserTrackingUtils.class);
	/** The warnings and errors of the tracker, from any thread. */
	private final List<LogEvent> logged = Collections.synchronizedList(new ArrayList<>());
	private AbstractAppender capture;
	private Properties settingsBefore;
	private Path database;

	@BeforeEach
	void startAServerWithoutTheDatabase() throws Exception {
		forgetTheDatabase();
		this.database = this.baseFolder.resolve("GeoIp2Artifacts").resolve("GeoLite2-City.mmdb");
		this.settingsBefore = InternalUtility.getCoreProp();
		Properties settings = new Properties();
		settings.setProperty(Constants.BASE_FOLDER, this.baseFolder.toString());
		InternalUtility.setCoreProp(settings);

		this.capture = new AbstractAppender("location-log", null, null, true, Property.EMPTY_ARRAY) {
			@Override
			public void append(LogEvent event) {
				if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
					Geoip2UserTrackingUtilsUnitTests.this.logged.add(event.toImmutable());
				}
			}
		};
		this.capture.start();
		this.trackerLogger.addAppender(this.capture);
	}

	@AfterEach
	void leaveNothingForOtherTests() throws Exception {
		this.trackerLogger.removeAppender(this.capture);
		InternalUtility.setCoreProp(this.settingsBefore);
		forgetTheDatabase();
	}

	@Test
	void aMissingDatabaseIsOneWarningWithItsPathForAllLogins() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(CREATE_USER_TRACKING);
			Geoip2UserTrackingUtils tracker = new Geoip2UserTrackingUtils();

			tracker.registerLogin("first", IP, user(), AuthProvider.NATIVE);
			tracker.registerLogin("second", IP, user(), AuthProvider.NATIVE);

			assertEquals(2, db.count("USER_TRACKING"));
			assertEquals(IP, value(db, "IP_ADDR", "second"));
			assertNull(value(db, "IP_COUNTRY", "second"));
		}

		assertEquals(1, this.logged.size(), this.logged.toString());
		LogEvent warning = this.logged.get(0);
		assertEquals(Level.WARN, warning.getLevel());
		assertNull(warning.getThrown());
		assertTrue(warning.getMessage().getFormattedMessage().contains(this.database.toString()),
				warning.getMessage().getFormattedMessage());
	}

	@Test
	void aDatabaseThatArrivesAfterTheStartIsUsedByTheNextLogin() throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(CREATE_USER_TRACKING);
			Geoip2UserTrackingUtils tracker = new Geoip2UserTrackingUtils();

			tracker.registerLogin("before", IP, user(), AuthProvider.NATIVE);
			writeDatabase("Test-City");
			tracker.registerLogin("after", IP, user(), AuthProvider.NATIVE);

			assertNull(value(db, "IP_CITY", "before"));
			assertEquals("Testville", value(db, "IP_CITY", "after"));
			assertEquals("Testland", value(db, "IP_COUNTRY", "after"));
			assertEquals("12.5", value(db, "IP_LAT", "after"));
			assertEquals("-45.25", value(db, "IP_LONG", "after"));
		}
	}

	@Test
	void aDamagedDatabaseIsAnErrorWithItsCause() throws Exception {
		Files.createDirectories(this.database.getParent());
		Files.writeString(this.database, "not a database");

		assertNull(Geoip2UserTrackingUtils.getDatabaseReader());

		assertInstanceOf(InvalidDatabaseException.class, onlyError().getThrown());
	}

	/**
	 * A kind the library does not know fails when it is opened, and one without
	 * cities when it is asked for the city.
	 */
	@ParameterizedTest
	@CsvSource({ "Test-Other, java.lang.IllegalArgumentException",
			"GeoLite2-Country, java.lang.UnsupportedOperationException" })
	void aDatabaseOfAnotherKindIsAnErrorAndTheLoginIsStillStored(String type, Class<? extends Exception> cause)
			throws Exception {
		try (var db = new JdbcTestDatabase()) {
			db.execute(CREATE_USER_TRACKING);
			// a new tracker looks for the file too, so the file is written after it and
			// only the login opens it
			Geoip2UserTrackingUtils tracker = new Geoip2UserTrackingUtils();
			this.logged.clear();
			writeDatabase(type);

			tracker.registerLogin("session", IP, user(), AuthProvider.NATIVE);

			assertEquals(IP, value(db, "IP_ADDR", "session"));
			assertNull(value(db, "IP_CITY", "session"));
		}

		assertInstanceOf(cause, onlyError().getThrown());
	}

	@Test
	void loginsAtTheSameTimeShareOneReader() throws Exception {
		writeDatabase("Test-City");

		Set<DatabaseReader> readers = Collections.newSetFromMap(new IdentityHashMap<>());
		readers.addAll(getTheReaderAtTheSameTime());

		assertEquals(1, readers.size());
		assertNotNull(readers.iterator().next());
	}

	@Test
	void loginsAtTheSameTimeLogAMissingDatabaseOnce() throws Exception {
		getTheReaderAtTheSameTime().forEach(reader -> assertNull(reader));

		assertEquals(1, this.logged.size(), this.logged.toString());
	}

	/** Asks for the reader from many threads that all start together. */
	private static List<DatabaseReader> getTheReaderAtTheSameTime() throws Exception {
		CyclicBarrier start = new CyclicBarrier(LOGINS_AT_ONCE);
		Callable<DatabaseReader> login = () -> {
			start.await(10, TimeUnit.SECONDS);
			return Geoip2UserTrackingUtils.getDatabaseReader();
		};
		List<DatabaseReader> readers = new ArrayList<>();
		try (var logins = Executors.newFixedThreadPool(LOGINS_AT_ONCE)) {
			for (Future<DatabaseReader> reader : logins.invokeAll(Collections.nCopies(LOGINS_AT_ONCE, login))) {
				readers.add(reader.get());
			}
		}
		return readers;
	}

	/** The one event that was logged, which has to be an error. */
	private LogEvent onlyError() {
		assertEquals(1, this.logged.size(), this.logged.toString());
		assertEquals(Level.ERROR, this.logged.get(0).getLevel());
		return this.logged.get(0);
	}

	private static Object value(JdbcTestDatabase db, String column, String sessionId) throws Exception {
		return db.value("SELECT " + column + " FROM USER_TRACKING WHERE SESSIONID = '" + sessionId + "'");
	}

	private static User user() {
		AccessToken token = new AccessToken();
		token.setProvider(AuthProvider.NATIVE);
		token.setId("user-1");
		User user = mock(User.class);
		when(user.getAccessToken(AuthProvider.NATIVE)).thenReturn(token);
		return user;
	}

	/**
	 * Takes the open reader and the logged warning out of the tracker, which keeps
	 * them for as long as the server runs.
	 */
	private static void forgetTheDatabase() throws ReflectiveOperationException {
		Field reader = Geoip2UserTrackingUtils.class.getDeclaredField("reader");
		reader.setAccessible(true);
		reader.set(null, null);
		Field missingDatabaseLogged = Geoip2UserTrackingUtils.class.getDeclaredField("missingDatabaseLogged");
		missingDatabaseLogged.setAccessible(true);
		missingDatabaseLogged.setBoolean(null, false);
	}

	/**
	 * Writes a database in the MaxMind DB format that has the same location for
	 * every IPv4 address.
	 *
	 * @param type the kind of database it says it is, which has to contain City to
	 *             be read as a city database
	 */
	private void writeDatabase(String type) throws IOException {
		ByteArrayOutputStream file = new ByteArrayOutputStream();
		// the search tree has one node, with a 24 bit record for addresses that
		// start with a 0 bit and one for those that start with a 1 bit. Both are 17,
		// the first record of the data section: 1 node + 16 separator bytes + 0
		file.write(new byte[] { 0, 0, 17, 0, 0, 17 });
		file.write(new byte[16]);
		writeValue(file, Map.of("city", Map.of("names", Map.of("en", "Testville")), "country",
				Map.of("names", Map.of("en", "Testland")), "location", Map.of("latitude", 12.5, "longitude", -45.25)));
		// the marker in front of the metadata
		file.write(new byte[] { (byte) 0xAB, (byte) 0xCD, (byte) 0xEF });
		file.write("MaxMind.com".getBytes(StandardCharsets.US_ASCII));
		writeValue(file, Map.of("binary_format_major_version", 2, "binary_format_minor_version", 0, "database_type",
				type, "ip_version", 4, "node_count", 1, "record_size", 24));
		Files.createDirectories(this.database.getParent());
		Files.write(this.database, file.toByteArray());
	}

	/**
	 * Writes one value of the MaxMind DB format: a byte with the type in its first
	 * 3 bits and the size in the other 5, then the value itself.
	 */
	private static void writeValue(ByteArrayOutputStream file, Object value) throws IOException {
		switch (value) {
		case String text -> {
			byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
			file.write(2 << 5 | bytes.length);
			file.write(bytes);
		}
		case Double number -> {
			file.write(3 << 5 | Double.BYTES);
			file.write(ByteBuffer.allocate(Double.BYTES).putDouble(number).array());
		}
		case Integer number -> {
			file.write(6 << 5 | Integer.BYTES);
			file.write(ByteBuffer.allocate(Integer.BYTES).putInt(number).array());
		}
		case Map<?, ?> map -> {
			file.write(7 << 5 | map.size());
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				writeValue(file, entry.getKey());
				writeValue(file, entry.getValue());
			}
		}
		default -> throw new IllegalArgumentException("The test databases hold no " + value.getClass());
		}
	}
}
