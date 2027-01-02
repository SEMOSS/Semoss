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
package prerna.ds.rdbms.h2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.cache.CachePropFileFrameObject;
import prerna.util.Constants;
import prerna.util.InternalUtility;

class H2FrameUnitTests {

	@TempDir
	Path folder;

	private final List<H2Frame> frames = new ArrayList<>();
	private Path databases;
	private Path cache;
	private Properties savedCoreProp;

	@BeforeEach
	void createTheFolders() throws IOException {
		this.savedCoreProp = InternalUtility.getCoreProp();
		this.databases = Files.createDirectories(this.folder.resolve("databases"));
		this.cache = Files.createDirectories(this.folder.resolve("cache"));
		Properties rdfMap = new Properties();
		rdfMap.setProperty(Constants.INSIGHT_CACHE_DIR, this.databases.toString());
		InternalUtility.setCoreProp(rdfMap);
	}

	@AfterEach
	void restore() {
		this.frames.forEach(H2Frame::close);
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@Test
	void aCachedFrameHasTheSameRowsAfterItIsLoaded() throws Exception {
		H2Frame frame = frame("CREATE TABLE SALES (A VARCHAR(800), \"my col\" INT, D DOUBLE, R REAL, N NUMERIC(20, 4),"
				+ " DT DATE, T TIME, TS TIMESTAMP, TZ TIMESTAMP WITH TIME ZONE, B BOOLEAN, C CLOB, BL BLOB, U UUID,"
				+ " J JSON, AR VARCHAR ARRAY, IV INTERVAL DAY TO SECOND, E ENUM('x', 'y'),"
				+ " ID INT GENERATED ALWAYS AS IDENTITY, G INT GENERATED ALWAYS AS (ID * 2))",
				"INSERT INTO SALES(A, \"my col\", D, R, N, DT, T, TS, TZ, B, C, BL, U, J, AR, IV, E) VALUES("
						+ "'it''s; -- FILE_READ(''x'') \"q\" $$ /* {fn x}', -1, 1.5E300, CAST('NaN' AS REAL), -12.5,"
						+ " DATE '2020-01-01', TIME '10:00:00', TIMESTAMP '2020-01-01 10:00:00.123',"
						+ " TIMESTAMP WITH TIME ZONE '2020-01-01 10:00:00+02', TRUE, 'small', X'CAFE', RANDOM_UUID(),"
						+ " JSON '{\"a\": 1}', ARRAY['a]', 'b'], INTERVAL '1 2:03:04.5' DAY TO SECOND, 'x')",
				"INSERT INTO SALES(A, C, BL) VALUES(U&'caf\\00e9\\000a\\+01f600', REPEAT('long text; ', 2000),"
						+ " CAST(REPEAT('ab', 9000) AS VARBINARY))",
				"CREATE INDEX BY_NAME ON SALES(A)", "ALTER TABLE SALES ADD CONSTRAINT ONE_ID UNIQUE(ID)");
		List<String> rows = rows(frame);

		H2Frame loaded = frame();
		loaded.open(frame.save(this.cache.toString(), null), null);

		assertEquals(2, rows.size());
		assertEquals(rows, rows(loaded));
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"CREATE ALIAS MAKE AS 'int make() throws Exception { java.nio.file.Files.createFile(java.nio.file.Path.of(\"%s\")); return 1; }';\nCALL MAKE();",
			"CALL FILE_WRITE('x', '%s');", "INSERT INTO SALES VALUES(FILE_WRITE('x', '%s'));",
			"INSERT INTO SALES SELECT FILE_WRITE('x', '%s');",
			"SET MODE MSSQLSERVER;\nINSERT INTO SALES SELECT [']+FILE_WRITE('x', '%s')+['] FROM (SELECT 1 AS [']);",
			"CREATE TABLE OTHER(A INT DEFAULT FILE_WRITE('x', '%s'));\nINSERT INTO OTHER VALUES(DEFAULT);" })
	void aCacheWithMoreThanDataIsNotLoaded(String added) throws Exception {
		Path written = this.folder.resolve("written.txt");
		H2Frame frame = frame("CREATE TABLE SALES(A INT)", "INSERT INTO SALES VALUES(1)");
		CachePropFileFrameObject cached = frame.save(this.cache.toString(), null);
		Path script = Path.of(cached.getFrameCacheLocation());
		String content;
		try (InputStream in = new GZIPInputStream(Files.newInputStream(script))) {
			content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
		try (OutputStream out = new GZIPOutputStream(Files.newOutputStream(script))) {
			out.write((content + "\n" + added.formatted(written)).getBytes(StandardCharsets.UTF_8));
		}
		List<Path> before = databases();

		H2Frame loaded = new H2Frame();
		IOException refused = assertThrows(IOException.class, () -> loaded.open(cached, null));

		assertTrue(refused.getCause().getMessage().startsWith("The H2 script holds "), refused.getCause().getMessage());
		assertTrue(Files.notExists(written));
		assertEquals(before, databases());
	}

	private H2Frame frame(String... statements) throws Exception {
		H2Frame frame = new H2Frame();
		this.frames.add(frame);
		frame.setName("SALES");
		for (String sql : statements) {
			frame.getBuilder().runQuery(sql);
		}
		return frame;
	}

	private static List<String> rows(H2Frame frame) throws Exception {
		List<String> rows = new ArrayList<>();
		try (ResultSet results = frame.execQuery("SELECT * FROM SALES ORDER BY ID")) {
			while (results.next()) {
				StringBuilder row = new StringBuilder();
				for (int i = 1; i <= results.getMetaData().getColumnCount(); i++) {
					row.append(results.getString(i)).append('|');
				}
				rows.add(row.toString());
			}
		}
		return rows;
	}

	private List<Path> databases() throws IOException {
		try (Stream<Path> files = Files.walk(this.databases)) {
			return files.filter(Files::isRegularFile).sorted().toList();
		}
	}
}
