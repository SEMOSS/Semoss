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

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.maxmind.geoip2.DatabaseReader;
import com.maxmind.geoip2.exception.GeoIp2Exception;
import com.maxmind.geoip2.model.CityResponse;
import com.maxmind.geoip2.record.Location;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.usertracking.AbstractUserTrackingUtils;
import prerna.usertracking.IUserTracking;
import prerna.usertracking.UserTrackingDetails;
import prerna.util.Utility;

public final class Geoip2UserTrackingUtils extends AbstractUserTrackingUtils {

	private static final Logger classLogger = LogManager.getLogger(Geoip2UserTrackingUtils.class);

	private static final CityResponse NULL_CR = new CityResponse(null, null, null, null, null, null, null, null, null,
			null);

	private static volatile Geoip2UserTrackingUtils instance;
	private static volatile DatabaseReader reader;

	private static final String GEOIP_FOLDER = "GeoIp2Artifacts";
	private static final String GEOIP_FILE_NAME = "GeoLite2-City.mmdb";

	// whether the warning about a missing database was logged, read and written
	// only under the lock of getDatabaseReader
	private static boolean missingDatabaseLogged;

	public Geoip2UserTrackingUtils() {
		getDatabaseReader();
	}

	/**
	 * Returns the path of the GeoIP2 city database under the base folder, which is
	 * read on each call.
	 *
	 * @return the database path
	 */
	private static String getDatabasePath() {
		return Utility.getBaseFolder() + File.separator + GEOIP_FOLDER + File.separator + GEOIP_FILE_NAME;
	}

	/**
	 * Returns the reader of the GeoIP2 city database, which all logins share. A
	 * server can run without the file or get it after its start, so each call looks
	 * for the file until it is open. A missing file is logged once, as a warning. A
	 * file that cannot be opened is logged as an error with its cause.
	 *
	 * @return the reader, or null when the file is missing or cannot be opened
	 */
	static DatabaseReader getDatabaseReader() {
		// once the file is open, logins read it without waiting for each other
		DatabaseReader openReader = reader;
		if (openReader != null) {
			return openReader;
		}

		synchronized (Geoip2UserTrackingUtils.class) {
			// another login can open the file while this one waits for the lock
			if (reader != null) {
				return reader;
			}

			File database = new File(getDatabasePath());
			// true only when the file is known to be missing. When that cannot be
			// told, such as in a folder the server may not read, opening the file
			// below gives the cause
			if (Files.notExists(database.toPath())) {
				if (!missingDatabaseLogged) {
					missingDatabaseLogged = true;
					classLogger.warn("No GeoIP2 database at {}. Logins are stored without a location.",
							database.getAbsolutePath());
				}
				return null;
			}

			try {
				reader = new DatabaseReader.Builder(database).build();
			} catch (IOException | RuntimeException e) {
				// a damaged file gives an IOException, and a kind of database the
				// library does not know an IllegalArgumentException
				classLogger.error("Failed to open the GeoIP2 database at {}. Logins are stored without a location.",
						database.getAbsolutePath(), e);
			}
			return reader;
		}
	}

	public static IUserTracking getInstance() {
		if (instance != null) {
			return instance;
		}

		synchronized (Geoip2UserTrackingUtils.class) {
			if (instance == null) {
				try {
					instance = new Geoip2UserTrackingUtils();
				} catch (Exception e) {
					classLogger.error(
							"Failed to initialize Geoip2UserTrackingUtils singleton using database path {}. User tracking will continue without GeoIP enrichment.",
							getDatabasePath(), e);
				}
			}
		}

		return instance;
	}

	@Override
	public void registerLogin(String sessionId, String ip, User user, AuthProvider ap) {
		DatabaseReader databaseReader = getDatabaseReader();

		UserTrackingDetails utd;

		// without a reader, the login is stored without a location
		if (databaseReader == null) {
			utd = new UserTrackingDetails(ip, null, null, null, null, null);
		} else {
			try {
				InetAddress inet = InetAddress.getByName(ip);
				CityResponse cr = databaseReader.tryCity(inet).orElse(NULL_CR);
				utd = this.cityResponseToUserTrackingDetails(cr, ip);
			} catch (IOException | GeoIp2Exception | RuntimeException e) {
				// the login is stored whatever goes wrong with its location. A
				// database without cities, such as one of countries, opens and then
				// gives an UnsupportedOperationException here
				classLogger.error("Failed to find the location of a login, which is stored without it", e);
				utd = new UserTrackingDetails(ip, null, null, null, null, null);
			}
		}

		super.saveSession(sessionId, utd, user, ap);
	}

	private UserTrackingDetails cityResponseToUserTrackingDetails(CityResponse cr, String ip) {
		Location location = cr.location();

		String lat;
		String lon;
		if (location == null) {
			lat = null;
			lon = null;
		} else {
			lat = location.latitude() != null ? location.latitude().toString() : null;
			lon = location.longitude() != null ? location.longitude().toString() : null;
		}

		String country = cr.country() != null ? cr.country().name() : null;
		String state = cr.leastSpecificSubdivision() != null ? cr.leastSpecificSubdivision().name() : null;
		String city = cr.city() != null ? cr.city().name() : null;

		UserTrackingDetails utd = new UserTrackingDetails(ip, lat, lon, country, state, city);

		classLogger.info("SessionTrackedDetails: {}", utd.toString());
		return utd;
	}

}
