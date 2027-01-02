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
package prerna.util.sql;

import java.io.File;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;

import prerna.util.Utility;

/**
 * The rules for a JDBC URL that a caller wrote. The drivers of H2, SQLite and
 * Derby open a database in a file of this server, so their URL is a path as
 * much as an address. Every other driver connects to a database server.
 *
 * <p>
 * The settings are checked too. Some of H2 and SQLite run SQL or load a class
 * while the connection opens, and some of other drivers read or write files of
 * this server.
 * </p>
 */
public final class CallerJdbcUrl {

	private static final String H2 = "jdbc:h2:";
	private static final String SQLITE = "jdbc:sqlite:";
	private static final String DERBY = "jdbc:derby:";

	/** The H2 forms that connect to a database server */
	private static final List<String> H2_SERVERS = List.of("tcp:", "ssl:");
	/** The H2 forms that can stand before the path of a file on the disk */
	private static final List<String> H2_FILE_PREFIXES = List.of("file:", "nio:", "nioMapped:", "async:");
	/** What H2 adds to the path in the URL for the file that holds the database */
	public static final String H2_FILE_SUFFIX = ".mv.db";
	/** The H2 settings that run SQL or load a class by name */
	private static final Set<String> H2_CODE_SETTINGS = Set.of("INIT", "DATABASE_EVENT_LISTENER",
			"JAVA_OBJECT_SERIALIZER", "DEFAULT_TABLE_ENGINE", "RECOVER_TEST");
	/** The H2 settings that are not run as SQL, so they can have any value */
	private static final Set<String> H2_FREE_SETTINGS = Set.of("USER", "PASSWORD", "TIME ZONE");
	/**
	 * The value of an H2 setting that is a list of words and quoted names, or a
	 * quoted text. H2 runs each setting as SQL, so any other value can call a
	 * function, such as one that writes a file.
	 */
	private static final Pattern H2_PLAIN_VALUE = Pattern
			.compile("(?:[\\p{L}\\p{N}_$.,+/-]++|\"[^\"\\\\]*+\")*+|'[^'\\\\]*'");

	private static final String SQLITE_MEMORY = ":memory:";
	/** The SQLite setting that lets SQL load a native library */
	private static final String SQLITE_EXTENSIONS = "enable_load_extension";
	/** The SQLite setting for the form of a date, which can have slashes in it */
	private static final String SQLITE_DATE_FORMAT = "date_string_format=";

	/** The setting of MariaDB that lets SQL read the files of this server */
	private static final String MARIADB_LOCAL_FILES = "allowLocalInfile";
	/** The setting of Snowflake that lets SQL read and write them */
	private static final String SNOWFLAKE_LOCAL_FILES = "enablePutGet";
	/**
	 * The settings of the drivers of database servers that read or write files of
	 * this server: the ones that let SQL do so unless they are turned off, and the
	 * ones that name a log, a file with more settings, or the folders SQL can use
	 */
	private static final Pattern USES_LOCAL_FILES = Pattern.compile(
			"(?:localinfile|localfile|enableputget)(?!\\s*=\\s*(?:false|0)\\b)"
					+ "|logpath|logoutput|debug\\.output|inifile|client_?config_?file|allowedlocalpaths",
			Pattern.CASE_INSENSITIVE);
	/** A character of a URL that is written as its code */
	private static final Pattern PERCENT_CODE = Pattern.compile("%([0-9a-fA-F]{2})");

	/** Where the database of a URL is. */
	private enum Place {
		SERVER, MEMORY, FILE
	}

	/**
	 * A URL taken apart around the path of its file.
	 *
	 * @param place    where the database is
	 * @param start    the text before the path
	 * @param file     the path, empty when the database is in no file
	 * @param suffix   what the driver adds to the path for the file on the disk
	 * @param settings the text after the path. It is empty for a driver that only
	 *                 connects to a database server
	 */
	private record Database(Place place, String start, String file, String suffix, String settings) {
	}

	private CallerJdbcUrl() {
	}

	/**
	 * Refuses a URL that does not connect to a database server, for a caller that
	 * has no file of its own to open.
	 *
	 * @param url the full URL
	 * @throws IllegalArgumentException when the database is in a file or in the
	 *                                  memory of this server, or a setting is not
	 *                                  allowed
	 */
	public static void requireDatabaseServer(String url) {
		if (read(url).place() != Place.SERVER) {
			throw new IllegalArgumentException("The connection has to be to a database server");
		}
	}

	/**
	 * Refuses a URL that connects to anything other than a database server or a
	 * database file in a folder the caller may use.
	 *
	 * @param url    the full URL
	 * @param folder the folder the file has to be in
	 * @throws IllegalArgumentException when the file is not in the folder, also
	 *                                  through a symbolic link, the database is in
	 *                                  the memory of this server, or a setting is
	 *                                  not allowed
	 */
	public static void requireDatabaseServerOrFileIn(String url, String folder) {
		if (read(url).place() == Place.MEMORY || opensFileOutside(url, folder)) {
			throw new IllegalArgumentException(
					"The connection has to be to a database server or to a database file in its own folder");
		}
	}

	/**
	 * Tells whether a URL opens a database file that is not in a folder. The
	 * settings in the URL make no difference to the answer.
	 *
	 * @param url    the full URL, or null
	 * @param folder the folder the file has to be in
	 * @return whether the file is outside the folder, also through a symbolic link,
	 *         or the URL names it in another way than by its full path
	 */
	public static boolean opensFileOutside(String url, String folder) {
		Database database = takeApart(url);
		// both the path in the URL and the file on the disk can be a symbolic link
		return database.place() == Place.FILE && (!Utility.isFullPathInFolder(folder, database.file())
				|| !Utility.isFullPathInFolder(folder, database.file() + database.suffix()));
	}

	/**
	 * Tells whether a URL opens a database file that can hold Java code. H2 and
	 * Derby keep the code of functions and triggers in the file, and H2 runs the
	 * code of a trigger as soon as the file is opened.
	 *
	 * @param url the full URL, or null
	 * @return whether it opens such a file
	 * @throws IllegalArgumentException when a setting is not allowed
	 */
	public static boolean opensFileThatCanHoldCode(String url) {
		return read(url).place() == Place.FILE && !hasPrefix(url, SQLITE);
	}

	/**
	 * Gives the file on the disk that an H2 URL opens. The settings in the URL make
	 * no difference to the answer.
	 *
	 * @param url the full URL, or null
	 * @return the file, or null when the URL does not open an H2 file
	 */
	public static File getH2File(String url) {
		Database database = takeApart(url);
		return database.place() == Place.FILE && hasPrefix(url, H2) ? new File(database.file() + database.suffix())
				: null;
	}

	/**
	 * Tells whether an H2 setting runs SQL or loads a class.
	 *
	 * @param name the name of the setting in upper case
	 * @return whether it runs code
	 */
	static boolean isH2CodeSetting(String name) {
		return H2_CODE_SETTINGS.contains(name);
	}

	/**
	 * Gives the URL with another path for its file. A URL without a file is given
	 * back as it is.
	 *
	 * @param url        the full URL, or null
	 * @param fileToOpen gives the path to open in place of the path of the file on
	 *                   the disk
	 * @return the URL to connect to
	 * @throws IllegalArgumentException when a setting is not allowed
	 */
	public static String withFile(String url, UnaryOperator<String> fileToOpen) {
		Database database = read(url);
		if (database.place() != Place.FILE) {
			return url;
		}
		// the file on the disk decides, and the driver adds the suffix again
		String file = fileToOpen.apply(database.file() + database.suffix());
		return database.start() + file.substring(0, file.length() - database.suffix().length()) + database.settings();
	}

	/**
	 * Keeps SQL from reading and writing the files of this server through the
	 * drivers of MariaDB and Snowflake, which allow it unless it is turned off. A
	 * URL that has the setting is left as it is, so an admin can turn it on for an
	 * engine.
	 *
	 * @param url the full URL, or null
	 * @return the URL to connect to
	 */
	public static String withLocalFilesOff(String url) {
		String setting;
		// the driver of MariaDB can take the URL of MySQL too
		if (hasPrefix(url, "jdbc:mariadb:") || hasPrefix(url, "jdbc:mysql:")) {
			setting = MARIADB_LOCAL_FILES;
		} else if (hasPrefix(url, "jdbc:snowflake:")) {
			setting = SNOWFLAKE_LOCAL_FILES;
		} else {
			return url;
		}
		if (Strings.CI.contains(url, setting)) {
			return url;
		}
		return url + (url.contains("?") ? "&" : "?") + setting + "=false";
	}

	/**
	 * Tells whether a driver setting, given apart from the URL, is one that a URL
	 * cannot have either.
	 *
	 * @param name the name of the setting, in any case
	 * @return whether it runs code, or uses files of this server
	 */
	public static boolean isRefusedSetting(String name) {
		return isH2CodeSetting(name.trim().toUpperCase(Locale.ENGLISH)) || USES_LOCAL_FILES.matcher(name).find()
				|| Strings.CI.contains(name, SQLITE_EXTENSIONS) || Strings.CI.contains(name, "temp_store_directory");
	}

	/**
	 * Takes a URL apart and checks its settings.
	 *
	 * @param url the full URL, or null
	 * @return the parts
	 * @throws IllegalArgumentException when a setting is not allowed
	 */
	private static Database read(String url) {
		Database database = takeApart(url);
		if (hasPrefix(url, H2)) {
			requireAllowedH2Settings(database.settings());
		} else if (hasPrefix(url, SQLITE)) {
			requireAllowedSqliteUrl(database);
		} else if (database.place() == Place.FILE) {
			// a Derby setting with a path names a folder, such as the one to restore a
			// database from
			if (namesAPath(database.settings())) {
				throw new IllegalArgumentException("A Derby setting in the connection URL is not allowed");
			}
		} else if (url != null && USES_LOCAL_FILES.matcher(withoutPercentCodes(url)).find()) {
			throw new IllegalArgumentException(
					"A setting that reads or writes files of this server is not allowed in a connection URL");
		}
		return database;
	}

	/**
	 * Takes a URL apart. It is read exactly as it is, since a space at the end is
	 * part of the name of a file.
	 *
	 * @param url the full URL, or null
	 * @return the parts, where a URL of any other driver is a database server
	 */
	private static Database takeApart(String url) {
		if (hasPrefix(url, H2)) {
			return takeApartH2(url);
		}
		if (hasPrefix(url, SQLITE)) {
			return takeApartSqlite(url);
		}
		// a Derby server is named after two slashes, and any other name is a folder:
		// jdbc:derby:<path>;<setting>=<value>;...
		if (hasPrefix(url, DERBY) && !url.startsWith("//", DERBY.length())) {
			int settingsAt = startOfSettings(url, ';');
			return new Database(Place.FILE, url.substring(0, DERBY.length()), url.substring(DERBY.length(), settingsAt),
					"", url.substring(settingsAt));
		}
		return new Database(Place.SERVER, url, "", "", "");
	}

	/**
	 * Finds where the settings of a URL start.
	 *
	 * @param url   the full URL
	 * @param first the character before the first setting
	 * @return the place of the character, or the end of a URL without settings
	 */
	private static int startOfSettings(String url, char first) {
		int settingsAt = url.indexOf(first);
		return settingsAt < 0 ? url.length() : settingsAt;
	}

	/**
	 * Writes out the characters of a URL that are written as their code, since a
	 * driver reads the name of a setting in either form.
	 *
	 * @param url the full URL
	 * @return the URL with each character as it is
	 */
	private static String withoutPercentCodes(String url) {
		return PERCENT_CODE.matcher(url).replaceAll(
				code -> Matcher.quoteReplacement(String.valueOf((char) Integer.parseInt(code.group(1), 16))));
	}

	/**
	 * Checks which driver a URL is for. Drivers take their prefix in any case.
	 *
	 * @param url    the full URL, or null
	 * @param prefix the start of the URLs of one driver
	 * @return whether the URL starts with it
	 */
	private static boolean hasPrefix(String url, String prefix) {
		return url != null && url.regionMatches(true, 0, prefix, 0, prefix.length());
	}

	/**
	 * Takes an H2 URL apart: {@code jdbc:h2:<name>;<setting>=<value>;...}
	 *
	 * @param url the URL
	 * @return the parts
	 */
	private static Database takeApartH2(String url) {
		int settingsAt = startOfSettings(url, ';');
		String database = url.substring(0, settingsAt);
		String settings = url.substring(settingsAt);

		String name = database.substring(H2.length());
		if (H2_SERVERS.stream().anyMatch(name::startsWith)) {
			return new Database(Place.SERVER, database, "", "", settings);
		}
		if (name.equals(".") || name.startsWith("mem:")) {
			return new Database(Place.MEMORY, database, "", "", settings);
		}
		// more than one prefix can stand before the path, such as file:nio:
		String file = name;
		String prefix;
		do {
			prefix = H2_FILE_PREFIXES.stream().filter(file::startsWith).findFirst().orElse("");
			file = file.substring(prefix.length());
		} while (!prefix.isEmpty());
		return new Database(Place.FILE, database.substring(0, database.length() - file.length()), file, H2_FILE_SUFFIX,
				settings);
	}

	/**
	 * Refuses H2 settings that can run code.
	 *
	 * @param settings the settings part of the URL
	 * @throws IllegalArgumentException when a setting runs SQL or loads a class, or
	 *                                  has a value that can call a function
	 */
	private static void requireAllowedH2Settings(String settings) {
		for (String setting : settings.split(";")) {
			String written = StringUtils.substringBefore(setting, "=").toUpperCase(Locale.ENGLISH);
			// H2 leaves a backslash out of a name and reads the name in any case
			String name = written.replace("\\", "").trim();
			if (isH2CodeSetting(name)) {
				throw new IllegalArgumentException("The H2 setting " + name + " is not allowed in a connection URL");
			}
			if (!H2_FREE_SETTINGS.contains(written)
					&& !H2_PLAIN_VALUE.matcher(StringUtils.substringAfter(setting, "=").trim()).matches()) {
				throw new IllegalArgumentException(
						"The H2 setting " + name + " can only have a plain value in a connection URL");
			}
		}
	}

	/**
	 * Checks whether any of the settings can name a folder, which is what a slash
	 * in them means.
	 *
	 * @param settings the settings part of the URL
	 * @return whether there is a slash or a backslash in it
	 */
	private static boolean namesAPath(String settings) {
		return settings.contains("/") || settings.contains("\\");
	}

	/**
	 * Takes a SQLite URL apart: {@code jdbc:sqlite:<path>?<setting>=<value>&...}
	 *
	 * @param url the URL
	 * @return the parts
	 */
	private static Database takeApartSqlite(String url) {
		int settingsAt = startOfSettings(url, '?');
		String file = url.substring(SQLITE.length(), settingsAt);
		String settings = url.substring(settingsAt);
		Place place = file.isEmpty() || file.equals(SQLITE_MEMORY) ? Place.MEMORY : Place.FILE;
		return new Database(place, url.substring(0, SQLITE.length()), place == Place.FILE ? file : "", "", settings);
	}

	/**
	 * Refuses a SQLite URL that does more than open the database at a path.
	 *
	 * @param database the parts of the URL
	 * @throws IllegalArgumentException when the name is a web address or a file URI
	 *                                  rather than a path, or a setting names a
	 *                                  folder or lets SQL load a library
	 */
	private static void requireAllowedSqliteUrl(Database database) {
		for (String setting : database.settings().split("[?&]")) {
			if (Strings.CI.contains(setting, SQLITE_EXTENSIONS)
					|| (namesAPath(setting) && !Strings.CI.startsWith(setting, SQLITE_DATE_FORMAT))) {
				throw new IllegalArgumentException("A SQLite setting in the connection URL is not allowed");
			}
		}
		// :resource: is followed by an address the driver downloads, and file: by a
		// URI with settings of its own
		if (database.file().startsWith(":") || database.file().startsWith("file:")) {
			throw new IllegalArgumentException("The connection URL has to name a SQLite database by its path");
		}
	}
}
