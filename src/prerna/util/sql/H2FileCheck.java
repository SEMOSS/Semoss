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
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.h2.engine.MetaRecord;
import org.h2.mvstore.DataUtils;
import org.h2.mvstore.MVMap;
import org.h2.mvstore.MVStore;
import org.h2.mvstore.MVStoreException;
import org.h2.mvstore.db.RowDataType;
import org.h2.mvstore.tx.TransactionStore;
import org.h2.mvstore.tx.VersionedValueType;
import org.h2.mvstore.type.LongDataType;
import org.h2.result.RowFactory;
import org.h2.result.SearchRow;
import org.h2.table.Column;
import org.h2.value.CompareMode;
import org.h2.value.TypeInfo;
import org.h2.value.VersionedValue;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;

/**
 * Checks that an H2 database file only holds data, before it is opened.
 * <p>
 * An H2 file has a list of the SQL statements that make its tables, views and
 * other objects. H2 runs all of them as an admin while it opens the file,
 * before it looks at the user name and password, and a trigger among them runs
 * its Java code. So nothing about the connection can make a file safe to open.
 * The check reads the list with the storage library of H2, which runs nothing.
 * </p>
 * <p>
 * The list also names the kind of each object, which a file can state wrongly.
 * Only the SQL counts: a statement has to be one that H2 writes for an object
 * that holds data, and anything else is refused.
 * </p>
 * <p>
 * The script of a cached frame is SQL that H2 wrote too, and is held to the
 * same rule with {@link #requireOnlyData(String)}.
 * </p>
 */
public final class H2FileCheck {

	private static final Logger classLogger = LogManager.getLogger(H2FileCheck.class);

	/** The map in the file that holds the SQL of every object */
	private static final String OBJECTS = "table.0";
	/** The map in the file that holds the transactions that are not finished */
	private static final String TRANSACTIONS = "openTransactions";

	/**
	 * A quoted name or a quoted text, where U& says that it has escaped characters
	 */
	private static final Pattern QUOTED = Pattern.compile("(?:U&)?(?:\"[^\"]*\"|'[^']*')");
	/**
	 * The same, and names in square brackets, which H2 also reads when it acts like
	 * SQL Server
	 */
	private static final Pattern QUOTED_OR_BRACKETS = Pattern.compile(QUOTED.pattern() + "|\\[[^\\]]*\\]");
	/**
	 * What stands for a quoted part in the patterns below, which are in upper case
	 */
	private static final String QUOTED_MARK = "q";
	/** A character that is written as its code, such as \0046 or \+000046 */
	private static final Pattern ESCAPED = Pattern.compile("\\\\(?:\\+([0-9A-F]{6})|([0-9A-F]{4}))");

	/**
	 * The start of each statement that H2 writes for an object that holds data. H2
	 * puts every name in quotes.
	 */
	private static final Pattern DATA_STATEMENT = Pattern.compile("(?:CREATE (?:(?:CACHED|MEMORY) TABLE"
			+ "|FORCE (?:MATERIALIZED )?VIEW|[A-Z ]*INDEX|PRIMARY KEY(?: HASH)?|USER|ROLE|SCHEMA|SEQUENCE|DOMAIN"
			+ "|CONSTANT|SYNONYM)|ALTER (?:TABLE|DOMAIN) [q.]+ ADD CONSTRAINT|GRANT|COMMENT ON) .*", Pattern.DOTALL);
	/** A setting with a plain value, which cannot call a function */
	private static final Pattern SETTING = Pattern.compile("SET ([A-Z_]+) [\\p{L}\\p{N}_.,+ -]*");
	/**
	 * A median function that database files of the platform can hold. The server
	 * has no class with this name, so the function runs no code
	 */
	private static final Pattern MEDIAN = Pattern.compile("CREATE FORCE AGGREGATE (?:\"[^\"]*\"\\.)?\"[^\"]*\" FOR '"
			+ Pattern.quote("prerna.ds.rdbms.h2.H2MedianAggregation") + "'");

	/**
	 * A call of a function of H2 that reads or writes a file or opens another
	 * database, where the name can be in quotes or brackets
	 */
	private static final Pattern FILE_FUNCTION = Pattern
			.compile("\\b(?:FILE_READ|FILE_WRITE|CSVREAD|CSVWRITE|LINK_SCHEMA)\\b[\"\\]]?[\\p{Z}\\p{C}]*\\(");
	/**
	 * What H2 does not write for an object that holds data: a class that stores a
	 * table, a Java object, and the ways to write a name, a text or a comment that
	 * would hide a part of the statement from this check. The word OBJECT alone
	 * names the type for a Java object, and not when it ends the name of the type
	 * for a large text or file, or a check for JSON
	 */
	private static final Pattern NOT_DATA = Pattern.compile("\\b(?:ENGINE|JAVA_OBJECT|OTHER|UESCAPE)\\b"
			+ "|(?<!\\b(?:CHARACTER|BINARY) LARGE )(?<!\\bIS (?:NOT )?JSON )\\bOBJECT\\b|\\$\\$|--|//|/\\*|`|;");
	/**
	 * The objects that hold Java code or open another database, to name in a
	 * message
	 */
	private static final Pattern CODE_OBJECT = Pattern
			.compile("CREATE (?:FORCE )?(ALIAS|TRIGGER|AGGREGATE|LINKED TABLE)\\b.*", Pattern.DOTALL);

	/**
	 * The statements that H2 adds to a script when a row has a large text or file.
	 * It writes the parts to a table of their own, and functions of H2 join them
	 */
	private static final Set<String> SCRIPT_LARGE_VALUES = Set.of(
			"CREATE CACHED LOCAL TEMPORARY TABLE IF NOT EXISTS SYSTEM_LOB_STREAM"
					+ "(ID INT NOT NULL, PART INT NOT NULL, CDATA VARCHAR, BDATA VARBINARY)",
			"ALTER TABLE SYSTEM_LOB_STREAM ADD CONSTRAINT SYSTEM_LOB_STREAM_PRIMARY_KEY PRIMARY KEY(ID, PART)",
			"CREATE ALIAS IF NOT EXISTS SYSTEM_COMBINE_CLOB FOR 'org.h2.command.dml.ScriptCommand.combineClob'",
			"CREATE ALIAS IF NOT EXISTS SYSTEM_COMBINE_BLOB FOR 'org.h2.command.dml.ScriptCommand.combineBlob'",
			"DROP TABLE IF EXISTS SYSTEM_LOB_STREAM", "DROP ALIAS IF EXISTS SYSTEM_COMBINE_CLOB",
			"DROP ALIAS IF EXISTS SYSTEM_COMBINE_BLOB");
	/**
	 * A statement of a script that adds rows, where every value is written out. A
	 * quoted part before a bracket is the name of a function, and two dashes start
	 * a comment, so neither is a value
	 */
	private static final Pattern SCRIPT_ROWS = Pattern
			.compile("INSERT INTO (?:SYSTEM_LOB_STREAM|[q.]+(?:\\([q, ]+\\))?(?: OVERRIDING SYSTEM VALUE)?) VALUES"
					+ "(?:[\\s,()\\[\\]0-9.+]++|-(?!-)|q(?!\\s*\\()|X(?=q)|E(?=[+-]?[0-9])"
					+ "|\\b(?:NULL|TRUE|FALSE|DATE|TIME|TIMESTAMP|WITH|ZONE|INTERVAL|YEAR|MONTH|DAY|HOUR|MINUTE|SECOND"
					+ "|TO|UUID|JSON|GEOMETRY|ARRAY)\\b|SYSTEM_COMBINE_[BC]LOB\\([0-9]+\\))*+");
	/** The setting that changes which characters are quotes */
	private static final String SCRIPT_MODE = "SET MODE ";

	private H2FileCheck() {

	}

	/**
	 * Refuses an H2 file that can run code when it is opened, unless the user is an
	 * admin. Call it on a copy that the user cannot change, before the file is
	 * opened. Files of other databases are left alone.
	 *
	 * @param user the signed in user
	 * @param file the database file
	 * @throws IllegalArgumentException when the user cannot open the file
	 */
	public static void requireUserCanOpen(User user, File file) {
		// H2 only opens a file with this ending
		if (!Strings.CI.endsWith(file.getName(), CallerJdbcUrl.H2_FILE_SUFFIX)
				|| SecurityAdminUtils.userIsAdmin(user)) {
			return;
		}
		Set<String> code = findCode(file);
		if (!code.isEmpty()) {
			throw new IllegalArgumentException(
					"Only an admin can open this H2 file, since it can run code on the server. It holds "
							+ String.join(", ", code)
							+ ". Remove these from the database, or import its tables as CSV or Excel files");
		}
	}

	/**
	 * Lists what an H2 file holds besides data.
	 *
	 * @param file the file, which no one has open
	 * @return the kinds of objects that can run code, or nothing when the file only
	 *         holds data, or is of another version of H2
	 * @throws IllegalArgumentException when the file cannot be read as an H2 file
	 */
	static Set<String> findCode(File file) {
		Set<String> code = new TreeSet<>();
		try (MVStore store = new MVStore.Builder().fileName(file.getPath()).readOnly().open()) {
			if (!store.hasMap(OBJECTS)) {
				throw new IllegalStateException("The file has no list of objects");
			}
			// H2 finishes or undoes these when it opens the file, which can change the
			// list
			for (String map : store.getMapNames()) {
				if ((map.startsWith(TransactionStore.UNDO_LOG_NAME_PREFIX) || map.equals(TRANSACTIONS))
						&& store.hasData(map)) {
					throw new IllegalStateException("The file has unfinished changes");
				}
			}
			for (VersionedValue<SearchRow> object : openObjects(store).values()) {
				if (!object.isCommitted()) {
					throw new IllegalStateException("The list of objects has unfinished changes");
				}
				String found = codeIn(new MetaRecord(object.getCurrentValue()).getSQL());
				if (found != null) {
					code.add(found);
				}
			}
		} catch (RuntimeException e) {
			// H2 refuses to open a file of another version, so nothing in it can run
			if (e instanceof MVStoreException refused && refused.getErrorCode() == DataUtils.ERROR_UNSUPPORTED_FORMAT) {
				return Set.of();
			}
			classLogger.warn("Could not read the objects of an H2 file", e);
			throw new IllegalArgumentException(
					"The file could not be read as an H2 database. It has to be closed properly and not encrypted");
		}
		return code;
	}

	/**
	 * Opens the list of objects with the types that H2 itself reads it with. The
	 * file also records types, which could describe its rows in another way.
	 *
	 * @param store the open file
	 * @return the row of each object, by its id
	 */
	private static MVMap<Long, VersionedValue<SearchRow>> openObjects(MVStore store) {
		Column[] columns = { new Column("ID", TypeInfo.TYPE_INTEGER), new Column("HEAD", TypeInfo.TYPE_INTEGER),
				new Column("TYPE", TypeInfo.TYPE_INTEGER), new Column("SQL", TypeInfo.TYPE_VARCHAR) };
		RowDataType rows = RowFactory.getRowFactory()
				.createRowFactory(null, CompareMode.getInstance(null, 0), null, columns, null, false).getRowDataType();
		return store.openMap(OBJECTS, new MVMap.Builder<Long, VersionedValue<SearchRow>>()
				.keyType(LongDataType.INSTANCE).valueType(new VersionedValueType<>(rows)));
	}

	/**
	 * Refuses a statement of an H2 script that does anything other than make and
	 * fill tables. Call it for each statement of a script that a user could have
	 * changed, right before the statement runs, since H2 runs all of them with the
	 * rights of the connection.
	 *
	 * @param statement the statement, without comments around it and without the
	 *                  semicolon at its end
	 * @throws IllegalArgumentException when the statement can run code or use a
	 *                                  file
	 */
	public static void requireOnlyData(String statement) {
		String code = codeInScript(statement);
		if (code != null) {
			throw new IllegalArgumentException("The H2 script holds " + code);
		}
	}

	/**
	 * Names what a statement of a script holds besides data. A script has the
	 * statements of a file, and the rows too.
	 *
	 * @param statement the statement
	 * @return a name for a message, or null when it only holds data
	 */
	private static String codeInScript(String statement) {
		if (SCRIPT_LARGE_VALUES.contains(statement)) {
			return null;
		}
		if (statement.startsWith("INSERT ")) {
			// H2 writes its own words in upper case, so any other word is not one of them
			return SCRIPT_ROWS.matcher(QUOTED.matcher(statement).replaceAll(QUOTED_MARK)).matches() ? null
					: "a row with something other than plain values";
		}
		return Strings.CI.startsWith(statement, SCRIPT_MODE) ? "a setting that changes how SQL is read"
				: codeIn(statement);
	}

	/**
	 * Names what a statement of the file holds besides data.
	 *
	 * @param sql the statement
	 * @return a name for a message, or null when it only holds data
	 */
	static String codeIn(String sql) {
		if (MEDIAN.matcher(sql).matches()) {
			return null;
		}
		// H2 reads a name in upper case, which also turns some other letters into plain
		// ones
		String statement = sql.toUpperCase(Locale.ENGLISH);
		String unquoted = QUOTED.matcher(statement).replaceAll(QUOTED_MARK);

		Matcher codeObject = CODE_OBJECT.matcher(unquoted);
		if (codeObject.matches()) {
			return switch (codeObject.group(1)) {
			case "ALIAS" -> "a Java function";
			case "TRIGGER" -> "a trigger";
			case "AGGREGATE" -> "a Java aggregate function";
			default -> "a linked table";
			};
		}
		// a function can be called by its quoted name too, so this looks at all of it
		if (FILE_FUNCTION.matcher(withoutEscapes(statement)).find()) {
			return "a function that reads or writes files";
		}
		Matcher setting = SETTING.matcher(unquoted);
		boolean holdsData = setting.matches() ? !CallerJdbcUrl.isH2CodeSetting(setting.group(1))
				: DATA_STATEMENT.matcher(unquoted).matches();
		// the connection decides whether brackets are quotes, so both readings count
		if (!holdsData || NOT_DATA.matcher(unquoted).find()
				|| NOT_DATA.matcher(QUOTED_OR_BRACKETS.matcher(statement).replaceAll(QUOTED_MARK)).find()) {
			return "an object of an unknown kind";
		}
		return null;
	}

	/**
	 * Writes out the characters that a name holds as their codes.
	 *
	 * @param statement the statement in upper case
	 * @return the statement with each character as it is
	 */
	private static String withoutEscapes(String statement) {
		return ESCAPED.matcher(statement).replaceAll(code -> {
			int character = Integer.parseInt(code.group(1) == null ? code.group(2) : code.group(1), 16);
			return Character.isValidCodePoint(character)
					? Matcher.quoteReplacement(Character.toString(character).toUpperCase(Locale.ENGLISH))
					: "";
		});
	}
}
