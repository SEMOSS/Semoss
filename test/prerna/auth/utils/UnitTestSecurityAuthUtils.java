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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.pipeline.PlatformOperation;
import prerna.util.ConnectionUtils;
import prerna.util.Constants;
import prerna.util.DIHelperTestUtils;
import prerna.util.InternalUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * Test data and cleanup for the tests that use the security database: the
 * people, projects, engines, insights, teams and access a test starts from, the
 * smss files of its engines, and {@link #clearSecurityDB}, which empties the
 * tables after it.
 *
 * <p>
 * The data is saved by the same methods the platform saves it with, so a test
 * starts from rows the platform could have written. A method that writes to a
 * table directly says so.
 * </p>
 */
public final class UnitTestSecurityAuthUtils {

	private static final Logger classLogger = LogManager.getLogger(UnitTestSecurityAuthUtils.class);

	/**
	 * Tables that are filled when the security database is loaded and whose rows
	 * the tests need, so {@link #clearSecurityDB} leaves them as they are
	 */
	private static final Set<String> TABLES_TO_KEEP = Set.of("PERMISSION", "PASSWORD_RULES", "ENGINEMETAKEYS");

	/** The password of every user the tests make */
	private static final String PASSWORD = "Test123!";

	private UnitTestSecurityAuthUtils() {
	}

	///
	/// the security database
	///

	/**
	 * Empties every table of the security database except the
	 * {@link #TABLES_TO_KEEP}, so the next test starts with no users, projects or
	 * access.
	 *
	 * @param securityDb the security database, which must be a test's
	 * @throws SQLException when the tables cannot be looked up or emptied
	 */
	static void clearSecurityDB(IRDBMSEngine securityDb) throws SQLException {
		Connection connection = securityDb.getConnection();
		try {
			requireTestDatabase(connection);
			List<String> tables = new ArrayList<>();
			try (PreparedStatement ps = connection
					.prepareStatement("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'PUBLIC'");
					ResultSet rs = ps.executeQuery()) {
				while (rs.next()) {
					tables.add(rs.getString(1));
				}
			}
			tables.removeAll(TABLES_TO_KEEP);
			try (Statement statement = connection.createStatement()) {
				for (String table : tables) {
					statement.addBatch("DELETE FROM " + table);
				}
				statement.executeBatch();
			}
		} finally {
			// without a pool this is the one connection the engine shares, so it stays open
			ConnectionUtils.closeConnectionIfPooling(securityDb, connection);
		}
		// who can use what and the dependency links are cached, so both have to be
		// read again
		AccessChangeVersion.markChanged();
		CatalogDependencyLinks.markChanged();
	}

	/**
	 * Logs every row of a table, to see what a test wrote while working on it.
	 *
	 * @param tableName  the table
	 * @param securityDb the security database, which must be a test's
	 */
	static void dumpTable(String tableName, IRDBMSEngine securityDb) {
		dumpQuery("SELECT * FROM " + tableName, securityDb);
	}

	/**
	 * Logs the rows a query returns, to see what a test wrote while working on it.
	 *
	 * @param query      the query
	 * @param securityDb the security database, which must be a test's
	 */
	static void dumpQuery(String query, IRDBMSEngine securityDb) {
		try {
			Connection connection = securityDb.getConnection();
			try {
				requireTestDatabase(connection);
				try (PreparedStatement ps = connection.prepareStatement(query); ResultSet rs = ps.executeQuery()) {
					classLogger.info("{}\n{}", query, formatRows(rs));
				}
			} finally {
				// without a pool this is the one connection the engine shares, so it stays open
				ConnectionUtils.closeConnectionIfPooling(securityDb, connection);
			}
		} catch (SQLException e) {
			throw new IllegalStateException("Could not read the rows of " + query, e);
		}
	}

	/**
	 * Checks that a connection is to a database in a temporary folder JUnit made,
	 * so a test never reads or empties a real one.
	 */
	private static void requireTestDatabase(Connection connection) throws SQLException {
		String url = connection.getMetaData().getURL();
		assertTrue(url.contains("junit"), "This is not a test database: " + url);
	}

	/** Lays out the rows as a text table, under the names of their columns. */
	private static String formatRows(ResultSet rs) throws SQLException {
		ResultSetMetaData metaData = rs.getMetaData();
		int columns = metaData.getColumnCount();
		String[] headers = new String[columns];
		// each column is as wide as its longest value
		int[] widths = new int[columns];
		for (int i = 0; i < columns; i++) {
			headers[i] = metaData.getColumnName(i + 1);
			widths[i] = headers[i].length();
		}

		List<String[]> rows = new ArrayList<>();
		while (rs.next()) {
			String[] row = new String[columns];
			for (int i = 0; i < columns; i++) {
				String value = rs.getString(i + 1);
				row[i] = value == null ? "NULL" : value;
				widths[i] = Math.max(widths[i], row[i].length());
			}
			rows.add(row);
		}

		StringBuilder border = new StringBuilder("+");
		for (int width : widths) {
			border.append("-".repeat(width + 2)).append('+');
		}

		StringBuilder text = new StringBuilder();
		text.append(border).append('\n');
		appendRow(text, headers, widths);
		text.append(border).append('\n');
		for (String[] row : rows) {
			appendRow(text, row, widths);
		}
		return text.append(border).toString();
	}

	private static void appendRow(StringBuilder text, String[] values, int[] widths) {
		text.append('|');
		for (int i = 0; i < values.length; i++) {
			text.append(' ').append(values[i]).append(" ".repeat(widths[i] - values[i].length())).append(" |");
		}
		text.append('\n');
	}

	///
	/// users
	///

	/**
	 * Makes the native login of a person without adding them to the database. The
	 * prefix {@code test} gives the id and username {@code testid}, the name
	 * {@code testname} and the email {@code test@test.com}.
	 *
	 * @param prefix what the person's id, name and email start with
	 * @return the login
	 */
	static AccessToken createAccessToken(String prefix) {
		return createAccessToken(prefix + "id", prefix + "name", prefix + "id", prefix + "@test.com");
	}

	private static AccessToken createAccessToken(String id, String name, String username, String email) {
		AccessToken token = new AccessToken();
		token.setName(name);
		token.setId(id);
		token.setUsername(username);
		token.setEmail(email);
		token.setProvider(AuthProvider.NATIVE);
		return token;
	}

	/**
	 * Adds a native user and signs them in. The prefix {@code test} gives the id
	 * and username {@code testid}, the name {@code testname} and the email
	 * {@code test@test.com}.
	 *
	 * @param prefix what the user's id, name and email start with
	 * @param admin  whether the user is an admin
	 * @return the signed in user
	 */
	static User createUser(String prefix, boolean admin) {
		return createUser(prefix + "id", prefix + "name", prefix + "id", prefix + "@test.com", admin);
	}

	/**
	 * Adds a native user the way an admin adds a person who has not signed in yet:
	 * their email is also their id, and they have no name or username.
	 *
	 * @param prefix what the user's email starts with, before {@code @test.com}
	 * @param admin  whether the user is an admin
	 * @return the signed in user
	 */
	static User createAdminAddedUser(String prefix, boolean admin) {
		return createUser(prefix + "@test.com", null, null, prefix + "@test.com", admin);
	}

	/**
	 * Adds a native user, who is not a publisher or an exporter, and signs them in.
	 *
	 * @param id       the user's id
	 * @param name     the user's name, or null
	 * @param username the username of their login, or null
	 * @param email    the user's email
	 * @param admin    whether the user is an admin
	 * @return the signed in user
	 */
	static User createUser(String id, String name, String username, String email, boolean admin) {
		User user = new User();
		user.setPrimaryLogin(AuthProvider.NATIVE);
		user.setAccessToken(createAccessToken(id, name, username, email));

		assertTrue(
				SecurityUpdateUtils.registerUser(null, id, name, email, PASSWORD, AuthProvider.NATIVE.getLabel(),
						"5555555555", "001", "US", admin, false, false, null),
				"There is already a native user with the id " + id);

		return user;
	}

	///
	/// projects, engines and insights
	///

	/**
	 * Adds an app owned by the user.
	 *
	 * @param id   the project id
	 * @param name the project name
	 * @param user the owner
	 */
	static void createProject(String id, String name, User user) {
		createProjectOfType(id, name, "APP", user);
	}

	/**
	 * Adds a project of the given type owned by the user.
	 *
	 * @param id   the project id
	 * @param name the project name
	 * @param type the project type, such as CODE or BLOCKS
	 * @param user the owner
	 */
	static void createProjectOfType(String id, String name, String type, User user) {
		SecurityProjectUtils.addProject(id, name, type, null, false, user);
		SecurityProjectUtils.addProjectOwner(user, id);
	}

	/**
	 * Adds a database owned by the user.
	 *
	 * @param id   the engine id
	 * @param name the engine name
	 * @param user the owner
	 */
	static void createEngine(String id, String name, User user) {
		createEngine(id, name, IEngine.CATALOG_TYPE.DATABASE, user);
	}

	/**
	 * Adds an engine of the given type owned by the user.
	 *
	 * @param id          the engine id
	 * @param name        the engine name
	 * @param catalogType the engine type, such as MODEL or VECTOR
	 * @param user        the owner
	 */
	static void createEngine(String id, String name, IEngine.CATALOG_TYPE catalogType, User user) {
		createEngine(id, name, catalogType, null, false, user);
	}

	/**
	 * Adds a public database owned by the user.
	 *
	 * @param id   the engine id
	 * @param name the engine name
	 * @param user the owner
	 */
	static void createEngineGlobal(String id, String name, User user) {
		createEngine(id, name, IEngine.CATALOG_TYPE.DATABASE, null, true, user);
	}

	/**
	 * Adds a database of the given subtype owned by the user.
	 *
	 * @param id      the engine id
	 * @param name    the engine name
	 * @param user    the owner
	 * @param subtype the engine subtype, such as H2_DB
	 */
	static void createEngineWithSubtype(String id, String name, User user, String subtype) {
		createEngine(id, name, IEngine.CATALOG_TYPE.DATABASE, subtype, false, user);
	}

	private static void createEngine(String id, String name, IEngine.CATALOG_TYPE catalogType, String subtype,
			boolean global, User user) {
		SecurityEngineUtils.addEngine(id, name, catalogType, subtype, null, global, user);
		SecurityEngineUtils.addEngineOwner(user, id);
	}

	/**
	 * Adds an insight to a project as test setup, the way the platform does for no
	 * user.
	 *
	 * @param projectId   the project
	 * @param insightId   the insight
	 * @param insightName the insight's name
	 * @param layout      the insight's layout
	 */
	public static void createInsight(String projectId, String insightId, String insightName, String layout) {
		try (PlatformOperation operation = PlatformOperation.begin("test setup")) {
			SecurityInsightUtils.addInsight(null, projectId, insightId, insightName, false, layout, false, 0, null,
					null, false, null, null);
		}
	}

	///
	/// people's access
	///

	/**
	 * Gives a person access to an engine that never ends.
	 *
	 * @param user       who gives the access
	 * @param userId     the person
	 * @param engineId   the engine
	 * @param permission the name of the level
	 */
	static void addPermissionsToUserForEngine(User user, String userId, String engineId, String permission) {
		List<Map<String, Object>> permissions = List.of(Map.of("userid", userId, "permission", permission));
		try {
			SecurityEngineUtils.addEngineUserPermissions(user, engineId, permissions);
		} catch (IllegalAccessException e) {
			throw new IllegalStateException("Could not give " + userId + " access to the engine " + engineId, e);
		}
	}

	/**
	 * Gives a person access to a project that ends in two days, or that never ends
	 * for an Author.
	 *
	 * @param user       who gives the access
	 * @param pid        the project
	 * @param uid        the person
	 * @param permission the name of the level
	 * @throws IllegalAccessException when the user cannot give access to the
	 *                                project
	 */
	static void addPermissionsToUserForProject(User user, String pid, String uid, String permission)
			throws IllegalAccessException {
		boolean isAuthor = AccessPermissionEnum.OWNER.getLevelName().equals(permission);
		String endDate = isAuthor ? null : inTwoDays();
		List<Map<String, String>> permissions = List.of(Map.of("userid", uid, "permission", permission));
		SecurityProjectUtils.addProjectUserPermissions(user, pid, permissions, endDate);
	}

	/**
	 * Sets the end date of a person's grant to yesterday and leaves its row in the
	 * table, as it is until {@link ExpiredAccessRemoval} next runs. Writes to the
	 * table directly, because a save refuses an end date that has passed.
	 *
	 * @param table    ENGINEPERMISSION, PROJECTPERMISSION or USERINSIGHTPERMISSION
	 * @param idColumn the table's column for the engine, project or insight
	 * @param id       the engine, project or insight
	 * @param userId   the person
	 * @throws Exception when the row cannot be written
	 */
	static void endGrantYesterday(String table, String idColumn, String id, String userId) throws Exception {
		endGrantYesterday(table, idColumn, id, "USERID", userId);
	}

	/**
	 * Does what {@link #endGrantYesterday(String, String, String, String)} does for
	 * a team's grant.
	 *
	 * @param table    GROUPENGINEPERMISSION, GROUPPROJECTPERMISSION or
	 *                 GROUPINSIGHTPERMISSION
	 * @param idColumn the table's column for the engine, project or insight
	 * @param id       the engine, project or insight
	 * @param groupId  the team
	 * @throws Exception when the row cannot be written
	 */
	static void endTeamGrantYesterday(String table, String idColumn, String id, String groupId) throws Exception {
		endGrantYesterday(table, idColumn, id, "ID", groupId);
	}

	private static void endGrantYesterday(String table, String idColumn, String id, String subjectColumn,
			String subjectId) throws Exception {
		QueryExecutionUtility.executeUpdate(SystemEngineRegistry.getSecurityDb(),
				"UPDATE " + table + " SET ENDDATE=? WHERE " + idColumn + "=? AND " + subjectColumn + "=?", ps -> {
					// end dates are stored in UTC
					ps.setTimestamp(1, Timestamp.valueOf(LocalDateTime.now(ZoneOffset.UTC).minusDays(1)));
					ps.setString(2, id);
					ps.setString(3, subjectId);
				});
		// what the person could do is cached, so it has to be read again
		AccessChangeVersion.markChanged();
	}

	/** The end date two days from now, as a request sends it. */
	private static String inTwoDays() {
		return ZonedDateTime.now().plusDays(2).toString();
	}

	///
	/// teams
	///

	/**
	 * Adds a team with no members.
	 *
	 * @param user      the admin who adds it
	 * @param groupId   the team's id
	 * @param groupType the team's type, such as CUSTOM
	 */
	static void createGroup(User user, String groupId, String groupType) {
		try {
			AdminSecurityGroupUtils.getInstance(user).addGroup(user, groupId, groupType, "short description");
		} catch (Exception e) {
			throw new IllegalStateException("Could not add the team " + groupId, e);
		}
	}

	/**
	 * Makes an admin a member of a custom team themself, until two days from now.
	 *
	 * @param user    the admin
	 * @param groupId the team
	 * @throws Exception when they cannot be added
	 */
	static void addUserToGroupAsUser(User user, String groupId) throws Exception {
		AccessToken login = user.getPrimaryLoginToken();
		addUserToGroup(user, groupId, login.getId(), login.getProvider().getLabel());
	}

	/**
	 * Makes a person a member of a custom team, until two days from now.
	 *
	 * @param user     the admin who adds them
	 * @param groupId  the team
	 * @param userId   the person's id
	 * @param userType the person's login type
	 * @throws Exception when they cannot be added
	 */
	static void addUserToGroup(User user, String groupId, String userId, String userType) throws Exception {
		AdminSecurityGroupUtils.getInstance(user).addUserToGroup(user, groupId, userId, userType, inTwoDays());
	}

	/**
	 * Puts a team on a user's native login, the way a login provider names the
	 * teams of the person who signs in. Nothing is written to the database.
	 *
	 * @param user      the user, whose login is replaced by a copy with the team
	 * @param groupid   the team to add to those the login has
	 * @param groupType the type of every team on the login
	 */
	static void addUserTokenToGroup(User user, String groupid, String groupType) {
		// the login a user holds is read only, so the team goes on a copy of it
		AccessToken login = AccessToken.copyToken(user.getAccessToken(AuthProvider.NATIVE));
		Set<String> groups = new HashSet<>(login.getUserGroups());
		groups.add(groupid);
		login.setUserGroups(groups);
		login.setUserGroupType(groupType);
		user.setAccessToken(login);
	}

	///
	/// files
	///

	/**
	 * Makes the folder of stock images with empty files in it: the default logo,
	 * and any others a test needs. A file that is there already is kept.
	 *
	 * @param semossDir   the base folder of the test
	 * @param emptyImages the file names of the other images
	 */
	static void setupImageDir(Path semossDir, String... emptyImages) {
		try {
			Path stock = Files.createDirectories(semossDir.resolve("images").resolve("stock"));
			createFileIfMissing(stock.resolve("color-logo.png"));
			for (String image : emptyImages) {
				createFileIfMissing(stock.resolve(image));
			}
		} catch (IOException e) {
			throw new UncheckedIOException("Could not make the stock images in " + semossDir, e);
		}
	}

	private static void createFileIfMissing(Path file) throws IOException {
		if (!Files.exists(file)) {
			Files.createFile(file);
		}
	}

	/**
	 * Writes an smss file, over the one there is.
	 *
	 * @param props    the settings to write
	 * @param folder   the folder to write it in, which must exist
	 * @param filename the name of the file, with its extension
	 * @return the path of the file
	 */
	static Path createSmssFileFromProps(Properties props, String folder, String filename) {
		return createSmssFileFromProps(props, Paths.get(folder), filename);
	}

	/**
	 * Writes an smss file, over the one there is.
	 *
	 * @param props    the settings to write
	 * @param folder   the folder to write it in, which must exist
	 * @param filename the name of the file, with its extension
	 * @return the path of the file
	 */
	static Path createSmssFileFromProps(Properties props, Path folder, String filename) {
		List<String> lines = new ArrayList<>();
		props.forEach((key, value) -> lines.add(key + "=" + value));

		Path smss = folder.resolve(filename);
		try {
			return Files.write(smss, lines);
		} catch (IOException e) {
			throw new UncheckedIOException("Could not write the smss file " + smss, e);
		}
	}

	/**
	 * Makes the smss settings of an H2 database that is a file in the base folder
	 * of the test, served over TCP.
	 *
	 * @param dbName the engine id, which also names its folder and OWL file
	 * @return the settings
	 */
	static Properties getDefaultDBProperties(String dbName) {
		Properties props = new Properties();
		props.setProperty(Constants.ENGINE, dbName);
		props.setProperty(Constants.ENGINE_TYPE, "prerna.engine.impl.rdbms.H2EmbeddedServerEngine");
		props.setProperty(Constants.OWL, dbName + "_OWL.OWL");
		props.setProperty(Constants.RDBMS_TYPE, "H2_DB");
		props.setProperty("DATABASE", "");
		props.setProperty("SCHEMA", "PUBLIC");
		props.setProperty("DRIVER", "org.h2.Driver");
		props.setProperty(Constants.USERNAME, "sa");
		props.setProperty(Constants.PASSWORD, "");
		props.setProperty(Constants.CONNECTION_URL, "jdbc:h2:nio:@BaseFolder@/db/@ENGINE@/database");
		props.setProperty(Constants.DATABASE_ZONEID, "UTC");
		return props;
	}

	/**
	 * Makes the smss settings of an OpenAI model that names only its id and class.
	 *
	 * @param engineId the engine id
	 * @return the settings
	 */
	static Properties getDefaultOpenAiProperties(String engineId) {
		Properties props = new Properties();
		props.setProperty(Constants.ENGINE, engineId);
		props.setProperty(Constants.ENGINE_TYPE, "prerna.engine.impl.model.OpenAiEngine");
		return props;
	}

	/**
	 * Registers the smss file of an engine, so the platform finds the engine by its
	 * id.
	 *
	 * @param engineId the engine id
	 * @param smssFile the path of its smss file
	 */
	public static void addEngineStoreProp(String engineId, Path smssFile) {
		InternalUtility.setEngineSmssPath(engineId, smssFile.toAbsolutePath().toString());
	}

	/**
	 * Takes back what {@link #addEngineStoreProp} registered.
	 *
	 * @param engineId the engine id
	 */
	public static void removeEngineStoreProp(String engineId) {
		DIHelperTestUtils.removeEngineSmssPath(engineId);
	}
}
