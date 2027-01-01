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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.javatuples.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.ModelUsageLimitRule.Counts;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.access.ModelUsageLimitRule.Window;
import prerna.engine.api.IEngine;
import prerna.query.interpreters.sql.ParameterizedSqlInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.util.Constants;
import prerna.util.DIHelperTestUtils;
import prerna.util.InternalUtility;
import prerna.util.QueryExecutionUtility;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * What start up does to the security database, which brings older tables up to
 * date, and the checks that say which names are taken and which databases are
 * left out of the catalog.
 */
class AbstractSecurityUtilsUnitTests extends AbstractClearedSecurityDbUnitTestsSetup {

	@Test
	void exportersAndInsightSharingAreNotKeptForAdminsByDefault() {
		assertFalse(AbstractSecurityUtils.adminSetExporter());
		assertFalse(AbstractSecurityUtils.adminOnlyInsightSetPublic());
		assertFalse(AbstractSecurityUtils.adminOnlyInsightAddAccess());
		assertFalse(AbstractSecurityUtils.adminOnlyInsightShare());
	}

	@Test
	void initialize_canRunAgainOnAnInitializedDatabase() throws Exception {
		assertDoesNotThrow(AbstractSecurityUtils::initialize);
	}

	@Test
	void initialize_copiesOldModelUsageLimitsAndDropsTheirColumns() throws Exception {
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		String[][] oldEngineColumns = { { "USAGERESTRICTION", "VARCHAR(255)" }, { "USAGEFREQUENCY", "VARCHAR(255)" },
				{ "MAXTOKENS", "INTEGER" }, { "MAXRESPONSETIME", "DOUBLE" } };
		for (String[] column : oldEngineColumns) {
			securityDb.insertData(queryUtil.alterTableAddColumn("ENGINEPERMISSION", column[0], column[1]));
		}
		String[][] oldUserColumns = { { "MODELUSAGERESTRICTION", "VARCHAR(255)" },
				{ "MODELUSAGEFREQUENCY", "VARCHAR(255)" }, { "MODELMAXTOKENS", "INTEGER" },
				{ "MODELMAXRESPONSETIME", "DOUBLE" } };
		for (String[] column : oldUserColumns) {
			securityDb.insertData(queryUtil.alterTableAddColumn("SMSS_USER", column[0], column[1]));
		}
		String insertGrant = "INSERT INTO ENGINEPERMISSION (USERID, PERMISSION, ENGINEID, USAGERESTRICTION, "
				+ "USAGEFREQUENCY, MAXTOKENS, MAXRESPONSETIME) VALUES (?,?,?,?,?,?,?)";
		execute(insertGrant, "tokens", 3, "model", "token", "ALL_TIME", 5000, null);
		execute(insertGrant, "compute", 3, "model", "compute", "WEEK", null, 1500.0);
		execute(insertGrant, "blank", 3, "model", "token", "", 200, null);
		execute(insertGrant, "zero", 3, "model", "token", "DAY", 0, null);
		execute(insertGrant, "unknown", 3, "model", "bogus", "DAY", 10, null);
		execute(insertGrant, "none", 3, "model", null, null, null, null);
		execute("INSERT INTO SMSS_USER (ID, TYPE, NAME, MODELUSAGERESTRICTION, MODELUSAGEFREQUENCY, MODELMAXTOKENS) "
				+ "VALUES (?,?,?,?,?,?)", "jdoe", "NATIVE", "jdoe", "token", "MONTH", 100);
		execute("INSERT INTO GROUPENGINEPERMISSION (ID, TYPE, ENGINEID, PERMISSION) VALUES (?,?,?,?)", "data", "CUSTOM",
				"model", 3);
		execute("INSERT INTO CUSTOMGROUPASSIGNMENT (GROUPID, USERID, TYPE) VALUES (?,?,?)", "data", "jdoe", "NATIVE");

		AbstractSecurityUtils.initialize();

		// all time is a year; a direct limit whose user id has no login in SMSS_USER
		// keeps no login type
		assertOneRule(ModelUsageLimitKey.direct("model", "tokens", null), Metric.TOKENS, 5000L, Window.YEAR);
		assertOneRule(ModelUsageLimitKey.direct("model", "compute", null), Metric.COMPUTE_TIME, 1500L, Window.WEEK);
		// a blank frequency is a day
		assertOneRule(ModelUsageLimitKey.direct("model", "blank", null), Metric.TOKENS, 200L, Window.DAY);
		// 0, an unknown restriction and no restriction are no limit defined
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.direct("model", "zero", null)));
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.direct("model", "unknown", null)));
		assertNull(SecurityModelUsageLimitUtils.getLimit(ModelUsageLimitKey.direct("model", "none", null)));
		// the all-models default keeps the login type
		assertOneRule(ModelUsageLimitKey.allModels("jdoe", "NATIVE"), Metric.TOKENS, 100L, Window.MONTH);

		for (String[] column : oldEngineColumns) {
			assertFalse(hasColumn("ENGINEPERMISSION", column[0]), column[0]);
		}
		for (String[] column : oldUserColumns) {
			assertFalse(hasColumn("SMSS_USER", column[0]), column[0]);
		}
		assertEquals(0L, count("SELECT COUNT(*) FROM GROUPENGINEPERMISSION WHERE DATEADDED IS NULL"));
		assertEquals(0L, count("SELECT COUNT(*) FROM CUSTOMGROUPASSIGNMENT WHERE DATEADDED IS NULL"));

		// it runs only while the old columns exist, so a second start changes nothing
		AbstractSecurityUtils.initialize();
		assertOneRule(ModelUsageLimitKey.direct("model", "tokens", null), Metric.TOKENS, 5000L, Window.YEAR);
		assertOneRule(ModelUsageLimitKey.allModels("jdoe", "NATIVE"), Metric.TOKENS, 100L, Window.MONTH);
	}

	@Test
	void initialize_dropsTheAccessKeyIdColumnAndTheKeysOnlyItNames() throws Exception {
		securityDb.insertData(
				securityDb.getQueryUtil().alterTableAddColumn("SMSS_USER_ACCESS_KEYS", "ID", "VARCHAR(255)"));
		execute("INSERT INTO SMSS_USER_ACCESS_KEYS (ID, TYPE, ACCESSKEY) VALUES (?,?,?)", "jdoe", "NATIVE", "old-key");
		execute("INSERT INTO SMSS_USER_ACCESS_KEYS (USERID, TYPE, ACCESSKEY) VALUES (?,?,?)", "jdoe", "NATIVE",
				"new-key");

		AbstractSecurityUtils.initialize();

		assertFalse(hasColumn("SMSS_USER_ACCESS_KEYS", "ID"));
		assertEquals(List.of("new-key"), strings("SELECT ACCESSKEY FROM SMSS_USER_ACCESS_KEYS"));

		// it runs only while the ID column exists, so a second start changes nothing
		AbstractSecurityUtils.initialize();
		assertEquals(List.of("new-key"), strings("SELECT ACCESSKEY FROM SMSS_USER_ACCESS_KEYS"));
	}

	@Test
	void initialize_movesAnInsightFramesIndexMadeOnInsightMeta() throws Exception {
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		securityDb.removeData(queryUtil.dropIndex("INSIGHTFRAMES_PROJECTID_INDEX", "INSIGHTFRAMES"));
		securityDb.insertData(queryUtil.createIndex("INSIGHTFRAMES_PROJECTID_INDEX", "INSIGHTMETA", "PROJECTID"));

		AbstractSecurityUtils.initialize();

		assertEquals(List.of("INSIGHTFRAMES"),
				strings("SELECT DISTINCT TABLE_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS "
						+ "WHERE INDEX_NAME = 'INSIGHTFRAMES_PROJECTID_INDEX'"));
	}

	/**
	 * A database made before the grant tables were indexed on the user id and the
	 * login type has an index on the user id alone.
	 */
	@Test
	void initialize_replacesTheGrantTablesUserIdIndexesWithUserIdAndType() throws Exception {
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		List<String> grantTables = List.of("ENGINEPERMISSION", "PROJECTPERMISSION", "USERINSIGHTPERMISSION");
		for (String table : grantTables) {
			securityDb.insertData(queryUtil.createIndex(table + "_USERID_INDEX", table, "USERID"));
		}

		AbstractSecurityUtils.initialize();

		for (String table : grantTables) {
			assertEquals(List.of(), strings("SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_NAME = '"
					+ table + "_USERID_INDEX'"), table);
			assertEquals(List.of("USERID", "TYPE"),
					strings("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS WHERE INDEX_NAME = '" + table
							+ "_USERID_TYPE_INDEX' ORDER BY ORDINAL_POSITION"),
					table);
		}
	}

	/**
	 * A unique key the database refuses, here over two credentials of one login,
	 * holds back no plain index and does not stop the start up; the next start,
	 * after the repeat is gone, creates it.
	 */
	@Test
	void initialize_aFailedUniqueKeyIsRetriedAndHoldsBackNoPlainIndex() throws Exception {
		securityDb.insertData("DROP INDEX IF EXISTS IX_MSGC_USER_UNIQUE");
		securityDb.insertData("DROP INDEX IF EXISTS SMSS_USER_ID_INDEX");
		try {
			execute("INSERT INTO MS_GRAPH_CREDENTIAL (USER_ID, USER_TYPE) VALUES (?,?)", "one", "MICROSOFT");
			execute("INSERT INTO MS_GRAPH_CREDENTIAL (USER_ID, USER_TYPE) VALUES (?,?)", "one", "MICROSOFT");

			AbstractSecurityUtils.initialize();

			assertEquals(List.of("SMSS_USER_ID_INDEX"), strings(
					"SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_NAME = 'SMSS_USER_ID_INDEX'"));
			assertEquals(List.of(), strings(
					"SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_NAME = 'IX_MSGC_USER_UNIQUE'"));

			execute("DELETE FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = ?", "one");
			AbstractSecurityUtils.initialize();
			assertEquals(List.of("IX_MSGC_USER_UNIQUE"), strings(
					"SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_NAME = 'IX_MSGC_USER_UNIQUE'"));
		} finally {
			execute("DELETE FROM MS_GRAPH_CREDENTIAL WHERE USER_ID = ?", "one");
			securityDb.insertData(
					"CREATE UNIQUE INDEX IF NOT EXISTS IX_MSGC_USER_UNIQUE ON MS_GRAPH_CREDENTIAL (USER_ID)");
			securityDb.insertData("CREATE INDEX IF NOT EXISTS SMSS_USER_ID_INDEX ON SMSS_USER (ID)");
		}
	}

	/**
	 * The start up before these tests made the tables.
	 */
	@Test
	void initialize_makesPreferencesNotFavoritedAndVisibleByDefault() throws Exception {
		execute("INSERT INTO USERENGINEPREFERENCE (USERID, TYPE, ENGINEID) VALUES (?,?,?)", "jdoe", "NATIVE",
				"engine1");
		execute("INSERT INTO USERPROJECTPREFERENCE (USERID, TYPE, PROJECTID) VALUES (?,?,?)", "jdoe", "NATIVE",
				"project1");
		execute("INSERT INTO USERINSIGHTPREFERENCE (USERID, TYPE, PROJECTID, INSIGHTID) VALUES (?,?,?,?)", "jdoe",
				"NATIVE", "project1", "insight1");

		for (String table : new String[] { "USERENGINEPREFERENCE", "USERPROJECTPREFERENCE", "USERINSIGHTPREFERENCE" }) {
			assertEquals(Boolean.FALSE, queryValue("SELECT FAVORITE FROM " + table + " WHERE USERID=?", "jdoe"), table);
			assertEquals(Boolean.TRUE, queryValue("SELECT VISIBILITY FROM " + table + " WHERE USERID=?", "jdoe"),
					table);
		}
	}

	/**
	 * The start up before these tests made the tables and indexes.
	 */
	@Test
	void initialize_makesModelUsageLimitIdsAndEngineGrantsUnique() throws Exception {
		String insertLimit = "INSERT INTO MODELUSAGELIMIT (ID, LIMITTYPE) VALUES (?,?)";
		execute(insertLimit, "limit1", "PUBLIC");
		assertThrows(Exception.class, () -> execute(insertLimit, "limit1", "PUBLIC"));

		String insertGrant = "INSERT INTO ENGINE2ENGINEPERMISSION (ENGINEID, GRANTEEENGINEID, GRANTEEENGINETYPE, "
				+ "PERMISSION) VALUES (?,?,?,?)";
		execute(insertGrant, "engine1", "app1", "PROJECT", 3);
		assertThrows(Exception.class, () -> execute(insertGrant, "engine1", "app1", "PROJECT", 2));
	}

	@Test
	void initialize_keepsADefinedModelUsageLimitOverAnOldOne() throws Exception {
		ModelUsageLimitKey key = ModelUsageLimitKey.direct("model", "jdoe", null);
		ModelUsageLimit current = ModelUsageLimit
				.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, 1000L, Window.MINUTE, Counts.EACH_PERSON),
						new ModelUsageLimitRule(Metric.TOKENS, 50000L, Window.DAY, Counts.EACH_PERSON)));
		QueryExecutionUtility.write(securityDb, connection -> {
			SecurityModelUsageLimitUtils.setLimit(connection, key, current, null);
			return null;
		});
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		securityDb.insertData(queryUtil.alterTableAddColumn("ENGINEPERMISSION", "USAGERESTRICTION", "VARCHAR(255)"));
		securityDb.insertData(queryUtil.alterTableAddColumn("ENGINEPERMISSION", "MAXTOKENS", "INTEGER"));
		execute("INSERT INTO ENGINEPERMISSION (USERID, PERMISSION, ENGINEID, USAGERESTRICTION, MAXTOKENS) "
				+ "VALUES (?,?,?,?,?)", "jdoe", 3, "model", "token", 10);

		AbstractSecurityUtils.initialize();

		assertEquals(2, SecurityModelUsageLimitUtils.getLimit(key).getRules().size());
		assertFalse(hasColumn("ENGINEPERMISSION", "USAGERESTRICTION"));
		assertFalse(hasColumn("ENGINEPERMISSION", "MAXTOKENS"));
	}

	@Test
	void initialize_indexesModelUsageLimitsByEngineLimitTypeAndSubjectId() throws Exception {
		List<String> columns = QueryExecutionUtility.queryList(securityDb,
				"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.INDEX_COLUMNS "
						+ "WHERE INDEX_NAME = 'MODELUSAGELIMIT_SUBJECT_INDEX' ORDER BY ORDINAL_POSITION",
				QueryExecutionUtility.NO_PARAMETERS, rs -> rs.getString(1));

		// SUBJECTTYPE is left out, so the key fits the index size MySQL allows with
		// utf8mb4
		assertEquals(List.of("ENGINEID", "LIMITTYPE", "SUBJECTID"), columns);
	}

	@Test
	void initialize_backfillsEngineTypesAndDisplayNames() throws Exception {
		execute("INSERT INTO ENGINE (ENGINEID, ENGINENAME) VALUES (?,?)", "engine1", "name1");

		AbstractSecurityUtils.initialize();

		assertEquals(IEngine.CATALOG_TYPE.DATABASE.toString(),
				queryValue("SELECT ENGINETYPE FROM ENGINE WHERE ENGINEID=?", "engine1"));
		assertEquals("name1", queryValue("SELECT ENGINEDISPLAYNAME FROM ENGINE WHERE ENGINEID=?", "engine1"));
	}

	@Test
	void initialize_rollsBackTheEngineTypesWhenTheDisplayNamesFail() throws Exception {
		// The constraint refuses the display name "refused", which the backfill
		// copies from the engine name of the row below
		securityDb.insertData(
				"ALTER TABLE ENGINE ADD CONSTRAINT TEST_REFUSE_DISPLAY_NAME CHECK (ENGINEDISPLAYNAME <> 'refused')");
		try {
			execute("INSERT INTO ENGINE (ENGINEID, ENGINENAME) VALUES (?,?)", "engine1", "refused");

			// the display name backfill fails after the type backfill, and start up stops
			assertThrows(Exception.class, AbstractSecurityUtils::initialize);

			assertNull(queryValue("SELECT ENGINETYPE FROM ENGINE WHERE ENGINEID=?", "engine1"));
			assertNull(queryValue("SELECT ENGINEDISPLAYNAME FROM ENGINE WHERE ENGINEID=?", "engine1"));
		} finally {
			securityDb.insertData("ALTER TABLE ENGINE DROP CONSTRAINT IF EXISTS TEST_REFUSE_DISPLAY_NAME");
		}
	}

	@Test
	void initialize_backfillsProjectDisplayNamesAndTemplateFlags() throws Exception {
		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME) VALUES (?,?)", "project1", "name1");

		AbstractSecurityUtils.initialize();

		assertEquals("name1", queryValue("SELECT PROJECTDISPLAYNAME FROM PROJECT WHERE PROJECTID=?", "project1"));
		assertEquals(Boolean.FALSE, queryValue("SELECT IS_TEMPLATE FROM PROJECT WHERE PROJECTID=?", "project1"));
	}

	@Test
	void initialize_backfillsProjectCustomLoginFlagsAsOff() throws Exception {
		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME, GLOBAL) VALUES (?,?,?)", "publicproject", "name1", true);
		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME) VALUES (?,?)", "privateproject", "name2");

		AbstractSecurityUtils.initialize();

		assertEquals(Boolean.FALSE,
				queryValue("SELECT HAS_CUSTOM_LOGIN FROM PROJECT WHERE PROJECTID=?", "publicproject"));
		assertEquals(Boolean.FALSE,
				queryValue("SELECT HAS_CUSTOM_LOGIN FROM PROJECT WHERE PROJECTID=?", "privateproject"));
	}

	@Test
	void initialize_rollsBackTheProjectDisplayNamesWhenTheTemplateFlagsFail() throws Exception {
		// The constraint refuses a template flag on the project named "refused"
		securityDb.insertData("ALTER TABLE PROJECT ADD CONSTRAINT TEST_REFUSE_TEMPLATE CHECK "
				+ "(IS_TEMPLATE IS NULL OR PROJECTNAME <> 'refused')");
		try {
			execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME) VALUES (?,?)", "project1", "refused");

			// the template flag backfill fails after the display name backfill, and start
			// up stops
			assertThrows(Exception.class, AbstractSecurityUtils::initialize);

			assertNull(queryValue("SELECT PROJECTDISPLAYNAME FROM PROJECT WHERE PROJECTID=?", "project1"));
			assertNull(queryValue("SELECT IS_TEMPLATE FROM PROJECT WHERE PROJECTID=?", "project1"));
		} finally {
			securityDb.insertData("ALTER TABLE PROJECT DROP CONSTRAINT IF EXISTS TEST_REFUSE_TEMPLATE");
		}
	}

	/**
	 * The old rows include one with no type, ones with the generic PROJECT type, a
	 * repeat and a dependency that is gone. A second start, or another server
	 * starting at the same time, moves nothing.
	 */
	@Test
	void initialize_movesProjectDependenciesToCatalogDependenciesWithTheirTypes() throws Exception {
		execute("CREATE TABLE PROJECTDEPENDENCIES (PROJECTID VARCHAR(255), ENGINEID VARCHAR(255), "
				+ "ENGINETYPE VARCHAR(255), USERID VARCHAR(255), TYPE VARCHAR(255), DATEADDED TIMESTAMP)");
		execute("INSERT INTO ENGINE (ENGINEID, ENGINENAME, ENGINETYPE) VALUES (?,?,?)", "engine1", "name1", "MODEL");
		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME, TYPE) VALUES (?,?,?)", "app", "app", "CODE");
		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME, TYPE) VALUES (?,?,?)", "skill1", "skill1", "SKILL");
		execute("INSERT INTO PROJECT (PROJECTID, PROJECTNAME) VALUES (?,?)", "legacy", "legacy");
		execute("INSERT INTO PROJECTDEPENDENCIES (PROJECTID, ENGINEID) VALUES (?,?)", "app", "engine1");
		execute("INSERT INTO PROJECTDEPENDENCIES (PROJECTID, ENGINEID, ENGINETYPE) VALUES (?,?,?)", "app", "skill1",
				"PROJECT");
		execute("INSERT INTO PROJECTDEPENDENCIES (PROJECTID, ENGINEID, ENGINETYPE) VALUES (?,?,?)", "app", "legacy",
				"PROJECT");
		execute("INSERT INTO PROJECTDEPENDENCIES (PROJECTID, ENGINEID, ENGINETYPE) VALUES (?,?,?)", "app", "engine1",
				"MODEL");
		execute("INSERT INTO PROJECTDEPENDENCIES (PROJECTID, ENGINEID, ENGINETYPE) VALUES (?,?,?)", "app", "gone",
				"MODEL");

		AbstractSecurityUtils.initialize();

		assertEquals(List.of("app|CODE|engine1|MODEL", "app|CODE|legacy|INSIGHTS", "app|CODE|skill1|SKILL"),
				strings("SELECT CATALOGID || '|' || CATALOGTYPE || '|' || DEPENDENCYID || '|' || DEPENDENCYTYPE "
						+ "FROM CATALOGDEPENDENCIES ORDER BY DEPENDENCYID"));
		assertFalse(securityDb.getQueryUtil().tableExists(securityDb, "PROJECTDEPENDENCIES", securityDb.getDatabase(),
				securityDb.getSchema()));

		AbstractSecurityUtils.initialize();
		assertEquals(3, count("SELECT COUNT(*) FROM CATALOGDEPENDENCIES"));
	}

	@Test
	void initialize_replacesTooFewMetaKeysWithTheDefaultsInOneTransaction() throws Exception {
		execute("DELETE FROM " + Constants.PROJECT_METAKEYS);
		execute("INSERT INTO " + Constants.PROJECT_METAKEYS + " (METAKEY, SINGLEMULTI, DISPLAYORDER, DISPLAYOPTIONS) "
				+ "VALUES (?,?,?,?)", "custom", "single", 0, "textarea");
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_PROJECTMETAKEYS", "INSERT", Constants.PROJECT_METAKEYS);
		try {
			// a table with fewer than the defaults is emptied and gets them; the inserts
			// fail, so the row deleted before them is back, and start up goes on
			AbstractSecurityUtils.initialize();

			assertEquals(List.of("custom"), strings("SELECT METAKEY FROM " + Constants.PROJECT_METAKEYS));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_PROJECTMETAKEYS");
		}

		AbstractSecurityUtils.initialize();

		assertEquals(6L, count("SELECT COUNT(*) FROM " + Constants.PROJECT_METAKEYS));
		assertEquals(0L, count("SELECT COUNT(*) FROM " + Constants.PROJECT_METAKEYS + " WHERE METAKEY = 'custom'"));
	}

	@Test
	void initialize_restoresTheThreePermissionLevelsInOneTransaction() throws Exception {
		execute("INSERT INTO PERMISSION (ID, NAME) VALUES (?,?)", 4, "EXTRA");
		try {
			UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_PERMISSION", "INSERT", "PERMISSION");
			try {
				// a table with more than the three levels is emptied and gets them; the
				// inserts fail, so the rows deleted before them are back
				AbstractSecurityUtils.initialize();

				assertEquals(List.of("OWNER", "EDIT", "READ_ONLY", "EXTRA"),
						strings("SELECT NAME FROM PERMISSION ORDER BY ID"));
			} finally {
				UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_PERMISSION");
			}

			AbstractSecurityUtils.initialize();

			assertEquals(List.of("OWNER", "EDIT", "READ_ONLY"), strings("SELECT NAME FROM PERMISSION ORDER BY ID"));
		} finally {
			// the levels are kept between tests
			execute("DELETE FROM PERMISSION WHERE ID=?", 4);
		}
	}

	@Test
	void updateUserTypeEnum_aColumnThatFailsKeepsItsValuesAndTheOthersChange() throws Exception {
		execute("INSERT INTO SMSS_USER (ID, NAME, TYPE) VALUES (?,?,?)", "user1", "name1", "Native");
		execute("INSERT INTO PASSWORD_HISTORY (ID, USERID, TYPE) VALUES (?,?,?)", "history1", "user1", "Native");
		UnitTestFailingTrigger.install(securityDb, "TEST_REFUSE_PASSWORD_HISTORY", "UPDATE", "PASSWORD_HISTORY");
		try {
			updateUserTypeEnum();

			assertEquals("NATIVE", queryValue("SELECT TYPE FROM SMSS_USER WHERE ID=?", "user1"));
			assertEquals("Native", queryValue("SELECT TYPE FROM PASSWORD_HISTORY WHERE ID=?", "history1"));
		} finally {
			UnitTestFailingTrigger.drop(securityDb, "TEST_REFUSE_PASSWORD_HISTORY");
		}

		updateUserTypeEnum();

		assertEquals("NATIVE", queryValue("SELECT TYPE FROM PASSWORD_HISTORY WHERE ID=?", "history1"));
	}

	/**
	 * Runs the private start up step that changes stored login types to their
	 * provider's label.
	 */
	private static void updateUserTypeEnum() throws Exception {
		Method method = AbstractSecurityUtils.class.getDeclaredMethod("updateUserTypeEnum");
		method.setAccessible(true);
		method.invoke(null);
	}

	/**
	 * Reads the first column of every row of a query on the security database.
	 *
	 * @return the values, in row order
	 */
	private List<String> strings(String sql) throws Exception {
		return QueryExecutionUtility.queryList(securityDb, sql, QueryExecutionUtility.NO_PARAMETERS,
				rs -> rs.getString(1));
	}

	private boolean hasColumn(String table, String column) throws Exception {
		return count("SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = '" + table
				+ "' AND COLUMN_NAME = '" + column + "'") > 0;
	}

	private static void assertOneRule(ModelUsageLimitKey key, Metric metric, long amount, Window window) {
		ModelUsageLimit limit = SecurityModelUsageLimitUtils.getLimit(key);
		assertNotNull(limit, key.toString());
		assertFalse(limit.isUnlimited());
		assertEquals(1, limit.getRules().size());
		ModelUsageLimitRule rule = limit.getRules().get(0);
		assertEquals(metric, rule.getMetric());
		assertEquals(Long.valueOf(amount), rule.getAmount());
		assertEquals(window, rule.getWindow());
		assertEquals(Counts.EACH_PERSON, rule.getCounts());
	}

	@Test
	void containsEngineName_isTrueWhenAnEngineHasTheName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createEngine("testEngine", "testName", user);
		assertTrue(AbstractSecurityUtils.containsEngineName("testName"));
	}

	@Test
	void containsEngineName_isFalseWhenNoEngineHasTheName() {
		assertFalse(AbstractSecurityUtils.containsEngineName("testName"));
	}

	@Test
	void containsProjectName_isTrueWhenAProjectHasTheName() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProject", "testName", user);
		assertTrue(AbstractSecurityUtils.containsProjectName("testName"));
	}

	@Test
	void containsProjectName_isFalseWhenNoProjectHasTheName() {
		assertFalse(AbstractSecurityUtils.containsProjectName("testName"));
	}

	@Test
	void containsEngineId_isTrueForTheSecurityDatabase() {
		assertTrue(AbstractSecurityUtils.containsEngineId("security"));
	}

	@Test
	void containsEngineId_isTrueForAnEngineThatExists() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createEngine("testEngine", "testName", user);
		assertTrue(AbstractSecurityUtils.containsEngineId("testEngine"));
	}

	@Test
	void containsEngineId_isFalseForAnEngineThatDoesNotExist() {
		assertFalse(AbstractSecurityUtils.containsEngineId("testEngine"));
	}

	@Test
	void containsProjectId_isTrueForTheSecurityDatabase() {
		assertTrue(AbstractSecurityUtils.containsProjectId("security"));
	}

	@Test
	void containsProjectId_isTrueForAProjectThatExists() {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProject", "testName", user);
		assertTrue(AbstractSecurityUtils.containsProjectId("testProject"));
	}

	@Test
	void containsProjectId_isFalseForAProjectThatDoesNotExist() {
		assertFalse(AbstractSecurityUtils.containsProjectId("testProject"));
	}

	@Test
	void ignoreDatabase_isTrueForTheSecurityDatabase() {
		assertTrue(AbstractSecurityUtils.ignoreDatabase("security"));
	}

	@Test
	void ignoreDatabase_isTrueForAUsersAssetProject() throws Exception {
		User user = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProject", "testName", user);

		UserAssetUtils.registerUserAssetProject(user, AuthProvider.NATIVE, "testProject");

		assertTrue(AbstractSecurityUtils.ignoreDatabase("testProject"));
	}

	@Test
	void ignoreDatabase_isTrueWhenTheSmssFileMarksAnAssetApp() throws IOException {
		Properties properties = new Properties();
		properties.setProperty(Constants.IS_ASSET_APP, "true");
		UnitTestSecurityAuthUtils.createSmssFileFromProps(properties, dbDir, "test.smss");
		String smssFile = dbDir.resolve("test.smss").toString();
		InternalUtility.setEngineSmssPath("test", smssFile);

		assertTrue(AbstractSecurityUtils.ignoreDatabase("test"));

		// teardown this test
		DIHelperTestUtils.removeEngineSmssPath("test");
	}

	@Test
	void ignoreDatabase_isFalseForAnUnknownDatabase() {
		assertFalse(AbstractSecurityUtils.ignoreDatabase("noDatabase"));
	}

	@Test
	void getStockImage_isTheLogoForAnInsightThatDoesNotExist() {
		UnitTestSecurityAuthUtils.setupImageDir(semossDir);

		File f = AbstractSecurityUtils.getStockImage("blah", "blah");

		assertTrue(f.exists());
		assertTrue(f.isFile());
		assertEquals("color-logo.png", f.getName());
	}

	@Test
	void getStockImage_isTheTreemapImageForATreemap() {
		UnitTestSecurityAuthUtils.setupImageDir(semossDir, "treemap.png");

		User adminUser = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProject", "testName", adminUser);
		UnitTestSecurityAuthUtils.createInsight("testProject", "insightId", "insightName", "treemap");

		File f = AbstractSecurityUtils.getStockImage("testProject", "insightId");
		assertTrue(f.exists());
		assertTrue(f.isFile());
		assertEquals("treemap.png", f.getName());
	}

	@Test
	void getStockImage_isTheLogoForAnUnknownLayout() {
		UnitTestSecurityAuthUtils.setupImageDir(semossDir, "treemap.png");

		User adminUser = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createProject("testProject", "testName", adminUser);
		UnitTestSecurityAuthUtils.createInsight("testProject", "insightId", "insightName", "foobar");

		File f = AbstractSecurityUtils.getStockImage("testProject", "insightId");
		assertTrue(f.exists());
		assertTrue(f.isFile());
		assertEquals("color-logo.png", f.getName());
	}

	@Test
	void getSimpleQuery_returnsARowAsAMapOfColumnNameToValue() {
		UnitTestSecurityAuthUtils.createUser("admin", true);
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("SMSS_USER__TYPE"));

		List<Map<String, Object>> map = AbstractSecurityUtils.getSimpleQuery(qs);

		assertEquals(1, map.size());
		Map<String, Object> user = map.getFirst();
		assertEquals("NATIVE", user.get("type"));
	}

	@Test
	void validEmail_refusesNull() {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validEmail(null, true));
		assertEquals("null is not a valid email address. ", e.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "", "blah", "hey@blah" })
	void validEmail_refusesAMalformedEmail(String test) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validEmail(test, true));
		assertEquals(test + " is not a valid email address. ", e.getMessage());
	}

	@Test
	void validEmail_refusesATakenEmailForANewUser() {
		User user = UnitTestSecurityAuthUtils.createUser("one", true);
		String email = user.getPrimaryLoginToken().getEmail();
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validEmail(email, true));
		assertEquals("This email already exists. Please login. ", e.getMessage());
	}

	@Test
	void validEmail_acceptsAnEmailNobodyHas() throws Exception {
		UnitTestSecurityAuthUtils.createUser("one", true);

		assertDoesNotThrow(() -> AbstractSecurityUtils.validEmail("email@test.com", true));
	}

	@ParameterizedTest
	@NullAndEmptySource
	void validPassword_refusesAnEmptyPassword(String password) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validPassword("oneId", AuthProvider.NATIVE, password));
		assertEquals("Password cannot be empty. ", e.getMessage());
	}

	@Test
	void validPassword_refusesAPasswordTheUserAlreadyUsed() {
		AccessToken at = UnitTestSecurityAuthUtils.createAccessToken("one");
		SecurityNativeUserUtils.addNativeUser(at, "Test123!");

		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validPassword("oneid", AuthProvider.NATIVE, "Test123!"));

		assertEquals("Cannot reuse old password. ", e.getMessage());
	}

	@Test
	void validPassword_acceptsANewPassword() throws Exception {
		AccessToken at = UnitTestSecurityAuthUtils.createAccessToken("one");
		SecurityNativeUserUtils.addNativeUser(at, "Test123!");

		assertDoesNotThrow(() -> AbstractSecurityUtils.validPassword("oneid", AuthProvider.NATIVE, "Foobar123!"));
	}

	@Test
	void formatPhone_returnsNullForNull() throws Exception {
		String phone = AbstractSecurityUtils.formatPhone(null);
		assertNull(phone);
	}

	@Test
	void formatPhone_returnsAnEmptyPhoneAsIs() throws Exception {
		String phone = AbstractSecurityUtils.formatPhone("");
		assertEquals("", phone);
	}

	@ParameterizedTest
	@ValueSource(strings = { "hello", "333hj3h3333", "1092!93323" })
	void formatPhone_refusesInvalidCharacters(String source) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.formatPhone(source));
		assertEquals("Phone number " + source + " contains invalid characters. ", e.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = { "7777777", "1112223333444" })
	void formatPhone_refusesANumberThatIsTooShortOrTooLong(String source) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.formatPhone(source));

		assertEquals(source + " is not a valid phone number. ", e.getMessage());
	}

	@ParameterizedTest
	@NullAndEmptySource
	void validUsername_refusesAnEmptyUsername(String source) {
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validUsername(source));
		assertEquals("Username cannot be empty. ", e.getMessage());
	}

	@Test
	void validUsername_refusesATakenUsername() {
		User user = UnitTestSecurityAuthUtils.createUser("one", true);
		String username = user.getPrimaryLoginToken().getUsername();
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
				() -> AbstractSecurityUtils.validUsername(username));
		assertEquals("Username already exists. ", e.getMessage());
	}

	@Test
	void validUsername_acceptsAUsernameNobodyHas() {
		assertDoesNotThrow(() -> AbstractSecurityUtils.validUsername("working"));
	}

	@Test
	void generateSalt_isNotEmpty() {
		String salt = AbstractSecurityUtils.generateSalt();
		assertNotNull(salt);
		assertFalse(salt.isEmpty());
	}

	@Test
	void hash_isTheSameOnlyForTheSamePasswordAndSalt() {
		String salt = AbstractSecurityUtils.generateSalt();
		String hashed = AbstractSecurityUtils.hash("password", salt);

		assertNotEquals("password", hashed);
		assertEquals(hashed, AbstractSecurityUtils.hash("password", salt));
		assertNotEquals(hashed, AbstractSecurityUtils.hash("password2", salt));
		assertNotEquals(hashed, AbstractSecurityUtils.hash("password", AbstractSecurityUtils.generateSalt()));
	}

	@Test
	void calculateEndDate_isTheSameMomentInUtc() {
		assertEquals(Timestamp.valueOf("2026-05-04 14:00:00"),
				AbstractSecurityUtils.calculateEndDate("2026-05-04T10:00:00-04:00"));
	}

	@Test
	void anEndDateHasEndedOnceItPassesInUtcAndNoEndDateNeverEnds() {
		LocalDateTime now = LocalDateTime.now(ZoneOffset.UTC);

		assertTrue(AbstractSecurityUtils.hasEnded(Timestamp.valueOf(now)));
		assertTrue(AbstractSecurityUtils.hasEnded(Timestamp.valueOf(now.minusMinutes(1))));
		assertFalse(AbstractSecurityUtils.hasEnded(Timestamp.valueOf(now.plusMinutes(1))));
		assertFalse(AbstractSecurityUtils.hasEnded(null));
	}

	@Test
	void preparedIdentityFiltersRetainOriginalValuesWithoutSqlSanitizers() {
		// Every Utility method runs as usual except the two SQL sanitizers, which
		// fail the test when called
		try (var sanitizerGuard = org.mockito.Mockito.mockStatic(Utility.class, invocation -> {
			String method = invocation.getMethod().getName();
			if (method.equals("inputSQLSanitizer") || method.equals("inputSanitizer")) {
				throw new AssertionError("Prepared queries must not call Utility." + method);
			}
			return invocation.callRealMethod();
		})) {
			String id = "O'Brien\\path";
			var creators = List.of(Pair.with(id, "provider'type"), Pair.with("other", "MICROSOFT"));
			var qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector("ENGINE__ENGINEID", "id"));
			qs.addExplicitFilter(AbstractSecurityUtils.getPreparedCreatedByFilter("ENGINE__CREATEDBY",
					"ENGINE__CREATEDBYTYPE", creators));
			var compiled = new ParameterizedSqlInterpreter(securityDb).compile(qs);
			assertEquals(List.of(id, "provider'type", "other", "MICROSOFT"), compiled.parameters());
			assertFalse(compiled.sql().contains(id));
			assertThrows(IllegalArgumentException.class, () -> AbstractSecurityUtils
					.getPreparedCreatedByFilter("ENGINE__CREATEDBY", "ENGINE__CREATEDBYTYPE", List.of()));
			assertThrows(IllegalArgumentException.class, () -> AbstractSecurityUtils
					.getPreparedCreatedByFilter("ENGINE__CREATEDBY", "ENGINE__CREATEDBYTYPE", null));
		}
	}

}
