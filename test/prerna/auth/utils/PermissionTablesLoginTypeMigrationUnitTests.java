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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonObject;

import prerna.auth.AuthProvider;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.ModelUsageLimitRule.Counts;
import prerna.auth.access.ModelUsageLimitRule.Metric;
import prerna.auth.access.ModelUsageLimitRule.Window;
import prerna.engine.api.IRDBMSEngine;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * What startup does with a person's grant kept with no login type: it takes the
 * type of the id's only login, waits for the first sign in of an account kept
 * with no login type, and is removed, with its usage limit, a log line and an
 * audit event, when the id has logins of several types or no account. A usage
 * limit on a person's grant kept with no login type takes the type of the id's
 * only login the same way.
 */
class PermissionTablesLoginTypeMigrationUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String NATIVE = AuthProvider.NATIVE.getLabel();
	private static final String MICROSOFT = AuthProvider.MICROSOFT.getLabel();
	private static final List<String> GRANT_TABLES = List.of("ENGINEPERMISSION", "PROJECTPERMISSION",
			"USERINSIGHTPERMISSION");

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();

	@BeforeEach
	void setup() throws Exception {
		this.securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(this.securityDb.getOwlFilePath().contains("junit"));
		// one login, two logins of different types, the first admin, and no account
		addAccount("solo", NATIVE);
		addAccount("twin", NATIVE);
		addAccount("twin", MICROSOFT);
		assertTrue(SecurityUpdateUtils.registerInitialAdmin("firstadmin"));
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(this.securityDb.getOwlFilePath().contains("junit"));
		this.tables = UnitTestSecurityAuthUtils.clearSecurityDB(this.securityDb, this.tables);
	}

	/**
	 * In each table the grant of an id with one login takes its type, the first
	 * admin's waits, and the grants of an id with two logins or no account go.
	 */
	@Test
	void eachGrantIsTypedKeptOrRemovedByItsIdsLogins() throws Exception {
		for (String id : List.of("solo", "twin", "firstadmin", "ghost")) {
			grantEverywhere(id);
		}

		PermissionTablesLoginTypeMigration.Result result = withAudit(new ArrayList<>(),
				PermissionTablesLoginTypeMigration::typeOrRemoveUntypedGrants);

		assertEquals(new PermissionTablesLoginTypeMigration.Result(3, 6, 3), result);
		for (String table : GRANT_TABLES) {
			assertEquals(List.of("firstadmin=null", "solo=" + NATIVE), grantsIn(table), table);
		}
	}

	/**
	 * Each removal is recorded with SEMOSS as the actor and the reason, as a
	 * permission removed, naming the person by their id.
	 */
	@Test
	void eachRemovalIsRecordedWithItsReason() throws Exception {
		grantEverywhere("twin");
		grantEverywhere("ghost");
		List<JsonObject> events = new ArrayList<>();

		withAudit(events, PermissionTablesLoginTypeMigration::typeOrRemoveUntypedGrants);

		assertEquals(6, events.size());
		for (JsonObject event : events) {
			assertEquals("PERMISSION_DELETE", event.get("eventType").getAsString());
			assertEquals(UserAuditTrailUtils.ACTOR_TYPE_SYSTEM, event.get("actorUserId").getAsString());
			String reason = event.getAsJsonObject("detailsRaw").get("reason").getAsString();
			String subject = event.get("subjectUserId").getAsString();
			assertEquals("twin".equals(subject) ? PermissionTablesLoginTypeMigration.SEVERAL_LOGIN_TYPES
					: PermissionTablesLoginTypeMigration.NO_ACCOUNT, reason);
		}
	}

	/**
	 * A removed grant takes its usage limit with it, and a usage limit with no
	 * grant whose id has logins of several types goes on its own; each is recorded
	 * with the reason. The limit of an id with one login is kept.
	 */
	@Test
	void theUsageLimitsOfRemovedGrantsGoToo() throws Exception {
		grant("ENGINEPERMISSION", List.of("ENGINEID", "USERID"), List.of("model", "twin"));
		setUntypedLimit("model", "twin");
		setUntypedLimit("othermodel", "twin");
		setUntypedLimit("othermodel", "firstadmin");
		List<JsonObject> events = new ArrayList<>();

		withAudit(events, PermissionTablesLoginTypeMigration::typeOrRemoveUntypedGrants);

		assertNull(SecurityModelUsageLimitUtils.getEngineLimits("model")
				.get(ModelUsageLimitKey.direct("model", "twin", null)));
		assertNull(SecurityModelUsageLimitUtils.getEngineLimits("othermodel")
				.get(ModelUsageLimitKey.direct("othermodel", "twin", null)));
		// the first admin's limit waits for their first sign in
		assertTrue(SecurityModelUsageLimitUtils.getEngineLimits("othermodel")
				.containsKey(ModelUsageLimitKey.direct("othermodel", "firstadmin", null)));

		List<JsonObject> limitEvents = events.stream()
				.filter(event -> event.getAsJsonObject("detailsRaw").has("limitType")).toList();
		assertEquals(2, limitEvents.size());
		for (JsonObject event : limitEvents) {
			JsonObject details = event.getAsJsonObject("detailsRaw");
			assertEquals(PermissionTablesLoginTypeMigration.SEVERAL_LOGIN_TYPES, details.get("reason").getAsString());
			boolean withGrant = "model".equals(event.get("engineId").getAsString());
			assertEquals(withGrant, details.has("removedWithGrant"));
		}
	}

	/**
	 * A Direct Limit with no login type takes the type of its id's only login. The
	 * limits of an id with two logins or no account keep none, for the grant fill
	 * to remove, and the first admin's waits for their first sign in.
	 */
	@Test
	void eachDirectLimitTakesTheTypeOfItsIdsOnlyLogin() throws Exception {
		for (String id : List.of("solo", "twin", "firstadmin", "ghost")) {
			insertUntypedLimitRow("model", id);
		}
		long before = SecurityModelUsageLimitUtils.version();

		PermissionTablesLoginTypeMigration.fillDirectLimitLoginTypes(this.securityDb);

		assertEquals(List.of("firstadmin=null", "ghost=null", "solo=" + NATIVE, "twin=null"), directLimitsOn("model"));
		assertTrue(SecurityModelUsageLimitUtils.version() > before);
	}

	/**
	 * Running again changes nothing: the typed grants stay typed and the first
	 * admin's still waits.
	 */
	@Test
	void runningAgainChangesNothing() throws Exception {
		grantEverywhere("solo");
		grantEverywhere("firstadmin");
		withAudit(new ArrayList<>(), PermissionTablesLoginTypeMigration::typeOrRemoveUntypedGrants);
		List<JsonObject> events = new ArrayList<>();

		PermissionTablesLoginTypeMigration.Result again = withAudit(events,
				PermissionTablesLoginTypeMigration::typeOrRemoveUntypedGrants);

		assertEquals(new PermissionTablesLoginTypeMigration.Result(0, 0, 3), again);
		assertTrue(events.isEmpty());
		assertFalse(grantsIn("ENGINEPERMISSION").isEmpty());
	}

	private void addAccount(String id, String type) {
		assertTrue(SecurityUpdateUtils.registerUser(null, id, id, id + "@test.com", "Test123!", type, null, null, null,
				false, false, false, null));
	}

	/**
	 * Gives the id a grant with no login type on an engine, a project and an
	 * insight
	 */
	private void grantEverywhere(String id) throws Exception {
		grant("ENGINEPERMISSION", List.of("ENGINEID", "USERID"), List.of("db", id));
		grant("PROJECTPERMISSION", List.of("PROJECTID", "USERID"), List.of("app", id));
		grant("USERINSIGHTPERMISSION", List.of("PROJECTID", "INSIGHTID", "USERID"), List.of("app", "insight", id));
	}

	private void grant(String table, List<String> columns, List<String> values) throws Exception {
		String marks = String.join(", ", columns.stream().map(column -> "?").toList());
		QueryExecutionUtility.executeUpdate(this.securityDb,
				"INSERT INTO " + table + " (" + String.join(", ", columns) + ", PERMISSION) VALUES (" + marks + ", ?)",
				ps -> {
					int index = 1;
					for (String value : values) {
						ps.setString(index++, value);
					}
					ps.setInt(index, 2);
				});
	}

	private void setUntypedLimit(String engineId, String userId) throws Exception {
		QueryExecutionUtility.write(this.securityDb, connection -> {
			SecurityModelUsageLimitUtils.setLimit(connection, ModelUsageLimitKey.direct(engineId, userId, null),
					tokensADay(100), null);
			return null;
		});
	}

	/** The grants in a table, as user id and login type, in order */
	private List<String> grantsIn(String table) throws Exception {
		return QueryExecutionUtility.queryList(this.securityDb,
				"SELECT USERID, TYPE FROM " + table + " ORDER BY USERID", QueryExecutionUtility.NO_PARAMETERS,
				rs -> rs.getString(1) + "=" + rs.getString(2));
	}

	/**
	 * Adds a Direct Limit row with no login type straight to the table, since
	 * setLimit gives one whose id has one login its type
	 */
	private void insertUntypedLimitRow(String engineId, String userId) throws Exception {
		Timestamp now = new Timestamp(System.currentTimeMillis());
		QueryExecutionUtility.executeUpdate(this.securityDb,
				"INSERT INTO MODELUSAGELIMIT (ID, ENGINEID, LIMITTYPE, SUBJECTID, UNLIMITED, DATEADDED, DATEMODIFIED) "
						+ "VALUES (?, ?, ?, ?, ?, ?, ?)",
				ps -> {
					ps.setString(1, UUID.randomUUID().toString());
					ps.setString(2, engineId);
					ps.setString(3, ModelUsageLimitKey.Type.USER.name());
					ps.setString(4, userId);
					ps.setBoolean(5, false);
					ps.setTimestamp(6, now);
					ps.setTimestamp(7, now);
				});
	}

	/** The Direct Limits on a model, as user id and login type, in order */
	private List<String> directLimitsOn(String engineId) throws Exception {
		return QueryExecutionUtility.queryList(this.securityDb,
				"SELECT SUBJECTID, SUBJECTTYPE FROM MODELUSAGELIMIT WHERE LIMITTYPE = ? AND ENGINEID = ? "
						+ "ORDER BY SUBJECTID",
				ps -> {
					ps.setString(1, ModelUsageLimitKey.Type.USER.name());
					ps.setString(2, engineId);
				}, rs -> rs.getString(1) + "=" + rs.getString(2));
	}

	private <T> T withAudit(List<JsonObject> events, Supplier<T> work) {
		try (var utility = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var audit = mockStatic(UserAuditTrailUtils.class)) {
			utility.when(Utility::isUserTrackingEnabled).thenReturn(true);
			audit.when(() -> UserAuditTrailUtils.recordEvent(any())).thenAnswer(call -> {
				events.add(
						ProjectPermissionAuditUnitTests.AUDIT_JSON.toJsonTree(call.getArgument(0)).getAsJsonObject());
				return null;
			});
			return work.get();
		}
	}

	private static ModelUsageLimit tokensADay(long amount) {
		return ModelUsageLimit
				.of(List.of(new ModelUsageLimitRule(Metric.TOKENS, amount, Window.DAY, Counts.EACH_PERSON)));
	}
}
