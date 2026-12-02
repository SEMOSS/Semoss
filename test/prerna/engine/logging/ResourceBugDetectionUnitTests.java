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
package prerna.engine.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CancellationException;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.engine.impl.pipeline.EngineProxyFactory;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.util.JdbcTestDatabase;
import prerna.util.SandboxedClassLoading;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class ResourceBugDetectionUnitTests {

	@Test
	void distinguishesTypedDefectCandidatesFromCallerAndDependencyFailures() {
		NullPointerException unexpected = new NullPointerException("private provider response");
		assertEquals(ResourceBugDetector.Reason.UNEXPECTED_NULL,
				ResourceBugDetector.classify(List.of(new SemossPixelException(unexpected), unexpected)));
		assertNull(ResourceBugDetector.classify(List.of(new IllegalArgumentException(unexpected), unexpected)));
		assertNull(ResourceBugDetector.classify(List.of(new SocketTimeoutException("provider unavailable"))));
		assertNull(ResourceBugDetector.classify(List.of(new CancellationException())));
		assertNull(ResourceBugDetector.classify(List.of(new SemossPixelException("untyped Pixel error"))));
	}

	@Test
	void groupsRealProxyFailuresAndKeepsProjectImpactScoped() throws Exception {
		try (JdbcTestDatabase db = new JdbcTestDatabase(); var audit = mockStatic(AuditLogsDbUtils.class);
				var config = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var loader = mockStatic(SandboxedClassLoading.class)) {
			prepareStore(db);
			audit.when(AuditLogsDbUtils::isInitalized).thenReturn(true);
			config.when(() -> Utility.getDIHelperProperty("RESOURCE_BUG_CAPTURE_ENABLED")).thenReturn("true");
			loader.when(() -> SandboxedClassLoading.projectIdOf(getClass())).thenReturn("project-a");
			NullPointerException unexpected = new NullPointerException("private failure");
			IFunctionEngine engine = mock(IFunctionEngine.class);
			when(engine.getEngineId()).thenReturn("engine-a");
			when(engine.getEngineName()).thenReturn("Function A");
			when(engine.getSmssProp()).thenReturn(new Properties());
			when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.FUNCTION);
			when(engine.getCatalogSubType(engine.getSmssProp())).thenReturn("TEST");
			when(engine.execute(Map.of())).thenAnswer(invocation -> {
				throw unexpected;
			});
			var proxy = EngineProxyFactory.createGuardedFunctionEngine(engine);

			try (var step = ResourceBugDetector.openPixelStep()) {
				assertSame(unexpected, assertThrows(NullPointerException.class, () -> proxy.execute(Map.of())));
				ResourceBugDetector.observePixelFailure(getClass(), new SemossPixelException(unexpected));
			}
			assertEquals(1, db.count(ResourceBugStore.TABLE));

			ResourceBugDetector.observeProxyFailure(IEngine.CATALOG_TYPE.FUNCTION, "engine-a", "execute", () -> "project-a",
					unexpected);
			ResourceBugDetector.observeProxyFailure(IEngine.CATALOG_TYPE.FUNCTION, "engine-b", "execute", () -> null,
					new IllegalArgumentException("validation failed"));
			ResourceBugDetector.observeUnservablePortal("project-a");

			var engineIssues = issues(ResourceBugStore.readPage(db.engine, ResourceBugStore.Scope.ENGINE, "engine-a",
					"NEEDS_REVIEW", 0));
			assertEquals(1, engineIssues.size());
			assertEquals(2L, engineIssues.getFirst().get("occurrences"));
			assertFalse((boolean) engineIssues.getFirst().get("impact"));
			var impacted = issues(ResourceBugStore.readPage(db.engine, ResourceBugStore.Scope.PROJECT, "project-a",
					"NEEDS_REVIEW", 0));
			assertEquals(1L, impacted.getFirst().get("occurrences"));
			assertTrue((boolean) impacted.getFirst().get("impact"));
			assertFalse(impacted.getFirst().containsKey("resourceId"));
			assertFalse(impacted.toString().contains("private failure"));
			assertTrue(issues(ResourceBugStore.readPage(db.engine, ResourceBugStore.Scope.PROJECT, "project-b",
					"NEEDS_REVIEW", 0)).isEmpty());
			assertEquals("PORTAL_ASSET_PATH", issues(ResourceBugStore.readPage(db.engine,
					ResourceBugStore.Scope.PROJECT, "project-a", "CONFIRMED", 0)).getFirst().get("reason"));
			assertEquals(3, db.count(ResourceBugStore.TABLE));
		}
	}

	@Test
	void scopesCustomPixelFailuresAndReportsDisabledAndUnavailableToOwnersOnly() throws Exception {
		try (JdbcTestDatabase db = new JdbcTestDatabase(); var audit = mockStatic(AuditLogsDbUtils.class);
				var config = mockStatic(Utility.class, CALLS_REAL_METHODS);
				var loader = mockStatic(SandboxedClassLoading.class);
				var owners = mockStatic(SecurityEngineUtils.class);
				var admins = mockStatic(SecurityAdminUtils.class)) {
			prepareStore(db);
			User owner = mock(User.class);
			admins.when(() -> SecurityAdminUtils.userIsAdmin(owner)).thenReturn(false);
			owners.when(() -> SecurityEngineUtils.userIsOwner(owner, "engine-a")).thenReturn(true);
			config.when(() -> Utility.getDIHelperProperty("RESOURCE_BUG_CAPTURE_ENABLED")).thenReturn("false");
			assertEquals("DISABLED", ResourceBugStore.read(owner, "ENGINE", "engine-a", "CONFIRMED", null).get("status"));
			assertThrows(IllegalArgumentException.class,
					() -> ResourceBugStore.read(owner, "ENGINE", "engine-b", "CONFIRMED", null));

			config.when(() -> Utility.getDIHelperProperty("RESOURCE_BUG_CAPTURE_ENABLED")).thenReturn("true");
			assertEquals("UNAVAILABLE", ResourceBugStore.read(owner, "ENGINE", "engine-a", "CONFIRMED", null).get("status"));
			audit.when(AuditLogsDbUtils::isInitalized).thenReturn(true);
			loader.when(() -> SandboxedClassLoading.projectIdOf(getClass())).thenReturn("project-a");
			ResourceBugDetector.observePixelFailure(getClass(), new ClassCastException());
			assertEquals("UNEXPECTED_TYPE", issues(ResourceBugStore.readPage(db.engine, ResourceBugStore.Scope.PROJECT,
					"project-a", "NEEDS_REVIEW", 0)).getFirst().get("reason"));
		}
	}

	private static void prepareStore(JdbcTestDatabase db) throws Exception {
		db.registry.when(SystemEngineRegistry::isAuditLogsDbLoaded).thenReturn(true);
		db.registry.when(SystemEngineRegistry::getAuditLogsDb).thenReturn(db.engine);
		var schema = new AuditLogsDbOwlCreator(db.engine.getQueryUtil()).getDBSchema();
		AbstractOwlCreator.syncSchema(db.engine, db.connection, schema);
	}

	@Test
	void customEngineAuditDatabasesDoNotDeclareTheCentralBugTable() {
		var dialect = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		assertTrue(new AuditLogsDbOwlCreator(dialect).getDBSchema().stream()
				.anyMatch(table -> ResourceBugStore.TABLE.equals(table.getValue0())));
		assertFalse(new AuditLogsDbOwlCreator(dialect, false).getDBSchema().stream()
				.anyMatch(table -> ResourceBugStore.TABLE.equals(table.getValue0())));
	}

	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> issues(Map<String, Object> response) {
		return (List<Map<String, Object>>) response.get("issues");
	}
}
