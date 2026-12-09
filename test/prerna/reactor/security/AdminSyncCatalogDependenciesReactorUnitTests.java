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
package prerna.reactor.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.CatalogTypes;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.ValueUtils;

/**
 * What AdminSyncCatalogDependencies reads and what it answers: each chosen
 * engine, agent, automation, blocks app and code app once, as its type, counted
 * under its kind, with the ids that could not be read and the ids with nothing
 * to derive. Nothing that was not chosen is read. How one item is read is
 * {@link CatalogDependencyBulkSync}'s, so it is a mock here.
 */
class AdminSyncCatalogDependenciesReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String AGENT = "agent-1";
	private static final String AUTOMATION = "automation-1";
	private static final String BLOCKS_APP = "blocks-1";
	private static final String CODE_APP = "code-1";
	private static final String SKILL = "skill-1";

	@Test
	void readsOnlyTheChosenItemsAndCountsEachUnderItsKind() throws Exception {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachSyncedType();

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class)) {
			Map<String, Object> result = syncAs(admin, List.of(ENGINE, AGENT, AUTOMATION, BLOCKS_APP, CODE_APP));

			assertEquals(1, result.get("engines"));
			assertEquals(1, result.get("agents"));
			assertEquals(1, result.get("automations"));
			assertEquals(1, result.get("blocks"));
			assertEquals(1, result.get("code"));
			assertEquals(List.of(), result.get("failed"));
			assertEquals(List.of(), result.get("skipped"));
			CatalogDependencyBulkSync bulkSync = bulkSyncs.constructed().get(0);
			verify(bulkSync).sync(admin, ENGINE, "DATABASE");
			verify(bulkSync).sync(admin, AGENT, "WORKSPACE");
			verify(bulkSync).sync(admin, AUTOMATION, "AUTOMATION");
			verify(bulkSync).sync(admin, BLOCKS_APP, "BLOCKS");
			verify(bulkSync).sync(admin, CODE_APP, "CODE");
			verify(bulkSync, never()).sync(any(), eq(PROJECT), any());
		}
	}

	@Test
	void readsOneChosenItemAlone() throws Exception {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachSyncedType();

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class)) {
			Map<String, Object> result = syncAs(admin, List.of(CODE_APP));

			assertEquals(0, result.get("engines"));
			assertEquals(1, result.get("code"));
			CatalogDependencyBulkSync bulkSync = bulkSyncs.constructed().get(0);
			verify(bulkSync).sync(admin, CODE_APP, "CODE");
			verify(bulkSync, never()).sync(any(), eq(ENGINE), any());
			verify(bulkSync, never()).sync(any(), eq(AGENT), any());
		}
	}

	/**
	 * An item that cannot be read is named in the reply, is not counted, and does
	 * not stop the items after it.
	 */
	@Test
	void namesAnItemThatCannotBeReadAndStillReadsTheRest() throws Exception {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachSyncedType();

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(CatalogDependencyBulkSync.class,
				(bulkSync, context) -> doThrow(new IllegalStateException("Agent " + AGENT + " could not be read"))
						.when(bulkSync).sync(any(), eq(AGENT), any()))) {
			Map<String, Object> result = syncAs(admin, List.of(AGENT, AUTOMATION, CODE_APP));

			assertEquals(0, result.get("agents"));
			assertEquals(1, result.get("automations"));
			assertEquals(1, result.get("code"));
			assertEquals(List.of(AGENT), result.get("failed"));
		}
	}

	@Test
	void namesAnIdNoItemHasAsFailedWithoutReadingIt() throws Exception {
		User admin = anAdminWhoHoldsNothing();

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class)) {
			Map<String, Object> result = syncAs(admin, List.of(ENGINE, "missing-1"));

			assertEquals(1, result.get("engines"));
			assertEquals(List.of("missing-1"), result.get("failed"));
			verify(bulkSyncs.constructed().get(0), never()).sync(any(), eq("missing-1"), any());
		}
	}

	/**
	 * A skill has no configuration a dependency is derived from, so it is named as
	 * skipped and not read.
	 */
	@Test
	void skipsAnItemWithNothingToDerive() throws Exception {
		User admin = anAdminWhoHoldsNothing();
		SecurityProjectUtils.addProject(SKILL, SKILL, "SKILL", null, false, this.owner);

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class)) {
			Map<String, Object> result = syncAs(admin, List.of(SKILL));

			assertEquals(List.of(SKILL), result.get("skipped"));
			assertEquals(List.of(), result.get("failed"));
			verify(bulkSyncs.constructed().get(0), never()).sync(any(), any(), any());
		}
	}

	@Test
	void refusesACallThatChoosesNothing() {
		User admin = anAdminWhoHoldsNothing();

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> syncAs(admin, List.of()));

			assertTrue(refusal.getMessage().contains("Choose at least one"), refusal.getMessage());
			assertTrue(bulkSyncs.constructed().isEmpty());
		}
	}

	/**
	 * A read of the types that fails is an error, and it ends the call before any
	 * item is read.
	 */
	@Test
	void failsBeforeReadingAnythingWhenTheTypesCannotBeRead() {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachSyncedType();

		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class);
				MockedStatic<CatalogTypes> types = mockStatic(CatalogTypes.class, CALLS_REAL_METHODS)) {
			types.when(() -> CatalogTypes.readTypesOf(anyCollection()))
					.thenThrow(new IllegalArgumentException("Error executing query: the connection is closed"));

			IllegalStateException failure = assertThrows(IllegalStateException.class,
					() -> syncAs(admin, List.of(ENGINE, AGENT)));

			assertTrue(failure.getMessage().contains("nothing was changed"), failure.getMessage());
			assertTrue(failure.getMessage().contains("the connection is closed"), failure.getMessage());
			assertTrue(bulkSyncs.constructed().isEmpty());
		}
	}

	@Test
	void refusesAUserWhoIsNotAnAdmin() {
		try (MockedConstruction<CatalogDependencyBulkSync> bulkSyncs = mockConstruction(
				CatalogDependencyBulkSync.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> syncAs(anOwnerWhoIsNotAnAdmin(), List.of(ENGINE)));

			assertTrue(refusal.getMessage().contains("not an admin"), refusal.getMessage());
			assertTrue(bulkSyncs.constructed().isEmpty());
		}
	}

	private void oneProjectOfEachSyncedType() {
		SecurityProjectUtils.addProject(AGENT, AGENT, "WORKSPACE", null, false, this.owner);
		SecurityProjectUtils.addProject(AUTOMATION, AUTOMATION, "AUTOMATION", null, false, this.owner);
		SecurityProjectUtils.addProject(BLOCKS_APP, BLOCKS_APP, "BLOCKS", null, false, this.owner);
		SecurityProjectUtils.addProject(CODE_APP, CODE_APP, "CODE", null, false, this.owner);
	}

	private Map<String, Object> syncAs(User user, List<String> catalogIds) {
		return ValueUtils.toStringKeyMap(
				run(new AdminSyncCatalogDependenciesReactor(), user, Map.of("catalogIds", catalogIds)).getValue());
	}
}
