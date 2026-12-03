package prerna.reactor.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.CatalogDependencyResync;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.util.ValueUtils;

/**
 * What AdminBackfillCatalogDependencies reads and what it answers: every engine
 * and every agent, automation, blocks app and code app once, counted under its
 * kind, with the ids that could not be read. The setup's project has a type
 * with nothing to derive, so it is not read.
 */
class AdminBackfillCatalogDependenciesReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String AGENT = "agent-1";
	private static final String AUTOMATION = "automation-1";
	private static final String BLOCKS_APP = "blocks-1";
	private static final String CODE_APP = "code-1";

	/**
	 * Each item is read once, the way its type is read, and counted under its kind.
	 */
	@Test
	void readsEveryItemOnceAndCountsItUnderItsKind() {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachBackfilledType();

		try (MockedStatic<CatalogDependencyResync> resync = mockStatic(CatalogDependencyResync.class)) {
			Map<String, Object> result = backfillAs(admin);

			assertEquals(1, result.get("engines"));
			assertEquals(1, result.get("agents"));
			assertEquals(1, result.get("automations"));
			assertEquals(1, result.get("blocks"));
			assertEquals(1, result.get("code"));
			assertEquals(List.of(), result.get("failed"));
			resync.verify(() -> CatalogDependencyResync.resyncEngine(admin, ENGINE));
			resync.verify(() -> CatalogDependencyResync.resync(admin, AGENT, "WORKSPACE"));
			resync.verify(() -> CatalogDependencyResync.resync(admin, AUTOMATION, "AUTOMATION"));
			resync.verify(() -> CatalogDependencyResync.resync(admin, BLOCKS_APP, "BLOCKS"));
			resync.verify(() -> CatalogDependencyResync.resync(admin, CODE_APP, "CODE"));
			resync.verify(() -> CatalogDependencyResync.resync(any(), eq(PROJECT), any()), never());
		}
	}

	/**
	 * An item that cannot be read is named in the reply, is not counted, and does
	 * not stop the items after it.
	 */
	@Test
	void namesAnItemThatCannotBeReadAndStillReadsTheRest() {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachBackfilledType();

		try (MockedStatic<CatalogDependencyResync> resync = mockStatic(CatalogDependencyResync.class)) {
			resync.when(() -> CatalogDependencyResync.resync(admin, AGENT, "WORKSPACE"))
					.thenThrow(new IllegalStateException("Agent " + AGENT + " could not be read"));

			Map<String, Object> result = backfillAs(admin);

			assertEquals(0, result.get("agents"));
			assertEquals(1, result.get("automations"));
			assertEquals(1, result.get("code"));
			assertEquals(List.of(AGENT), result.get("failed"));
		}
	}

	/**
	 * A listing that fails is an error, not a count of zero, and it ends the call
	 * before any item is read.
	 */
	@Test
	void failsBeforeReadingAnythingWhenAListingFails() {
		User admin = anAdminWhoHoldsNothing();
		oneProjectOfEachBackfilledType();

		try (MockedStatic<CatalogDependencyResync> resync = mockStatic(CatalogDependencyResync.class);
				MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class,
						CALLS_REAL_METHODS)) {
			projects.when(() -> SecurityProjectUtils.getAllProjectIds(List.of("BLOCKS")))
					.thenThrow(new IllegalArgumentException("Error executing query: the connection is closed"));

			IllegalStateException failure = assertThrows(IllegalStateException.class, () -> backfillAs(admin));

			assertTrue(failure.getMessage().contains("nothing was changed"), failure.getMessage());
			assertTrue(failure.getMessage().contains("the connection is closed"), failure.getMessage());
			resync.verifyNoInteractions();
		}
	}

	/**
	 * Only an admin runs the backfill.
	 */
	@Test
	void refusesAUserWhoIsNotAnAdmin() {
		try (MockedStatic<CatalogDependencyResync> resync = mockStatic(CatalogDependencyResync.class)) {
			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
					() -> backfillAs(anOwnerWhoIsNotAnAdmin()));

			assertTrue(refusal.getMessage().contains("not an admin"), refusal.getMessage());
			resync.verifyNoInteractions();
		}
	}

	private void oneProjectOfEachBackfilledType() {
		SecurityProjectUtils.addProject(AGENT, AGENT, "WORKSPACE", null, false, this.owner);
		SecurityProjectUtils.addProject(AUTOMATION, AUTOMATION, "AUTOMATION", null, false, this.owner);
		SecurityProjectUtils.addProject(BLOCKS_APP, BLOCKS_APP, "BLOCKS", null, false, this.owner);
		SecurityProjectUtils.addProject(CODE_APP, CODE_APP, "CODE", null, false, this.owner);
	}

	private Map<String, Object> backfillAs(User user) {
		return ValueUtils.toStringKeyMap(run(new AdminBackfillCatalogDependenciesReactor(), user, Map.of()).getValue());
	}
}
