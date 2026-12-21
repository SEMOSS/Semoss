package prerna.om;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;

class InsightBelongsToTest {

	private static User userWith(AuthProvider type, String id) {
		AccessToken token = new AccessToken();
		token.setProvider(type);
		token.setId(id);
		User user = new User();
		user.setAccessToken(token);
		return user;
	}

	private static Insight insightOf(User user) {
		Insight insight = mock(Insight.class, CALLS_REAL_METHODS);
		insight.setUser(user);
		return insight;
	}

	@AfterEach
	void clearTheThread() {
		ThreadStore.remove();
	}

	@Test
	void anInsightBelongsToTheSamePersonSignedInAgain() {
		Insight insight = insightOf(userWith(AuthProvider.NATIVE, "jdoe"));

		assertTrue(insight.belongsTo(userWith(AuthProvider.NATIVE, "jdoe")));
	}

	@Test
	void anInsightDoesNotBelongToAnotherPerson() {
		Insight insight = insightOf(userWith(AuthProvider.NATIVE, "jdoe"));

		assertFalse(insight.belongsTo(userWith(AuthProvider.NATIVE, "asmith")));
		assertFalse(insight.belongsTo(userWith(AuthProvider.MICROSOFT, "jdoe")));
		assertFalse(insight.belongsTo(null));
	}

	@Test
	void anInsightWithNoUserOfItsOwnBelongsToNoOneEvenWhenTheThreadHasOne() {
		User caller = userWith(AuthProvider.NATIVE, "jdoe");
		ThreadStore.setUser(caller);
		Insight insight = insightOf(null);

		assertSame(caller, insight.getUser());
		assertFalse(insight.belongsTo(caller));
	}
}
