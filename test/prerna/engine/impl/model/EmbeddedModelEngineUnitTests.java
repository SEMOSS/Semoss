package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.engine.impl.model.workers.ModelEngineInferenceLogsWorker;
import prerna.om.Insight;

/**
 * Extracting keywords with the inference logs on: the call is written to the
 * logs under its user, and a call with no user still gives its keywords.
 */
class EmbeddedModelEngineUnitTests {

	private static final List<String> TEXTS = List.of("The sky is blue.");
	private static final List<String> KEYWORDS = List.of("sky blue");

	@Test
	void aCallWithAUserIsWrittenToTheLogs() {
		User user = mock(User.class);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		when(insight.getInsightId()).thenReturn("insight-1");

		try (MockedStatic<ModelUsageRestrictionUtility> usage = mockStatic(ModelUsageRestrictionUtility.class);
				MockedConstruction<ModelEngineInferenceLogsWorker> records = mockConstruction(
						ModelEngineInferenceLogsWorker.class, (worker, context) -> {
							assertEquals("textKeywords", context.arguments().get(2));
							assertEquals("insight-1", context.arguments().get(4));
							assertSame(user, context.arguments().get(7));
						})) {
			assertEquals(KEYWORDS, new TestEngine().keywordExtraction(TEXTS, insight, null));
			assertEquals(1, records.constructed().size());
		}
	}

	@Test
	void aCallWithNoInsightOrNoUserGivesItsKeywordsAndIsNotWrittenToTheLogs() {
		try (MockedStatic<ModelUsageRestrictionUtility> usage = mockStatic(ModelUsageRestrictionUtility.class);
				MockedConstruction<ModelEngineInferenceLogsWorker> records = mockConstruction(
						ModelEngineInferenceLogsWorker.class)) {
			assertEquals(KEYWORDS, new TestEngine().keywordExtraction(TEXTS, null, null));
			assertEquals(KEYWORDS, new TestEngine().keywordExtraction(TEXTS, mock(Insight.class), null));
			assertTrue(records.constructed().isEmpty());
		}
	}

	/** Gives the same keywords for every call, without starting a process */
	private static class TestEngine extends EmbeddedModelEngine {
		TestEngine() {
			this.inferenceLogsEnbaled = true;
		}

		@Override
		protected List<String> keywordExtractionCall(Object input, Insight insight, Map<String, Object> parameters) {
			return KEYWORDS;
		}
	}
}
