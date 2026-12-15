package prerna.reactor.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.model.AbstractModelEngine;

public class CompactRoomMessagesSummaryParamsTests {

	private static Map<String, Object> metadata(Object reasoning, Map<String, Object> config, Integer maxOut) {
		Map<String, Object> m = new HashMap<>();
		m.put("reasoning", reasoning);
		m.put("reasoningConfig", config);
		m.put("maxOutputTokens", maxOut);
		return m;
	}

	@Test
	public void noMetadataKeepsTheBudgetOnly() {
		Map<String, Object> p = CompactRoomMessagesReactor.summaryParams(null, 3000);
		assertEquals(Map.of(AbstractModelEngine.MAX_TOKENS, 3000), p);
	}

	@Test
	public void optionalThinkingIsTurnedOff() {
		Map<String, Object> p = CompactRoomMessagesReactor.summaryParams(
				metadata(true, Map.of("default_enabled", true), null), 3000);
		assertEquals(Boolean.FALSE, p.get(AbstractModelEngine.THINKING));
		assertEquals(3000, p.get(AbstractModelEngine.MAX_TOKENS));
	}

	@Test
	public void mandatoryThinkingUsesLowestEffortAndHeadroom() {
		Map<String, Object> config = Map.of("mandatory", true, "default_effort", "high", "supported_efforts",
				List.of("max", "high", "medium", "low", "minimal"));
		Map<String, Object> p = CompactRoomMessagesReactor.summaryParams(metadata(true, config, 262144), 3000);
		assertEquals("minimal", p.get(AbstractModelEngine.EFFORT));
		assertEquals(3000 + CompactRoomMessagesReactor.SUMMARY_THINKING_HEADROOM, p.get(AbstractModelEngine.MAX_TOKENS));
		assertFalse(p.containsKey(AbstractModelEngine.THINKING));
	}

	@Test
	public void headroomStaysUnderTheModelsOutputLimit() {
		Map<String, Object> config = Map.of("mandatory", true, "supported_efforts", List.of("high", "low"));
		Map<String, Object> p = CompactRoomMessagesReactor.summaryParams(metadata(true, config, 5000), 3000);
		assertEquals("low", p.get(AbstractModelEngine.EFFORT));
		assertEquals(5000, p.get(AbstractModelEngine.MAX_TOKENS));
	}
}
