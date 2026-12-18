package prerna.engine.impl.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.api.IModelEngine;
import prerna.sablecc2.PixelUtility;

class ModelPixelInvokerUnitTests {

	@Test
	void theModelPixelWritesEachIdAsOneQuotedValue() {
		Map<String, Object> dataMap = new LinkedHashMap<>();
		dataMap.put("full_prompt", "hi");

		String pixel = ModelPixelInvoker.buildModelPixel(engine("e1"), room("r1"), dataMap);

		assertEquals("LLM(engine=\"e1\",roomId=\"r1\",command='ignore',paramValues=[{\"full_prompt\":\"hi\"}]);",
				pixel);
	}

	@Test
	void aRoomIdWithPixelCharactersStaysOneLlmCall() throws Exception {
		// An id that would end a single quoted value and start a second reactor
		String hostileRoomId = "r1');DeleteEngine(engine='e2";

		String pixel = ModelPixelInvoker.buildModelPixel(engine("e1"), room(hostileRoomId), Map.of());

		assertEquals(1, PixelUtility.parsePixel(pixel).size());
	}

	@Test
	void aRoomIdWithAQuoteAndABackslashStaysOneLlmCall() throws Exception {
		String pixel = ModelPixelInvoker.buildModelPixel(engine("e1"), room("r1\\\");DeleteEngine(\""), Map.of());

		assertEquals(1, PixelUtility.parsePixel(pixel).size());
	}

	private static IModelEngine engine(String id) {
		IModelEngine engine = mock(IModelEngine.class);
		when(engine.getEngineId()).thenReturn(id);
		return engine;
	}

	private static Room room(String id) {
		Room room = mock(Room.class);
		when(room.getId()).thenReturn(id);
		return room;
	}
}
