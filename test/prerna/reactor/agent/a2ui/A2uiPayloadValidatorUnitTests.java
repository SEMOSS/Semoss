package prerna.reactor.agent.a2ui;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;

class A2uiPayloadValidatorUnitTests {

	private static JSONArray surface(String dataModelJson, String componentsJson) {
		return new JSONArray("[{\"version\":\"1.0\",\"createSurface\":{\"surfaceId\":\"s\","
				+ "\"catalogId\":\"urn:semoss:a2ui:1\",\"dataModel\":" + dataModelJson + ",\"components\":"
				+ componentsJson + "}}]");
	}

	private static void validate(String componentsJson, boolean requireButton) {
		A2uiPayloadValidator.validate("T", surface("{}", componentsJson), requireButton);
	}

	/** A Button and the Text child that labels it, ready to sit in a components array. */
	private static String button(String actionJson) {
		return "{\"id\":\"go\",\"component\":\"Button\",\"child\":\"go_text\",\"action\":" + actionJson
				+ "},{\"id\":\"go_text\",\"component\":\"Text\",\"text\":\"Go\"}";
	}

	@Test
	void acceptsChecksOnInputs() {
		String components = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"name\",\"go\"]},"
				+ "{\"id\":\"name\",\"component\":\"TextField\",\"label\":\"Name\",\"value\":{\"@path\":\"/name\"},"
				+ "\"@checks\":[{\"condition\":{\"@call\":\"required\",\"args\":{\"value\":{\"@path\":\"/name\"}}},"
				+ "\"message\":\"Required\"}]}," + button("{\"event\":{\"name\":\"submit\",\"context\":{\"name\":{\"@path\":\"/name\"}}}}") + "]";
		assertDoesNotThrow(() -> validate(components, true));
	}

	@Test
	void acceptsFormattingFunctions() {
		String components = "[{\"id\":\"root\",\"component\":\"Text\",\"text\":{\"@call\":\"formatCurrency\","
				+ "\"args\":{\"value\":1234.5,\"currency\":\"USD\"}}}]";
		assertDoesNotThrow(() -> validate(components, false));
	}

	@Test
	void rejectsFunctionsOutsideTheAllowlist() {
		String components = "[{\"id\":\"root\",\"component\":\"Text\",\"text\":{\"@call\":\"evalScript\","
				+ "\"args\":{}}}]";
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> validate(components, false));
		assertTrue(error.getMessage().contains("evalScript"));
	}

	@Test
	void letsAButtonOpenAnAllowedLinkOnly() {
		String ok = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"go\"]},"
				+ button("{\"functionCall\":{\"@call\":\"openUrl\",\"args\":{\"url\":\"https://example.com/docs\"}}}")
				+ "]";
		assertDoesNotThrow(() -> validate(ok, false));

		String script = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"go\"]},"
				+ button("{\"functionCall\":{\"@call\":\"openUrl\",\"args\":{\"url\":\"javascript:alert(1)\"}}}")
				+ "]";
		assertThrows(IllegalArgumentException.class, () -> validate(script, false));

		String otherFunction = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"go\"]},"
				+ button("{\"functionCall\":{\"@call\":\"formatString\",\"args\":{\"value\":\"x\"}}}") + "]";
		assertThrows(IllegalArgumentException.class, () -> validate(otherFunction, false));
	}

	@Test
	void rejectsOpenUrlUsedAsABinding() {
		String components = "[{\"id\":\"root\",\"component\":\"Text\",\"text\":{\"@call\":\"openUrl\","
				+ "\"args\":{\"url\":\"https://example.com\"}}}]";
		assertThrows(IllegalArgumentException.class, () -> validate(components, false));
	}

	@Test
	void aLinkOnlyButtonDoesNotAnswerAForm() {
		String components = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"go\"]},"
				+ button("{\"functionCall\":{\"@call\":\"openUrl\",\"args\":{\"url\":\"https://example.com\"}}}")
				+ "]";
		assertThrows(IllegalArgumentException.class, () -> validate(components, true));
	}

	@Test
	void acceptsListTemplatesWithRowRelativeInputs() {
		String components = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":"
				+ "{\"path\":\"/tasks\",\"componentId\":\"done\"}},"
				+ "{\"id\":\"done\",\"component\":\"CheckBox\",\"label\":{\"@path\":\"title\"},"
				+ "\"value\":{\"@path\":\"done\"}}]";
		assertDoesNotThrow(() -> A2uiPayloadValidator.validate("T",
				surface("{\"tasks\":[{\"title\":\"A\",\"done\":false}]}", components), false));
	}

	@Test
	void anInputOutsideATemplateStillNeedsAnAbsolutePath() {
		String components = "[{\"id\":\"root\",\"component\":\"CheckBox\",\"label\":\"Ok\","
				+ "\"value\":{\"@path\":\"done\"}}]";
		assertThrows(IllegalArgumentException.class, () -> validate(components, false));
	}

	@Test
	void supportsMediaIconAndModalComponents() {
		String components = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"img\",\"vid\",\"aud\",\"ico\",\"modal\"]},"
				+ "{\"id\":\"img\",\"component\":\"Image\",\"url\":\"https://cdn.example.com/a.png\"},"
				+ "{\"id\":\"vid\",\"component\":\"Video\",\"url\":\"https://cdn.example.com/a.mp4\"},"
				+ "{\"id\":\"aud\",\"component\":\"AudioPlayer\",\"url\":\"https://cdn.example.com/a.mp3\"},"
				+ "{\"id\":\"ico\",\"component\":\"Icon\",\"name\":\"mail\"},"
				+ "{\"id\":\"modal\",\"component\":\"Modal\",\"trigger\":\"open\",\"content\":\"body\"},"
				+ "{\"id\":\"open\",\"component\":\"Button\",\"child\":\"open_text\",\"action\":{\"event\":{\"name\":\"x\"}}},"
				+ "{\"id\":\"open_text\",\"component\":\"Text\",\"text\":\"Open\"},"
				+ "{\"id\":\"body\",\"component\":\"Text\",\"text\":\"Inside\"}]";
		assertDoesNotThrow(() -> validate(components, false));
	}

	@Test
	void requiresOurCatalogId() {
		JSONArray without = new JSONArray("[{\"version\":\"1.0\",\"createSurface\":{\"surfaceId\":\"s\","
				+ "\"components\":[{\"id\":\"root\",\"component\":\"Text\",\"text\":\"x\"}]}}]");
		assertThrows(IllegalArgumentException.class, () -> A2uiPayloadValidator.validate("T", without, false));

		JSONArray legacy = new JSONArray("[{\"version\":\"1.0\",\"createSurface\":{\"surfaceId\":\"s\","
				+ "\"catalogId\":\"urn:semoss:collaboration:a2ui:1\","
				+ "\"components\":[{\"id\":\"root\",\"component\":\"Text\",\"text\":\"x\"}]}}]");
		assertThrows(IllegalArgumentException.class, () -> A2uiPayloadValidator.validate("T", legacy, false));
	}

	@Test
	void acceptsThePublishedBasicCatalogIdAndUnlabeledInputs() {
		JSONArray spec = new JSONArray("[{\"version\":\"1.0\",\"createSurface\":{\"surfaceId\":\"s\","
				+ "\"catalogId\":\"" + A2uiPayloadValidator.SPEC_BASIC_CATALOG_ID + "\","
				+ "\"dataModel\":{\"n\":3},"
				+ "\"components\":[{\"id\":\"root\",\"component\":\"Slider\",\"max\":10,"
				+ "\"value\":{\"@path\":\"/n\"}}]}}]");
		assertDoesNotThrow(() -> A2uiPayloadValidator.validate("T", spec, false));
	}

	@Test
	void aButtonNeedsATextChildNotALabel() {
		String components = "[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"go\"]},"
				+ "{\"id\":\"go\",\"component\":\"Button\",\"label\":\"Go\","
				+ "\"action\":{\"event\":{\"name\":\"x\"}}}]";
		assertThrows(IllegalArgumentException.class, () -> validate(components, false));
	}

	@Test
	void aFormMustSaySoWhichValuesItSends() {
		String inputs = "{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"name\",\"go\"]},"
				+ "{\"id\":\"name\",\"component\":\"TextField\",\"label\":\"Name\",\"value\":{\"@path\":\"/name\"}},";
		String noContext = "[" + inputs + button("{\"event\":{\"name\":\"submit\"}}") + "]";
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> validate(noContext, true));
		assertTrue(error.getMessage().contains("context"));

		String withContext = "[" + inputs
				+ button("{\"event\":{\"name\":\"submit\",\"context\":{\"name\":{\"@path\":\"/name\"}}}}") + "]";
		assertDoesNotThrow(() -> validate(withContext, true));

		// the whole data model travels instead when the surface asks for it
		JSONArray sendsModel = new JSONArray("[{\"version\":\"1.0\",\"createSurface\":{\"surfaceId\":\"s\","
				+ "\"catalogId\":\"urn:semoss:a2ui:1\",\"sendDataModel\":true,\"components\":" + noContext + "}}]");
		assertDoesNotThrow(() -> A2uiPayloadValidator.validate("T", sendsModel, true));
	}

	@Test
	void stillRejectsWhatTheAgentShouldRepair() {
		assertThrows(IllegalArgumentException.class,
				() -> validate("[{\"id\":\"root\",\"component\":\"Carousel\"}]", false));
		assertThrows(IllegalArgumentException.class, () -> validate(
				"[{\"id\":\"root\",\"component\":\"Column\",\"children\":[\"missing\"]}]", false));
		assertThrows(IllegalArgumentException.class,
				() -> validate("[{\"id\":\"root\",\"component\":\"TextField\",\"label\":\"P\","
						+ "\"variant\":\"obscured\",\"value\":{\"@path\":\"/p\"}}]", false));
		assertThrows(IllegalArgumentException.class,
				() -> validate("[{\"id\":\"root\",\"component\":\"Text\",\"text\":\"x\",\"__proto__\":{}}]", false));
	}
}
