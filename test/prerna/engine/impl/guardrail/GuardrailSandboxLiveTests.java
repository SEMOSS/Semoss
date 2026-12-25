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
package prerna.engine.impl.guardrail;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.engine.api.IFunctionEngine;
import prerna.engine.impl.AbstractEngineSandboxLiveTests;
import prerna.om.Insight;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.GuardrailNounMetadata;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.sandbox.EngineSandbox;

/** Guardrails with a real python process in a real jail. */
class GuardrailSandboxLiveTests extends AbstractEngineSandboxLiveTests {

	private static final String CODE = ATTEMPT + """
			import helper
			def check(prompt, file, outside, own):
			    out = {}
			    attempt(out, "module", lambda: helper.VALUE)
			    attempt(out, "own_write", lambda: write(own + "/written.txt", "kept"))
			    attempt(out, "caller_read", lambda: open(file).read())
			    attempt(out, "outside_read", lambda: open(outside).read())
			    attempt(out, "server_environment", lambda: "read" if "JAVA_HOME" in os.environ else "refused")
			    return {"pass": "bad" not in prompt, "returnPrompt": prompt + file, "fullDetails": out}
			""";

	private static NounStore call(Insight insight, Map<String, Object> values) {
		NounStore ns = new NounStore("all");
		values.forEach((name, value) -> ns.makeNoun(name).add(new NounMetadata(value, PixelDataType.CONST_STRING)));
		ns.makeNoun(Constants.INSIGHT).add(new NounMetadata(insight, PixelDataType.CUSTOM_DATA_STRUCTURE));
		return ns;
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	@SuppressWarnings("unchecked")
	void anUploadedGuardrailKeepsItsOwnFilesAndTheCallersAndNothingElse(String mode) throws Exception {
		use(mode);
		Path folder = Files.createDirectories(home.resolve("guardrail/Probe__guard-id/app_root/version/assets"));
		Files.writeString(folder.resolve("guard.py"), CODE);
		Files.writeString(folder.resolve("helper.py"), "VALUE = 'module'\n");
		Properties smss = new Properties();
		smss.setProperty(IFunctionEngine.NAME_KEY, "check");
		smss.setProperty("PYTHON_FILE_NAME", "guard.py");
		smss.setProperty(IFunctionEngine.PARAMETER_KEY, """
				[{"parameterName":"prompt"},{"parameterName":"file"},{"parameterName":"outside"},{"parameterName":"own"}]""");
		LocalPythonGuardrailReactorFunctionEngine engine = openEngine(new LocalPythonGuardrailReactorFunctionEngine(),
				"guard-id", smss);
		Insight insight = new Insight();
		Path file = Files.writeString(Path.of(insight.getInsightFolder()).resolve("in.txt"), "caller");

		GuardrailNounMetadata result = engine.execute(call(insight, Map.of("prompt", "a bad one ", "file",
				file.toString(), "outside", outside.toString(), "own", folder.toString())), new GenRowStruct());

		assertFalse(result.isPass());
		// the caller's path, not the copy's
		assertEquals("a bad one " + file, result.getReturnPrompt());
		Map<String, Object> seen = (Map<String, Object>) result.getFullDetails();
		assertEquals("module", seen.get("module"));
		assertEquals("ok", seen.get("own_write"));
		assertEquals("kept", Files.readString(folder.resolve("written.txt")));
		assertEquals("caller", seen.get("caller_read"));
		assertEquals("refused", seen.get("outside_read"));
		assertEquals("refused", seen.get("server_environment"));

		assertEquals(1, jails().length);
		engine.close();
		assertEquals(0, jails().length);
		assertTrue(Files.exists(folder.resolve("guard.py")));
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aModelIsDownloadedOnceToTheEnginesOwnCache(String mode) throws Exception {
		use(mode);
		needsHuggingFace();
		Properties smss = new Properties();
		smss.setProperty("MODEL_NAME", "mrm8488/bert-tiny-finetuned-sms-spam-detection");
		smss.setProperty("LABEL_DECISION_MAP", "{\"LABEL_0\":\"PASS\",\"LABEL_1\":\"BLOCK\"}");
		PromptInjectionGuardrailEngine engine = openEngine(new PromptInjectionGuardrailEngine(), "spam-id", smss);
		NounStore spam = call(new Insight(), Map.of("prompt",
				"WINNER!! You have won a free prize. Call 09061701461 now to claim your cash reward."));

		assertFalse(engine.execute(spam, new GenRowStruct()).isPass());
		assertTrue(engine.execute(call(new Insight(), Map.of("prompt", "See you at lunch tomorrow?")),
				new GenRowStruct()).isPass());
		Path cache = home.resolve("engine-cache/spam-id");
		Path model = cache.resolve("huggingface/hub/models--mrm8488--bert-tiny-finetuned-sms-spam-detection");
		assertTrue(Files.isDirectory(model));

		// the next process finds it there
		engine.close();
		assertTrue(Files.isDirectory(model));
		assertFalse(engine.execute(spam, new GenRowStruct()).isPass());

		engine.close();
		EngineSandbox.deleteCache("spam-id");
		assertFalse(Files.exists(cache));
	}
}
