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
package prerna.engine.impl.model.desktop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * How a model's settings lead to the class that asks its program.
 */
class DesktopProgramUnitTests {

	@Test
	void theNameInTheSettingsLeadsToTheClassThatAsksTheProgram() {
		assertInstanceOf(ClaudeRunner.class, DesktopProgram.fromName(" Claude ").newRunner());
		assertInstanceOf(CodexRunner.class, DesktopProgram.fromName("codex").newRunner());
		assertInstanceOf(OllamaRunner.class, DesktopProgram.fromName("ollama").newRunner());
	}

	@ParameterizedTest
	@EnumSource
	void eachStepHasARunnerOfItsOwn(DesktopProgram program) {
		assertSame(program, DesktopProgram.fromName(program.getProgramName()));
		// a runner remembers what it has read of one answer
		assertNotSame(program.newRunner(), program.newRunner());
	}

	@Test
	void aProgramThatIsNotKnownIsRefusedWithTheOnesThatAre() {
		assertEquals("The model must name the program that answers it, one of [claude, codex, ollama], not 'llama'",
				assertThrows(IllegalArgumentException.class, () -> DesktopProgram.fromName("llama")).getMessage());
	}
}
