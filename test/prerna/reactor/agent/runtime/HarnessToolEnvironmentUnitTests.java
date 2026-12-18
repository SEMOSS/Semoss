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
package prerna.reactor.agent.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import prerna.collaboration.CollaborationPrompts;
import prerna.ds.node.NodeUtils;

class HarnessToolEnvironmentUnitTests {

	@TempDir
	Path agentFiles;

	// spacing as on dev, before toolboxes
	@Test
	void keepsDefaultSpacingWithBuiltInTools() {
		try (MockedStatic<NodeUtils> nodeUtils = mockStatic(NodeUtils.class)) {
			nodeUtils.when(NodeUtils::isNodeToolEnabled).thenReturn(true);
			String block = SemossAgentHarness.toolEnvironmentBlock(false, false, null);
			assertTrue(block.startsWith("\n## Tool environment\n- BashCommand, when enabled, allows: "));
			assertTrue(block.contains("tool result.\n- In ExecutePythonCode"));
			assertTrue(block.contains("destination.\n- node, npm, and npx are unavailable through BashCommand."));
			assertTrue(block.endsWith("when available."));

			String both = SemossAgentHarness.toolEnvironmentBlock(false, true, CollaborationPrompts.FILES_PROMPT);
			assertTrue(both.contains("destination.\n\n" + CollaborationPrompts.FILES_PROMPT
					+ "\n- node, npm, npx and ExecuteNodeCode are unavailable"));
		}
	}

	@Test
	void omitsExecuteNodeCodeNotesWhenNodeToolIsDisabled() {
		try (MockedStatic<NodeUtils> nodeUtils = mockStatic(NodeUtils.class)) {
			nodeUtils.when(NodeUtils::isNodeToolEnabled).thenReturn(false);
			String block = SemossAgentHarness.toolEnvironmentBlock(false, false, null);
			assertTrue(block.startsWith("\n## Tool environment\n- BashCommand, when enabled, allows: "));
			assertTrue(block.contains("tool result.\n- In ExecutePythonCode"));
			assertFalse(block.contains("ExecuteNodeCode"));
		}
	}

	@Test
	void leavesOutBuiltInToolNotesWhenAToolboxReplacesThem() {
		assertEquals("", SemossAgentHarness.toolEnvironmentBlock(true, false, null));

		String pptx = SemossAgentHarness.toolEnvironmentBlock(true, true, null);
		assertTrue(pptx.startsWith("\n\n## Tool environment\n- node, npm, npx and ExecuteNodeCode are unavailable"));
		assertFalse(pptx.contains("BashCommand"));
		assertFalse(pptx.contains("ExecutePythonCode"));

		assertEquals("\n\n" + CollaborationPrompts.FILES_PROMPT,
				SemossAgentHarness.toolEnvironmentBlock(true, false, CollaborationPrompts.FILES_PROMPT));
	}

	// PPTX notes get their own heading, not the Collaboration one
	@Test
	void separatesPptxNotesFromCollaborationNotesUnderAToolbox() {
		String block = SemossAgentHarness.toolEnvironmentBlock(true, true, CollaborationPrompts.FILES_PROMPT);
		assertTrue(block.startsWith("\n\n" + CollaborationPrompts.FILES_PROMPT
				+ "\n\n## Tool environment\n- node, npm, npx and ExecuteNodeCode are unavailable"));
		assertFalse(block.contains("BashCommand"));
	}

	@Test
	void listsAgentFilesOnlyWhenTheBuiltInToolsAreInUse() throws Exception {
		Files.writeString(agentFiles.resolve("guide.pdf"), "guide");
		String dir = agentFiles.toString();

		String block = SemossAgentHarness.agentFilesBlock(true, false, dir);
		assertTrue(block.startsWith("## Agent files"));
		assertTrue(block.contains("- agent:/guide.pdf"));

		// a replacement toolbox does not know agent:/ paths
		assertEquals("", SemossAgentHarness.agentFilesBlock(true, true, dir));
		assertEquals("", SemossAgentHarness.agentFilesBlock(false, false, dir));
	}
}
