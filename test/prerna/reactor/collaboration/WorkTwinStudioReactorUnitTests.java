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
package prerna.reactor.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;

import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.collaboration.WorkTwinStudio;
import prerna.om.Insight;
import prerna.sablecc2.om.NounStore;

/** Each studio operation is bound to the signed-in owner, even if the caller supplies a project. */
class WorkTwinStudioReactorUnitTests {

	private final User user = mock(User.class);

	private Object execute(AbstractCollaborationReactor reactor, Map<String, String> inputs) {
		assertTrue(reactor.getReactorDefinition().getProblems().isEmpty());
		AbstractCollaborationReactor call = spy(reactor);
		doReturn(user).when(call).getUser();
		call.setInsight(mock(Insight.class));
		NounStore store = new NounStore("studio");
		store.makeGenRowStruct("project").addLiteral("ignored");
		inputs.forEach((key, value) -> store.makeGenRowStruct(key).addLiteral(value));
		call.setNounStore(store);
		return call.execute().getValue();
	}

	@Test
	void saveAndRetryUseOnlyTheOwnersChosenPicturesAndRevision() {
		try (var studio = mockStatic(WorkTwinStudio.class)) {
			studio.when(() -> WorkTwinStudio.save(user, "one", "two", "calm")).thenReturn(Map.of("image", "png"));
			studio.when(() -> WorkTwinStudio.retry(user, "r")).thenReturn(Map.of("revision", "r"));
			assertEquals(Map.of("image", "png"), execute(new WorkSaveTwinStudioReactor(),
					Map.of("headshot", "one", "body", "two", "mood", "calm")));
			assertEquals(Map.of("revision", "r"), execute(new WorkRetryTwinStudioReactor(), Map.of("revision", "r")));
		}
	}

	@Test
	void aRedrawNeedsAnExplicitSceneAndForwardsTheOwnersRevision() {
		try (var studio = mockStatic(WorkTwinStudio.class)) {
			studio.when(() -> WorkTwinStudio.regenerate(user, "r", 1)).thenReturn(Map.of("supportsRedraw", true));
			assertEquals(Map.of("supportsRedraw", true), execute(new WorkRegenerateTwinSceneReactor(),
					Map.of("revision", "r", "index", "1")));
			assertThrows(IllegalArgumentException.class,
					() -> execute(new WorkRegenerateTwinSceneReactor(), Map.of("index", "1")));
			assertThrows(IllegalArgumentException.class,
					() -> execute(new WorkRegenerateTwinSceneReactor(), Map.of("revision", "r")));
			assertThrows(IllegalArgumentException.class,
					() -> execute(new WorkRegenerateTwinSceneReactor(), Map.of("revision", "r", "index", "1.5")));
		}
	}

	@Test
	void aSceneReadUsesTheOwnerAndDefaultsToTheFirstSlot() {
		try (var studio = mockStatic(WorkTwinStudio.class)) {
			studio.when(() -> WorkTwinStudio.scene(user, 0)).thenReturn(Map.of("pending", true));
			studio.when(() -> WorkTwinStudio.scene(user, 2)).thenReturn(Map.of("index", 2, "image", "jpeg"));
			assertEquals(Map.of("pending", true), execute(new WorkGetTwinSceneReactor(), Map.of()));
			assertEquals(Map.of("index", 2, "image", "jpeg"),
					execute(new WorkGetTwinSceneReactor(), Map.of("start", "2")));
		}
	}

	@Test
	void aPollHasOptionalRevisionAndStatusKeys() {
		try (var studio = mockStatic(WorkTwinStudio.class)) {
			studio.when(() -> WorkTwinStudio.get(user, null, null)).thenReturn(Map.of("revision", "r"));
			studio.when(() -> WorkTwinStudio.get(user, "r", "ready,pending,failed"))
					.thenReturn(Map.of("unchanged", true));
			assertEquals(Map.of("revision", "r"), execute(new WorkGetTwinStudioReactor(), Map.of()));
			assertEquals(Map.of("unchanged", true), execute(new WorkGetTwinStudioReactor(),
					Map.of("revision", "r", "status", "ready,pending,failed")));
		}
	}
}
