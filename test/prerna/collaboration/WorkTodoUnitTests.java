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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

// field mapping between Work items and Microsoft To Do tasks
class WorkTodoUnitTests {

	@Test
	void statusRoundTrip() {
		assertEquals("notStarted", WorkTodo.toGraphStatus("active"));
		assertEquals("waitingOnOthers", WorkTodo.toGraphStatus("waiting"));
		assertEquals("waitingOnOthers", WorkTodo.toGraphStatus("blocked"));
		assertEquals("completed", WorkTodo.toGraphStatus("done"));
		assertEquals("active", WorkTodo.fromGraphStatus("notStarted"));
		assertEquals("active", WorkTodo.fromGraphStatus("inProgress"));
		assertEquals("waiting", WorkTodo.fromGraphStatus("waitingOnOthers"));
		assertEquals("waiting", WorkTodo.fromGraphStatus("deferred"));
		assertEquals("done", WorkTodo.fromGraphStatus("completed"));
		assertEquals("active", WorkTodo.fromGraphStatus(null));
	}

	@Test
	void priorityRoundTrip() {
		for (String p : List.of("high", "medium", "low")) {
			assertEquals(p, WorkTodo.fromImportance(WorkTodo.toImportance(p)));
		}
		assertEquals("normal", WorkTodo.toImportance(null));
		assertEquals("medium", WorkTodo.fromImportance(null));
	}

	@Test
	void dueDates() {
		Map<String, Object> due = WorkTodo.toGraphDate("2026-12-20");
		assertEquals("2026-12-20T00:00:00", due.get("dateTime"));
		assertEquals("UTC", due.get("timeZone"));
		assertEquals("2026-12-20", WorkTodo.fromGraphDate(Map.of("dateTime", "2026-12-20T00:00:00.0000000", "timeZone", "UTC")));
		assertNull(WorkTodo.toGraphDate(null));
		assertNull(WorkTodo.fromGraphDate(null));
		assertThrows(IllegalArgumentException.class, () -> WorkTodo.toGraphDate("12/20/2026"));
		assertThrows(RuntimeException.class, () -> WorkTodo.toGraphDate("2026-13-40"));
	}

	@Test
	void mapsTaskWithChecklist() {
		Map<String, Object> raw = new LinkedHashMap<>();
		raw.put("id", "T1");
		raw.put("title", "Ship it");
		raw.put("status", "inProgress");
		raw.put("importance", "high");
		raw.put("body", Map.of("content", "<p>Notes</p>", "contentType", "html"));
		raw.put("dueDateTime", Map.of("dateTime", "2026-12-20T00:00:00.0000000", "timeZone", "UTC"));
		raw.put("checklistItems", List.of(Map.of("id", "C1", "displayName", "Draft", "isChecked", true),
				Map.of("id", "C2", "displayName", "Send", "isChecked", false)));
		Map<String, Object> task = WorkTodo.mapTask(raw);
		assertEquals("T1", task.get("id"));
		assertEquals("active", task.get("status"));
		assertEquals("high", task.get("priority"));
		assertEquals("2026-12-20", task.get("due"));
		assertEquals("Notes", task.get("description"));
		assertEquals(2, task.get("stepCount"));
		List<?> open = (List<?>) task.get("openSteps");
		assertEquals(1, open.size());
		Map<?, ?> step = (Map<?, ?>) open.get(0);
		assertEquals("T1|C2", step.get("id"));
		assertEquals("T1", step.get("taskId"));
		assertEquals("open", step.get("status"));
		assertTrue((Boolean) task.get("needsYou"));
	}

	@Test
	void doneTaskDoesNotNeedYou() {
		Map<String, Object> task = WorkTodo.mapTask(Map.of("id", "T2", "title", "Old", "status", "completed"));
		assertEquals("done", task.get("status"));
		assertFalse((Boolean) task.get("needsYou"));
		assertEquals(0, task.get("stepCount"));
	}

	@Test
	void aTrackedAskLinksTheTaskToItsMailConversation() {
		assertNull(WorkTodo.sourceLink(null, null, null, "x"));
		Map<String, Object> link = WorkTodo.sourceLink("email", "conv-1", "javascript:x", null);
		assertEquals("conv-1", link.get("externalId"));
		assertEquals(WorkTodo.MAIL_APP, link.get("applicationName"));
		assertFalse(link.containsKey("webUrl"));
		assertEquals(WorkTodo.TEAMS_APP, WorkTodo.sourceLink("teams", "chat-1", null, null).get("applicationName"));

		Map<String, Object> raw = new LinkedHashMap<>();
		raw.put("id", "t1");
		raw.put("title", "Reply");
		raw.put("linkedResources", List.of(Map.of("applicationName", "Outlook", "externalId", "conv-1",
				"displayName", "Budget", "webUrl", "https://outlook.office.com/x")));
		List<?> links = (List<?>) WorkTodo.mapTask(raw).get("links");
		assertEquals(1, links.size());
		assertEquals("conv-1", ((Map<?, ?>) links.get(0)).get("externalId"));
		assertEquals("https://outlook.office.com/x", ((Map<?, ?>) links.get(0)).get("url"));
	}

	@Test
	void categoriesRoundTrip() {
		assertEquals(List.of("DHA", "Anthem"), WorkTodo.parseCategories(" DHA, Anthem ,DHA,"));
		assertTrue(WorkTodo.parseCategories("").isEmpty());
		Map<String, Object> raw = new LinkedHashMap<>();
		raw.put("id", "t1");
		raw.put("title", "x");
		raw.put("categories", List.of("DHA"));
		assertEquals(List.of("DHA"), WorkTodo.mapTask(raw).get("categories"));
	}
}
