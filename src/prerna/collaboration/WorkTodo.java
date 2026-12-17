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

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.ConnectorScopeAccess;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.todo.MicrosoftTodoHelper;

/**
 * Work items as plain Microsoft To Do tasks in the user's default "Tasks" list.
 * Nothing is stored locally: a work item is a todoTask, a step is one of its
 * checklist items. Response shapes match what the Work reactors returned before.
 */
public final class WorkTodo {

	static final Set<String> STATUSES = Set.of("active", "waiting", "blocked", "done", "dropped");
	static final Set<String> PRIORITIES = Set.of("high", "medium", "low");
	private static final Set<String> STEP_STATUSES = Set.of("open", "done", "dropped");
	private static final List<String> TASK_SCOPES = List.of("Tasks.Read", "Tasks.ReadWrite");
	private static final Pattern ISO_DATE = Pattern.compile("\\d{4}-\\d{2}-\\d{2}");
	// a step id is the task id and the checklist item id; Graph ids never hold a pipe
	private static final String STEP_SEP = "|";
	private static final int OPEN_LIMIT = 500;
	private static final int DONE_LIMIT = 100;
	// linkedResource.applicationName for tasks tracked from mail or a Teams chat
	static final String MAIL_APP = "Outlook";
	static final String TEAMS_APP = "Teams";

	// default list id per Microsoft account, so each call does not list the lists again
	private static final Map<String, String> DEFAULT_LISTS = new ConcurrentHashMap<>();

	private WorkTodo() {
	}

	/** Open (default), done, or all work items, with their checklist steps. */
	public static Map<String, Object> listMyWork(User user, String status) {
		Graph g = graph(user);
		String s = lower(status);
		boolean done = "done".equals(s) || "closed".equals(s);
		boolean all = "all".equals(s);
		String filter = all ? null : done ? "status eq 'completed'" : "status ne 'completed'";
		List<Map<String, Object>> tasks = new ArrayList<>();
		for (Map<String, Object> raw : g.call(
				listId -> MicrosoftTodoHelper.listTasks(g.token, listId, filter, done ? DONE_LIMIT : OPEN_LIMIT))) {
			tasks.add(mapTask(raw));
		}
		if (done) {
			tasks.sort(Comparator.comparing((Map<String, Object> t) -> str(t.get("closedAt")),
					Comparator.nullsLast(Comparator.reverseOrder())));
		} else {
			// high first, then soonest due, then newest
			tasks.sort(Comparator.comparingInt((Map<String, Object> t) -> priorityRank(str(t.get("priority"))))
					.thenComparing(t -> str(t.get("due")), Comparator.nullsLast(Comparator.naturalOrder()))
					.thenComparing(t -> str(t.get("createdAt")), Comparator.nullsLast(Comparator.reverseOrder())));
		}
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("workItems", tasks);
		out.put("looseSteps", List.of());
		out.put("workItemTotal", tasks.size());
		out.put("looseStepTotal", 0);
		out.put("source", "microsoft");
		return out;
	}

	/** The open tasks, or an empty list when To Do cannot be read (not signed in, no scope). */
	@SuppressWarnings("unchecked")
	public static List<Map<String, Object>> openTasksOrEmpty(User user) {
		try {
			return (List<Map<String, Object>>) listMyWork(user, "open").get("workItems");
		} catch (RuntimeException e) {
			return List.of();
		}
	}

	/**
	 * The owner's Outlook categories as name and color. Empty when Microsoft will not
	 * share them; a task still shows the names it carries.
	 */
	public static List<Map<String, Object>> listCategories(User user) {
		Graph g = graph(user);
		List<Map<String, Object>> out = new ArrayList<>();
		try {
			for (Map<String, Object> raw : MicrosoftTodoHelper.listCategories(g.token)) {
				Map<String, Object> c = new LinkedHashMap<>();
				c.put("name", str(raw.get("displayName")));
				putIfNotNull(c, "color", str(raw.get("color")));
				out.add(c);
			}
		} catch (RuntimeException e) {
			return List.of();
		}
		return out;
	}

	/** One work item with every step. */
	public static Map<String, Object> getWork(User user, String taskId) {
		require(taskId, "taskId");
		Graph g = graph(user);
		return mapTask(g.call(listId -> MicrosoftTodoHelper.getTask(g.token, listId, taskId)));
	}

	/**
	 * Creates (no id) or changes a work item. Keys: id, title, description, status,
	 * due (YYYY-MM-DD, blank clears), priority, note (appended to the body).
	 * Status dropped deletes the task.
	 */
	@SuppressWarnings("unchecked")
	public static Map<String, Object> saveWork(User user, Map<String, Object> args) {
		String id = blank(args.get("id"));
		String status = lower(args.get("status"));
		if (status != null && !STATUSES.contains(status)) {
			throw new IllegalArgumentException("status must be one of " + STATUSES);
		}
		Graph g = graph(user);
		if (id != null && "dropped".equals(status)) {
			g.call(listId -> {
				MicrosoftTodoHelper.deleteTask(g.token, listId, id);
				return null;
			});
			Map<String, Object> gone = new LinkedHashMap<>();
			gone.put("id", id);
			gone.put("status", "dropped");
			gone.put("deleted", true);
			return gone;
		}
		Map<String, Object> body = new LinkedHashMap<>();
		String title = blank(args.get("title"));
		if (title != null) {
			body.put("title", title);
		} else if (id == null) {
			throw new IllegalArgumentException("title is required to create a work item");
		}
		String description = args.containsKey("description") ? str(args.get("description")) : null;
		String note = blank(args.get("note"));
		if (note != null) {
			// the body is the only free text To Do keeps, so notes are dated lines in it
			String current = description;
			if (current == null && id != null) {
				current = bodyText(g.call(listId -> MicrosoftTodoHelper.getTask(g.token, listId, id)));
			}
			String line = LocalDate.now() + ": " + note;
			description = current == null || current.isBlank() ? line : current.stripTrailing() + "\n\n" + line;
		}
		if (description != null) {
			body.put("body", Map.of("content", description, "contentType", "text"));
		}
		if (status != null) {
			body.put("status", toGraphStatus(status));
		}
		if (args.containsKey("priority")) {
			String priority = lower(args.get("priority"));
			if (priority != null && !PRIORITIES.contains(priority)) {
				throw new IllegalArgumentException("priority must be one of " + PRIORITIES);
			}
			body.put("importance", toImportance(priority));
		}
		if (args.containsKey("due")) {
			body.put("dueDateTime", toGraphDate(blank(args.get("due"))));
		}
		if (args.containsKey("categories")) {
			// the full list replaces the old one; blank clears it
			body.put("categories", parseCategories(args.get("categories")));
		}
		if (id == null) {
			// a new task made from a thread keeps a link to it, so a later scan sees it is tracked
			Map<String, Object> link = args.get("linkedResources") instanceof List<?> links && !links.isEmpty()
					? (Map<String, Object>) links.get(0)
					: sourceLink(lower(args.get("source")), blank(args.get("conversationId")),
							blank(args.get("webLink")), title);
			if (link != null) {
				body.put("linkedResources", List.of(link));
			}
		}
		Map<String, Object> saved = id == null
				? g.call(listId -> MicrosoftTodoHelper.createTask(g.token, listId, body))
				: g.call(listId -> MicrosoftTodoHelper.updateTask(g.token, listId, id, body));
		return mapTask(saved);
	}

	/**
	 * Adds a step. Under taskId it is a checklist item; with no taskId it becomes a
	 * task of its own (To Do has no loose steps). Keys: text, taskId, due.
	 */
	public static Map<String, Object> addStep(User user, Map<String, Object> args) {
		String text = require(blank(args.get("text")), "text");
		String taskId = blank(args.get("taskId"));
		if (taskId == null) {
			Map<String, Object> task = new LinkedHashMap<>();
			task.put("title", text);
			if (args.containsKey("due")) {
				task.put("due", args.get("due"));
			}
			Map<String, Object> created = saveWork(user, task);
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("task", created);
			return out;
		}
		Graph g = graph(user);
		Map<String, Object> item = g.call(listId -> MicrosoftTodoHelper.addChecklistItem(g.token, listId, taskId, text));
		return mapStep(taskId, item);
	}

	/** Checks, unchecks, renames or deletes (status dropped) a step. Keys: status, text. */
	public static Map<String, Object> updateStep(User user, String stepId, Map<String, Object> args) {
		require(stepId, "stepId");
		int at = stepId.indexOf(STEP_SEP);
		if (at <= 0 || at == stepId.length() - 1) {
			throw new IllegalArgumentException("stepId must come from ListTasks or GetTask");
		}
		String taskId = stepId.substring(0, at);
		String itemId = stepId.substring(at + 1);
		String status = lower(args.get("status"));
		if (status != null && !STEP_STATUSES.contains(status)) {
			throw new IllegalArgumentException("status must be one of " + STEP_STATUSES);
		}
		Graph g = graph(user);
		if ("dropped".equals(status)) {
			g.call(listId -> {
				MicrosoftTodoHelper.deleteChecklistItem(g.token, listId, taskId, itemId);
				return null;
			});
			Map<String, Object> gone = new LinkedHashMap<>();
			gone.put("id", stepId);
			gone.put("taskId", taskId);
			gone.put("status", "dropped");
			gone.put("deleted", true);
			return gone;
		}
		Map<String, Object> body = new LinkedHashMap<>();
		if (status != null) {
			body.put("isChecked", "done".equals(status));
		}
		String text = blank(args.get("text"));
		if (text != null) {
			body.put("displayName", text);
		}
		if (body.isEmpty()) {
			throw new IllegalArgumentException("Nothing to change: pass status or text");
		}
		Map<String, Object> item = g
				.call(listId -> MicrosoftTodoHelper.updateChecklistItem(g.token, listId, taskId, itemId, body));
		return mapStep(taskId, item);
	}

	/**
	 * Tracks an ask from mail or a Teams chat as a task (or a step under taskId). The
	 * task gets a linkedResource whose externalId is the mail conversation or chat id,
	 * so a later scan can tell the ask is tracked. Who asked and the quote go into the task body.
	 */
	public static Map<String, Object> track(User user, Map<String, Object> input) {
		String what = blank(input.get("what"));
		String subject = blank(input.get("subject"));
		String title = blank(input.get("title"));
		if (title == null) {
			title = what != null ? what : subject != null ? subject : "Follow up";
		}
		String rawDue = blank(input.get("due"));
		String due = rawDue != null && ISO_DATE.matcher(rawDue).matches() ? rawDue : null;
		String taskId = blank(input.get("taskId"));
		Map<String, Object> link = sourceLink(lower(input.get("source")), blank(input.get("conversationId")),
				blank(input.get("webLink")), subject);
		Map<String, Object> result = new LinkedHashMap<>();
		if (taskId != null) {
			Map<String, Object> step = new LinkedHashMap<>();
			step.put("text", what != null ? what : title);
			step.put("taskId", taskId);
			result.put("step", addStep(user, step));
			if (link != null) {
				// the step is already saved, so a failed link must not fail the track
				try {
					Graph g = graph(user);
					g.call(listId -> MicrosoftTodoHelper.addLinkedResource(g.token, listId, taskId, link));
					result.put("linked", true);
				} catch (RuntimeException e) {
					result.put("linked", false);
				}
			}
			result.put("task", getWork(user, taskId));
			return result;
		}
		List<String> lines = new ArrayList<>();
		String who = blank(input.get("who"));
		if (who != null) {
			lines.add("From: " + who);
		}
		if (subject != null && !subject.equals(title)) {
			lines.add("Subject: " + subject);
		}
		if (rawDue != null && due == null) {
			lines.add("Due: " + rawDue);
		}
		String quote = blank(input.get("quote"));
		if (quote != null) {
			lines.add("\"" + quote + "\"");
		}
		Map<String, Object> task = new LinkedHashMap<>();
		task.put("title", title);
		if (!lines.isEmpty()) {
			task.put("description", String.join("\n", lines));
		}
		if (due != null) {
			task.put("due", due);
		}
		String urgency = lower(input.get("urgency"));
		if (urgency != null && PRIORITIES.contains(urgency)) {
			task.put("priority", urgency);
		}
		if (link != null) {
			task.put("linkedResources", List.of(link));
		}
		result.put("task", saveWork(user, task));
		return result;
	}

	/** Category names from a list or a comma separated string, trimmed and without repeats. */
	static List<String> parseCategories(Object value) {
		List<String> out = new ArrayList<>();
		List<?> raw = value instanceof List<?> l ? l : value == null ? List.of() : List.of(value.toString().split(","));
		for (Object o : raw) {
			String name = blank(o);
			if (name != null && !out.contains(name)) {
				out.add(name);
			}
		}
		return out;
	}

	/** The link a tracked ask keeps: the mail conversation id, or the Teams chat id. */
	static Map<String, Object> sourceLink(String source, String conversationId, String webLink, String subject) {
		if (conversationId == null) {
			return null;
		}
		if (source != null && !"email".equals(source) && !"teams".equals(source)) {
			throw new IllegalArgumentException("source must be email or teams");
		}
		boolean teams = "teams".equals(source);
		Map<String, Object> link = new LinkedHashMap<>();
		link.put("applicationName", teams ? TEAMS_APP : MAIL_APP);
		link.put("externalId", conversationId);
		link.put("displayName", subject != null ? subject : teams ? "Teams chat" : "Email");
		if (webLink != null && webLink.startsWith("https://")) {
			link.put("webUrl", webLink);
		}
		return link;
	}

	// ---- mapping

	@SuppressWarnings("unchecked")
	static Map<String, Object> mapTask(Map<String, Object> raw) {
		if (raw == null || raw.get("id") == null) {
			throw new IllegalStateException("Microsoft To Do returned no task");
		}
		String id = (String) raw.get("id");
		Map<String, Object> t = new LinkedHashMap<>();
		t.put("id", id);
		t.put("kind", "work");
		t.put("title", str(raw.get("title")));
		String description = bodyText(raw);
		if (description != null && !description.isBlank()) {
			t.put("description", description);
		}
		String status = fromGraphStatus(str(raw.get("status")));
		t.put("status", status);
		t.put("priority", fromImportance(str(raw.get("importance"))));
		putIfNotNull(t, "due", fromGraphDate(raw.get("dueDateTime")));
		t.put("origin", "owner");
		t.put("state", "accepted");
		putIfNotNull(t, "createdAt", str(raw.get("createdDateTime")));
		putIfNotNull(t, "updatedAt", str(raw.get("lastModifiedDateTime")));
		putIfNotNull(t, "closedAt", dateTimeOf(raw.get("completedDateTime")));
		List<Map<String, Object>> steps = new ArrayList<>();
		if (raw.get("checklistItems") instanceof List<?> items) {
			for (Object item : items) {
				if (item instanceof Map<?, ?> m) {
					steps.add(mapStep(id, (Map<String, Object>) m));
				}
			}
		}
		List<Map<String, Object>> links = new ArrayList<>();
		if (raw.get("linkedResources") instanceof List<?> resources) {
			for (Object resource : resources) {
				if (resource instanceof Map<?, ?> r) {
					Map<String, Object> link = new LinkedHashMap<>();
					putIfNotNull(link, "app", str(r.get("applicationName")));
					putIfNotNull(link, "title", str(r.get("displayName")));
					putIfNotNull(link, "url", str(r.get("webUrl")));
					putIfNotNull(link, "externalId", str(r.get("externalId")));
					links.add(link);
				}
			}
		}
		t.put("links", links);
		List<String> categories = new ArrayList<>();
		if (raw.get("categories") instanceof List<?> names) {
			for (Object name : names) {
				if (name != null) {
					categories.add(name.toString());
				}
			}
		}
		t.put("categories", categories);
		List<Map<String, Object>> open = steps.stream().filter(s -> "open".equals(s.get("status"))).toList();
		t.put("steps", steps);
		t.put("stepCount", steps.size());
		t.put("openSteps", open);
		// To Do is personal, so every task is the owner's
		t.put("mine", true);
		t.put("needsYou", "active".equals(status));
		t.put("source", "microsoft");
		return t;
	}

	static Map<String, Object> mapStep(String taskId, Map<String, Object> item) {
		if (item == null || item.get("id") == null) {
			throw new IllegalStateException("Microsoft To Do returned no checklist item");
		}
		Map<String, Object> s = new LinkedHashMap<>();
		s.put("id", taskId + STEP_SEP + item.get("id"));
		s.put("taskId", taskId);
		s.put("text", str(item.get("displayName")));
		s.put("kind", "task");
		boolean checked = Boolean.TRUE.equals(item.get("isChecked"));
		s.put("status", checked ? "done" : "open");
		s.put("origin", "owner");
		putIfNotNull(s, "createdAt", str(item.get("createdDateTime")));
		if (checked) {
			putIfNotNull(s, "closedAt", str(item.get("checkedDateTime")));
		}
		return s;
	}

	static String toGraphStatus(String status) {
		return switch (status) {
		case "done" -> "completed";
		case "waiting", "blocked" -> "waitingOnOthers";
		default -> "notStarted";
		};
	}

	static String fromGraphStatus(String status) {
		if (status == null) {
			return "active";
		}
		return switch (status) {
		case "completed" -> "done";
		case "waitingOnOthers", "deferred" -> "waiting";
		default -> "active";
		};
	}

	static String toImportance(String priority) {
		if (priority == null) {
			return "normal";
		}
		return switch (priority) {
		case "high" -> "high";
		case "low" -> "low";
		default -> "normal";
		};
	}

	static String fromImportance(String importance) {
		if (importance == null) {
			return "medium";
		}
		return switch (importance) {
		case "high" -> "high";
		case "low" -> "low";
		default -> "medium";
		};
	}

	/** A due date as To Do keeps it: midnight UTC of that day. Null clears it. */
	static Map<String, Object> toGraphDate(String due) {
		if (due == null) {
			return null;
		}
		if (!ISO_DATE.matcher(due).matches()) {
			throw new IllegalArgumentException("due must be YYYY-MM-DD");
		}
		LocalDate.parse(due);
		Map<String, Object> d = new LinkedHashMap<>();
		d.put("dateTime", due + "T00:00:00");
		d.put("timeZone", "UTC");
		return d;
	}

	static String fromGraphDate(Object value) {
		String dateTime = dateTimeOf(value);
		return dateTime == null || dateTime.length() < 10 ? null : dateTime.substring(0, 10);
	}

	private static String dateTimeOf(Object value) {
		if (value instanceof Map<?, ?> m && m.get("dateTime") != null) {
			return m.get("dateTime").toString();
		}
		return null;
	}

	private static String bodyText(Map<String, Object> raw) {
		if (raw != null && raw.get("body") instanceof Map<?, ?> body && body.get("content") != null) {
			String content = body.get("content").toString();
			// tasks made in Outlook can carry an html body
			return "html".equalsIgnoreCase(String.valueOf(body.get("contentType")))
					? content.replaceAll("(?s)<[^>]*>", " ").replaceAll("[ \\t]+", " ").trim()
					: content;
		}
		return null;
	}

	private static int priorityRank(String priority) {
		return "high".equals(priority) ? 0 : "low".equals(priority) ? 2 : 1;
	}

	// ---- graph access

	/** The user's token and default list, with one retry when a cached list id went stale. */
	private static final class Graph {
		private final String token;
		private final String account;

		private Graph(String token, String account) {
			this.token = token;
			this.account = account;
		}

		<T> T call(java.util.function.Function<String, T> work) {
			String cached = DEFAULT_LISTS.get(this.account);
			if (cached != null) {
				try {
					return work.apply(cached);
				} catch (RuntimeException e) {
					// the list may be gone; look it up again once
					DEFAULT_LISTS.remove(this.account);
					String fresh = defaultList();
					if (fresh.equals(cached)) {
						throw e;
					}
					return work.apply(fresh);
				}
			}
			return work.apply(defaultList());
		}

		private String defaultList() {
			String listId = MicrosoftTodoHelper.defaultListId(this.token);
			if (listId == null) {
				throw new IllegalStateException("Microsoft To Do has no default Tasks list for this account");
			}
			DEFAULT_LISTS.put(this.account, listId);
			return listId;
		}
	}

	private static Graph graph(User user) {
		if (user == null) {
			throw new IllegalArgumentException("User is required");
		}
		if (!ConnectorScopeAccess.requestsAnyScope(AuthProvider.MICROSOFT, TASK_SCOPES)) {
			throw new IllegalStateException(
					"Microsoft To Do is not set up on this server: the Microsoft sign in does not ask for Tasks.ReadWrite");
		}
		String token;
		try {
			token = MicrosoftLoginUtils.getValidAccessToken(user);
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException(e.getMessage(), e);
		}
		String account = MicrosoftLoginUtils.getMicrosoftEmail(user);
		return new Graph(token, account == null ? token : account);
	}

	// ---- small helpers

	private static String require(String value, String name) {
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException(name + " is required");
		}
		return value;
	}

	private static String blank(Object value) {
		String s = str(value);
		return s == null || s.isBlank() ? null : s.trim();
	}

	private static String lower(Object value) {
		String s = blank(value);
		return s == null ? null : s.toLowerCase(Locale.ROOT);
	}

	private static String str(Object value) {
		return value == null ? null : value.toString();
	}

	private static void putIfNotNull(Map<String, Object> map, String key, Object value) {
		if (value != null) {
			map.put(key, value);
		}
	}
}
