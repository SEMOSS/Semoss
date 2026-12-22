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
package prerna.io.connector.ms.todo;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.hc.core5.http.ContentType;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;

import prerna.io.connector.ConnectorGuards;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.security.HttpHelperUtility;

/**
 * Microsoft To Do calls through Graph for the signed in user (delegated Tasks.ReadWrite).
 * Works on raw Graph JSON maps; callers map them to their own shapes.
 */
public final class MicrosoftTodoHelper {

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().serializeNulls().create();
	private static final String LISTS = MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/v1.0/me/todo/lists";
	private static final String DEFAULT_LIST = "defaultList";
	private static final int MAX_PAGES = 20;

	private MicrosoftTodoHelper() {
	}

	/** All of the user's task lists. */
	public static List<Map<String, Object>> listLists(String token) {
		return readAll(LISTS, token, MAX_PAGES);
	}

	/** Id of the user's default "Tasks" list, or null when Graph has none. */
	public static String defaultListId(String token) {
		for (Map<String, Object> list : listLists(token)) {
			if (DEFAULT_LIST.equals(list.get("wellknownListName"))) {
				return (String) list.get("id");
			}
		}
		return null;
	}

	/**
	 * Tasks in a list with their checklist items.
	 *
	 * @param filter optional OData filter, e.g. status ne 'completed'
	 * @param max    stop after about this many tasks
	 */
	public static List<Map<String, Object>> listTasks(String token, String listId, String filter, int max) {
		String url = tasksPath(listId) + "?$expand=checklistItems,linkedResources&$top=100"
				+ (filter == null ? "" : "&$filter=" + encode(filter));
		List<Map<String, Object>> tasks = new ArrayList<>();
		for (int page = 0; url != null && page < MAX_PAGES && tasks.size() < max; page++) {
			Map<String, Object> response = readMap(get(url, token));
			tasks.addAll(values(response));
			url = nextLink(response);
		}
		return tasks;
	}

	/** One task with its checklist items. */
	public static Map<String, Object> getTask(String token, String listId, String taskId) {
		return readMap(get(taskPath(listId, taskId) + "?$expand=checklistItems,linkedResources", token));
	}

	public static Map<String, Object> createTask(String token, String listId, Map<String, Object> body) {
		return readMap(HttpHelperUtility.postRequestStringBody(tasksPath(listId), headers(token), GSON.toJson(body),
				ContentType.APPLICATION_JSON, null, null, null));
	}

	/** Sends only the fields in body; the rest stay as they are. */
	public static Map<String, Object> updateTask(String token, String listId, String taskId,
			Map<String, Object> body) {
		return readMap(HttpHelperUtility.patchRequestStringBody(taskPath(listId, taskId), headers(token),
				GSON.toJson(body), ContentType.APPLICATION_JSON, null, null, null));
	}

	public static void deleteTask(String token, String listId, String taskId) {
		HttpHelperUtility.deleteRequestStringBody(taskPath(listId, taskId), headers(token), null, null, null);
	}

	public static Map<String, Object> addChecklistItem(String token, String listId, String taskId, String text) {
		return readMap(HttpHelperUtility.postRequestStringBody(checklistPath(listId, taskId), headers(token),
				GSON.toJson(Map.of("displayName", text)), ContentType.APPLICATION_JSON, null, null, null));
	}

	public static Map<String, Object> updateChecklistItem(String token, String listId, String taskId, String itemId,
			Map<String, Object> body) {
		return readMap(HttpHelperUtility.patchRequestStringBody(checklistPath(listId, taskId) + "/" + encode(itemId),
				headers(token), GSON.toJson(body), ContentType.APPLICATION_JSON, null, null, null));
	}

	/** Links a task to something outside To Do, e.g. the mail it came from. */
	public static Map<String, Object> addLinkedResource(String token, String listId, String taskId,
			Map<String, Object> link) {
		return readMap(HttpHelperUtility.postRequestStringBody(taskPath(listId, taskId) + "/linkedResources",
				headers(token), GSON.toJson(link), ContentType.APPLICATION_JSON, null, null, null));
	}

	public static void deleteChecklistItem(String token, String listId, String taskId, String itemId) {
		HttpHelperUtility.deleteRequestStringBody(checklistPath(listId, taskId) + "/" + encode(itemId),
				headers(token), null, null, null);
	}

	/** The owner's Outlook color categories (name, preset color); shared with mail and calendar. */
	public static List<Map<String, Object>> listCategories(String token) {
		return readAll(MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/v1.0/me/outlook/masterCategories", token, 2);
	}

	private static String tasksPath(String listId) {
		return LISTS + "/" + encode(listId) + "/tasks";
	}

	private static String taskPath(String listId, String taskId) {
		return tasksPath(listId) + "/" + encode(taskId);
	}

	private static String checklistPath(String listId, String taskId) {
		return taskPath(listId, taskId) + "/checklistItems";
	}

	private static List<Map<String, Object>> readAll(String url, String token, int pages) {
		List<Map<String, Object>> all = new ArrayList<>();
		for (int page = 0; url != null && page < pages; page++) {
			Map<String, Object> response = readMap(get(url, token));
			all.addAll(values(response));
			url = nextLink(response);
		}
		return all;
	}

	private static String get(String url, String token) {
		// nextLinks come back from Graph and the request carries the token
		return HttpHelperUtility.getRequest(ConnectorGuards.requireUnder(url, MicrosoftTokenFiller.MS_GRAPH_BASE_API),
				headers(token), null, null, null);
	}

	private static Map<String, String> headers(String token) {
		return MicrosoftLoginUtils.getBearerHeader(token);
	}

	private static String nextLink(Map<String, Object> response) {
		Object next = response == null ? null : response.get("@odata.nextLink");
		return next == null ? null : next.toString();
	}

	@SuppressWarnings("unchecked")
	private static List<Map<String, Object>> values(Map<String, Object> response) {
		if (response == null || !(response.get("value") instanceof List)) {
			return new ArrayList<>();
		}
		return (List<Map<String, Object>>) response.get("value");
	}

	private static Map<String, Object> readMap(String response) {
		if (response == null || response.trim().isEmpty()) {
			return null;
		}
		return GSON.fromJson(response, new TypeToken<Map<String, Object>>() {
		}.getType());
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}
}
