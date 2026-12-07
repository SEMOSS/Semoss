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
package prerna.engine.logging;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.Writer;
import java.net.SocketTimeoutException;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.sablecc2.om.execptions.SemossModelEngineException;
import prerna.engine.api.IRDBMSEngine;
import prerna.logging.SemossLogUtils;
import prerna.om.Insight;
import prerna.security.SecretRedactor;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.usertracking.AuditSanitizer;
import prerna.reactor.ReactorFactory.UnknownReactorException;
import prerna.tcp.client.ResponseTimeoutException;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/** Stores app errors and model failure attempts with session actors for editor and owner dashboards. */
public final class ProjectErrorStore {
	static final String TABLE = "PROJECT_ERROR_EVENT";
	private static final Logger LOG = LogManager.getLogger(ProjectErrorStore.class);
	private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_$][A-Za-z0-9_.$]{0,127}");
	private static final Pattern CALL = Pattern.compile("([A-Za-z_$][A-Za-z0-9_.$]{0,127})[ \\t]*\\(");
	private static final Pattern REQUEST_ID = Pattern.compile("[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");
	private static final DateTimeFormatter EVENT_TIME = new DateTimeFormatterBuilder().appendInstant(3).toFormatter();
	private static final int PAGE_SIZE = 25;
	private static final int MAX_TRACE = 32768;
	private static final int MAX_PAYLOAD = 32768;
	private static final int MAX_PAGE = 1000;
	private static final AtomicLong DROPPED = new AtomicLong();
	private static final ThreadPoolExecutor WRITER = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
			new ArrayBlockingQueue<>(1024), task -> Thread.ofPlatform().daemon().name("semoss-project-errors").unstarted(task));

	private enum Category {
		UNKNOWN_REACTOR, INVALID_SYNTAX, WRONG_PARAMETER_TYPE, INVALID_PARAMETER_VALUE, NULL_POINTER,
		TIMEOUT, ACCESS, CANCELLED, DATABASE, IO, BROWSER, OTHER, RATE_LIMIT, PROVIDER_UNAVAILABLE, PROVIDER_ERROR, USAGE_LIMIT, USAGE_CHECK_UNAVAILABLE
	}

	private record ErrorType(Category category, String exception) {}
	private record Payload(String text, boolean truncated) {}
	private record Filter(String where, List<String> values) {}

	private ProjectErrorStore() {}

	private static final ThreadLocal<IdentityHashMap<Throwable, Boolean>> MODEL_FAILURES = new ThreadLocal<>();

	/** Keeps propagated failures from counting twice across nested model proxies. */
	public interface ModelCallScope extends AutoCloseable {
		@Override void close();
	}

	/** Opens one model invocation scope, shared with any nested targets. */
	public static ModelCallScope openModelCall() {
		if (MODEL_FAILURES.get() != null) {
			return () -> {};
		}
		MODEL_FAILURES.set(new IdentityHashMap<>());
		return MODEL_FAILURES::remove;
	}

	/** Records a failed model invocation even when there is no calling app. */
	public static void recordModel(Insight insight, User caller, String engineId, String operation, Throwable failure) {
		recordModel(insight, caller, engineId, operation, null, failure);
	}

	/** Includes an explicit room argument even when a model call has no Insight argument. */
	public static void recordModel(Insight insight, User caller, String engineId, String operation,
			String roomId, Throwable failure) {
		recordModel(insight, caller, engineId, operation, roomId, failure, null, "UNAVAILABLE");
	}

	/** Records a model failure with a request snapshot taken under the engine's tracking policy. */
	public static void recordModel(Insight insight, User caller, String engineId, String operation,
			String roomId, Throwable failure, String request, String payloadStatus) {
		try {
			var recorded = MODEL_FAILURES.get();
			var causes = new IdentityHashMap<Throwable, Boolean>();
			Throwable current = failure;
			while (current != null && causes.size() < 16 && causes.put(current, Boolean.TRUE) == null) {
				if (recorded != null && recorded.containsKey(current)) {
					return;
				}
				current = current.getCause();
			}
			if (recorded != null) {
				recorded.putAll(causes);
			}
			String status = "";
			String reason = "";
			ErrorType type = classify(failure, null, null);
			var seen = new IdentityHashMap<Throwable, Boolean>();
			Throwable cause = failure;
			while (cause != null && seen.size() < 16 && seen.put(cause, Boolean.TRUE) == null) {
				if (cause instanceof ModelUsageLimitException limit) {
					type = new ErrorType(limit.isUnavailable() ? Category.USAGE_CHECK_UNAVAILABLE : Category.USAGE_LIMIT,
							cause.getClass().getSimpleName());
				}
				if (cause instanceof SemossModelEngineException model
						&& model.getErrorResponse() instanceof AskErrorModelEngineResponse response) {
					status = Integer.toString(response.getCode());
					reason = identifier(response.getReason()) ? response.getReason() : "";
					Category category = response.getCode() == 429 ? Category.RATE_LIMIT
							: response.getCode() >= 500 ? Category.PROVIDER_UNAVAILABLE
							: response.getCode() == 401 || response.getCode() == 403 ? Category.ACCESS : Category.PROVIDER_ERROR;
					type = new ErrorType(category, cause.getClass().getSimpleName());
				}
				cause = cause.getCause();
			}
			// App errors are recorded at the Pixel boundary. Keep attempts scoped to
			// the engine so a recovered router attempt does not become an app failure.
			enqueue(insight, insight == null ? caller : insight.getUser(), null, engineId, operation, type,
					"ATTEMPT_FAILED", status, reason, roomId, failure,
					"CAPTURED".equals(payloadStatus) ? request : null,
					"NOT_TRACKED".equals(payloadStatus) ? null : modelResponseValue(failure), payloadStatus);
		} catch (RuntimeException e) {
			reportDrop(e);
		}
	}

	/** Captures errors thrown by a Pixel operation or returned as error metadata. */
	public static void recordPixel(Insight insight, String operation, String pixel, Throwable failure,
			Object returnedError, boolean stopped) {
		record(insight, operation, pixel, failure, returnedError, stopped, null);
	}

	/** Captures a parser or preprocessor failure before a reactor is selected. */
	public static void recordSyntax(Insight insight, String pixel, Throwable failure) {
		record(insight, null, pixel, failure, null, true, Category.INVALID_SYNTAX);
	}

	/** Captures a cancellation at the request boundary. */
	public static void recordCancellation(Insight insight) {
		record(insight, null, null, null, null, true, Category.CANCELLED);
	}

	/** Accepts an allowlisted client error type from an authenticated viewer of the scoped app. */
	public static boolean reportBrowser(Insight insight, String type) {
		String project = insight.getContextProjectId();
		User user = insight.getUser();
		if (project == null || user == null || !user.isLoggedIn() || !SecurityProjectUtils.userCanViewProject(user, project)) {
			throw new IllegalArgumentException("An accessible app context is required to report a browser error.");
		}
		String safeType = switch (type == null ? "" : type) {
		case "TypeError", "RangeError", "ReferenceError", "SyntaxError", "Error", "UnhandledRejection", "ResourceError" -> type;
		default -> throw new IllegalArgumentException("Unsupported browser error type.");
		};
		return enqueue(insight, insight.getUser(), project, null, "Browser", new ErrorType(Category.BROWSER, safeType), "BROWSER", "", "", null, null, null, null, "UNAVAILABLE");
	}

	private static void record(Insight insight, String operation, String pixel, Throwable failure, Object returnedError,
			boolean stopped, Category override) {
		if (insight == null || !AuditLogsDbUtils.isInitalized()) {
			return;
		}
		try {
			String project = insight.getContextProjectId();
			if (project == null) {
				project = insight.getProjectId();
			}
			if (project == null || project.isBlank()) {
				return;
			}
			ErrorType error = classify(failure, returnedError, override);
			// Operation names remain searchable metadata; diagnostic payloads are redacted and bounded below.
			if (failure instanceof UnknownReactorException unknown) {
				operation = unknown.getKeyword();
			}
			Matcher fallback = CALL.matcher(pixel == null ? "" : pixel.stripLeading());
			String name = identifier(operation) ? operation : fallback.lookingAt() ? fallback.group(1) : "Pixel";
			enqueue(insight, insight.getUser(), project, null, name, error, stopped ? "STOPPED" : "ERROR", "", "", null, failure,
					pixel, returnedError != null ? returnedError : responseValue(failure), "CAPTURED");
		} catch (RuntimeException e) {
			reportDrop(e);
		}
	}

	private static ErrorType classify(Throwable failure, Object returnedError, Category override) {
		if (override != null) {
			return new ErrorType(override, failure == null ? "PixelError" : simpleName(failure));
		}
		Throwable cause = failure;
		Throwable last = failure;
		Category category = Category.OTHER;
		var seen = new IdentityHashMap<Throwable, Boolean>();
		while (cause != null && seen.size() < 16 && seen.put(cause, Boolean.TRUE) == null) {
			Category candidate = categoryOf(cause);
			if (candidate != Category.OTHER || category == Category.OTHER) {
				category = candidate;
				last = cause;
			}
			cause = cause.getCause();
		}
		if ((category == Category.OTHER || category == Category.INVALID_PARAMETER_VALUE)
				&& (returnedError instanceof String || last != null)) {
			String message = returnedError instanceof String text ? text : last.getMessage();
			if (message != null) {
				String value = message.substring(0, Math.min(message.length(), 500)).toLowerCase(Locale.ROOT);
				if (value.contains("invalid type") || value.contains("wrong type") || value.contains("must be a number")
						|| value.contains("must be a string") || value.contains("must be a boolean")
						|| value.endsWith("require all values to be numeric or column names")) {
					category = Category.WRONG_PARAMETER_TYPE;
				} else if (value.startsWith("must define") || value.startsWith("missing required")
						|| value.startsWith("invalid parameter")) {
					category = Category.INVALID_PARAMETER_VALUE;
				}
			}
		}
		return new ErrorType(category, last == null ? "PixelError" : simpleName(last));
	}

	private static Category categoryOf(Throwable failure) {
		return switch (failure) {
		case UnknownReactorException ignored -> Category.UNKNOWN_REACTOR;
		case NumberFormatException ignored -> Category.INVALID_PARAMETER_VALUE;
		case ClassCastException ignored -> Category.WRONG_PARAMETER_TYPE;
		case IllegalArgumentException ignored -> Category.INVALID_PARAMETER_VALUE;
		case NullPointerException ignored -> Category.NULL_POINTER;
		case TimeoutException ignored -> Category.TIMEOUT;
		case ResponseTimeoutException ignored -> Category.TIMEOUT;
		case SocketTimeoutException ignored -> Category.TIMEOUT;
		case SQLTimeoutException ignored -> Category.TIMEOUT;
		case prerna.engine.impl.pipeline.EngineAccessRefusedException ignored -> Category.ACCESS;
		case SecurityException ignored -> Category.ACCESS;
		case IllegalAccessException ignored -> Category.ACCESS;
		case CancellationException ignored -> Category.CANCELLED;
		case InterruptedException ignored -> Category.CANCELLED;
		case SQLException ignored -> Category.DATABASE;
		case IOException ignored -> Category.IO;
		default -> Category.OTHER;
		};
	}

	private static String simpleName(Throwable failure) {
		String name = failure.getClass().getSimpleName();
		return identifier(name) ? name : "PixelError";
	}

	private static boolean identifier(String name) {
		return name != null && IDENTIFIER.matcher(name).matches();
	}

	private static boolean enqueue(Insight insight, User user, String project, String engineId, String operation,
			ErrorType type, String outcome, String providerStatus, String providerReason, String explicitRoomId, Throwable failure,
			Object request, Object response, String payloadStatus) {
		IRDBMSEngine db = database();
		if (db == null || (project != null && project.length() > 255) || (engineId != null && engineId.length() > 255)) {
			return false;
		}
		// Snapshot the actor before queueing. The worker does not own the request session.
		AccessToken login = user == null ? null : user.getPrimaryLoginToken();
		String actorId = login == null ? null : bounded(login.getId());
		String actorType = login == null || login.getProvider() == null ? null : login.getProvider().getLabel();
		String actorName = login == null ? null : bounded(login.getName());
		String actorEmail = login == null ? null : bounded(login.getEmail());
		String appId = insight == null ? project : insight.getContextProjectId();
		if ((appId == null || appId.isBlank()) && insight != null) {
			appId = insight.getProjectId();
		}
		String contextApp = bounded(appId);
		String roomId = bounded(explicitRoomId != null ? explicitRoomId : insight == null ? null : insight.getRoomId());
		String insightId = bounded(insight == null ? null : insight.getInsightId());
		// The web layer puts a hash here. Never persist ThreadStore's raw HTTP session ID.
		String sessionId = bounded(ThreadContext.get(SemossLogUtils.SESSION_ID));
		TraceWriter trace = new TraceWriter();
		if (failure != null) {
			failure.printStackTrace(new PrintWriter(trace));
		}
		String stackTrace = SecretRedactor.redactError(trace.text());
		Payload requestPayload = payload(request);
		Payload responsePayload = payload(response);
		String id = UUID.randomUUID().toString();
		Instant now = Instant.now();
		String day = now.atOffset(ZoneOffset.UTC).toLocalDate().toString();
		String requestId = ThreadContext.get(SemossLogUtils.REQUEST_ID);
		String reference = requestId != null && REQUEST_ID.matcher(requestId).matches() ? requestId : null;
		try {
			WRITER.execute(() -> {
				try {
					QueryExecutionUtility.executeUpdate(db, """
							INSERT INTO PROJECT_ERROR_EVENT
								(EVENT_ID, PROJECT_ID, OCCURRED_AT, ERROR_DAY, OPERATION_NAME, ERROR_CATEGORY,
								 ERROR_TYPE, OUTCOME, REQUEST_ID, USER_ID, USER_TYPE, USER_NAME, USER_EMAIL, ENGINE_ID, PROVIDER_STATUS, PROVIDER_REASON,
								 APP_ID, ROOM_ID, INSIGHT_ID, SESSION_ID, STACK_TRACE, TRACE_TRUNCATED,
								 REQUEST_TEXT, RESPONSE_TEXT, REQUEST_TRUNCATED, RESPONSE_TRUNCATED, PAYLOAD_STATUS)
							VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
							""", ps -> {
						ps.setQueryTimeout(3);
						ps.setString(1, id);
						ps.setString(2, project);
						ps.setString(3, EVENT_TIME.format(now));
						ps.setString(4, day);
						ps.setString(5, operation);
						ps.setString(6, type.category().name());
						ps.setString(7, type.exception());
						ps.setString(8, outcome);
						ps.setString(9, reference);
						ps.setString(10, actorId);
						ps.setString(11, actorType);
						ps.setString(12, actorName);
						ps.setString(13, actorEmail);
						ps.setString(14, engineId);
						ps.setString(15, providerStatus);
						ps.setString(16, providerReason);
						ps.setString(17, contextApp);
						ps.setString(18, roomId);
						ps.setString(19, insightId);
						ps.setString(20, sessionId);
						ps.setString(21, stackTrace);
						ps.setInt(22, trace.truncated ? 1 : 0);
						ps.setString(23, requestPayload.text());
						ps.setString(24, responsePayload.text());
						ps.setInt(25, requestPayload.truncated() ? 1 : 0);
						ps.setInt(26, responsePayload.truncated() ? 1 : 0);
						ps.setString(27, payloadStatus);
					});
				} catch (Exception e) {
					reportDrop(e);
				}
			});
			return true;
		} catch (RejectedExecutionException e) {
			reportDrop(e);
			return false;
		}
	}

	private static Object modelResponseValue(Throwable failure) {
		var seen = new IdentityHashMap<Throwable, Boolean>();
		Throwable cause = failure;
		while (cause != null && seen.size() < 8 && seen.put(cause, Boolean.TRUE) == null) {
			if (cause instanceof SemossModelEngineException model && model.getErrorResponse() != null) {
				return model.getErrorResponse().toMap();
			}
			cause = cause.getCause();
		}
		return responseValue(failure);
	}

	private static Object responseValue(Throwable failure) {
		if (failure == null) return null;
		if (failure instanceof SemossPixelException pixel && pixel.getNoun() != null) {
			return pixel.getNoun().getValue();
		}
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("type", simpleName(failure));
		result.put("message", failure.getMessage());
		List<Map<String, Object>> causes = new ArrayList<>();
		var seen = new IdentityHashMap<Throwable, Boolean>();
		seen.put(failure, Boolean.TRUE);
		Throwable cause = failure.getCause();
		while (cause != null && seen.size() < 8 && seen.put(cause, Boolean.TRUE) == null) {
			Map<String, Object> item = new LinkedHashMap<>();
			item.put("type", simpleName(cause));
			item.put("message", cause.getMessage());
			causes.add(item);
			cause = cause.getCause();
		}
		if (!causes.isEmpty()) result.put("causes", causes);
		return result;
	}

	private static Payload payload(Object value) {
		if (value == null) return new Payload("", false);
		try {
			String text = value instanceof String string ? string : AuditSanitizer.toSanitizedJson(value);
			// Redact before cutting so a secret spanning the cut cannot leave a visible prefix.
			text = Objects.toString(SecretRedactor.redactError(text), "");
			return new Payload(text.substring(0, Math.min(text.length(), MAX_PAYLOAD)), text.length() > MAX_PAYLOAD);
		} catch (RuntimeException failure) {
			LOG.debug("Unable to capture error payload ({})", failure.getClass().getSimpleName());
			return new Payload("", false);
		}
	}

	private static String bounded(String value) {
		return value == null ? null : value.substring(0, Math.min(value.length(), 255));
	}

	private static void reportDrop(Exception e) {
		long dropped = DROPPED.incrementAndGet();
		if ((dropped & (dropped - 1)) == 0) {
			LOG.warn("Project error events dropped since startup: {} ({})", dropped, e.getClass().getSimpleName());
		}
	}

	/** Returns one newest-first page with totals and error-type counts for the selected filters. */
	public static Map<String, Object> read(User user, String project, String category, String range, String search,
			String outcome, int page) throws Exception {
		return read(user, project, category, range, search, outcome, page, null, null);
	}

	/** Reads app errors filtered by an optional session user identity. */
	public static Map<String, Object> read(User user, String project, String category, String range, String search,
			String outcome, int page, String userId, String userType) throws Exception {
		authorize(user, project, false);
		return readResource(project, false, category, range, search, outcome, page, userId, userType);
	}

	/** Reads model failure attempts for engine editors and owners. */
	public static Map<String, Object> readEngine(User user, String engine, String category, String range,
			String search, String outcome, int page) throws Exception {
		return readEngine(user, engine, category, range, search, outcome, page, null, null);
	}

	/** Reads model errors filtered by an optional session user identity. */
	public static Map<String, Object> readEngine(User user, String engine, String category, String range,
			String search, String outcome, int page, String userId, String userType) throws Exception {
		authorize(user, engine, true);
		return readResource(engine, true, category, range, search, outcome, page, userId, userType);
	}

	private static void authorize(User user, String resource, boolean engine) {
		if (resource == null || resource.isBlank() || resource.length() > 255 || user == null
				|| !(engine ? SecurityEngineUtils.userCanEditEngine(user, resource)
						: SecurityProjectUtils.userCanEditProject(user, resource))) {
			throw new IllegalArgumentException("Editor or owner access is required to view resource errors.");
		}
	}

	/** Loads diagnostic context only for an event belonging to the authorized resource. */
	public static Map<String, Object> readDetail(User user, String resource, boolean engine, String eventId) throws Exception {
		authorize(user, resource, engine);
		if (eventId == null || !REQUEST_ID.matcher(eventId).matches()) {
			throw new IllegalArgumentException("Invalid error event ID.");
		}
		IRDBMSEngine db = database();
		if (db == null) {
			throw new IllegalStateException("Error storage is unavailable.");
		}
		String sql = "SELECT COALESCE(APP_ID, PROJECT_ID) AS APP_ID, ROOM_ID, INSIGHT_ID, STACK_TRACE, TRACE_TRUNCATED, REQUEST_TEXT, RESPONSE_TEXT, REQUEST_TRUNCATED, RESPONSE_TRUNCATED, PAYLOAD_STATUS FROM PROJECT_ERROR_EVENT WHERE "
				+ (engine ? "ENGINE_ID" : "PROJECT_ID") + " = ? AND EVENT_ID = ?";
		var rows = QueryExecutionUtility.queryList(db, sql, ps -> {
			ps.setQueryTimeout(5);
			ps.setString(1, resource);
			ps.setString(2, eventId);
		}, rs -> {
			Map<String, Object> detail = new LinkedHashMap<>();
			detail.put("id", eventId);
			for (String[] field : List.of(new String[]{"appId", "APP_ID"}, new String[]{"roomId", "ROOM_ID"},
					new String[]{"insightId", "INSIGHT_ID"},
					new String[]{"requestText", "REQUEST_TEXT"}, new String[]{"responseText", "RESPONSE_TEXT"},
					new String[]{"stackTrace", "STACK_TRACE"})) {
				detail.put(field[0], Objects.toString(rs.getString(field[1]), ""));
			}
			detail.put("stackTraceTruncated", rs.getInt("TRACE_TRUNCATED") == 1);
			detail.put("requestTruncated", rs.getInt("REQUEST_TRUNCATED") == 1);
			detail.put("responseTruncated", rs.getInt("RESPONSE_TRUNCATED") == 1);
			detail.put("payloadStatus", Objects.toString(rs.getString("PAYLOAD_STATUS"), "LEGACY"));
			return detail;
		});
		if (rows.isEmpty()) {
			throw new IllegalArgumentException("Error event not found in this resource.");
		}
		return rows.getFirst();
	}

	/** Bounds stack rendering before enqueueing, including causes and suppressed exceptions. */
	private static final class TraceWriter extends Writer {
		private final StringBuilder buffer = new StringBuilder();
		private boolean truncated;

		@Override
		public void write(char[] chars, int offset, int length) {
			int remaining = MAX_TRACE - buffer.length();
			buffer.append(chars, offset, Math.min(remaining, length));
			truncated |= length > remaining;
		}
		@Override
		public void flush() {}

		@Override
		public void close() {}

		private String text() {
			// Discard a cut-off final line before redaction, which may contain part of a secret.
			int newline = buffer.lastIndexOf("\n");
			return truncated ? (newline < 0 ? "" : buffer.substring(0, newline)) : buffer.toString();
		}
	}

	private static Map<String, Object> readResource(String resource, boolean engine, String category, String range,
			String search, String outcome, int page, String userId, String userType) throws Exception {
		if (page < 0 || page > MAX_PAGE) {
			throw new IllegalArgumentException("Invalid page.");
		}
		Filter baseFilter = filter(resource, engine, category, range, search, outcome);
		Filter filter = baseFilter;
		if (userId != null || userType != null) {
			if (userId == null || userId.isBlank() || userId.length() > 255
					|| userType == null || userType.isBlank() || userType.length() > 255) {
				throw new IllegalArgumentException("User ID and login type must be supplied together.");
			}
			List<String> values = new ArrayList<>(baseFilter.values());
			values.add(userId);
			values.add(userType);
			filter = new Filter(baseFilter.where() + " AND USER_ID = ? AND USER_TYPE = ?", values);
		}
		final Filter selectedFilter = filter;
		IRDBMSEngine db = database();
		if (db == null) {
			return Map.of("available", false, "events", List.of(), "types", List.of(), "total", 0, "stopped", 0,
					"hasNext", false, "users", List.of());
		}
		String pageSql = db.getQueryUtil().addLimitOffsetToQuery(new StringBuilder("""
				SELECT EVENT_ID, OCCURRED_AT, OPERATION_NAME, ERROR_CATEGORY, ERROR_TYPE, OUTCOME, REQUEST_ID, USER_ID, USER_TYPE, USER_NAME, USER_EMAIL, ENGINE_ID, PROVIDER_STATUS, PROVIDER_REASON
				FROM PROJECT_ERROR_EVENT
				""" + filter.where() + " ORDER BY OCCURRED_AT DESC, EVENT_ID DESC"),
				PAGE_SIZE + 1L, (long) PAGE_SIZE * page).toString();
		var events = QueryExecutionUtility.queryList(db, pageSql, ps -> bind(ps, selectedFilter), rs -> {
			Map<String, Object> event = new LinkedHashMap<>();
			event.put("id", rs.getString("EVENT_ID"));
			event.put("when", rs.getString("OCCURRED_AT"));
			event.put("operation", rs.getString("OPERATION_NAME"));
			event.put("category", rs.getString("ERROR_CATEGORY"));
			event.put("errorType", rs.getString("ERROR_TYPE"));
			event.put("outcome", rs.getString("OUTCOME"));
			for (String[] field : List.of(new String[]{"requestId", "REQUEST_ID"}, new String[]{"userId", "USER_ID"},
					new String[]{"userType", "USER_TYPE"}, new String[]{"userName", "USER_NAME"},
					new String[]{"userEmail", "USER_EMAIL"}, new String[]{"engineId", "ENGINE_ID"},
					new String[]{"providerStatus", "PROVIDER_STATUS"}, new String[]{"providerReason", "PROVIDER_REASON"})) {
				event.put(field[0], Objects.toString(rs.getString(field[1]), ""));
			}
			return event;
		});
		var totals = QueryExecutionUtility.queryList(db, """
				SELECT COUNT(*) AS TOTAL_ERRORS, SUM(CASE WHEN OUTCOME = 'STOPPED' THEN 1 ELSE 0 END) AS STOPPED_ERRORS
				FROM PROJECT_ERROR_EVENT
				""" + filter.where(), ps -> bind(ps, selectedFilter), rs -> Map.of("total", rs.getLong("TOTAL_ERRORS"),
						"stopped", rs.getLong("STOPPED_ERRORS"))).getFirst();
		var types = QueryExecutionUtility.queryList(db, """
				SELECT ERROR_TYPE, COUNT(*) AS ERROR_COUNT FROM PROJECT_ERROR_EVENT
				""" + filter.where() + " GROUP BY ERROR_TYPE ORDER BY ERROR_COUNT DESC, ERROR_TYPE ASC",
				ps -> bind(ps, selectedFilter),
				rs -> Map.of("errorType", rs.getString("ERROR_TYPE"), "count", rs.getLong("ERROR_COUNT")));
		var users = QueryExecutionUtility.queryList(db, """
				SELECT DISTINCT USER_ID, USER_TYPE FROM PROJECT_ERROR_EVENT
				""" + baseFilter.where() + " AND USER_ID IS NOT NULL AND USER_TYPE IS NOT NULL"
				+ " ORDER BY USER_ID, USER_TYPE", ps -> bind(ps, baseFilter),
				rs -> Map.of("userId", rs.getString("USER_ID"), "userType", rs.getString("USER_TYPE")));
		boolean hasNext = events.size() > PAGE_SIZE;
		return Map.of("available", true, "events", hasNext ? events.subList(0, PAGE_SIZE) : events, "types", types,
				"total", totals.get("total"), "stopped", totals.get("stopped"), "hasNext", hasNext && page < MAX_PAGE, "users", users);
	}

	private static Filter filter(String project, boolean engine, String category, String range, String search, String outcome) {
		StringBuilder sql = new StringBuilder(engine ? " WHERE ENGINE_ID = ?" : " WHERE PROJECT_ID = ?");
		List<String> args = new ArrayList<>();
		args.add(project);
		if (category != null && !"ALL".equals(category)) {
			sql.append(" AND ERROR_CATEGORY = ?");
			args.add(Category.valueOf(category).name());
		}
		int days = switch (range == null ? "ALL" : range) {
		case "ALL" -> 0;
		case "TODAY" -> 1;
		case "WEEK" -> 7;
		case "FORTNIGHT" -> 14;
		default -> throw new IllegalArgumentException("Invalid date range.");
		};
		if (days > 0) {
			sql.append(" AND ERROR_DAY >= ?");
			args.add(LocalDate.now(ZoneOffset.UTC).minusDays(days - 1L).toString());
		}
		if (outcome != null && !"ALL".equals(outcome)) {
			if (!List.of("ERROR", "STOPPED", "BROWSER", "ATTEMPT_FAILED").contains(outcome)) {
				throw new IllegalArgumentException("Invalid outcome.");
			}
			sql.append(" AND OUTCOME = ?");
			args.add(outcome);
		}
		if (search != null && !search.isBlank()) {
			if (search.length() > 100) {
				throw new IllegalArgumentException("Search must be 100 characters or fewer.");
			}
			String pattern = "%" + search.strip().toLowerCase(Locale.ROOT).replace("!", "!!")
					.replace("%", "!%").replace("_", "!_") + "%";
			sql.append(" AND (LOWER(OPERATION_NAME) LIKE ? ESCAPE '!' OR LOWER(ERROR_TYPE) LIKE ? ESCAPE '!'"
					+ " OR LOWER(ERROR_CATEGORY) LIKE ? ESCAPE '!')");
			args.addAll(List.of(pattern, pattern, pattern));
		}
		return new Filter(sql.toString(), args);
	}

	private static void bind(PreparedStatement ps, Filter filter) throws SQLException {
		ps.setQueryTimeout(5);
		int index = 1;
		for (String arg : filter.values()) {
			ps.setString(index++, arg);
		}
	}

	private static IRDBMSEngine database() {
		return AuditLogsDbUtils.isInitalized() && SystemEngineRegistry.isAuditLogsDbLoaded()
				? SystemEngineRegistry.getAuditLogsDb() : null;
	}
}
