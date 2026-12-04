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

import prerna.auth.User;
import prerna.auth.AccessToken;
import java.util.LinkedHashMap;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.logging.SemossLogUtils;
import prerna.om.Insight;
import prerna.reactor.ReactorFactory.UnknownReactorException;
import prerna.tcp.client.ResponseTimeoutException;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/** Stores app-scoped occurrences and session actors for the owner error dashboard. */
public final class ProjectErrorStore {
	static final String TABLE = "PROJECT_ERROR_EVENT";
	private static final Logger LOG = LogManager.getLogger(ProjectErrorStore.class);
	private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z_$][A-Za-z0-9_.$]{0,127}");
	private static final Pattern CALL = Pattern.compile("([A-Za-z_$][A-Za-z0-9_.$]{0,127})[ \\t]*\\(");
	private static final Pattern REQUEST_ID = Pattern.compile("[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");
	private static final DateTimeFormatter EVENT_TIME = new DateTimeFormatterBuilder().appendInstant(3).toFormatter();
	private static final int PAGE_SIZE = 25;
	private static final int MAX_PAGE = 1000;
	private static final AtomicLong DROPPED = new AtomicLong();
	private static final ThreadPoolExecutor WRITER = new ThreadPoolExecutor(0, 1, 15, TimeUnit.SECONDS,
			new ArrayBlockingQueue<>(1024), task -> Thread.ofPlatform().daemon().name("semoss-project-errors").unstarted(task));

	private enum Category {
		UNKNOWN_REACTOR, INVALID_SYNTAX, WRONG_PARAMETER_TYPE, INVALID_PARAMETER_VALUE, NULL_POINTER,
		TIMEOUT, ACCESS, CANCELLED, DATABASE, IO, BROWSER, OTHER
	}

	private record ErrorType(Category category, String exception) {}
	private record Filter(String where, List<String> values) {}

	private ProjectErrorStore() {}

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
		return enqueue(insight.getUser(), project, "Browser", new ErrorType(Category.BROWSER, safeType), "BROWSER");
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
			// Only store an operation identifier. Pixel text, arguments and error payloads
			// may contain credentials or project data.
			if (failure instanceof UnknownReactorException unknown) {
				operation = unknown.getKeyword();
			}
			Matcher fallback = CALL.matcher(pixel == null ? "" : pixel.stripLeading());
			String name = identifier(operation) ? operation : fallback.lookingAt() ? fallback.group(1) : "Pixel";
			enqueue(insight.getUser(), project, name, error, stopped ? "STOPPED" : "ERROR");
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

	private static boolean enqueue(User user, String project, String operation, ErrorType type, String outcome) {
		IRDBMSEngine db = database();
		if (db == null || project.length() > 255) {
			return false;
		}
		// Snapshot the actor before queueing. The worker does not own the request session.
		AccessToken login = user == null ? null : user.getPrimaryLoginToken();
		String actorId = login == null ? null : bounded(login.getId());
		String actorType = login == null || login.getProvider() == null ? null : login.getProvider().getLabel();
		String actorName = login == null ? null : bounded(login.getName());
		String actorEmail = login == null ? null : bounded(login.getEmail());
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
								 ERROR_TYPE, OUTCOME, REQUEST_ID, USER_ID, USER_TYPE, USER_NAME, USER_EMAIL)
							VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
		if (project == null || project.isBlank() || project.length() > 255 || user == null
				|| !SecurityProjectUtils.userIsOwner(user, project)) {
			throw new IllegalArgumentException("Project ownership is required to view app errors.");
		}
		if (page < 0 || page > MAX_PAGE) {
			throw new IllegalArgumentException("Invalid page.");
		}
		Filter filter = filter(project, category, range, search, outcome);
		IRDBMSEngine db = database();
		if (db == null) {
			return Map.of("available", false, "events", List.of(), "types", List.of(), "total", 0, "stopped", 0,
					"hasNext", false);
		}
		String pageSql = db.getQueryUtil().addLimitOffsetToQuery(new StringBuilder("""
				SELECT EVENT_ID, OCCURRED_AT, OPERATION_NAME, ERROR_CATEGORY, ERROR_TYPE, OUTCOME, REQUEST_ID, USER_ID, USER_TYPE, USER_NAME, USER_EMAIL
				FROM PROJECT_ERROR_EVENT
				""" + filter.where() + " ORDER BY OCCURRED_AT DESC, EVENT_ID DESC"),
				PAGE_SIZE + 1L, (long) PAGE_SIZE * page).toString();
		var events = QueryExecutionUtility.queryList(db, pageSql, ps -> bind(ps, filter), rs -> {
			Map<String, Object> event = new LinkedHashMap<>();
			event.put("id", rs.getString("EVENT_ID"));
			event.put("when", rs.getString("OCCURRED_AT"));
			event.put("operation", rs.getString("OPERATION_NAME"));
			event.put("category", rs.getString("ERROR_CATEGORY"));
			event.put("errorType", rs.getString("ERROR_TYPE"));
			event.put("outcome", rs.getString("OUTCOME"));
			for (String[] field : List.of(new String[]{"requestId", "REQUEST_ID"}, new String[]{"userId", "USER_ID"},
					new String[]{"userType", "USER_TYPE"}, new String[]{"userName", "USER_NAME"},
					new String[]{"userEmail", "USER_EMAIL"})) {
				event.put(field[0], Objects.toString(rs.getString(field[1]), ""));
			}
			return event;
		});
		var totals = QueryExecutionUtility.queryList(db, """
				SELECT COUNT(*) AS TOTAL_ERRORS, SUM(CASE WHEN OUTCOME = 'STOPPED' THEN 1 ELSE 0 END) AS STOPPED_ERRORS
				FROM PROJECT_ERROR_EVENT
				""" + filter.where(), ps -> bind(ps, filter), rs -> Map.of("total", rs.getLong("TOTAL_ERRORS"),
						"stopped", rs.getLong("STOPPED_ERRORS"))).getFirst();
		var types = QueryExecutionUtility.queryList(db, """
				SELECT ERROR_TYPE, COUNT(*) AS ERROR_COUNT FROM PROJECT_ERROR_EVENT
				""" + filter.where() + " GROUP BY ERROR_TYPE ORDER BY ERROR_COUNT DESC, ERROR_TYPE ASC",
				ps -> bind(ps, filter),
				rs -> Map.of("errorType", rs.getString("ERROR_TYPE"), "count", rs.getLong("ERROR_COUNT")));
		boolean hasNext = events.size() > PAGE_SIZE;
		return Map.of("available", true, "events", hasNext ? events.subList(0, PAGE_SIZE) : events, "types", types,
				"total", totals.get("total"), "stopped", totals.get("stopped"), "hasNext", hasNext && page < MAX_PAGE);
	}

	private static Filter filter(String project, String category, String range, String search, String outcome) {
		StringBuilder sql = new StringBuilder(" WHERE PROJECT_ID = ?");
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
			if (!List.of("ERROR", "STOPPED", "BROWSER").contains(outcome)) {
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
