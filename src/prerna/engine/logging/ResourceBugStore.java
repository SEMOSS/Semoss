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

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;

import org.apache.commons.codec.digest.DigestUtils;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/** Stores safe occurrences and reads grouped issues for an authorized catalog resource. */
public final class ResourceBugStore {

	enum Scope { ENGINE, PROJECT }

	static final String TABLE = "RESOURCE_BUG_OCCURRENCE";
	static final int PAGE_SIZE = 25;
	private static final int MAX_PAGE = 1000;
	private static final Set<String> CLASSIFICATIONS = Set.of("ALL", "CONFIRMED", "NEEDS_REVIEW", "OPERATIONAL");
	private static final String INSERT = """
			INSERT INTO RESOURCE_BUG_OCCURRENCE
				(OCCURRENCE_ID, RESOURCE_KIND, RESOURCE_ID, IMPACT_PROJECT_ID, FINGERPRINT, OPERATION_NAME,
				 REASON_CODE, CLASSIFICATION, OCCURRED_AT)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
			""";

	private ResourceBugStore() {
	}

	static void record(Scope scope, String id, String impact, String operation, ResourceBugDetector.Reason reason,
			String site) throws Exception {
		IRDBMSEngine db = database();
		if (db == null || !validId(id)) {
			return;
		}
		String fingerprint = DigestUtils.sha256Hex(scope.name() + "\n" + id + "\n" + operation + "\n"
				+ reason.name() + "\n" + site);
		QueryExecutionUtility.executeUpdate(db, INSERT, ps -> {
			ps.setQueryTimeout(2);
			ps.setString(1, UUID.randomUUID().toString());
			ps.setString(2, scope.name());
			ps.setString(3, id);
			ps.setString(4, validId(impact) ? impact : null);
			ps.setString(5, fingerprint);
			ps.setString(6, operation);
			ps.setString(7, reason.name());
			ps.setString(8, reason.classification());
			ps.setTimestamp(9, Timestamp.from(Instant.now()), utcCalendar());
		});
	}

	/** Checks permissions before returning availability information or reading an issue page. */
	public static Map<String, Object> read(User user, String kind, String id, String classification, String pageValue)
			throws Exception {
		Scope scope;
		int page;
		try {
			scope = Scope.valueOf(kind == null ? "" : kind);
			page = pageValue == null ? 0 : Integer.parseInt(pageValue);
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException("Use scope ENGINE or PROJECT and a numeric page.");
		}
		if (!validId(id) || page < 0 || page > MAX_PAGE
				|| classification == null || !CLASSIFICATIONS.contains(classification)) {
			throw new IllegalArgumentException("A valid resource ID, classification and page are required.");
		}
		if (user == null || !(SecurityAdminUtils.userIsAdmin(user) || (scope == Scope.ENGINE
				? SecurityEngineUtils.userIsOwner(user, id) : SecurityProjectUtils.userIsOwner(user, id)))) {
			throw new IllegalArgumentException("Only resource owners and administrators can view resource bugs.");
		}
		if (!ResourceBugDetector.isEnabled()) {
			return response("DISABLED", List.of(), false);
		}
		IRDBMSEngine db = database();
		if (db == null) {
			return response("UNAVAILABLE", List.of(), false);
		}
		return readPage(db, scope, id, classification, page);
	}

	static Map<String, Object> readPage(IRDBMSEngine db, Scope scope, String id, String classification, int page)
			throws Exception {
		String filter = scope == Scope.ENGINE ? "RESOURCE_KIND = 'ENGINE' AND RESOURCE_ID = ?"
				: "((RESOURCE_KIND = 'PROJECT' AND RESOURCE_ID = ?) OR IMPACT_PROJECT_ID = ?)";
		boolean all = "ALL".equals(classification);
		StringBuilder sql = new StringBuilder("""
				SELECT FINGERPRINT, RESOURCE_KIND, OPERATION_NAME, REASON_CODE, CLASSIFICATION,
				       MIN(OCCURRED_AT) AS FIRST_SEEN, MAX(OCCURRED_AT) AS LAST_SEEN,
				       COUNT(DISTINCT OCCURRENCE_ID) AS OCCURRENCES
				FROM RESOURCE_BUG_OCCURRENCE
				WHERE
				""");
		if (!all) {
			sql.append("CLASSIFICATION = ? AND ");
		}
		sql.append(filter).append("""

				GROUP BY FINGERPRINT, RESOURCE_KIND, OPERATION_NAME, REASON_CODE, CLASSIFICATION
				ORDER BY LAST_SEEN DESC, FINGERPRINT ASC, CLASSIFICATION ASC
				""");
		String query = db.getQueryUtil().addLimitOffsetToQuery(sql, PAGE_SIZE + 1L, (long) page * PAGE_SIZE).toString();
		List<Map<String, Object>> rows = QueryExecutionUtility.queryList(db, query, ps -> {
			ps.setQueryTimeout(5);
			int parameter = 1;
			if (!all) {
				ps.setString(parameter++, classification);
			}
			ps.setString(parameter++, id);
			if (scope == Scope.PROJECT) {
				ps.setString(parameter, id);
			}
		}, rs -> Map.of(
				"id", rs.getString("FINGERPRINT"),
				"operation", rs.getString("OPERATION_NAME"),
				"reason", rs.getString("REASON_CODE"),
				"classification", rs.getString("CLASSIFICATION"),
				"firstSeen", rs.getTimestamp("FIRST_SEEN", utcCalendar()).toInstant().toString(),
				"lastSeen", rs.getTimestamp("LAST_SEEN", utcCalendar()).toInstant().toString(),
				"occurrences", rs.getLong("OCCURRENCES"),
				"impact", scope == Scope.PROJECT && "ENGINE".equals(rs.getString("RESOURCE_KIND"))));
		boolean hasNext = rows.size() > PAGE_SIZE;
		return response("AVAILABLE", hasNext ? rows.subList(0, PAGE_SIZE) : rows, hasNext && page < MAX_PAGE);
	}

	private static boolean validId(String id) {
		return id != null && !id.isBlank() && id.length() <= 255;
	}

	private static Calendar utcCalendar() {
		return Calendar.getInstance(TimeZone.getTimeZone("UTC"));
	}

	private static IRDBMSEngine database() {
		return AuditLogsDbUtils.isInitalized() && SystemEngineRegistry.isAuditLogsDbLoaded()
				? SystemEngineRegistry.getAuditLogsDb() : null;
	}

	private static Map<String, Object> response(String status, List<Map<String, Object>> issues, boolean hasNext) {
		return Map.of("status", status, "issues", issues, "hasNext", hasNext);
	}
}
