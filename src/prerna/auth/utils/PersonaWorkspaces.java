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
package prerna.auth.utils;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.javatuples.Pair;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.collaboration.PersonaLimits;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * A shareable persona is a marked project in security. Its WORKSPACE.IS_ACTIVE
 * in the inference database already controls whether it can answer. Neither the
 * personal Collaboration Agent nor the owner's writing style is a persona here.
 */
public final class PersonaWorkspaces {

	private static final int BATCH_SIZE = 500;
	private static final String SAVE_STATE = "UPDATE WORKSPACE SET IS_ACTIVE = ?, DATE_UPDATED = ? WHERE WORKSPACE_ID = ?";
	private static final String UNAVAILABLE = "This persona is unavailable or is not yours to manage.";

	private PersonaWorkspaces() {
	}

	/** Reject a full account before allocating a project or any workspace resources. */
	public static void requireCapacity(User user) {
		int maxActive = PersonaLimits.maxActive();
		if (maxActive == PersonaLimits.UNLIMITED) {
			return;
		}
		try {
			QueryExecutionUtility.read(SystemEngineRegistry.getSecurityDb(), security -> {
				checkCapacity(security, User.getUserIdAndType(user), maxActive);
				return null;
			});
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Could not check the active persona limit", e);
		}
	}

	// The final check and the write share the account lock across servers. Lock
	// linked logins in a consistent order even when the primary login differs.
	static void lockAndCheckCapacity(Connection security, User user) throws Exception {
		List<Pair<String, String>> logins = lockAccounts(security, user);
		int maxActive = PersonaLimits.maxActive();
		if (maxActive != PersonaLimits.UNLIMITED) {
			checkCapacity(security, logins, maxActive);
		}
	}

	private static List<Pair<String, String>> lockAccounts(Connection security, User user) throws Exception {
		List<Pair<String, String>> logins = User.getUserIdAndType(user);
		Collections.sort(logins);
		Pair<String, String> primary = User.getPrimaryUserIdAndTypePair(user);
		for (Pair<String, String> login : logins) {
			if (!lockAccount(security, login) && primary.equals(login)) {
				throw new IllegalArgumentException("A registered account is required to manage personas.");
			}
		}
		return logins;
	}

	private static boolean lockAccount(Connection security, Pair<String, String> login) throws Exception {
		boolean sqlServer = SystemEngineRegistry.getSecurityDb().getQueryUtil().getDbType() == RdbmsTypeEnum.SQL_SERVER;
		String sql = sqlServer ? "SELECT ID FROM SMSS_USER WITH (UPDLOCK) WHERE ID = ? AND TYPE = ?"
				: "SELECT ID FROM SMSS_USER WHERE ID = ? AND TYPE = ? FOR UPDATE";
		return QueryExecutionUtility.queryOne(security, sql, ps -> {
			ps.setString(1, login.getValue0());
			ps.setString(2, login.getValue1());
		}, rs -> rs.getString(1)) != null;
	}

	private static void checkCapacity(Connection security, List<Pair<String, String>> logins, int maxActive)
			throws Exception {
		List<String> ids = personaIds(security, logins, true);
		if (ids.size() >= maxActive) {
			requireSlot(states(ids), maxActive);
		}
	}

	private static void requireSlot(Map<String, Boolean> states, int maxActive) {
		if (maxActive != PersonaLimits.UNLIMITED
				&& states.values().stream().filter(Boolean.TRUE::equals).count() >= maxActive) {
			throw new IllegalArgumentException("You can have up to " + maxActive
					+ (maxActive == 1 ? " active persona." : " active personas.")
					+ " Deactivate one before creating or reactivating another.");
		}
	}

	/** Change only the active flag. Keep the persona's files, configuration, shares and room links. */
	public static void setActive(User user, String projectId, boolean active) {
		if (!SecurityProjectUtils.userIsOwner(user, projectId)) {
			throw new IllegalArgumentException(UNAVAILABLE);
		}
		try {
			boolean changed = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), security -> {
				List<Pair<String, String>> logins = lockAccounts(security, user);
				Map<String, Boolean> current = states(personaIds(security, logins, true));
				Boolean wasActive = current.get(projectId);
				if (wasActive == null) {
					throw new IllegalArgumentException(UNAVAILABLE);
				}
				if (wasActive == active) {
					return false;
				}
				if (active) {
					requireSlot(current, PersonaLimits.maxActive());
				}
				int updated = QueryExecutionUtility.executeUpdate(SystemEngineRegistry.getModelInferenceLogsDb(),
						SAVE_STATE, ps -> {
							ps.setBoolean(1, active);
							ps.setTimestamp(2, Utility.getCurrentSqlTimestampUTC());
							ps.setString(3, projectId);
						});
				if (updated != 1) {
					throw new IllegalArgumentException(UNAVAILABLE);
				}
				return true;
			});
			if (changed) {
				UserAuditTrailUtils.recordWorkspaceLifecycle(user, AuditEventType.WORKSPACE_UPDATE, projectId, null,
						Map.of("isActive", active));
			}
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException("Could not change the persona's active status", e);
		}
	}

	/** Only named people can have access to personas. Exclude inactive ones before paging a catalog. */
	static Set<String> inactiveFor(User user) {
		if (!SystemEngineRegistry.isModelInferenceLogsDbLoaded() || user == null || user.getLogins().isEmpty()) {
			return Set.of();
		}
		try {
			List<String> ids = QueryExecutionUtility.read(SystemEngineRegistry.getSecurityDb(),
					security -> personaIds(security, User.getUserIdAndType(user), false));
			Map<String, Boolean> current = states(ids);
			ids.removeIf(id -> Boolean.TRUE.equals(current.get(id)));
			return new LinkedHashSet<>(ids);
		} catch (Exception e) {
			throw new IllegalStateException("Could not read active personas", e);
		}
	}

	// A hidden project still counts. A persona shared with a person, even as
	// another owner, does not count against that person's own allowance.
	private static List<String> personaIds(Connection security, List<Pair<String, String>> logins, boolean mine)
			throws Exception {
		String sql = "SELECT pp.PROJECTID FROM PROJECTPERMISSION pp "
				+ "JOIN PROJECTMETA m ON m.PROJECTID = pp.PROJECTID "
				+ (mine ? "JOIN PROJECT p ON p.PROJECTID = pp.PROJECTID AND p.CREATEDBY = pp.USERID "
						+ "AND p.CREATEDBYTYPE = pp.TYPE " : "")
				+ "WHERE m.METAKEY = ? AND pp.USERID = ? AND pp.TYPE = ?"
				+ (mine ? " AND pp.PERMISSION = ? AND (pp.ENDDATE IS NULL OR pp.ENDDATE > ?)"
						+ " ORDER BY CASE WHEN p.DATECREATED IS NULL THEN 1 ELSE 0 END, p.DATECREATED DESC, pp.PROJECTID" : "");
		Set<String> ids = new LinkedHashSet<>();
		for (Pair<String, String> login : logins) {
			ids.addAll(QueryExecutionUtility.queryList(security, sql, ps -> {
				ps.setString(1, SecurityProjectUtils.DIGITAL_TWIN_METAKEY);
				ps.setString(2, login.getValue0());
				ps.setString(3, login.getValue1());
				if (mine) {
					ps.setInt(4, AccessPermissionEnum.OWNER.getId());
					ps.setTimestamp(5, Utility.getCurrentSqlTimestampUTC());
				}
			}, rs -> rs.getString(1)));
		}
		return new ArrayList<>(ids);
	}

	/**
	 * At startup, keep each creator's newest active personas up to the configured
	 * limit. Raising or disabling the limit never reactivates an inactive persona.
	 *
	 * @return the number deactivated
	 */
	public static int enforceExistingLimit() throws Exception {
		int maxActive = PersonaLimits.maxActive();
		if (maxActive == PersonaLimits.UNLIMITED) {
			return 0;
		}
		List<Pair<String, String>> owners = QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(),
				"SELECT p.CREATEDBY, p.CREATEDBYTYPE FROM PROJECT p JOIN PROJECTMETA m ON p.PROJECTID = m.PROJECTID "
						+ "WHERE m.METAKEY = ? AND p.CREATEDBY IS NOT NULL AND p.CREATEDBYTYPE IS NOT NULL "
						+ "GROUP BY p.CREATEDBY, p.CREATEDBYTYPE HAVING COUNT(DISTINCT p.PROJECTID) > ?",
				ps -> {
					ps.setString(1, SecurityProjectUtils.DIGITAL_TWIN_METAKEY);
					ps.setInt(2, maxActive);
				}, rs -> Pair.with(rs.getString(1), rs.getString(2)));
		int changed = 0;
		for (Pair<String, String> owner : owners) {
			changed += QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), security -> {
				lockAccount(security, owner);
				List<String> ids = personaIds(security, List.of(owner), true);
				Map<String, Boolean> current = states(ids);
				List<String> extra = ids.stream().filter(id -> Boolean.TRUE.equals(current.get(id)))
						.skip(maxActive).toList();
				if (!extra.isEmpty()) {
					QueryExecutionUtility.executeBatch(SystemEngineRegistry.getModelInferenceLogsDb(), SAVE_STATE,
							extra, (ps, id) -> {
								ps.setBoolean(1, false);
								ps.setTimestamp(2, Utility.getCurrentSqlTimestampUTC());
								ps.setString(3, id);
							});
				}
				return extra.size();
			});
		}
		return changed;
	}

	// Read just the flags, in bounded batches, without loading prompts or resources.
	private static Map<String, Boolean> states(List<String> ids) throws Exception {
		Map<String, Boolean> result = new HashMap<>();
		for (int start = 0; start < ids.size(); start += BATCH_SIZE) {
			List<String> batch = ids.subList(start, Math.min(start + BATCH_SIZE, ids.size()));
			String sql = "SELECT WORKSPACE_ID, IS_ACTIVE FROM WORKSPACE WHERE WORKSPACE_ID IN ("
					+ String.join(",", Collections.nCopies(batch.size(), "?")) + ")";
			for (Pair<String, Boolean> row : QueryExecutionUtility.queryList(SystemEngineRegistry.getModelInferenceLogsDb(),
					sql, ps -> {
						for (int i = 0; i < batch.size(); i++) {
							ps.setString(i + 1, batch.get(i));
						}
					}, rs -> Pair.with(rs.getString(1), rs.getBoolean(2)))) {
				result.put(row.getValue0(), row.getValue1());
			}
		}
		return result;
	}
}
