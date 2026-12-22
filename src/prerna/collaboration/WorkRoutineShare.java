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

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.User;
import prerna.auth.utils.SecurityQueryUtils;

/**
 * A custom routine its owner offers to people they name. An offer is a row that points at the routine and holds no
 * copy of it: the person named reads the routine through the row and, when they add it, gets a routine of their own,
 * turned off, that runs as them and delivers only to them. Nothing links the two afterwards. Taking a person off,
 * deleting the routine or the sharer's data reset ends an offer; the routines people already made from it stay.
 */
public final class WorkRoutineShare {
	private static final Logger classLogger = LogManager.getLogger(WorkRoutineShare.class);

	static final int MAX_PEOPLE = 50;
	private static final String TABLE = "WORK_ROUTINE_SHARE";
	private static final String OF_ROUTINE = " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ROUTINE_ID = ?";
	private static final String GONE = "This routine is no longer shared with you";

	private WorkRoutineShare() { }

	// one offer, as its row holds it
	private record Offer(String ownerId, String ownerType, String routineId, String shareId, String recipientId,
			String recipientType, boolean documents, String sharedAt, String addedAt) {
		Pair<String, String> owner() {
			return Pair.with(ownerId, ownerType);
		}
	}

	// what of a shared routine a person can take, and how many of its skills, tools and agent they cannot
	private record Copy(Map<String, Object> settings, int leftOut) { }

	/**
	 * The people the owner's routine is shared with, oldest first, whether its reference documents go along, and the
	 * documents it has now.
	 */
	public static Map<String, Object> shares(User user, String routineId) {
		String id = routineIdOf(routineId);
		WorkCustomRoutine.requireStored(user, id);
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		List<Map<String, Object>> people = new ArrayList<>();
		boolean documents = false;
		for (Offer offer : CollaborationDbUtils.query("SELECT * FROM " + TABLE + OF_ROUTINE + " ORDER BY CREATED_AT",
				WorkRoutineShare::offer, owner.getValue0(), owner.getValue1(), id)) {
			documents = documents || offer.documents();
			// someone locked since they were named is still listed, so the owner can take them off
			Map<String, Object> account = SecurityQueryUtils.getUnlockedUser(offer.recipientId(),
					offer.recipientType());
			Map<String, Object> person = new LinkedHashMap<>();
			person.put("userId", offer.recipientId());
			person.put("userType", offer.recipientType());
			person.put("name", account == null ? offer.recipientId() : display(account));
			person.put("email", account == null ? null : account.get("email"));
			person.put("sharedAt", offer.sharedAt());
			people.add(person);
		}
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("documents", documents);
		result.put("documentNames", WorkRoutineDocuments.fileNames(user, id));
		result.put("people", people);
		return result;
	}

	/**
	 * Offers the owner's routine to more people. documents, when given, says whether its reference documents go
	 * along, for everyone it is shared with; with no people it only changes that.
	 */
	public static Map<String, Object> share(User user, String routineId, List<?> people, Boolean documents) {
		String id = routineIdOf(routineId);
		WorkCustomRoutine.requireStored(user, id);
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		Set<String> own = new HashSet<>();
		own.add(owner.getValue0() + "|" + owner.getValue1());
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			own.add(login.getValue0() + "|" + login.getValue1());
		}
		// the account as the server holds it, never the name or type the caller sent
		Map<String, Pair<String, String>> named = new LinkedHashMap<>();
		for (Pair<String, String> person : pairs(people)) {
			Map<String, Object> account = SecurityQueryUtils.getUnlockedUser(person.getValue0(), person.getValue1());
			if (account == null) {
				throw new IllegalArgumentException("Pick people who have an account here");
			}
			Pair<String, String> recipient = Pair.with(String.valueOf(account.get("id")),
					String.valueOf(account.get("type")));
			if (own.contains(recipient.getValue0() + "|" + recipient.getValue1())) {
				throw new IllegalArgumentException("This routine is already yours");
			}
			named.put(CollaborationDbUtils.deterministicId(owner.getValue0(), owner.getValue1(), id,
					recipient.getValue0(), recipient.getValue1()), recipient);
		}
		// a routine with no documents has none to include, whatever was asked
		Boolean include = documents == null ? null
				: documents && !WorkRoutineDocuments.fileNames(user, id).isEmpty();
		// the lock a delete of the routine takes, so an offer is never added to a routine that just went
		synchronized (CollaborationDbUtils.ownerLock(WorkCustomRoutine.ID, owner.getValue0(), owner.getValue1())) {
			WorkCustomRoutine.requireStored(user, id);
			CollaborationDbUtils.inTransaction(conn -> {
				List<Offer> current = CollaborationDbUtils.query(conn, "SELECT * FROM " + TABLE + OF_ROUTINE,
						WorkRoutineShare::offer, owner.getValue0(), owner.getValue1(), id);
				boolean withDocuments = include != null ? include : current.stream().anyMatch(Offer::documents);
				for (Offer offer : current) {
					named.remove(offer.shareId());
				}
				if (current.size() + named.size() > MAX_PEOPLE) {
					throw new IllegalArgumentException(
							"A routine can be shared with at most " + MAX_PEOPLE + " people");
				}
				for (Map.Entry<String, Pair<String, String>> person : named.entrySet()) {
					CollaborationDbUtils.update(conn, "INSERT INTO " + TABLE
							+ " (OWNER_ID, OWNER_TYPE, ROUTINE_ID, SHARE_ID, RECIPIENT_ID, RECIPIENT_TYPE, DOCUMENTS, "
							+ "CREATED_AT) VALUES (?, ?, ?, ?, ?, ?, ?, ?)", owner.getValue0(), owner.getValue1(), id,
							person.getKey(), person.getValue().getValue0(), person.getValue().getValue1(),
							withDocuments, CollaborationDbUtils.now());
				}
				if (include != null) {
					CollaborationDbUtils.update(conn, "UPDATE " + TABLE + " SET DOCUMENTS = ?" + OF_ROUTINE, include,
							owner.getValue0(), owner.getValue1(), id);
				}
			});
		}
		return shares(user, id);
	}

	/** Takes the owner's offer back from these people; the routines they already made from it stay theirs. */
	public static Map<String, Object> unshare(User user, String routineId, List<?> people) {
		String id = routineIdOf(routineId);
		WorkCustomRoutine.requireStored(user, id);
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		List<Pair<String, String>> named = pairs(people);
		CollaborationDbUtils.inTransaction(conn -> {
			for (Pair<String, String> person : named) {
				CollaborationDbUtils.update(conn,
						"DELETE FROM " + TABLE + OF_ROUTINE + " AND RECIPIENT_ID = ? AND RECIPIENT_TYPE = ?",
						owner.getValue0(), owner.getValue1(), id, person.getValue0(), person.getValue1());
			}
		});
		return shares(user, id);
	}

	/**
	 * The routines other people shared with the caller, newest first, each as it is now. Only what the caller needs to
	 * decide: nothing of the sharer's results, runs, mailbox or files, and no skill, tool or agent by name.
	 */
	public static List<Map<String, Object>> sharedWith(User user) {
		List<Pair<String, String>> logins = User.getUserIdAndType(user);
		List<Map<String, Object>> shared = new ArrayList<>();
		for (Offer offer : CollaborationDbUtils.query(
				"SELECT * FROM " + TABLE + " WHERE " + named(logins) + " ORDER BY CREATED_AT DESC",
				WorkRoutineShare::offer, params(logins))) {
			Map<String, Object> routine = WorkRoutine.stored(
					new WorkRoutine.Slot(WorkCustomRoutine.KIND, offer.owner(), offer.routineId()));
			Map<String, Object> sharer = SecurityQueryUtils.getUnlockedUser(offer.ownerId(), offer.ownerType());
			// an offer whose routine or sharer is gone is not one a person can take
			if (routine == null || sharer == null) {
				continue;
			}
			Map<String, Object> settings = WorkRoutine.settings(WorkCustomRoutine.KIND, routine);
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("shareId", offer.shareId());
			entry.put("sharedBy", display(sharer));
			for (String key : List.of("name", "prompt", "days", "time", "delivery")) {
				entry.put(key, settings.get(key));
			}
			entry.put("documents", offer.documents());
			entry.put("leftOut", copy(user, settings).leftOut());
			entry.put("sharedAt", offer.sharedAt());
			entry.put("addedAt", offer.addedAt());
			shared.add(entry);
		}
		return shared;
	}

	/**
	 * Saves a routine shared with the caller as one of their own: turned off, in their time zone, with only the
	 * skills, tools and agent they can already use, and with its reference documents when the sharer included them.
	 * The routine is kept even when its documents could not be copied.
	 */
	public static Map<String, Object> add(User user, String shareId, String timezone) {
		Offer offer = offerTo(user, shareId);
		Map<String, Object> routine = WorkRoutine.stored(
				new WorkRoutine.Slot(WorkCustomRoutine.KIND, offer.owner(), offer.routineId()));
		if (routine == null) {
			throw new IllegalArgumentException(GONE);
		}
		Copy copy = copy(user, WorkRoutine.settings(WorkCustomRoutine.KIND, routine));
		Map<String, Object> settings = copy.settings();
		if (timezone != null && !timezone.isBlank()) {
			settings.put("timezone", timezone.trim());
		}
		// turning it on is the person's own consent to background access, never the sharer's
		settings.put("enabled", false);
		Map<String, Object> saved = WorkCustomRoutine.save(user, null, settings);
		List<String> documents = List.of();
		boolean documentsError = false;
		if (offer.documents()) {
			try {
				documents = WorkRoutineDocuments.copyShared(offer.owner(), offer.routineId(), user,
						String.valueOf(saved.get("id")));
			} catch (IOException | RuntimeException e) {
				classLogger.warn("Could not copy the documents of shared routine {} to routine {}", offer.shareId(),
						saved.get("id"), e);
				documentsError = true;
			}
		}
		CollaborationDbUtils.update("UPDATE " + TABLE + " SET ADDED_AT = ? WHERE SHARE_ID = ?",
				CollaborationDbUtils.now(), offer.shareId());
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("routine", saved);
		result.put("leftOut", copy.leftOut());
		result.put("documents", documents);
		result.put("documentsError", documentsError);
		return result;
	}

	/** The caller takes an offer made to them off their list; a routine they already made from it stays. */
	public static void remove(User user, String shareId) {
		List<Pair<String, String>> logins = User.getUserIdAndType(user);
		CollaborationDbUtils.update("DELETE FROM " + TABLE + " WHERE SHARE_ID = ? AND " + named(logins),
				params(logins, text(shareId)));
	}

	/** Ends every offer of a routine that is being deleted. */
	static void deleteAll(Pair<String, String> owner, String routineId) {
		CollaborationDbUtils.update("DELETE FROM " + TABLE + OF_ROUTINE, owner.getValue0(), owner.getValue1(),
				routineId);
	}

	// the offer with this id, only when it names the caller
	private static Offer offerTo(User user, String shareId) {
		List<Pair<String, String>> logins = User.getUserIdAndType(user);
		Offer offer = CollaborationDbUtils.queryOne(
				"SELECT * FROM " + TABLE + " WHERE SHARE_ID = ? AND " + named(logins), WorkRoutineShare::offer,
				params(logins, text(shareId)));
		if (offer == null) {
			throw new IllegalArgumentException(GONE);
		}
		return offer;
	}

	// the task and schedule as they are; a skill, tool or agent only when this person can use it themselves
	private static Copy copy(User user, Map<String, Object> settings) {
		Map<String, Object> copy = new LinkedHashMap<>();
		for (String key : List.of("name", "prompt", "time", "days", "delivery")) {
			copy.put(key, settings.get(key));
		}
		List<?> skills = settings.get("skills") instanceof List<?> list ? list : List.of();
		List<String> usableSkills = CollaborationSkills.keepUsable(user, skills);
		List<?> tools = settings.get("tools") instanceof List<?> list ? list : List.of();
		List<Object> usableTools = new ArrayList<>();
		for (Object tool : tools) {
			if (tool instanceof Map<?, ?> ref && WorkCustomRoutine.canUseTool(user, ref)) {
				usableTools.add(ref);
			}
		}
		String agentId = text(settings.get("agentId"));
		boolean agentUsable = agentId.isEmpty() || WorkCustomRoutine.canUseAgent(user, agentId);
		copy.put("skills", usableSkills);
		copy.put("tools", usableTools);
		copy.put("agentId", agentUsable ? agentId : "");
		return new Copy(copy, skills.size() - usableSkills.size() + tools.size() - usableTools.size()
				+ (agentUsable ? 0 : 1));
	}

	private static Offer offer(ResultSet rs) throws SQLException {
		return new Offer(rs.getString("OWNER_ID"), rs.getString("OWNER_TYPE"), rs.getString("ROUTINE_ID"),
				rs.getString("SHARE_ID"), rs.getString("RECIPIENT_ID"), rs.getString("RECIPIENT_TYPE"),
				Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, "DOCUMENTS")),
				CollaborationDbUtils.getTimestamp(rs, "CREATED_AT"), CollaborationDbUtils.getTimestamp(rs, "ADDED_AT"));
	}

	// a person is named under one login and may be signed in with another, so a row naming any of theirs is theirs
	private static String named(List<Pair<String, String>> logins) {
		return "(" + String.join(" OR ",
				Collections.nCopies(logins.size(), "(RECIPIENT_ID = ? AND RECIPIENT_TYPE = ?)")) + ")";
	}

	private static Object[] params(List<Pair<String, String>> logins, Object... before) {
		List<Object> params = new ArrayList<>(List.of(before));
		for (Pair<String, String> login : logins) {
			params.add(login.getValue0());
			params.add(login.getValue1());
		}
		return params.toArray();
	}

	// each person as a user id with its login type, never the id alone
	private static List<Pair<String, String>> pairs(List<?> people) {
		List<Pair<String, String>> pairs = new ArrayList<>();
		if (people == null) {
			return pairs;
		}
		if (people.size() > MAX_PEOPLE) {
			throw new IllegalArgumentException("A routine can be shared with at most " + MAX_PEOPLE + " people");
		}
		for (Object person : people) {
			String userId = person instanceof Map<?, ?> map ? text(map.get("userId")) : "";
			String userType = person instanceof Map<?, ?> map ? text(map.get("userType")) : "";
			if (userId.isEmpty() || userType.isEmpty()) {
				throw new IllegalArgumentException("Each person needs a userId and a userType");
			}
			pairs.add(Pair.with(userId, userType));
		}
		return pairs;
	}

	private static String routineIdOf(String routineId) {
		if (routineId == null || routineId.isBlank()) {
			throw new IllegalArgumentException("routineId is required");
		}
		return routineId.trim();
	}

	private static String display(Map<String, Object> account) {
		for (String key : List.of("name", "email", "id")) {
			String value = text(account.get(key));
			if (!value.isEmpty()) {
				return value;
			}
		}
		return "Someone";
	}

	private static String text(Object value) {
		return value == null ? "" : String.valueOf(value).trim();
	}
}
