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

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;

// Brain people and accounts: BRAIN_PERSON with addresses, BRAIN_ACCOUNT
public final class BrainPeopleUtils {

	public static final Set<String> ACCOUNT_KINDS = Set.of("client", "internal", "other");

	private static final String PERSON_COLUMNS = "p.PERSON_ID, p.EMAIL_NORM, p.DISPLAY_NAME, p.JOB_TITLE, "
			+ "p.ACCOUNT_ID, p.RELATIONSHIP, p.IS_VIP, p.STRENGTH, p.LAST_CONTACT_AT, p.DEPARTMENT, p.FOLLOW_STATE, "
			+ "p.FOLLOW_REASON, a.COLOR";

	private static final String PERSON_FROM = " FROM BRAIN_PERSON p LEFT JOIN BRAIN_ACCOUNT a "
			+ "ON a.OWNER_ID = p.OWNER_ID AND a.OWNER_TYPE = p.OWNER_TYPE AND a.ACCOUNT_ID = p.ACCOUNT_ID";

	// marks a never-ingest person rule among the channel names
	private static final String NEVER = "never";

	private static final String ACCOUNT_COLUMNS = "ACCOUNT_ID, NAME, KIND, DOMAINS_JSON, COLOR";

	private BrainPeopleUtils() {

	}

	// ---- people ----

	public static Map<String, Object> listPeople(User user, String query, String accountId, String topicId,
			String relationship, String follow, int limit, int offset) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();

		StringBuilder where = new StringBuilder(" WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ?");
		List<Object> params = new ArrayList<>(List.of(ownerId, ownerType));
		if (query != null && !query.isBlank()) {
			String like = "%" + query.trim().toLowerCase() + "%";
			where.append(" AND (LOWER(p.DISPLAY_NAME) LIKE ? OR p.EMAIL_NORM LIKE ?)");
			params.addAll(List.of(like, like));
		}
		if (accountId != null) {
			where.append(" AND p.ACCOUNT_ID = ?");
			params.add(accountId);
		}
		if (relationship != null) {
			where.append(" AND p.RELATIONSHIP = ?");
			params.add(relationship);
		}
		// following includes VIPs
		if (BrainFollow.FOLLOWING.equals(follow)) {
			where.append(" AND (p.FOLLOW_STATE = ? OR p.IS_VIP = ?)");
			params.addAll(List.of(BrainFollow.FOLLOWING, true));
		} else if (follow != null) {
			where.append(" AND p.FOLLOW_STATE = ?");
			params.add(follow);
		}
		if (topicId != null) {
			where.append(" AND EXISTS (SELECT 1 FROM BRAIN_TOPIC_PERSON tp WHERE tp.OWNER_ID = p.OWNER_ID "
					+ "AND tp.OWNER_TYPE = p.OWNER_TYPE AND tp.PERSON_ID = p.PERSON_ID AND tp.TOPIC_ID = ? "
					+ "AND tp.STATE = ?)");
			params.addAll(List.of(topicId, BrainTopicUtils.MEMBER));
		}

		List<Map<String, Object>> items = CollaborationDbUtils.query(
				CollaborationDbUtils.page("SELECT " + PERSON_COLUMNS + PERSON_FROM + where
						+ " ORDER BY COALESCE(p.STRENGTH, 0) DESC, p.DISPLAY_NAME, p.PERSON_ID", limit, offset),
				BrainPeopleUtils::mapPerson, params.toArray());
		addCountsAndTopics(ownerId, ownerType, items);

		Map<String, Object> page = new LinkedHashMap<>();
		page.put("items", items);
		page.put("total", CollaborationDbUtils.count("SELECT COUNT(*)" + PERSON_FROM + where, params.toArray()));
		return page;
	}

	/**
	 * People to write to: the owner's own contacts first (every word of the query in
	 * the name or address, closest first), then the Microsoft directory. Automated
	 * senders are left out.
	 */
	public static List<Map<String, Object>> findPeople(User user, String query, int limit) {
		return findPeople(user, query, limit, true);
	}

	/** Search the signed-in user's Microsoft directory for compose recipients. */
	public static List<Map<String, Object>> searchMicrosoftRecipients(User user, String query) throws Exception {
		return BrainGraphHeaderSource.searchRecipientDirectory(user, query, 12);
	}

	static List<Map<String, Object>> findPeople(User user, String query, int limit, boolean includeDirectory) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		List<String> words = java.util.Arrays.stream(query.trim().toLowerCase().split("[\\s,;]+"))
				.filter(w -> !w.isEmpty()).limit(5).toList();
		if (words.isEmpty()) {
			return List.of();
		}
		StringBuilder where = new StringBuilder(
				" WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ? AND COALESCE(p.RELATIONSHIP, '') <> ?");
		List<Object> params = new ArrayList<>(List.of(owner.getValue0(), owner.getValue1(), BrainSenderTyping.AUTOMATED));
		for (String word : words) {
			where.append(" AND (LOWER(p.DISPLAY_NAME) LIKE ? OR p.EMAIL_NORM LIKE ?)");
			params.addAll(List.of("%" + word + "%", "%" + word + "%"));
		}
		List<Map<String, Object>> out = new ArrayList<>();
		Set<String> seen = new HashSet<>();
		for (Map<String, Object> person : CollaborationDbUtils.query(
				CollaborationDbUtils.page("SELECT " + PERSON_COLUMNS + PERSON_FROM + where
						+ " ORDER BY COALESCE(p.STRENGTH, 0) DESC, p.LAST_CONTACT_AT DESC, p.PERSON_ID", limit, 0),
				BrainPeopleUtils::mapPerson, params.toArray())) {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("name", person.get("name"));
			entry.put("email", person.get("email"));
			entry.put("title", person.get("title"));
			entry.put("department", person.get("department"));
			entry.put("relationship", person.get("relationship"));
			entry.put("lastContact", person.get("lastContact"));
			entry.put("source", "contacts");
			out.add(entry);
			seen.add(String.valueOf(person.get("email")));
		}
		if (includeDirectory && out.size() < limit) {
			for (Map<String, Object> person : BrainMailHeaderSource.current().searchDirectory(user, query, limit)) {
				if (out.size() < limit && seen.add(String.valueOf(person.get("email")))) {
					Map<String, Object> entry = new LinkedHashMap<>(person);
					entry.put("source", "directory");
					out.add(entry);
				}
			}
		}
		return out;
	}

	static Map<String, Object> getPerson(String ownerId, String ownerType, String personId) {
		Map<String, Object> person = CollaborationDbUtils.queryOne(
				"SELECT " + PERSON_COLUMNS + PERSON_FROM
						+ " WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ? AND p.PERSON_ID = ?",
				BrainPeopleUtils::mapPerson, ownerId, ownerType, personId);
		if (person == null) {
			throw new IllegalArgumentException("Person not found");
		}
		addCountsAndTopics(ownerId, ownerType, List.of(person));
		person.put("topicMembership", CollaborationDbUtils.query("SELECT TOPIC_ID, ROLE_LABEL, STATE "
				+ "FROM BRAIN_TOPIC_PERSON WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ? ORDER BY TOPIC_ID",
				rs -> {
					Map<String, Object> row = new LinkedHashMap<>();
					row.put("topicId", CollaborationDbUtils.getString(rs, "TOPIC_ID"));
					row.put("role", CollaborationDbUtils.getString(rs, "ROLE_LABEL"));
					row.put("state", CollaborationDbUtils.getString(rs, "STATE"));
					return row;
				}, ownerId, ownerType, personId));
		person.put("threadInclusion",
				CollaborationDbUtils.query("SELECT THREAD_ID, INCLUDED "
						+ "FROM BRAIN_THREAD_PARTICIPANT WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ? "
						+ "ORDER BY LAST_SEEN_AT DESC, THREAD_ID", rs -> {
							Map<String, Object> row = new LinkedHashMap<>();
							row.put("threadId", CollaborationDbUtils.getString(rs, "THREAD_ID"));
							row.put("included", !Boolean.FALSE.equals(CollaborationDbUtils.getBoolean(rs, "INCLUDED")));
							return row;
						}, ownerId, ownerType, personId));
		return person;
	}

	// partial Person: relationship, vip, accountId, neverIngest, channelScope; the
	// flags save only as rules
	@SuppressWarnings("unchecked")
	public static Map<String, Object> savePerson(User user, Map<String, Object> changes) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		String personId = CollaborationDbUtils.asString(changes.get("id"));
		if (personId == null) {
			throw new IllegalArgumentException("Person id is required");
		}
		Map<String, Object> current = getPerson(ownerId, ownerType, personId);
		requireAccount(ownerId, ownerType, CollaborationDbUtils.asString(changes.get("accountId")));
		Map<String, Object> scope = new LinkedHashMap<>((Map<String, Object>) current.get("channelScope"));
		if (changes.get("channelScope") instanceof Map<?, ?> wanted) {
			for (String channel : BrainRuleUtils.RULE_CHANNELS) {
				if (wanted.containsKey(channel)) {
					scope.put(channel, Boolean.parseBoolean(String.valueOf(wanted.get(channel))));
				}
			}
		}

		List<String> sets = new ArrayList<>();
		List<Object> params = new ArrayList<>();
		CollaborationDbUtils.setIfPresent(changes, "relationship", "RELATIONSHIP", sets, params);
		if (changes.containsKey("relationship")) {
			// the owner's choice; ranking and sender typing leave it alone
			CollaborationDbUtils.addSet(sets, params, "RELATIONSHIP_STATE", "confirmed");
		}
		CollaborationDbUtils.setIfPresent(changes, "accountId", "ACCOUNT_ID", sets, params);
		boolean vip = changes.containsKey("vip") && Boolean.parseBoolean(String.valueOf(changes.get("vip")));
		if (changes.containsKey("vip")) {
			CollaborationDbUtils.addSet(sets, params, "IS_VIP", vip);
		}
		// follow: following, declined (not suggested again), or null; a VIP is always
		// followed
		if (changes.containsKey("follow") || vip) {
			String follow = vip ? BrainFollow.FOLLOWING : CollaborationDbUtils.asString(changes.get("follow"));
			if (follow != null && !BrainFollow.STATES.contains(follow)) {
				throw new IllegalArgumentException("follow must be one of " + BrainFollow.STATES);
			}
			CollaborationDbUtils.addSet(sets, params, "FOLLOW_STATE", follow);
			CollaborationDbUtils.addSet(sets, params, "FOLLOW_REASON", vip ? "VIP" : "You chose");
		}
		Boolean neverIngest = changes.containsKey("neverIngest")
				? Boolean.parseBoolean(String.valueOf(changes.get("neverIngest")))
				: null;
		CollaborationDbUtils.addSet(sets, params, "UPDATED_AT", CollaborationDbUtils.now());
		params.addAll(List.of(ownerId, ownerType, personId));
		CollaborationDbUtils.update("UPDATE BRAIN_PERSON SET " + String.join(", ", sets)
				+ " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID = ?", params.toArray());

		// the Blocked list: never ingest is an exclude_everywhere rule; clearing it
		// drops any never rule on the person or on one of their addresses
		if (Boolean.TRUE.equals(neverIngest)) {
			BrainRuleUtils.addRule(ownerId, ownerType, BrainRuleUtils.EXCLUDE_EVERYWHERE, null, null, personId, null,
					"Never ingest");
		} else if (Boolean.FALSE.equals(neverIngest)) {
			Set<String> rules = new HashSet<>(BrainRuleUtils.activeForPerson(ownerId, ownerType, personId,
					List.of(BrainRuleUtils.EXCLUDE_EVERYWHERE, BrainRuleUtils.NEVER_SENDER), null));
			addressRules(ownerId, ownerType, List.of(personId)).forEach(row -> rules.add(row.getValue1()));
			for (String ruleId : rules) {
				BrainRuleUtils.disable(ownerId, ownerType, ruleId);
			}
		}
		for (String channel : BrainRuleUtils.RULE_CHANNELS) {
			List<String> active = BrainRuleUtils.activeForPerson(ownerId, ownerType, personId,
					List.of(BrainRuleUtils.EXCLUDE_CHANNEL), channel);
			if (Boolean.FALSE.equals(scope.get(channel)) && active.isEmpty()) {
				BrainRuleUtils.addRule(ownerId, ownerType, BrainRuleUtils.EXCLUDE_CHANNEL, null, null, personId,
						channel, "Not on " + channel);
			} else if (Boolean.TRUE.equals(scope.get(channel))) {
				for (String ruleId : active) {
					BrainRuleUtils.disable(ownerId, ownerType, ruleId);
				}
			}
		}
		return getPerson(ownerId, ownerType, personId);
	}

	// ---- photos ----

	// a fixed Graph size: sharp for a 48px avatar on a 2x screen, a few KB each
	private static final String PHOTO = "/photos/96x96/$value";
	// the address goes into a Graph path as is, so only plain ones are asked about
	private static final Pattern PLAIN_ADDRESS = Pattern.compile("[\\w.+-]+@[\\w-]+(\\.[\\w-]+)+");
	// so does a Microsoft user id, so only what has an id's own shape is asked about
	static final Pattern USER_ID = Pattern.compile("[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");

	// what the Brain knows of an address: how it relates to the owner, and the directory's answer
	private record Known(String relationship, String directoryId, boolean checked) {
	}

	/**
	 * A person's Microsoft profile photo for their avatar, read with the owner's own Microsoft sign-in, so it is
	 * only ever a photo Microsoft already shows them. Null when there is none to ask for: someone outside the
	 * organization, a shared mailbox, list or bulk sender, or no directory at all (fixture mail).
	 *
	 * @throws Exception when Graph refuses, most often a 404 for someone who never set a photo
	 */
	public static byte[] photo(User user, String address) throws Exception {
		return photo(user, address, BrainMailHeaderSource.current());
	}

	/**
	 * The same for someone known only by their Microsoft user id, as Teams names the people of a chat. Graph finds
	 * a user by their id whatever their address is, so the Brain is asked nothing. Null when it is not an id.
	 *
	 * @throws Exception when Graph refuses, most often a 404 for someone who never set a photo
	 */
	public static byte[] photoById(User user, String userId) throws Exception {
		return photoById(user, userId, BrainMailHeaderSource.current());
	}

	static byte[] photoById(User user, String userId, BrainMailHeaderSource source) throws Exception {
		String id = userId == null ? "" : userId.trim();
		return USER_ID.matcher(id).matches() ? source.photo(user, "/users/" + id + PHOTO) : null;
	}

	static byte[] photo(User user, String address, BrainMailHeaderSource source) throws Exception {
		String email = address == null ? "" : address.trim().toLowerCase(Locale.ROOT);
		if (!PLAIN_ADDRESS.matcher(email).matches()) {
			return null;
		}
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String personId = BrainRulesGate.findPerson(owner.getValue0(), owner.getValue1(), email);
		Known person = personId == null ? null
				: CollaborationDbUtils.queryOne(
						"SELECT RELATIONSHIP, DIRECTORY_ID, DIRECTORY_CHECKED_AT FROM BRAIN_PERSON WHERE OWNER_ID = ? "
								+ "AND OWNER_TYPE = ? AND PERSON_ID = ?",
						rs -> new Known(rs.getString("RELATIONSHIP"), rs.getString("DIRECTORY_ID"),
								rs.getTimestamp("DIRECTORY_CHECKED_AT") != null),
						owner.getValue0(), owner.getValue1(), personId);
		String relationship = person == null ? null : person.relationship();
		AccessToken microsoft = user.getAccessToken(AuthProvider.MICROSOFT);
		String path;
		if ("self".equals(relationship) || (microsoft != null && email.equalsIgnoreCase(microsoft.getEmail()))) {
			path = "/me" + PHOTO;
		} else if (BrainSenderTyping.AUTOMATED.equals(relationship)) {
			// shared mailboxes, lists and bulk senders
			return null;
		} else if (person != null && person.directoryId() != null) {
			path = "/users/" + URLEncoder.encode(person.directoryId(), StandardCharsets.UTF_8) + PHOTO;
		} else if (person != null && (person.checked() || "external".equals(relationship))) {
			// the directory was asked and has no one, or the address is outside the organization
			return null;
		} else {
			// not looked up yet, such as a directory search result: Graph finds a user by sign-in name
			path = "/users/" + email + PHOTO;
		}
		return source.photo(user, path);
	}

	// ---- accounts ----

	public static Map<String, Object> listAccounts(User user) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		List<Map<String, Object>> items = CollaborationDbUtils.query(
				"SELECT " + ACCOUNT_COLUMNS
						+ " FROM BRAIN_ACCOUNT WHERE OWNER_ID = ? AND OWNER_TYPE = ? ORDER BY NAME, ACCOUNT_ID",
				BrainPeopleUtils::mapAccount, owner.getValue0(), owner.getValue1());
		Map<String, Object> page = new LinkedHashMap<>();
		page.put("items", items);
		page.put("total", items.size());
		return page;
	}

	// partial Account: no id creates, an id edits
	public static Map<String, Object> saveAccount(User user, Map<String, Object> changes) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		String accountId = CollaborationDbUtils.asString(changes.get("id"));
		String name = CollaborationDbUtils.asString(changes.get("name"));
		if ((accountId == null || changes.containsKey("name")) && (name == null || name.isBlank())) {
			throw new IllegalArgumentException("Account name is required");
		}
		String kind = CollaborationDbUtils.asString(changes.get("kind"));
		if (changes.containsKey("kind") && !ACCOUNT_KINDS.contains(kind)) {
			throw new IllegalArgumentException("Account kind must be one of " + ACCOUNT_KINDS);
		}

		List<String> sets = new ArrayList<>();
		List<Object> params = new ArrayList<>();
		CollaborationDbUtils.setIfPresent(changes, "name", "NAME", sets, params);
		CollaborationDbUtils.setIfPresent(changes, "kind", "KIND", sets, params);
		CollaborationDbUtils.setIfPresent(changes, "color", "COLOR", sets, params);
		String domain = CollaborationDbUtils.asString(changes.get("domain"));
		domain = domain == null || domain.isBlank() ? null : domain.trim().toLowerCase().replaceFirst("^@", "");
		if (changes.containsKey("domain")) {
			CollaborationDbUtils.addSet(sets, params, "DOMAINS_JSON",
					domain == null ? null : CollaborationDbUtils.toJson(List.of(domain)));
		}

		Timestamp now = CollaborationDbUtils.now();
		// a create for a domain the owner already keeps returns that account as it is, so a retried save adds none
		String kept = accountId == null && domain != null ? accountWithDomain(ownerId, ownerType, domain) : null;
		if (kept != null) {
			accountId = kept;
		} else if (accountId == null) {
			accountId = UUID.randomUUID().toString();
			List<String> columns = new ArrayList<>();
			for (String set : sets) {
				columns.add(set.substring(0, set.indexOf(' ')));
			}
			if (!changes.containsKey("kind")) {
				columns.add("KIND");
				params.add("other");
			}
			columns.addAll(List.of("OWNER_ID", "OWNER_TYPE", "ACCOUNT_ID", "STATUS", "CREATED_AT", "UPDATED_AT"));
			params.addAll(List.of(ownerId, ownerType, accountId, BrainTopicUtils.ACTIVE, now, now));
			CollaborationDbUtils.update("INSERT INTO BRAIN_ACCOUNT (" + String.join(", ", columns) + ") VALUES ("
					+ CollaborationDbUtils.placeholders(columns.size()) + ")", params.toArray());
		} else {
			if (!CollaborationDbUtils.exists(
					"SELECT 1 FROM BRAIN_ACCOUNT WHERE OWNER_ID = ? AND OWNER_TYPE = ? " + "AND ACCOUNT_ID = ?",
					ownerId, ownerType, accountId)) {
				throw new IllegalArgumentException("Account not found");
			}
			CollaborationDbUtils.addSet(sets, params, "UPDATED_AT", now);
			params.addAll(List.of(ownerId, ownerType, accountId));
			CollaborationDbUtils.update("UPDATE BRAIN_ACCOUNT SET " + String.join(", ", sets)
					+ " WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ACCOUNT_ID = ?", params.toArray());
		}
		return CollaborationDbUtils.queryOne(
				"SELECT " + ACCOUNT_COLUMNS + " FROM BRAIN_ACCOUNT "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND ACCOUNT_ID = ?",
				BrainPeopleUtils::mapAccount, ownerId, ownerType, accountId);
	}

	// ---- helpers ----

	// an accountId from the caller must be one of the owner's accounts; null is
	// allowed
	static void requireAccount(String ownerId, String ownerType, String accountId) {
		if (accountId != null && !CollaborationDbUtils.exists(
				"SELECT 1 FROM BRAIN_ACCOUNT WHERE OWNER_ID = ? " + "AND OWNER_TYPE = ? AND ACCOUNT_ID = ?", ownerId,
				ownerType, accountId)) {
			throw new IllegalArgumentException("Account not found");
		}
	}

	private static String accountWithDomain(String ownerId, String ownerType, String domain) {
		for (Pair<String, String> account : CollaborationDbUtils.query(
				"SELECT ACCOUNT_ID, DOMAINS_JSON FROM BRAIN_ACCOUNT WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> Pair.with(rs.getString(1), CollaborationDbUtils.getString(rs, "DOMAINS_JSON")), ownerId,
				ownerType)) {
			if (CollaborationDbUtils.toStringList(CollaborationDbUtils.parseList(account.getValue1())).contains(domain)) {
				return account.getValue0();
			}
		}
		return null;
	}

	// a personId from the caller must be one of the owner's people; null is allowed
	static void requirePerson(String ownerId, String ownerType, String personId) {
		if (personId != null && !CollaborationDbUtils.exists(
				"SELECT 1 FROM BRAIN_PERSON WHERE OWNER_ID = ? " + "AND OWNER_TYPE = ? AND PERSON_ID = ?", ownerId,
				ownerType, personId)) {
			throw new IllegalArgumentException("Person not found");
		}
	}

	// rule-derived flags, message counts per channel, calendar threads as meetings,
	// and member topics, one query
	// each for the page
	private static void addCountsAndTopics(String ownerId, String ownerType, List<Map<String, Object>> people) {
		if (people.isEmpty()) {
			return;
		}
		List<Object> params = new ArrayList<>(List.of(ownerId, ownerType));
		for (Map<String, Object> person : people) {
			params.add(person.get("id"));
		}
		String in = CollaborationDbUtils.placeholders(people.size());
		String threadJoin = " JOIN BRAIN_THREAD t ON t.OWNER_ID = x.OWNER_ID AND t.OWNER_TYPE = x.OWNER_TYPE "
				+ "AND t.THREAD_ID = x.THREAD_ID";

		Map<String, Map<String, Integer>> counts = new HashMap<>();
		for (Object[] row : CollaborationDbUtils.query(
				"SELECT x.SENDER_PERSON_ID, t.SOURCE, COUNT(*) FROM BRAIN_MESSAGE x" + threadJoin
						+ " WHERE x.OWNER_ID = ? AND x.OWNER_TYPE = ? AND x.SENDER_PERSON_ID IN (" + in + ") "
						+ "GROUP BY x.SENDER_PERSON_ID, t.SOURCE",
				rs -> new Object[] { rs.getString(1), rs.getString(2), rs.getInt(3) }, params.toArray())) {
			counts.computeIfAbsent((String) row[0], k -> new HashMap<>()).put((String) row[1], (Integer) row[2]);
		}
		for (Object[] row : CollaborationDbUtils.query(
				"SELECT x.PERSON_ID, COUNT(*) FROM BRAIN_THREAD_PARTICIPANT x" + threadJoin
						+ " WHERE x.OWNER_ID = ? AND x.OWNER_TYPE = ? AND x.PERSON_ID IN (" + in + ") "
						+ "AND t.SOURCE = 'calendar' GROUP BY x.PERSON_ID",
				rs -> new Object[] { rs.getString(1), rs.getInt(2) }, params.toArray())) {
			counts.computeIfAbsent((String) row[0], k -> new HashMap<>()).put("meetings", (Integer) row[1]);
		}

		List<Object> topicParams = new ArrayList<>(params);
		topicParams.add(BrainTopicUtils.MEMBER);
		Map<String, List<String>> topics = new HashMap<>();
		for (Pair<String, String> row : CollaborationDbUtils.query(
				"SELECT PERSON_ID, TOPIC_ID FROM BRAIN_TOPIC_PERSON "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID IN (" + in + ") AND STATE = ? "
						+ "ORDER BY TOPIC_ID",
				rs -> Pair.with(rs.getString(1), rs.getString(2)), topicParams.toArray())) {
			topics.computeIfAbsent(row.getValue0(), k -> new ArrayList<>()).add(row.getValue1());
		}

		// the gate reads rules only, so the drawer's flags come from active person
		// rules, never a copy
		List<Object> ruleParams = new ArrayList<>(params);
		ruleParams.addAll(List.of(BrainRuleUtils.EXCLUDE_EVERYWHERE, BrainRuleUtils.NEVER_SENDER,
				BrainRuleUtils.EXCLUDE_CHANNEL));
		Map<String, Set<String>> blocked = new HashMap<>();
		for (Pair<String, String> row : CollaborationDbUtils.query(
				"SELECT PERSON_ID, KIND, CHANNEL FROM BRAIN_RULE "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND PERSON_ID IN (" + in + ") AND DISABLED_AT IS NULL "
						+ "AND KIND IN (?, ?, ?)",
				rs -> Pair.with(rs.getString(1),
						BrainRuleUtils.EXCLUDE_CHANNEL.equals(rs.getString(2)) ? rs.getString(3) : NEVER),
				ruleParams.toArray())) {
			blocked.computeIfAbsent(row.getValue0(), k -> new HashSet<>()).add(row.getValue1());
		}
		for (Pair<String, String> row : addressRules(ownerId, ownerType,
				people.stream().map(person -> person.get("id")).toList())) {
			blocked.computeIfAbsent(row.getValue0(), k -> new HashSet<>()).add(NEVER);
		}

		for (Map<String, Object> person : people) {
			Map<String, Integer> mine = counts.getOrDefault(person.get("id"), Map.of());
			Set<String> off = blocked.getOrDefault(person.get("id"), Set.of());
			Map<String, Object> channels = new LinkedHashMap<>();
			channels.put("email", mine.getOrDefault("email", 0));
			channels.put("teams", mine.getOrDefault("teams", 0));
			channels.put("meetings", mine.getOrDefault("meetings", 0));
			Map<String, Object> scope = new LinkedHashMap<>();
			for (String channel : List.of("email", "teams")) {
				scope.put(channel, !off.contains(channel));
			}
			person.put("neverIngest", off.contains(NEVER));
			person.put("channels", channels);
			person.put("channelScope", scope);
			person.put("topics", topics.getOrDefault(person.get("id"), new ArrayList<>()));
		}
	}

	// active never_sender rules on one of these people's addresses, as onboarding's Keep out saves them: person id
	// and rule id. The gate blocks whoever sends from the address, so the person is blocked too
	private static List<Pair<String, String>> addressRules(String ownerId, String ownerType, List<?> personIds) {
		String value = "r." + BrainRuleUtils.valueColumn();
		List<Object> params = new ArrayList<>(List.of(ownerId, ownerType));
		params.addAll(personIds);
		params.add(BrainRuleUtils.NEVER_SENDER);
		return CollaborationDbUtils.query("SELECT p.PERSON_ID, r.RULE_ID FROM BRAIN_PERSON p JOIN BRAIN_RULE r "
				+ "ON r.OWNER_ID = p.OWNER_ID AND r.OWNER_TYPE = p.OWNER_TYPE WHERE p.OWNER_ID = ? AND p.OWNER_TYPE = ? "
				+ "AND p.PERSON_ID IN (" + CollaborationDbUtils.placeholders(personIds.size()) + ") AND r.KIND = ? "
				+ "AND r.DISABLED_AT IS NULL AND (" + value + " = p.EMAIL_NORM OR EXISTS (SELECT 1 FROM "
				+ "BRAIN_PERSON_ADDRESS a WHERE a.OWNER_ID = p.OWNER_ID AND a.OWNER_TYPE = p.OWNER_TYPE "
				+ "AND a.PERSON_ID = p.PERSON_ID AND a.VALUE_NORM = " + value + "))",
				rs -> Pair.with(rs.getString(1), rs.getString(2)), params.toArray());
	}

	// ---- mapping ----

	private static Map<String, Object> mapPerson(ResultSet rs) throws SQLException {
		String name = CollaborationDbUtils.getString(rs, "DISPLAY_NAME");
		String email = CollaborationDbUtils.getString(rs, "EMAIL_NORM");
		Map<String, Object> person = new LinkedHashMap<>();
		person.put("id", CollaborationDbUtils.getString(rs, "PERSON_ID"));
		person.put("name", name);
		person.put("initials", initials(name, email));
		person.put("email", email);
		person.put("accountId", CollaborationDbUtils.getString(rs, "ACCOUNT_ID"));
		person.put("title", CollaborationDbUtils.getString(rs, "JOB_TITLE"));
		person.put("relationship", CollaborationDbUtils.getString(rs, "RELATIONSHIP"));
		if (BrainSenderTyping.AUTOMATED.equals(person.get("relationship"))) {
			person.put("automated", true);
		}
		person.put("department", CollaborationDbUtils.getString(rs, "DEPARTMENT"));
		boolean isVip = Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, "IS_VIP"));
		String follow = CollaborationDbUtils.getString(rs, "FOLLOW_STATE");
		person.put("follow", isVip ? BrainFollow.FOLLOWING : follow);
		person.put("followReason", CollaborationDbUtils.getString(rs, "FOLLOW_REASON"));
		// people take their account's color
		person.put("color", CollaborationDbUtils.getString(rs, "COLOR"));
		person.put("vip", Boolean.TRUE.equals(CollaborationDbUtils.getBoolean(rs, "IS_VIP")));
		Integer strength = CollaborationDbUtils.getInteger(rs, "STRENGTH");
		person.put("strength", strength == null ? 0 : strength);
		person.put("lastContact", CollaborationDbUtils.getTimestamp(rs, "LAST_CONTACT_AT"));
		return person;
	}

	private static Map<String, Object> mapAccount(ResultSet rs) throws SQLException {
		List<Object> domains = CollaborationDbUtils.parseList(CollaborationDbUtils.getString(rs, "DOMAINS_JSON"));
		Map<String, Object> account = new LinkedHashMap<>();
		account.put("id", CollaborationDbUtils.getString(rs, "ACCOUNT_ID"));
		account.put("name", CollaborationDbUtils.getString(rs, "NAME"));
		account.put("domain", domains.isEmpty() ? null : String.valueOf(domains.get(0)));
		account.put("kind", CollaborationDbUtils.getString(rs, "KIND"));
		account.put("color", CollaborationDbUtils.getString(rs, "COLOR"));
		return account;
	}

	static String initials(String name, String email) {
		String source = name != null && !name.isBlank() ? name.trim() : email;
		if (source == null || source.isBlank()) {
			return null;
		}
		String[] words = source.split("\\s+");
		String first = words[0].substring(0, 1);
		String last = words.length > 1 ? words[words.length - 1].substring(0, 1) : "";
		return (first + last).toUpperCase();
	}
}
