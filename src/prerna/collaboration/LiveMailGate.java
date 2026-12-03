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

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.javatuples.Pair;

import prerna.auth.User;
import prerna.io.connector.ms.MicrosoftLoginUtils;

/**
 * Stateless keep-out filter for live Microsoft 365 reads (SearchMail, ReadThread,
 * WorkWhatNeedsMe, BrainAdmit, and Twin suggestions). Enforces active BRAIN_RULE
 * rows (never_sender, never_domain, never_folder, never_keyword, exclude_everywhere),
 * drafts, skipped system folders, and BrainOwnMail routine digests in memory
 * without requiring Brain mail ingestion.
 */
final class LiveMailGate {

	private static final Set<String> SKIPPED_WELL_KNOWN_FOLDERS = Set.of("deleteditems", "junkemail", "drafts",
			"outbox", "clutter", "conflicts", "localfailures", "serverfailures", "syncissues",
			"recoverableitemsdeletions");

	private final String ownerId;
	private final String ownerType;
	private final List<BrainRulesGate.Rule> rules;
	private final Map<String, String> personByAddress = new HashMap<>();
	private final Set<String> ownMail;
	private final String self;
	private final BrainMailFolders.Tree folders;

	private LiveMailGate(String ownerId, String ownerType, String email, BrainMailFolders.Tree folders) {
		this.ownerId = ownerId;
		this.ownerType = ownerType;
		this.rules = BrainRulesGate.activeRules(ownerId, ownerType);
		this.ownMail = BrainOwnMail.keys(ownerId, ownerType);
		this.self = BrainRulesGate.norm(email);
		this.folders = folders == null ? new BrainMailFolders.Tree(Map.of(), null) : folders;
	}

	/** Loads active keep-out rules, folder tree, and Collaboration-sent keys for the signed-in owner. */
	static LiveMailGate forUser(User user) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		String email = MicrosoftLoginUtils.getMicrosoftEmail(user);
		BrainMailFolders.Tree folders = BrainMailFolders.current(user, BrainMailHeaderSource.current(), ownerId,
				ownerType);
		return new LiveMailGate(ownerId, ownerType, email, folders);
	}

	/** Creates a gate for an explicit owner and preloaded folder tree. */
	static LiveMailGate forOwner(String ownerId, String ownerType, String email, BrainMailFolders.Tree folders) {
		return new LiveMailGate(ownerId, ownerType, email, folders);
	}

	/** Whether the owner has any active keep-out rules configured. */
	boolean hasRules() {
		return !rules.isEmpty();
	}

	/** Returns true when the message is a draft or sits in a skipped system folder (Deleted Items, Junk, etc.). */
	boolean isDraftOrSkippedFolder(Map<String, Object> message) {
		if (message == null || Boolean.TRUE.equals(message.get("isDraft"))) {
			return true;
		}
		String folder = CollaborationDbUtils.asString(message.get("parentFolderId"));
		if (folder == null || folder.isBlank()) {
			return false;
		}
		if (folders.skipped(folder)) {
			return true;
		}
		String lower = folder.trim().toLowerCase(Locale.ROOT);
		if (SKIPPED_WELL_KNOWN_FOLDERS.contains(lower)) {
			return true;
		}
		for (String skipped : SKIPPED_WELL_KNOWN_FOLDERS) {
			if (lower.endsWith("-" + skipped)) {
				return true;
			}
		}
		return false;
	}

	/** Returns true when Collaboration itself sent this message to the owner (routine digest or notice). */
	boolean sentByCollaboration(Map<String, Object> message) {
		if (message == null) {
			return false;
		}
		if (BrainOwnMail.marked(message)) {
			return true;
		}
		String id = CollaborationDbUtils.asString(message.get("internetMessageId"));
		if (id != null && ownMail.contains(BrainOwnMail.key(ownerId, ownerType, id))) {
			return true;
		}
		String subject = CollaborationDbUtils.asString(message.get("subject"));
		return self != null && subject != null
				&& self.equals(BrainRulesGate.norm(senderAddress(message)))
				&& BrainMailImport.SYSTEM_RESULT_SUBJECT.matcher(subject.trim()).matches();
	}

	/**
	 * Checks never_sender, exclude_everywhere, never_domain, never_folder, and never_keyword rules
	 * against the given sender address, folder id, source ("email" or "teams"), subject/title, and text.
	 */
	boolean keepsOut(String address, String folder, String source, String title, String text) {
		String from = BrainRulesGate.norm(address);
		String personId = from == null ? null : personId(from);
		if (BrainRulesGate.standing(rules, from == null ? "" : from, personId, folder,
				source == null ? "email" : source, List.of(), java.util.Set.of(), false).keptOut()) {
			return true;
		}
		return keepsOutKeyword(title, text);
	}

	/** Checks only never_sender / exclude_everywhere / never_domain / never_folder rules (without keywords). */
	boolean keepsOutSenderOrFolder(String address, String folder, String source) {
		String from = BrainRulesGate.norm(address);
		String personId = from == null ? null : personId(from);
		return BrainRulesGate.standing(rules, from == null ? "" : from, personId, folder,
				source == null ? "email" : source, List.of(), java.util.Set.of(), false).keptOut();
	}

	/** Checks only active never_keyword rules against subject/title and body/preview text. */
	boolean keepsOutKeyword(String title, String text) {
		return BrainRulesGate.keywordRule(rules, title, text) != null;
	}

	/**
	 * Full keep-out check on a Graph email message map using subject + bodyPreview (or body text if no preview).
	 * Returns true only if the email is allowed (not a draft, not in a skipped folder, not sent by Collaboration,
	 * and not kept out by any active rule).
	 */
	boolean allowsEmail(Map<String, Object> message) {
		if (message == null) {
			return false;
		}
		String preview = CollaborationDbUtils.asString(message.get("bodyPreview"));
		return allowsEmail(message, preview);
	}

	/** Full keep-out check on a Graph email message map using the supplied text for keyword evaluation. */
	boolean allowsEmail(Map<String, Object> message, String text) {
		if (!allowsEmailSenderAndFolder(message)) {
			return false;
		}
		String subject = CollaborationDbUtils.asString(message.get("subject"));
		return !keepsOutKeyword(subject, text);
	}

	/**
	 * Pre-body keep-out check on a Graph email message map: draft, skipped folder, Collaboration-sent,
	 * and sender/domain/folder rules (excluding keyword rules).
	 */
	boolean allowsEmailSenderAndFolder(Map<String, Object> message) {
		if (isDraftOrSkippedFolder(message) || sentByCollaboration(message)) {
			return false;
		}
		String folder = CollaborationDbUtils.asString(message.get("parentFolderId"));
		return !keepsOutSenderOrFolder(senderAddress(message), folder, "email");
	}

	/** Looks up the owner's BRAIN_PERSON id for a normalized email address, cached per gate instance. */
	String personId(String normalizedAddress) {
		if (normalizedAddress == null || normalizedAddress.isBlank()) {
			return null;
		}
		if (!personByAddress.containsKey(normalizedAddress)) {
			personByAddress.put(normalizedAddress,
					BrainRulesGate.findPerson(ownerId, ownerType, normalizedAddress));
		}
		return personByAddress.get(normalizedAddress);
	}

	/** Extracts the sender's email address from a Graph message map, or null if absent. */
	static String senderAddress(Map<String, Object> message) {
		return message != null && message.get("from") instanceof Map<?, ?> from
				&& from.get("emailAddress") instanceof Map<?, ?> address
						? CollaborationDbUtils.asString(address.get("address"))
						: null;
	}

	/** Extracts the sender's display name (falling back to address) from a Graph message map. */
	static String senderName(Map<String, Object> message) {
		if (message != null && message.get("from") instanceof Map<?, ?> from
				&& from.get("emailAddress") instanceof Map<?, ?> address) {
			String name = CollaborationDbUtils.asString(address.get("name"));
			return name != null && !name.isBlank() ? name : CollaborationDbUtils.asString(address.get("address"));
		}
		return null;
	}
}
