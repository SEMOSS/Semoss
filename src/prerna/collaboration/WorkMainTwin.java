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

import java.sql.Timestamp;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.User;

/**
 * A person's own Digital Twin: the Collaboration Agent as that person sees it in their own chats, with a name,
 * picture and catalog skills of their choice (BRAIN_PERSONA, one row per owner). It is not a project, carries
 * no Digital Twin mark and cannot be shared: the twins a person shares with others are separate agents
 * (SecurityProjectUtils.isDigitalTwin). Only the signed-in person reads or changes their own here.
 */
public final class WorkMainTwin {

	private static final Logger classLogger = LogManager.getLogger(WorkMainTwin.class);

	/** What the twin is called where no name can be made from its owner's. */
	static final String UNNAMED = "Your Digital Twin";

	/** The longer side of the stored picture, in pixels. */
	static final int IMAGE_SIDE = 192;

	/**
	 * The most base64 characters a picture may arrive as, about 1 MB of picture: what an avatar option from
	 * WorkGenerateTwinAvatar can take (a PNG of WorkTwinAvatar.OPTION_SIDE), so a caller can save one as it is.
	 */
	static final int MAX_IMAGE_CHARS = 1_400_000;

	private WorkMainTwin() {
	}

	private record Saved(String name, String image, boolean hasStudio, List<String> skills) {
	}

	/**
	 * The signed-in person's own Digital Twin. Nothing is written by reading it.
	 *
	 * @return {@code name}, {@code skills} in saved order, and {@code image} as a base64 PNG when set.
	 *         A saved studio character includes {@code hasStudio} true. Skills the owner can no longer use
	 *         stay on the list so they can remove them.
	 */
	public static Map<String, Object> get(User user) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		Saved saved = CollaborationDbUtils.queryOne(
				"SELECT TWIN_NAME, TWIN_IMAGE, TWIN_STUDIO_STATE, TWIN_SKILLS_JSON FROM BRAIN_PERSONA "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> new Saved(CollaborationDbUtils.getString(rs, "TWIN_NAME"),
						CollaborationDbUtils.getString(rs, "TWIN_IMAGE"), rs.getString("TWIN_STUDIO_STATE") != null,
						skillIds(CollaborationDbUtils.getString(rs, "TWIN_SKILLS_JSON"))),
				owner.getValue0(), owner.getValue1());
		String name = named(user, owner, saved == null ? null : saved.name());
		Map<String, Object> twin = new LinkedHashMap<>();
		twin.put("name", name == null ? UNNAMED : name);
		twin.put("skills", saved == null ? List.of() : saved.skills());
		if (saved != null && saved.image() != null && !saved.image().isBlank()) {
			twin.put("image", saved.image());
		}
		if (saved != null && saved.hasStudio()) {
			twin.put("hasStudio", true);
		}
		return twin;
	}

	/** The owner's selections still accessible for this run, without fetching the twin's pictures. */
	public static List<String> skills(User user) {
		try {
			if (user == null || !CollaborationDbUtils.isInitalized()) {
				return List.of();
			}
			Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
			String json = CollaborationDbUtils.queryOne(
					"SELECT TWIN_SKILLS_JSON FROM BRAIN_PERSONA WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
					rs -> CollaborationDbUtils.getString(rs, "TWIN_SKILLS_JSON"), owner.getValue0(), owner.getValue1());
			return CollaborationSkills.keepUsable(user, skillIds(json));
		} catch (Exception e) {
			classLogger.warn("Could not read the Digital Twin's catalog skills. This chat will run without them.", e);
			return List.of();
		}
	}

	private static List<String> skillIds(String json) {
		if (json == null || json.isBlank()) {
			return List.of();
		}
		try {
			return CollaborationDbUtils.toStringList(CollaborationDbUtils.parseList(json));
		} catch (RuntimeException e) {
			// A malformed list must not hide the twin or prevent the owner from replacing it.
			classLogger.warn("Could not parse the Digital Twin's saved skills", e);
			return List.of();
		}
	}

	/**
	 * What the signed-in person's own Digital Twin is called, for its prompt. The picture is not read. Never fails
	 * a run.
	 *
	 * @return the name, or null when there is none to give: no user, Collaboration is off, no name can be made
	 *         from theirs, or it could not be read
	 */
	public static String name(User user) {
		try {
			if (user == null || !CollaborationDbUtils.isInitalized()) {
				return null;
			}
			Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
			String saved = CollaborationDbUtils.queryOne(
					"SELECT TWIN_NAME FROM BRAIN_PERSONA WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
					rs -> CollaborationDbUtils.getString(rs, "TWIN_NAME"), owner.getValue0(), owner.getValue1());
			return named(user, owner, saved);
		} catch (Exception e) {
			classLogger.warn("Could not read the name of its owner's Digital Twin; it runs without one", e);
			return null;
		}
	}

	/** Changes the owner's twin identity while keeping its catalog skills. */
	public static Map<String, Object> save(User user, String name, String image) {
		return save(user, name, image, null);
	}

	/**
	 * Changes the signed-in person's own Digital Twin. A value that is null stays as it is.
	 *
	 * @param name  what to call it, as one line; blank goes back to the default, which follows their own name
	 * @param image the picture as base64, in any format ImageIO reads and of at most MAX_IMAGE_CHARS characters;
	 *              it is kept as a PNG no larger than IMAGE_SIDE. Blank removes the picture
	 * @param skills the complete list of catalog skill ids for this twin. An empty list removes all selections
	 * @return the twin as it now is, as {@link #get} gives it
	 * @throws IllegalArgumentException when all are null, the picture is invalid or a skill cannot be used
	 */
	public static Map<String, Object> save(User user, String name, String image, List<String> skills) {
		if (name == null && image == null && skills == null) {
			throw new IllegalArgumentException("Give a name, picture or list of skills to save.");
		}
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		// Validate all inputs before writing any part of a combined change.
		String skillJson = skills == null ? null
				: CollaborationDbUtils.toJson(CollaborationSkills.requireUsable(user, skills));
		String picture = image == null || image.isBlank() ? null : picture(image);
		synchronized (CollaborationDbUtils.ownerLock(WorkTwinPersona.LOCK, ownerId, ownerType)) {
			if (name != null) {
				String label = CollaborationPrompts.oneName(name);
				// the default is never stored, so it keeps following the person's own name
				WorkTwinPersona.write(ownerId, ownerType, "TWIN_NAME",
						label.isEmpty() || label.equals(defaultName(user, owner)) ? null : label);
			}
			if (image != null) {
				writePicture(owner, picture, null, null);
			}
			if (skills != null) {
				WorkTwinPersona.write(ownerId, ownerType, "TWIN_SKILLS_JSON", skillJson);
			}
		}
		return get(user);
	}

	/**
	 * What the signed-in person's own Digital Twin is told about itself in their chat: who it is, then the parts of
	 * their persona it thinks with when they have one. Never fails a run: a name or a persona that cannot be read
	 * is left out.
	 */
	public static String promptBlock(User user) {
		String identity = CollaborationPrompts.mainTwin(name(user));
		String thinking = WorkTwinPersona.forMainTwin(user);
		return thinking == null ? identity : identity + "\n\n" + thinking;
	}

	/**
	 * The name a twin starts with: its owner's first name, which is the first word of what follows the comma in
	 * "Last, First" and else the first word of the name.
	 *
	 * @return the name, or null when the person's name holds no word
	 */
	static String defaultName(String displayName) {
		String name = CollaborationPrompts.oneName(displayName);
		int comma = name.indexOf(',');
		String given = comma < 0 ? name : name.substring(comma + 1).trim();
		int end = given.indexOf(' ');
		String first = end < 0 ? given : given.substring(0, end);
		return first.isEmpty() ? null : CollaborationPrompts.oneName(first + "'s Digital Twin");
	}

	// the saved name, else the default; null when neither can be made
	private static String named(User user, Pair<String, String> owner, String saved) {
		String name = CollaborationPrompts.oneName(saved);
		return name.isEmpty() ? defaultName(user, owner) : name;
	}

	// From the name on their Collaboration profile, else the one they signed in with. The profile row is only
	// read: BrainProfileUtils makes it.
	private static String defaultName(User user, Pair<String, String> owner) {
		String name = defaultName(CollaborationDbUtils.queryOne(
				"SELECT DISPLAY_NAME FROM BRAIN_PROFILE WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> CollaborationDbUtils.getString(rs, "DISPLAY_NAME"), owner.getValue0(), owner.getValue1()));
		if (name == null) {
			AccessToken token = user.getAccessToken(user.getPrimaryLogin());
			name = defaultName(token == null ? null : token.getName());
		}
		return name;
	}

	// A picture upload or reset replaces the whole character. Save the thumbnail and the studio in a single
	// write, so a failed save can never leave a previous character's scenes under a new face.
	static void writePicture(Pair<String, String> owner, String thumbnail, String studio, String state) {
		String ownerId = owner.getValue0();
		String ownerType = owner.getValue1();
		synchronized (CollaborationDbUtils.ownerLock(WorkTwinPersona.LOCK, ownerId, ownerType)) {
			Timestamp now = CollaborationDbUtils.now();
			int count = CollaborationDbUtils.update(
					"UPDATE BRAIN_PERSONA SET TWIN_IMAGE = ?, TWIN_STUDIO = ?, TWIN_STUDIO_STATE = ?, UPDATED_AT = ? "
							+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ?", thumbnail, studio, state, now, ownerId, ownerType);
			if (count == 0) {
				CollaborationDbUtils.update("INSERT INTO BRAIN_PERSONA (OWNER_ID, OWNER_TYPE, TWIN_IMAGE, TWIN_STUDIO, "
						+ "TWIN_STUDIO_STATE, CREATED_AT, UPDATED_AT) VALUES (?, ?, ?, ?, ?, ?, ?)", ownerId, ownerType,
						thumbnail, studio, state, now, now);
			}
		}
	}

	// the picture that was sent, as the base64 of a PNG no larger than IMAGE_SIDE
	static String picture(String image) {
		return Base64.getEncoder().encodeToString(WorkTwinAvatar.reference(image.trim(), IMAGE_SIDE, MAX_IMAGE_CHARS));
	}
}
