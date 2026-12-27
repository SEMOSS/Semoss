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
package prerna.auth;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import prerna.util.ValueUtils;

/**
 * The access levels a person or a team can hold on a project, an engine or an
 * insight. Each level has an id, which the permission tables store in their
 * {@code PERMISSION} column, and a name, which requests send and responses
 * return: 1 for {@code OWNER}, 2 for {@code EDIT} and 3 for {@code READ_ONLY}.
 * A lower id is a higher level. The UI calls {@code OWNER} Author.
 */
public enum AccessPermissionEnum {

	OWNER(1, "OWNER"), EDIT(2, "EDIT"), READ_ONLY(3, "READ_ONLY");

	/**
	 * The key that holds the level's name on each row of a bulk permission request
	 */
	private static final String ROW_PERMISSION_KEY = "permission";

	private final int id;
	private final String levelName;

	/**
	 * Creates a level with the id the permission tables store and its name.
	 *
	 * @param id        the level's id
	 * @param levelName the level's name
	 */
	AccessPermissionEnum(int id, String levelName) {
		this.id = id;
		this.levelName = levelName;
	}

	/**
	 * Returns the id the permission tables store for this level in their
	 * {@code PERMISSION} column.
	 *
	 * @return 1 for OWNER, 2 for EDIT or 3 for READ_ONLY
	 */
	public int getId() {
		return this.id;
	}

	/**
	 * Returns the level's name, as requests send it and responses return it.
	 *
	 * @return OWNER, EDIT or READ_ONLY
	 */
	public String getLevelName() {
		return this.levelName;
	}

	/**
	 * Whether a level id lets its holder change the project, engine or insight:
	 * OWNER or EDIT.
	 *
	 * @param levelId the level's id
	 * @return true for 1 or 2; false for 3 and for an id that is not a level
	 */
	public static boolean canEdit(int levelId) {
		return levelId == OWNER.id || levelId == EDIT.id;
	}

	/**
	 * Whether a level id makes its holder an owner of the project, engine or
	 * insight.
	 *
	 * @param levelId the level's id
	 * @return true for 1; false for any other id
	 */
	public static boolean isOwner(int levelId) {
		return levelId == OWNER.id;
	}

	/**
	 * Checks that a level sent by a caller is one of the levels, and returns its
	 * name the way it is stored, such as {@code EDIT} for {@code " edit "}: case
	 * and surrounding spaces are ignored. A missing or unknown level is refused, so
	 * a typo cannot demote anyone; {@link #getLevelIdByNameOrReadOnly(String)}
	 * reads it as READ_ONLY instead.
	 *
	 * @param levelName the level's name, as the caller sent it
	 * @return OWNER, EDIT or READ_ONLY
	 * @throws IllegalArgumentException when the name is missing or no level has it
	 */
	public static String requireValidLevelName(String levelName) {
		String name = ValueUtils.trimToNull(levelName);
		for (AccessPermissionEnum level : AccessPermissionEnum.values()) {
			if (level.levelName.equalsIgnoreCase(name)) {
				return level.levelName;
			}
		}
		throw new IllegalArgumentException(
				"The permission must be OWNER, EDIT or READ_ONLY. Received value = " + levelName);
	}

	/**
	 * Checks the level an edit sends, as {@link #requireValidLevelName(String)}
	 * does, or returns null when it sends none, so the edit keeps the level there
	 * is and changes only what it does send, such as an end date. An unknown level
	 * is still refused.
	 *
	 * @param levelName the level's name, or null or blank for none
	 * @return OWNER, EDIT or READ_ONLY, or null when no level is sent
	 * @throws IllegalArgumentException when a name is sent and no level has it
	 */
	public static String requireValidLevelNameIfPresent(String levelName) {
		return ValueUtils.isBlank(levelName) ? null : requireValidLevelName(levelName);
	}

	/**
	 * Checks the level on each row of a bulk request, as
	 * {@link #requireValidLevelName(String)} does, and writes the level's name back
	 * to the row's {@code permission}.
	 *
	 * @param <M>  the row type
	 * @param rows the rows, or null when the request sends none
	 * @return the rows
	 * @throws IllegalArgumentException when a row is missing or has no valid level
	 */
	public static <M extends Map<String, ? super String>> List<M> requireValidLevelNameOnEachRow(List<M> rows) {
		return checkEachRow(rows, AccessPermissionEnum::requireValidLevelName);
	}

	/**
	 * Checks the level on each row of a bulk edit, as
	 * {@link #requireValidLevelNameIfPresent(String)} does: a row that sends one
	 * gets the level's name written back to its {@code permission}, and a row that
	 * sends none is left without one, so the person keeps their level.
	 *
	 * @param <M>  the row type
	 * @param rows the rows, or null when the request sends none
	 * @return the rows
	 * @throws IllegalArgumentException when a row is missing or has an unknown
	 *                                  level
	 */
	public static <M extends Map<String, ? super String>> List<M> requireValidLevelNameOnEachRowIfPresent(
			List<M> rows) {
		return checkEachRow(rows, AccessPermissionEnum::requireValidLevelNameIfPresent);
	}

	/**
	 * Checks the level on each row of a bulk request and writes it back to the row
	 * when there is one.
	 *
	 * @param checkLevelName returns the level's name, or null for a row allowed to
	 *                       have none
	 * @return the rows
	 */
	private static <M extends Map<String, ? super String>> List<M> checkEachRow(List<M> rows,
			UnaryOperator<String> checkLevelName) {
		if (rows == null) {
			return null;
		}
		for (M row : rows) {
			if (row == null) {
				throw new IllegalArgumentException("Each row must be an object with a permission");
			}
			String levelName = checkLevelName.apply(ValueUtils.toStringOrNull(row.get(ROW_PERMISSION_KEY)));
			if (levelName != null) {
				row.put(ROW_PERMISSION_KEY, levelName);
			}
		}
		return rows;
	}

	/**
	 * Checks that a level id sent by a caller is the id of a level: 1 for OWNER, 2
	 * for EDIT or 3 for READ_ONLY. An unknown id is refused;
	 * {@link #getLevelByIdOrNull(int)} returns null for it instead.
	 *
	 * @param levelId the level's id, as the caller sent it
	 * @return the same id
	 * @throws IllegalArgumentException when no level has the id
	 */
	public static int requireValidLevelId(int levelId) {
		if (getLevelByIdOrNull(levelId) == null) {
			throw new IllegalArgumentException(
					"The permission must be 1 (OWNER), 2 (EDIT) or 3 (READ_ONLY). Received value = " + levelId);
		}
		return levelId;
	}

	/**
	 * Checks that a level sent by a caller as either its name or its id is one of
	 * the levels, and returns it, such as {@code EDIT} for {@code "edit"} or
	 * {@code "2"}: case and surrounding spaces are ignored. A missing or unknown
	 * level is refused.
	 *
	 * @param levelNameOrId the level's name, or its id as text
	 * @return the level
	 * @throws IllegalArgumentException when the text is missing or is not a level's
	 *                                  name or id
	 */
	public static AccessPermissionEnum requireValidLevelByNameOrId(String levelNameOrId) {
		String nameOrId = ValueUtils.trimToNull(levelNameOrId);
		for (AccessPermissionEnum level : AccessPermissionEnum.values()) {
			if (level.levelName.equalsIgnoreCase(nameOrId) || String.valueOf(level.id).equals(nameOrId)) {
				return level;
			}
		}
		throw new IllegalArgumentException(
				"The permission must be OWNER, EDIT or READ_ONLY, or its id: 1, 2 or 3. Received value = "
						+ levelNameOrId);
	}

	/**
	 * Returns the level with this id: OWNER for 1, EDIT for 2 or READ_ONLY for 3.
	 *
	 * @param levelId the level's id
	 * @return the level, or null when no level has the id
	 */
	public static AccessPermissionEnum getLevelByIdOrNull(int levelId) {
		for (AccessPermissionEnum level : AccessPermissionEnum.values()) {
			if (level.id == levelId) {
				return level;
			}
		}
		return null;
	}

	/**
	 * Returns the level with this name, ignoring case, such as {@code EDIT} for
	 * {@code "edit"}. A name that is not a level reads as READ_ONLY;
	 * {@link #requireValidLevelName(String)} refuses it instead.
	 *
	 * @param levelName the level's name
	 * @return the level, or READ_ONLY when the name is null or no level has it
	 */
	public static AccessPermissionEnum getLevelByNameOrReadOnly(String levelName) {
		for (AccessPermissionEnum level : AccessPermissionEnum.values()) {
			if (level.levelName.equalsIgnoreCase(levelName)) {
				return level;
			}
		}
		return READ_ONLY;
	}

	/**
	 * Returns the id of the level with this name, ignoring case, such as 2 for
	 * {@code "edit"}. A name that is not a level reads as READ_ONLY's id;
	 * {@link #requireValidLevelName(String)} refuses it instead.
	 *
	 * @param levelName the level's name
	 * @return 1, 2 or 3; 3 when the name is null or no level has it
	 */
	public static int getLevelIdByNameOrReadOnly(String levelName) {
		return getLevelByNameOrReadOnly(levelName).id;
	}

	/**
	 * Returns the name of the level with this id, such as {@code EDIT} for 2. An id
	 * that is not a level reads as READ_ONLY; {@link #getLevelByIdOrNull(int)}
	 * returns null for it instead.
	 *
	 * @param levelId the level's id
	 * @return OWNER, EDIT or READ_ONLY; READ_ONLY when no level has the id
	 */
	public static String getLevelNameByIdOrReadOnly(int levelId) {
		AccessPermissionEnum level = getLevelByIdOrNull(levelId);
		return (level == null ? READ_ONLY : level).levelName;
	}

	/**
	 * Returns the name of the level whose id is written as this text, such as
	 * {@code EDIT} for {@code "2"}, for an id read as text from a query row or a
	 * request. Text that is not a level's id reads as READ_ONLY.
	 *
	 * @param levelId the level's id as text, such as {@code "2"}
	 * @return OWNER, EDIT or READ_ONLY; READ_ONLY when the text is null or not a
	 *         level's id
	 */
	public static String getLevelNameByIdOrReadOnly(String levelId) {
		for (AccessPermissionEnum level : AccessPermissionEnum.values()) {
			if (String.valueOf(level.id).equals(levelId)) {
				return level.levelName;
			}
		}
		return READ_ONLY.levelName;
	}

	/**
	 * Maps each level's id to its name, such as 2 to {@code EDIT}, for clients that
	 * turn a stored id into a name, such as the server configuration's
	 * {@code permissionMappingInteger}.
	 *
	 * @return a new map of every level's id to its name
	 */
	public static Map<Integer, String> mapLevelIdsToNames() {
		AccessPermissionEnum[] levels = AccessPermissionEnum.values();
		Map<Integer, String> levelNamesById = new HashMap<>(levels.length);
		for (AccessPermissionEnum level : levels) {
			levelNamesById.put(level.id, level.levelName);
		}

		return levelNamesById;
	}

	/**
	 * Maps each level's name to its id, such as {@code EDIT} to 2, for clients that
	 * turn a name into the id to send, such as the server configuration's
	 * {@code permissionMappingString}.
	 *
	 * @return a new map of every level's name to its id
	 */
	public static Map<String, Integer> mapLevelNamesToIds() {
		AccessPermissionEnum[] levels = AccessPermissionEnum.values();
		Map<String, Integer> levelIdsByName = new HashMap<>(levels.length);
		for (AccessPermissionEnum level : levels) {
			levelIdsByName.put(level.levelName, level.id);
		}

		return levelIdsByName;
	}

	///////////////////////////////////////////////////////////////

	/*
	 * Names that custom project code may call
	 */

	/**
	 * Returns the level's name.
	 *
	 * @return OWNER, EDIT or READ_ONLY
	 * @deprecated use {@link #getLevelName()}, which names what it returns
	 */
	@Deprecated
	public String getPermission() {
		return getLevelName();
	}

	/**
	 * Whether a level id is OWNER or EDIT.
	 *
	 * @param permission the level's id
	 * @return true for 1 or 2; false for any other id
	 * @deprecated use {@link #canEdit(int)}, which owners pass too
	 */
	@Deprecated
	public static boolean isEditor(int permission) {
		return canEdit(permission);
	}

	/**
	 * Returns the level with this name, or READ_ONLY when no level has it.
	 *
	 * @param value the level's name
	 * @return the level, or READ_ONLY
	 * @deprecated use {@link #getLevelByNameOrReadOnly(String)}, which names what
	 *             an unknown name reads as
	 */
	@Deprecated
	public static AccessPermissionEnum getPermissionByValue(String value) {
		return getLevelByNameOrReadOnly(value);
	}

	/**
	 * Returns the name of the level whose id is written as this text, or READ_ONLY
	 * when no level has it.
	 *
	 * @param id the level's id as text
	 * @return OWNER, EDIT or READ_ONLY
	 * @deprecated use {@link #getLevelNameByIdOrReadOnly(String)}, which names what
	 *             an unknown id reads as
	 */
	@Deprecated
	public static String getPermissionValueById(String id) {
		return getLevelNameByIdOrReadOnly(id);
	}

	/**
	 * Returns the name of the level with this id, or READ_ONLY when no level has
	 * it.
	 *
	 * @param id the level's id
	 * @return OWNER, EDIT or READ_ONLY
	 * @deprecated use {@link #getLevelNameByIdOrReadOnly(int)}, which names what an
	 *             unknown id reads as
	 */
	@Deprecated
	public static String getPermissionValueById(int id) {
		return getLevelNameByIdOrReadOnly(id);
	}

	/**
	 * Returns the id of the level with this name, or READ_ONLY's id when no level
	 * has it.
	 *
	 * @param permission the level's name
	 * @return 1, 2 or 3
	 * @deprecated use {@link #getLevelIdByNameOrReadOnly(String)}, which names what
	 *             an unknown name reads as
	 */
	@Deprecated
	public static int getIdByPermission(String permission) {
		return getLevelIdByNameOrReadOnly(permission);
	}
}
