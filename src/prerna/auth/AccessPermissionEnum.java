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

import prerna.util.ValueUtils;

/**
 * The access levels a person or a team can hold on a project, an engine or an
 * insight. Each level has an id, which the permission tables store in their
 * {@code PERMISSION} column, and a name, which requests send and responses
 * return: 1 for {@code OWNER}, 2 for {@code EDIT} and 3 for {@code READ_ONLY}.
 * A lower id is a higher level. The UI calls {@code OWNER} Author.
 */
public enum AccessPermissionEnum {
	
	OWNER (1, "OWNER"),
	EDIT (2, "EDIT"),
	READ_ONLY (3, "READ_ONLY");
	
	/** The key that holds the level on each row of a bulk permission request */
	private static final String ROW_PERMISSION_KEY = "permission";

	private final int id;
	private final String permission;
	
	/**
	 * Creates a level with the id the permission tables store and its name.
	 *
	 * @param id         the level's id
	 * @param permission the level's name
	 */
	AccessPermissionEnum(int id, String permission) {
		this.id = id;
		this.permission = permission;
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
	public String getPermission() {
		return this.permission;
	}
	
	/**
	 * Whether a level id lets its holder change the project, engine or insight:
	 * OWNER or EDIT.
	 *
	 * @param permission the level's id
	 * @return true for 1 or 2; false for 3 and for an id that is not a level
	 */
	public static boolean isEditor(int permission) {
		if(permission == 1 || permission == 2) {
			return true;
		}
		return false;
	}
	
	/**
	 * Whether a level id makes its holder an owner of the project, engine or
	 * insight.
	 *
	 * @param permission the level's id
	 * @return true for 1; false for any other id
	 */
	public static boolean isOwner(int permission) {
		if(permission == 1) {
			return true;
		}
		return false;
	}
	
	/**
	 * Returns the level with this name, ignoring case, such as {@code EDIT} for
	 * {@code "edit"}. A name that is not a level reads as READ_ONLY;
	 * {@link #require(String)} refuses it instead.
	 *
	 * @param value the level's name
	 * @return the level with the name, or READ_ONLY when the name is null or no
	 *         level has it
	 */
	public static AccessPermissionEnum getPermissionByValue(String value) {
		AccessPermissionEnum ep = AccessPermissionEnum.READ_ONLY;
		for(AccessPermissionEnum perm : AccessPermissionEnum.values()) {
			if(perm.permission.equalsIgnoreCase(value)) {
				ep = perm;
			}
		}
		
		return ep;
	}
	
	/**
	 * Returns the name of the level whose id is written as this text, such as
	 * {@code EDIT} for {@code "2"}, for an id read as text from a query row or a
	 * request. Text that is not a level's id reads as READ_ONLY.
	 *
	 * @param id the level's id as text, such as {@code "2"}
	 * @return OWNER, EDIT or READ_ONLY; READ_ONLY when the text is null or not a
	 *         level's id
	 */
	public static String getPermissionValueById(String id) {
		AccessPermissionEnum ep = AccessPermissionEnum.READ_ONLY;
		for(AccessPermissionEnum perm : AccessPermissionEnum.values()) {
			String permId = perm.id + "";
			if(permId.equalsIgnoreCase(id)) {
				ep = perm;
				break;
			}
		}
		
		return ep.getPermission();
	}
	
	/**
	 * Returns the name of the level with this id, such as {@code EDIT} for 2. An id
	 * that is not a level reads as READ_ONLY; {@link #requireById(int)} refuses it
	 * instead, and {@link #findById(int)} returns null for it.
	 *
	 * @param id the level's id
	 * @return OWNER, EDIT or READ_ONLY; READ_ONLY when the id is not a level
	 */
	public static String getPermissionValueById(int id) {
		AccessPermissionEnum perm = findById(id);
		return (perm == null ? READ_ONLY : perm).getPermission();
	}
	
	/**
	 * Returns the id of the level with this name, ignoring case, such as 2 for
	 * {@code "edit"}. A name that is not a level reads as READ_ONLY's id;
	 * {@link #require(String)} refuses it instead.
	 *
	 * @param permission the level's name
	 * @return 1, 2 or 3; 3 when the name is null or no level has it
	 */
	public static int getIdByPermission(String permission) {
		AccessPermissionEnum ep = AccessPermissionEnum.READ_ONLY;
		for(AccessPermissionEnum perm : AccessPermissionEnum.values()) {
			if(perm.permission.equalsIgnoreCase(permission)) {
				ep = perm;
				break;
			}
		}
		
		return ep.getId();
	}
	
	/**
	 * Returns the name of the level a caller sends, such as EDIT for "edit",
	 * ignoring case and surrounding spaces. Unlike
	 * {@link #getIdByPermission(String)}, a missing or unknown level is refused
	 * rather than read as READ_ONLY, so a typo cannot demote anyone.
	 *
	 * @param permission the level's name
	 * @return OWNER, EDIT or READ_ONLY
	 * @throws IllegalArgumentException when the level is missing or is not one of
	 *                                  them
	 */
	public static String require(String permission) {
		if (permission != null) {
			String name = permission.trim();
			for (AccessPermissionEnum perm : AccessPermissionEnum.values()) {
				if (perm.permission.equalsIgnoreCase(name)) {
					return perm.permission;
				}
			}
		}
		throw new IllegalArgumentException(
				"The permission must be OWNER, EDIT or READ_ONLY. Received value = " + permission);
	}

	/**
	 * Checks the level on each row of a bulk request, as {@link #require(String)}
	 * does, and writes the level's name back to the row's {@code permission}.
	 *
	 * @param <M>  the row type
	 * @param rows the rows, or null when the request sends none
	 * @return the rows
	 * @throws IllegalArgumentException when a row is missing or has no valid level
	 */
	public static <M extends Map<String, ? super String>> List<M> requireEach(List<M> rows) {
		if (rows == null) {
			return null;
		}
		for (M row : rows) {
			if (row == null) {
				throw new IllegalArgumentException("Each row must be an object with a permission");
			}
			row.put(ROW_PERMISSION_KEY, require(ValueUtils.toStringOrNull(row.get(ROW_PERMISSION_KEY))));
		}
		return rows;
	}

	/**
	 * Returns the level with this id: OWNER for 1, EDIT for 2 or READ_ONLY for 3.
	 * Unlike {@link #getPermissionValueById(int)}, an unknown id is not read as
	 * READ_ONLY, and unlike {@link #requireById(int)}, it is not refused.
	 *
	 * @param id the level's id
	 * @return the level, or null when the id is not a level
	 */
	public static AccessPermissionEnum findById(int id) {
		for (AccessPermissionEnum perm : AccessPermissionEnum.values()) {
			if (perm.id == id) {
				return perm;
			}
		}
		return null;
	}

	/**
	 * Returns the level with this id: 1 for OWNER, 2 for EDIT or 3 for READ_ONLY.
	 * Unlike {@link #getPermissionValueById(int)}, an unknown id is refused rather
	 * than read as READ_ONLY.
	 *
	 * @param id the level's id
	 * @return the level
	 * @throws IllegalArgumentException when the id is not a level
	 */
	public static AccessPermissionEnum requireById(int id) {
		AccessPermissionEnum perm = findById(id);
		if (perm == null) {
			throw new IllegalArgumentException(
					"The permission must be 1 (OWNER), 2 (EDIT) or 3 (READ_ONLY). Received value = " + id);
		}
		return perm;
	}

	/**
	 * Maps each level's id to its name, such as 2 to {@code EDIT}, for clients
	 * that turn a stored id into a name, such as the server configuration's
	 * {@code permissionMappingInteger}.
	 *
	 * @return a new map of every level's id to its name
	 */
	public static Map<Integer, String> flushEnumInteger() {
		AccessPermissionEnum[] values = AccessPermissionEnum.values();
		Map<Integer, String> flushed = new HashMap<>(values.length);
		for(AccessPermissionEnum e : values) {
			flushed.put(e.id, e.permission);
		}
		
		return flushed;
	}
	
	/**
	 * Maps each level's name to its id, such as {@code EDIT} to 2, for clients
	 * that turn a name into the id to send, such as the server configuration's
	 * {@code permissionMappingString}.
	 *
	 * @return a new map of every level's name to its id
	 */
	public static Map<String, Integer> flushEnumString() {
		AccessPermissionEnum[] values = AccessPermissionEnum.values();
		Map<String, Integer> flushed = new HashMap<>(values.length);
		for(AccessPermissionEnum e : values) {
			flushed.put(e.permission, e.id);
		}
		
		return flushed;
	}
}
