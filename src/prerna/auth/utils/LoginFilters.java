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

import org.javatuples.Pair;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Query filters that keep a user's rows in a table that stores a user as an id
 * column and a login type column. A row is a login's when both its id and its
 * login type are the login's.
 */
public final class LoginFilters {

	private LoginFilters() {

	}

	/**
	 * Keeps the rows of one login: its id and its login type.
	 *
	 * @param idColumn   the user id column, such as {@code ROOM__USER_ID}
	 * @param typeColumn the login type column, such as {@code ROOM__USER_TYPE}
	 * @param login      the login's id and login type; a null type matches the id
	 *                   under any type
	 * @return the filter
	 */
	public static IQueryFilter belongsToLogin(String idColumn, String typeColumn, Pair<String, String> login) {
		SimpleQueryFilter id = SimpleQueryFilter.makeColToValFilter(idColumn, "==", login.getValue0());
		if (login.getValue1() == null) {
			return id;
		}
		AndQueryFilter owner = new AndQueryFilter();
		owner.addFilter(id);
		owner.addFilter(SimpleQueryFilter.makeColToValFilter(typeColumn, "==", login.getValue1()));
		return owner;
	}

	/**
	 * Keeps the rows of any of a user's logins, each matched as
	 * {@link #belongsToLogin(String, String, Pair)} matches it.
	 *
	 * @param idColumn   the user id column, such as {@code ROOM__USER_ID}
	 * @param typeColumn the login type column, such as {@code ROOM__USER_TYPE}
	 * @param user       the user; their logins come from the session
	 * @return the filter, which matches no rows when the user has no logins
	 */
	public static IQueryFilter belongsToAnyLogin(String idColumn, String typeColumn, User user) {
		OrQueryFilter anyLogin = new OrQueryFilter();
		if (user != null) {
			for (AuthProvider login : user.getLogins()) {
				anyLogin.addFilter(belongsToLogin(idColumn, typeColumn,
						Pair.with(user.getAccessToken(login).getId(), login.getLabel())));
			}
		}
		if (anyLogin.isEmpty()) {
			// no logins must never become an unrestricted query
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(0, PixelDataType.CONST_INT));
		}
		return anyLogin;
	}

	/**
	 * Says whether a row's stored user is one of a user's logins: the ids and the
	 * login types match.
	 *
	 * @param user    the user; their logins come from the session
	 * @param rowId   the user id stored on the row
	 * @param rowType the login type stored on the row
	 * @return true when the row belongs to one of the user's logins
	 */
	public static boolean isAnyLoginOf(User user, String rowId, String rowType) {
		if (user == null || rowId == null) {
			return false;
		}
		for (AuthProvider login : user.getLogins()) {
			if (rowId.equals(user.getAccessToken(login).getId()) && login.getLabel().equals(rowType)) {
				return true;
			}
		}
		return false;
	}
}
