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

import java.sql.PreparedStatement;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class SecurityAPIUserUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityAPIUserUtils.class);

	private static final String SMSS_USER_TABLE_NAME = "SMSS_USER";
	private static final String USERID_COL = SMSS_USER_TABLE_NAME + "__ID";
	private static final String TYPE_COL = SMSS_USER_TABLE_NAME + "__TYPE";
	private static final String PASSWORD_COL = SMSS_USER_TABLE_NAME + "__PASSWORD";
	private static final String SALT_COL = SMSS_USER_TABLE_NAME + "__SALT";

	private SecurityAPIUserUtils() {

	}

	/**
	 * 
	 * @param clientId
	 * @param secretKey
	 * @return
	 */
	public static boolean validCredentials(String clientId, String secretKey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String saltedPassword = null;
		String salt = null;

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(PASSWORD_COL));
		qs.addSelector(new QueryColumnSelector(SALT_COL));
		// An API user is an SMSS_USER row with TYPE API_USER, whose PASSWORD and
		// SALT hold the secret key's hash
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(USERID_COL, "==", clientId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(TYPE_COL, "==", AuthProvider.API_USER.toString()));

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object[] values = wrapper.next().getValues();
				saltedPassword = (String) values[0];
				salt = (String) values[1];
			}
		} catch (Exception e) {
			classLogger.error("Unable to validate API user credentials.", e);
		}

		if (saltedPassword == null || salt == null) {
			return false;
		}

		if (!credentialMatches(secretKey, saltedPassword, salt)) {
			return false;
		}

		if (isLegacySalt(salt)) {
			migrateSecretKeyToApprovedHash(clientId, secretKey);
		}

		return true;
	}

	/**
	 * Rehash the secret key with PBKDF2 if the stored salt is still legacy. Called
	 * after the secret key is verified, since that is when the plaintext is
	 * available. The secret key itself does not change, so nothing has to be
	 * reissued. Failures are logged so valid credentials are not rejected.
	 *
	 * @param clientId
	 * @param secretKey
	 */
	private static void migrateSecretKeyToApprovedHash(String clientId, String secretKey) {
		runCredentialMigration(clientId, () -> {
			IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
			String salt = AbstractSecurityUtils.generateSalt();
			String saltedPassword = AbstractSecurityUtils.hash(secretKey, salt);

			String updateQuery = "UPDATE " + SMSS_USER_TABLE_NAME + " SET PASSWORD=?, SALT=? WHERE ID=? AND TYPE=?";

			try {
				QueryExecutionUtility.write(securityDb, connection -> {
					int parameterIndex = 1;

					try (PreparedStatement ps = connection.prepareStatement(updateQuery)) {
						ps.setString(parameterIndex++, saltedPassword);
						ps.setString(parameterIndex++, salt);
						ps.setString(parameterIndex++, clientId);
						ps.setString(parameterIndex++, AuthProvider.API_USER.toString());
						ps.execute();

						classLogger.info("Migrated a stored API user secret key hash to the approved scheme");
					}
					return null;
				});
			} catch (RuntimeException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Unable to migrate the stored secret key hash to the approved scheme.", e);
			}
		});
	}

	/**
	 * Creates an API user, whose account awaits its first sign in, with a new
	 * client id and secret key.
	 * 
	 * @param createdBy the signed in user creating it, recorded as the account's
	 *                  creator, or null when no one is signed in
	 * @param name      the API user's name
	 * @return the client id and the secret key, which is not stored and is returned
	 *         only this once
	 */
	public static Map<String, String> createAPIUser(User createdBy, String name) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Map<String, String> details = new HashMap<>();
		// The client id and secret key are random UUIDs. Only the secret key's
		// hash is stored, and the secret key itself is returned to the caller once
		String salt = AbstractSecurityUtils.generateSalt();
		String clientId = UUID.randomUUID().toString();
		String secretKey = UUID.randomUUID().toString();
		String hashedPassword = (AbstractSecurityUtils.hash(secretKey, salt));

		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
		Pair<String, String> creator = createdBy == null ? null : User.getPrimaryUserIdAndTypePair(createdBy);

		String insertQuery = "INSERT INTO " + SMSS_USER_TABLE_NAME
				+ " (ID, NAME, USERNAME, EMAIL, TYPE, ADMIN, PASSWORD, SALT, DATECREATED, "
				+ "LOCKED, PHONE, PHONEEXTENSION, COUNTRYCODE, CREATEDBY, CREATEDBYTYPE, AWAITINGFIRSTLOGIN) "
				+ "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";

		try {
			QueryExecutionUtility.executeUpdate(securityDb, insertQuery, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, clientId); // ID is the client ID
				ps.setString(parameterIndex++, name);
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR); // no username
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR); // no email
				ps.setString(parameterIndex++, AuthProvider.API_USER.toString());
				// shouldn't be adding API as an admin
				ps.setBoolean(parameterIndex++, false);
				ps.setString(parameterIndex++, hashedPassword);
				ps.setString(parameterIndex++, salt);
				ps.setTimestamp(parameterIndex++, timestamp);
				// not locked ...
				ps.setBoolean(parameterIndex++, false);
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
				if (creator == null) {
					ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
					ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
				} else {
					ps.setString(parameterIndex++, creator.getValue0());
					ps.setString(parameterIndex++, creator.getValue1());
				}
				ps.setBoolean(parameterIndex++, true);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to create API user.", e);
		}

		details.put("clientId", clientId);
		details.put("secretKey", secretKey);

		return details;
	}

}
