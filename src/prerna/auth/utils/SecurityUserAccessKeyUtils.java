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
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.LocalUserStore;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class SecurityUserAccessKeyUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityUserAccessKeyUtils.class);

	private static final String SMSS_USER_ACCESS_KEYS_TABLE_NAME = "SMSS_USER_ACCESS_KEYS";
	@Deprecated
	private static final String OLD_USERID_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__ID";
	private static final String USERID_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__USERID";
	private static final String TYPE_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__TYPE";
	private static final String ACCESS_KEY_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__ACCESSKEY";
	private static final String SECRET_KEY_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__SECRETKEY";
	private static final String SECRET_KEY_SALT_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__SECRETSALT";
	private static final String DATE_CREATED_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__DATECREATED";
	private static final String LAST_USED_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__LASTUSED";

	private static final String TOKEN_NAME_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__TOKENNAME";
	private static final String TOKEN_DESCRIPTION_COL = SMSS_USER_ACCESS_KEYS_TABLE_NAME + "__TOKENDESCRIPTION";

	private static final String SMSS_USER_TABLE_NAME = "SMSS_USER";
	private static final String SMSS_USER_USERID_COL = SMSS_USER_TABLE_NAME + "__ID";
	private static final String SMSS_USER_TYPE_COL = SMSS_USER_TABLE_NAME + "__TYPE";
	private static final String NAME_COL = SMSS_USER_TABLE_NAME + "__NAME";
	private static final String USERNAME_COL = SMSS_USER_TABLE_NAME + "__USERNAME";
	private static final String EMAIL_COL = SMSS_USER_TABLE_NAME + "__EMAIL";

	private SecurityUserAccessKeyUtils() {

	}

	/**
	 * 
	 * @param accessKey
	 * @param secretKey
	 * @return
	 * @throws IllegalAccessException
	 */
	public static AccessToken validateKeysAndReturnToken(String accessKey, String secretKey)
			throws IllegalAccessException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String saltedSecretKey = null;
		String salt = null;
		String userId = null;
		String oldUserId = null;
		String loginType = null;
		String name = null;
		String username = null;
		String email = null;

		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(SECRET_KEY_COL));
		qs.addSelector(new QueryColumnSelector(SECRET_KEY_SALT_COL));
		qs.addSelector(new QueryColumnSelector(USERID_COL));
		qs.addSelector(new QueryColumnSelector(TYPE_COL));
		qs.addSelector(new QueryColumnSelector(NAME_COL));
		qs.addSelector(new QueryColumnSelector(USERNAME_COL));
		qs.addSelector(new QueryColumnSelector(EMAIL_COL));

		// Join SMSS_USER on the user id and the login type together for the owner's
		// name, username and email
		qs.addRelation(USERID_COL, SMSS_USER_USERID_COL, "inner.join");
		qs.addRelation(TYPE_COL, SMSS_USER_TYPE_COL, "inner.join");

		// since we had a bad name
		// will check for the old column if it exists and use that
		boolean hasOldColumnName = hasOldColumnName();
		if (hasOldColumnName) {
			qs.addSelector(new QueryColumnSelector(OLD_USERID_COL));
		}
		// filter to this access key
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(ACCESS_KEY_COL, "==", accessKey));

		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(securityDb, qs)) {
			if (wrapper.hasNext()) {
				Object[] values = wrapper.next().getValues();
				// Seven values without the old ID column, and eight with it, the old id
				// last
				if (values.length == 7) {
					int index = 0;
					saltedSecretKey = (String) values[index++];
					salt = (String) values[index++];
					userId = (String) values[index++];
					loginType = (String) values[index++];
					name = (String) values[index++];
					username = (String) values[index++];
					email = (String) values[index++];
				} else {
					int index = 0;
					saltedSecretKey = (String) values[index++];
					salt = (String) values[index++];
					userId = (String) values[index++];
					loginType = (String) values[index++];
					name = (String) values[index++];
					username = (String) values[index++];
					email = (String) values[index++];
					oldUserId = (String) values[index++];
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to validate access keys and resolve the user.", e);
		}

		if (saltedSecretKey == null || salt == null) {
			throw new IllegalAccessException("Invalid access key");
		}

		if (!credentialMatches(secretKey, saltedSecretKey, salt)) {
			throw new IllegalAccessException("Invalid credentials");
		}

		if (isLegacySalt(salt)) {
			migrateSecretKeyToApprovedHash(accessKey, secretKey);
		}

		AccessToken token = new AccessToken();
		AuthProvider provider = AuthProvider.getProviderFromString(loginType);
		token.setProvider(provider);
		// A row with no USERID keeps its owner in the old ID column
		if (userId == null) {
			token.setId(oldUserId);
		} else {
			token.setId(userId);
		}
		token.setName(name);
		token.setUsername(username);
		token.setEmail(email);

		// Check the account's lock and, when it is not locked, record the login; a
		// failure here is logged and the token is still returned
		try {
			SecurityUpdateUtils.validateUserLogin(token);
		} catch (Exception e) {
			classLogger.error("Unable to validate the user login for access key {}.", accessKey, e);
		}
		return token;
	}

	/**
	 * Rehash the secret key with PBKDF2 if the stored salt is still legacy. Called
	 * after the secret key is verified, since that is when the plaintext is
	 * available. The secret key itself does not change, so nothing has to be
	 * reissued. Failures are logged so a valid token is not rejected.
	 *
	 * @param accessKey
	 * @param secretKey
	 */
	private static void migrateSecretKeyToApprovedHash(String accessKey, String secretKey) {
		runCredentialMigration(accessKey, () -> {
			IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
			String salt = AbstractSecurityUtils.generateSalt();
			String saltedSecretKey = AbstractSecurityUtils.hash(secretKey, salt);

			String updateQuery = "UPDATE " + SMSS_USER_ACCESS_KEYS_TABLE_NAME
					+ " SET SECRETKEY=?, SECRETSALT=? WHERE ACCESSKEY=?";

			try {
				QueryExecutionUtility.write(securityDb, connection -> {
					int parameterIndex = 1;

					try (PreparedStatement ps = connection.prepareStatement(updateQuery)) {
						ps.setString(parameterIndex++, saltedSecretKey);
						ps.setString(parameterIndex++, salt);
						ps.setString(parameterIndex++, accessKey);
						ps.execute();

						classLogger.info("Migrated a stored access token secret key hash to the approved scheme");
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
	 * 
	 * @param accessKey
	 * @param secretKey
	 * @return
	 * @throws IllegalAccessException
	 */
	public static User validateLocalUserStore(String accessKey, String secretKey) throws IllegalAccessException {
		if (!LocalUserStore.getInstance().validate(accessKey, secretKey)) {
			throw new IllegalAccessException("Invalid credentials");
		}

		User cachedUser = LocalUserStore.getInstance().getCachedUser(accessKey);
		if (cachedUser != null) {
			return cachedUser;
		}

		Object[] userStoreDetails = LocalUserStore.getInstance().getUserStoreDetails(accessKey);
		String userId = (String) userStoreDetails[0];
		AuthProvider provider = (AuthProvider) userStoreDetails[1];

		User user = new User();
		AccessToken token = new AccessToken();
		token.setProvider(provider);
		token.setId(userId);
		user.setAccessToken(token);
		LocalUserStore.getInstance().cacheUser(accessKey, user);
		return user;
	}

	/**
	 * 
	 * @param accessToken
	 * @return
	 * @throws SQLException
	 */
	public static Map<String, String> createUserAccessToken(AccessToken accessToken, String tokenName,
			String tokenDescription) throws SQLException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// Both keys are random UUIDs. Only the secret key's hash and salt are
		// stored, and the secret key itself is returned to the caller once
		String salt = AbstractSecurityUtils.generateSalt();
		String accessKey = UUID.randomUUID().toString();
		String secretKey = UUID.randomUUID().toString();
		String saltedSecretKey = (AbstractSecurityUtils.hash(secretKey, salt));

		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

		String insertQuery = "INSERT INTO " + SMSS_USER_ACCESS_KEYS_TABLE_NAME
				+ " (USERID, TYPE, ACCESSKEY, SECRETKEY, SECRETSALT, DATECREATED, LASTUSED, TOKENNAME, TOKENDESCRIPTION) "
				+ "VALUES (?,?,?,?,?,?,?,?,?)";

		String normalizedTokenName = tokenName == null ? null : tokenName.trim();
		String normalizedTokenDescription = tokenDescription == null ? null : tokenDescription.trim();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, insertQuery, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, accessToken.getId());
				ps.setString(parameterIndex++, accessToken.getProvider().getLabel());
				ps.setString(parameterIndex++, accessKey);
				ps.setString(parameterIndex++, saltedSecretKey);
				ps.setString(parameterIndex++, salt);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
				securityDb.getQueryUtil().setStringEmptyAsNullable(ps, parameterIndex++, normalizedTokenName);
				securityDb.getQueryUtil().setStringEmptyAsNullable(ps, parameterIndex++, normalizedTokenDescription);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to validate the local user-store configuration.", e);
			if (e instanceof SQLException) {
				throw (SQLException) e;
			}
			throw new SQLException(e);
		}

		Map<String, String> details = new HashMap<>();
		details.put("ACCESSKEY", accessKey);
		details.put("SECRETKEY", secretKey);
		details.put("TOKENNAME", normalizedTokenName);
		details.put("TOKENDESCRIPTION", normalizedTokenDescription);
		auditAccessKey(AuditEventType.API_KEY_CREATE, accessToken, accessKey, normalizedTokenName);
		return details;
	}

	/**
	 * Audits an access key change. Only a short prefix of the access key id is
	 * stored and the secret key is never passed in.
	 */
	private static void auditAccessKey(AuditEventType eventType, AccessToken owner, String accessKey,
			String tokenName) {
		String keyPrefix = accessKey == null ? null : accessKey.substring(0, Math.min(8, accessKey.length())) + "...";
		UserAuditTrailUtils.recordEvent(new UserAuditTrailUtils.AuditEvent().eventType(eventType)
				.subject(owner == null ? null : owner.getId(),
						owner == null || owner.getProvider() == null ? null : owner.getProvider().getLabel(), null)
				.target(AuditTargetType.API_KEY, keyPrefix, tokenName));
	}

	/**
	 * 
	 * @param accessKey
	 * @param token
	 */
	public static void updateAccessTokenLastUsed(String accessKey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();

		String insertQuery = "UPDATE " + SMSS_USER_ACCESS_KEYS_TABLE_NAME + " SET LASTUSED=? WHERE ACCESSKEY=?";

		try {
			QueryExecutionUtility.executeUpdate(securityDb, insertQuery, ps -> {
				int parameterIndex = 1;
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, accessKey);
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update the access token last-used timestamp.", e);
		}
	}

	/**
	 * 
	 * @param token
	 * @param accessKey
	 * @return
	 */
	public static boolean deleteUserAccessToken(AccessToken token, String accessKey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// validate user has this access key
		List<Map<String, Object>> validateAssignedToUser = getUserAccessKeyInfo(token, accessKey);
		if (validateAssignedToUser == null || validateAssignedToUser.isEmpty()) {
			throw new IllegalArgumentException("Access key does not exist for this user");
		}
		String insertQuery = "DELETE FROM " + SMSS_USER_ACCESS_KEYS_TABLE_NAME + " WHERE ACCESSKEY=?";
		try {
			boolean deleted = QueryExecutionUtility.executeUpdate(securityDb, insertQuery, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, accessKey);
			}) > 0;
			if (deleted) {
				Object tokenName = validateAssignedToUser.get(0).get("TOKENNAME");
				auditAccessKey(AuditEventType.API_KEY_DELETE, token, accessKey,
						tokenName == null ? null : tokenName.toString());
			}
			return deleted;
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to delete user access token.", e);
			return false;
		}
	}

	/**
	 * 
	 * @param token
	 * @return
	 */
	public static List<Map<String, Object>> getUserAccessKeyInfo(AccessToken token) {
		return getUserAccessKeyInfo(token, null);
	}

	/**
	 * 
	 * @param token
	 * @param accessKey
	 * @return
	 */
	public static List<Map<String, Object>> getUserAccessKeyInfo(AccessToken token, String accessKey) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(TOKEN_NAME_COL));
		qs.addSelector(new QueryColumnSelector(TOKEN_DESCRIPTION_COL));
		qs.addSelector(new QueryColumnSelector(ACCESS_KEY_COL));
		qs.addSelector(new QueryColumnSelector(DATE_CREATED_COL));
		qs.addSelector(new QueryColumnSelector(LAST_USED_COL));
		boolean hasOldColumnName = hasOldColumnName();
		if (hasOldColumnName) {
			{
				// account for legacy table structure
				OrQueryFilter or = new OrQueryFilter();
				or.addFilter(SimpleQueryFilter.makeColToValFilter(OLD_USERID_COL, "==", token.getId()));
				or.addFilter(SimpleQueryFilter.makeColToValFilter(USERID_COL, "==", token.getId()));
				qs.addExplicitFilter(or);
			}
		} else {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(USERID_COL, "==", token.getId()));
		}
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(TYPE_COL, "==", token.getProvider().toString()));
		if (accessKey != null && !(accessKey = accessKey.trim()).isEmpty()) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(ACCESS_KEY_COL, "==", accessKey));
		}

		return QueryExecutionUtility.flushRsToMap(securityDb, qs);
	}

	@Deprecated
	// added on 12/05/2023
	private static boolean hasOldColumnName() {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// since we had a bad name
		// will check for the old column if it exists and use that
		try {
			return QueryExecutionUtility.read(securityDb, connection -> {
				String query = securityDb.getQueryUtil().getAllColumnDetails(SMSS_USER_ACCESS_KEYS_TABLE_NAME,
						securityDb.getDatabase(), securityDb.getSchema());
				List<String> allCols = QueryExecutionUtility.queryList(connection, query,
						QueryExecutionUtility.NO_PARAMETERS, result -> result.getString(1).toUpperCase());
				return allCols.contains(OLD_USERID_COL) || allCols.contains(OLD_USERID_COL.toLowerCase());
			});
		} catch (Exception e) {
			classLogger.error("Unable to determine whether the legacy access-key column exists.", e);
		}
		return false;
	}

}
