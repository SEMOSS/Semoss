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
package prerna.auth.external;

import java.io.File;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.io.FileUtils;
import org.apache.hc.core5.http.ContentType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import com.fasterxml.jackson.databind.JsonNode;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IEngine;
import prerna.engine.impl.pipeline.PlatformOperation;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.security.HttpHelperUtility;
import prerna.util.BeanFiller;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.InternalUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;
import prerna.util.sql.RdbmsTypeEnum;

public class ExternalAuthorizationHelper {

	private static final Logger classLogger = LogManager.getLogger(ExternalAuthorizationHelper.class);

	private static final String EXTERNAL_PERMISSION_SYNC = "external permission sync";

	/**
	 * 
	 * @param user
	 * @throws Exception 
	 */
	public static void updateEnginePermissionsBasedOnApiCall(User user) throws Exception {
		try {
			//get the logged in  user emailId
			String emailId = user.getAccessToken(user.getLogins().get(0)).getEmail();
			classLogger.info("Logged in user email id : " + emailId);

			//Call client API to get api Response
			String apiResponse = getClientApiJsonResponse(emailId);

			//Transform api response
			List<Map<String, Object>> enginePermissions = transformApiResponse(user, apiResponse);

			//Update permissions for engine
			List<Map<String, Object>> newEngines;
			try (PlatformOperation operation = PlatformOperation.begin(EXTERNAL_PERMISSION_SYNC)) {
				newEngines = SecurityEngineUtils.updateEngineUserPermissions(user, enginePermissions);
			}
			classLogger.info("Engine permissions update for userid = " + User.getSingleLogginName(user));
			
			//Create SMSS for this engine
			for(Map<String, Object> newE : newEngines) {
				String engineId = (String) newE.get("engineId");
				String engineName = (String) newE.get("engineName");
				IEngine.CATALOG_TYPE engineType = (IEngine.CATALOG_TYPE) newE.get("engineType");
				String engineSubType = (String) newE.get("engineSubType");

				// the id and name make up file and folder names below
				if (!Utility.isSafePathSegment(engineId) || !Utility.isSafePathSegment(engineName)) {
					classLogger.warn("Skipping the external engine '{}' ('{}') because its id or name is not a safe file name",
							Utility.cleanLogString(engineId), Utility.cleanLogString(engineName));
					continue;
				}

				// one engine that cannot be written (e.g. a name the file system refuses) does not stop the others
				try {
					createExternalEngine(engineId, engineName, engineType, engineSubType);
				} catch (IllegalArgumentException e) {
					classLogger.warn("Skipping the external engine '{}' ('{}'): {}", Utility.cleanLogString(engineId),
							Utility.cleanLogString(engineName), Utility.cleanLogString(e.getMessage()));
				}
			}
		} catch (Exception e) {
			classLogger.error(Constants.STACKTRACE, e);
			throw e;
		}
	}

	// writes the smss and folder of an engine the external API granted, then pushes it
	private static void createExternalEngine(String engineId, String engineName, IEngine.CATALOG_TYPE engineType,
			String engineSubType) throws Exception {
		Map<String, Object> properties = null;
		// TODO: need to expand on logic for the class to initialize
		String engineClass = null;
		if(engineType == IEngine.CATALOG_TYPE.DATABASE) {
			engineClass = RDBMSNativeEngine.class.getName();

			properties = new HashMap<>();
			properties.put(Constants.RDBMS_TYPE, engineSubType);
			properties.put(Constants.OWL, Constants.DATABASE_FOLDER+"/@ENGINE@/"+engineName+"_OWL.OWL");
		}

		File tempSmss = UploadUtilities.createTemporaryEngineSmss(engineType, engineId, engineName, engineClass, properties);
		InternalUtility.setEngineSmssPath(engineId, tempSmss.getAbsolutePath());
		File smssFile = new File(tempSmss.getAbsolutePath().replace(".temp", ".smss"));
		FileUtils.copyFile(tempSmss, smssFile);
		InternalUtility.setEngineSmssPath(engineId, smssFile.getAbsolutePath());
		tempSmss.delete();

		// also make the folder to persist... even if empty
		String engineFolder = Utility.childPath(EngineUtility.getLocalEngineBaseDirectory(engineType),
				SmssUtilities.getUniqueName(engineName, engineId), "engine folder");
		File eFolder = new File(engineFolder);
		eFolder.mkdir();

		ClusterUtil.pushEngine(engineId);
	}
	
	/**
	 * 
	 * @param emailId
	 * @return
	 * @throws Exception
	 */
	private static String getClientApiJsonResponse(String emailId) throws Exception {
		String url = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_URL);
		String requestKey = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_REQUEST_KEY);
		
		JSONObject requestBody = new JSONObject();
		requestBody.put(requestKey, emailId);

		String username = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_AUTH_USERNAME);
		String password = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_AUTH_PASSWORD);
		String basicAuth = Base64.getEncoder().encodeToString((username + ":" + password).getBytes());

		Map<String, String> headersMap = new HashMap<>();
		headersMap.put("Authorization", "Basic " + basicAuth);
		headersMap.put("Accept", "application/json");
		headersMap.put("Content-Type", "application/json");

		return HttpHelperUtility.postRequestStringBody(url, headersMap, requestBody.toString(), ContentType.APPLICATION_JSON, 
				null, null, null);
	}

	/**
	 * engineId/engineName are parsed out of the response body of a third-party,
	 * externally-configured permission management API (see
	 * {@link Constants#EXTERNAL_PERMISSION_MANAGEMENT_URL}). Callers further down
	 * the chain (e.g. {@link #updateEnginePermissionsBasedOnApiCall(User)}) use
	 * these values unescaped to build filesystem paths - temporary smss files,
	 * engine data folders, etc. Reject path separators, parent directory
	 * references, and control characters here, at the point this externally
	 * sourced data first enters the system, so that a compromised or malicious
	 * external API response cannot smuggle path traversal sequences into those
	 * downstream path computations.
	 *
	 * @param value
	 * @return
	 */
	static boolean isSafeEngineIdentifier(String value) {
		if (value == null || value.isBlank()) {
			return false;
		}
		if (value.contains("..") || value.contains("/") || value.contains("\\")) {
			return false;
		}
		for (int i = 0; i < value.length(); i++) {
			if (Character.isISOControl(value.charAt(i))) {
				return false;
			}
		}
		return true;
	}

	/**
	 *
	 * @param user
	 * @param apiResponse
	 * @return
	 */
	private static List<Map<String, Object>> transformApiResponse(User user, String apiResponse) {
		String defaultPermission = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_DEFAULT_PERMISSION);
		if(defaultPermission == null || (defaultPermission=defaultPermission.trim()).isEmpty()) {
			defaultPermission = AccessPermissionEnum.READ_ONLY.getPermission();
		}
		IEngine.CATALOG_TYPE defaultEType = null;
		String defaultETypeStr = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_DEFAULT_ENGINE_TYPE);
		if(defaultETypeStr != null && !(defaultETypeStr=defaultETypeStr.trim()).isEmpty()) {
			try {
				defaultEType = IEngine.CATALOG_TYPE.valueOf(defaultETypeStr);
			} catch(Exception e) {
				classLogger.warn("Invalid "+ Constants.EXTERNAL_PERMISSION_MANAGEMENT_DEFAULT_ENGINE_TYPE + " value = " + defaultEType);
			}
		}
		
		final String ENGINEID_KEY = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_ENGINEID);
		if(ENGINEID_KEY == null || ENGINEID_KEY.isEmpty()) {
			throw new IllegalArgumentException("Must have a valid value for " + Constants.EXTERNAL_PERMISSION_MANAGEMENT_ENGINEID);
		}
		final String ENGINENAME_KEY = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_ENGINENAME);
		if(ENGINENAME_KEY == null || ENGINENAME_KEY.isEmpty()) {
			throw new IllegalArgumentException("Must have a valid value for " + Constants.EXTERNAL_PERMISSION_MANAGEMENT_ENGINENAME);
		}
		final String JMES_PATH_EXPRESSION = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_RESPONSE_JMES_PATH);
		if(JMES_PATH_EXPRESSION == null || JMES_PATH_EXPRESSION.isEmpty()) {
			throw new IllegalArgumentException("Must have a valid value for " + Constants.EXTERNAL_PERMISSION_MANAGEMENT_RESPONSE_JMES_PATH);
		}
		final String ENGINETYPE_KEY = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_ENGINETYPE);
		final String ENGINESUBTYPE_KEY = Utility.getDIHelperProperty(Constants.EXTERNAL_PERMISSION_MANAGEMENT_ENGINESUBTYPE);
		
		List<Map<String, Object>> enginePermissions = new ArrayList<>();
		try {
			// Parse and Manipulate JSON Response
			JsonNode parsedJsonNode = BeanFiller.getJmesResult(apiResponse, JMES_PATH_EXPRESSION);
			if(parsedJsonNode == null) {
				throw new IllegalArgumentException("Unable to process api response = " + apiResponse + " to determine user permissions");
			}
			for (JsonNode detail : parsedJsonNode) {
				Map<String, Object> permissionMap = new HashMap<>();

				// these are mandatory, and become file and folder names. Both checks have to pass: isSafePathSegment
				// also looks at the NFKC form and NUL, isSafeEngineIdentifier also refuses ".." anywhere and control characters
				String detailEngineId = detail.path(ENGINEID_KEY).asText();
				String detailEngineName = detail.path(ENGINENAME_KEY).asText();
				if (!Utility.isSafePathSegment(detailEngineId) || !Utility.isSafePathSegment(detailEngineName)
						|| !isSafeEngineIdentifier(detailEngineId) || !isSafeEngineIdentifier(detailEngineName)) {
					classLogger.warn("Ignoring an external engine for user {} whose id or name is not a safe file name: {} ('{}')",
							User.getSingleLogginName(user), Utility.cleanLogString(detailEngineId),
							Utility.cleanLogString(detailEngineName));
					continue;
				}
				permissionMap.put("engineId", detailEngineId);
				permissionMap.put("engineName", detailEngineName);

				IEngine.CATALOG_TYPE engineType = null;
				if(ENGINETYPE_KEY != null && !ENGINETYPE_KEY.isEmpty() && detail.has(ENGINETYPE_KEY)) {
					String engineTypeStr = detail.path(ENGINETYPE_KEY).asText();
					try {
						engineType = IEngine.CATALOG_TYPE.valueOf(engineTypeStr);
					} catch(Exception e) {
						classLogger.warn("Engine type not found for value : " + engineTypeStr 
								+ " which was returned for user " + User.getSingleLogginName(user));
					}
				}
				if(engineType == null) {
					engineType = defaultEType;
				}
				permissionMap.put("engineType", engineType);

				String engineSubType = null;
				if(ENGINESUBTYPE_KEY != null && !ENGINESUBTYPE_KEY.isEmpty() && detail.has(ENGINESUBTYPE_KEY)) {
					String engineSubTypeStr = detail.path(ENGINESUBTYPE_KEY).asText();
					if(engineType == IEngine.CATALOG_TYPE.DATABASE) {
						RdbmsTypeEnum rdbmsType = RdbmsTypeEnum.getEnumFromString(engineSubTypeStr);
						if (rdbmsType != null) {
							engineSubType = rdbmsType.getLabel();
						} else {
							classLogger.warn("Engine sub type not found for value : " + engineSubTypeStr 
									+ " which was returned for user " + User.getSingleLogginName(user));
						}
					} else {
						// TODO: add future validation for other engine types ...
						engineSubType = engineSubTypeStr;
					}
				}
				permissionMap.put("engineSubType", engineSubType);
				
				permissionMap.put("permission", defaultPermission);
				enginePermissions.add(permissionMap);
			}
		} catch (Exception e) {
			classLogger.error(Constants.STACKTRACE, e);
		}

		return enginePermissions;
	}

}
