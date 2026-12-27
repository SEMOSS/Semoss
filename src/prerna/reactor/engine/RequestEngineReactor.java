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
package prerna.reactor.engine;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.notifications.NotificationDbUtils;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EmailUtility;
import prerna.util.NotificationConstants;
import prerna.util.Utility;

public class RequestEngineReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(RequestEngineReactor.class);

	public RequestEngineReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.PERMISSION.getKey(),
				ReactorKeysEnum.COMMENT_KEY.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(this.keysToGet[0]);
		String permission = this.keyValue.get(this.keysToGet[1]);
		String requestComment = this.keyValue.get(this.keysToGet[2]);
		User user = requireUser();
		// a level that is not one of the levels is refused, before anything is read or
		// saved
		AccessPermissionEnum requestedLevel = AccessPermissionEnum.requireValidLevelByNameOrId(permission);
		int requestPermission = requestedLevel.getId();

		AccessToken token = user.getAccessToken(user.getPrimaryLogin());
		String userId = token.getId();
		String userType = token.getProvider().toString();
		// check user permission for the engine
		Integer currentUserPermission = SecurityEngineUtils.getUserEnginePermission(userId, userType, engineId);
		if (currentUserPermission != null && requestPermission == currentUserPermission) {
			throw new IllegalArgumentException(
					"This user already has access to this engine with the given permission level");
		}
		// check user pending permission for engine
		Integer currentPendingUserPermission = SecurityEngineUtils.getUserAccessRequestEnginePermission(userId,
				userType, engineId);
		if (currentPendingUserPermission != null && requestPermission == currentPendingUserPermission) {
			throw new IllegalArgumentException(
					"This user has already requested access to this engine with the given permission level");
		}
		// checking to make sure you can request access
		boolean canRequest = SecurityEngineUtils.engineIsDiscoverable(engineId)
				|| SecurityEngineUtils.getCurrentUserEngineLevel(user, engineId) != null;
		String engineType = String.valueOf(SecurityEngineUtils.getEngineType(engineId)).toLowerCase();
		if (canRequest) {
			SecurityEngineUtils.setUserAccessRequest(userId, userType, engineId, requestComment, requestPermission,
					user);

			if (Utility.isNotificationDatabaseEnabled()) {
				// the request is saved, so failing to tell the owners is logged and does
				// not fail it
				try {
					String priority = AccessPermissionEnum.isOwner(requestPermission)
							? NotificationConstants.Priority.HIGH
							: NotificationConstants.Priority.MEDIUM;
					NotificationDbUtils.createNotification(user, userId, userType, engineId,
							NotificationConstants.Type.USER_REQUEST, engineType, priority, null,
							requestedLevel.getLevelName(), NotificationConstants.DisplaySurface.BELL);

					EmailUtility.sendAccessRequestEmailNotification(user, engineId, requestedLevel.getLevelName(),
							requestComment, EmailUtility.RESOURCE_TYPE.ENGINE);
				} catch (Exception e) {
					classLogger.warn("Could not tell the owners of engine {} that {} asked for access", engineId,
							userId, e);
				}
			}
			return NounMetadata.getSuccessNounMessage("Successfully requested access to engine '" + engineId + "'");
		}

		return NounMetadata.getErrorNounMessage("Engine '" + engineId + "' is not requestable");
	}

}
