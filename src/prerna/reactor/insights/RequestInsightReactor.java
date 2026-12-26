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
package prerna.reactor.insights;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.auth.utils.SecurityInsightUtils;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EmailUtility;
import prerna.util.Utility;

/**
 * Asks for access to an insight at a level, for its editors to approve or deny.
 */
// TODO: an insight has no setting that says whether people without access may find
// it, as a discoverable project or engine does, so access to any insight can be
// asked for. Add the setting and check it here if insights are shared this way again
public class RequestInsightReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(RequestInsightReactor.class);

	public RequestInsightReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), ReactorKeysEnum.ID.getKey(),
				ReactorKeysEnum.PERMISSION.getKey(), ReactorKeysEnum.COMMENT_KEY.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String projectId = this.keyValue.get(this.keysToGet[0]);
		String insightId = this.keyValue.get(this.keysToGet[1]);
		String permission = this.keyValue.get(this.keysToGet[2]);
		String requestComment = this.keyValue.get(this.keysToGet[3]);
		User user = requireUser();
		// a level that is not one of the levels is refused, before anything is read or
		// saved
		AccessPermissionEnum requestedLevel = AccessPermissionEnum.requireValidLevelByNameOrId(permission);
		int requestPermission = requestedLevel.getId();

		AccessToken token = user.getAccessToken(user.getPrimaryLogin());
		String userId = token.getId();
		String userType = token.getProvider().toString();
		// check user permission for the insight
		Integer currentUserPermission = SecurityInsightUtils.getUserInsightPermission(userId, userType, projectId,
				insightId);
		// make sure requesting new level of permission
		if (currentUserPermission != null && requestPermission == currentUserPermission) {
			throw new IllegalArgumentException(
					"This user already has access to this insight with the given permission level");
		}

		// check user pending permission
		Integer currentPendingUserPermission = SecurityInsightUtils.getUserAccessRequestInsightPermission(userId,
				userType, projectId, insightId);
		if (currentPendingUserPermission != null && requestPermission == currentPendingUserPermission) {
			throw new IllegalArgumentException(
					"This user has already requested access to this insight with the given permission level");
		}

		SecurityInsightUtils.setUserAccessRequest(userId, userType, projectId, requestComment, insightId,
				requestPermission, user);

		if (Utility.isNotificationDatabaseEnabled()) {
//			String priority = AccessPermissionEnum.isOwner(requestPermission) ? NotificationConstants.Priority.HIGH
//					: NotificationConstants.Priority.MEDIUM;
//			NotificationDbUtils.createNotification(user, userId, userType, projectId,
//					NotificationConstants.Type.USER_REQUEST, NotificationConstants.APP_CATALOG, priority, null,
//					permission);

			// the request is saved, so failing to tell the owners is logged and does not
			// fail it
			try {
				EmailUtility.sendInsightAccessRequestEmailNotification(user, projectId, insightId,
						requestedLevel.getLevelName(), requestComment);
			} catch (Exception e) {
				classLogger.warn("Could not tell the owners of insight {} in project {} that {} asked for access",
						insightId, projectId, userId, e);
			}
		}
		return NounMetadata.getSuccessNounMessage("Successfully requested the insight");
	}

}
