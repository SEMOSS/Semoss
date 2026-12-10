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

import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditSeverity;
import prerna.usertracking.AuditStatus;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserAuditTrailUtils.AuditEvent;
import prerna.util.Utility;

/**
 * Records changes to model usage limits in the audit trail: one
 * {@link AuditEventType#USAGE_LIMIT_UPDATE} event for each limit a change
 * leaves different, with the limit before and after as
 * {@code {"usageLimit": ...}} (null for no limit defined) and which limit it is
 * in {@code details.limitType}.
 *
 * <ul>
 * <li>Limits on a model, set through permission batches (a Direct Limit, a Team
 * Limit, the Public Use Limit and the Model Total), are recorded by
 * {@link PermissionBatchAudit} after the batch commits.</li>
 * <li>Limits that span models, set by admins (the General Platform Limit, a
 * Team Total and a User's Total Model Limit), are recorded through
 * {@link #recordAdminChange} after they are saved.</li>
 * </ul>
 */
final class ModelUsageLimitAudit {

	private static final Logger classLogger = LogManager.getLogger(ModelUsageLimitAudit.class);

	/** The key of the old and new values that holds the limit */
	static final String USAGE_LIMIT = "usageLimit";

	private ModelUsageLimitAudit() {

	}

	/**
	 * Names the limit a key stands for, by the names the usage limit path uses.
	 *
	 * @param key where a limit is set
	 * @return {@code DIRECT}, {@code TEAM}, {@code PUBLIC}, {@code MODEL_TOTAL},
	 *         {@code TEAM_TOTAL}, {@code APP}, {@code ENGINE}, {@code ALL_MODELS}
	 *         or {@code PLATFORM}
	 */
	static String limitTypeOf(ModelUsageLimitKey key) {
		switch (key.type()) {
		case USER:
			return key.engineId() == null ? "ALL_MODELS" : "DIRECT";
		case TEAM:
			return key.engineId() == null ? "TEAM_TOTAL" : "TEAM";
		case PUBLIC:
			return "PUBLIC";
		case MODEL:
			return "MODEL_TOTAL";
		case ENGINE:
			return key.isAppGrantee() ? "APP" : "ENGINE";
		default:
			return "PLATFORM";
		}
	}

	/**
	 * Builds the old or new value of an event.
	 *
	 * @param limit a limit, or null for no limit defined
	 * @return {@code {"usageLimit": limit}}, null included
	 */
	static Map<String, Object> value(ModelUsageLimit limit) {
		Map<String, Object> value = new LinkedHashMap<>();
		value.put(USAGE_LIMIT, limit);
		return value;
	}

	/**
	 * Builds the event for one limit's change, for the caller to add who made it
	 * and where.
	 *
	 * @param key    where the limit is set
	 * @param before the limit before the change, or null for no limit defined
	 * @param after  the limit after the change, or null for no limit defined
	 * @return the event, with the limit before and after, and the limit type and,
	 *         for a team's limit, the team in its details
	 */
	static AuditEvent event(ModelUsageLimitKey key, ModelUsageLimit before, ModelUsageLimit after) {
		return new AuditEvent().eventType(AuditEventType.USAGE_LIMIT_UPDATE).status(AuditStatus.SUCCESS)
				.oldValue(value(before)).newValue(value(after)).details(details(key));
	}

	/**
	 * Builds the details of a limit's change, for the caller to add to.
	 *
	 * @param key where the limit is set
	 * @return the limit type and, for a team's limit or total, the team, or for an
	 *         app's or engine's limit, the app or engine and its catalog type
	 */
	static Map<String, Object> details(ModelUsageLimitKey key) {
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("limitType", limitTypeOf(key));
		if (key.type() == ModelUsageLimitKey.Type.TEAM) {
			details.put("groupId", key.subjectId());
			details.put("groupType", key.subjectType());
		}
		if (key.type() == ModelUsageLimitKey.Type.ENGINE) {
			details.put("granteeEngineId", key.subjectId());
			details.put("granteeEngineType", key.subjectType());
		}
		return details;
	}

	/**
	 * Records a change an admin made to a limit that spans models: the General
	 * Platform Limit, a Team Total, or a person's User's Total Model Limit. Nothing
	 * is recorded when the limit is the same as before or user tracking is off, and
	 * a failure to record is logged, since the change is already saved.
	 *
	 * @param user   the admin who made the change, or null when the audit trail
	 *               reads it from the request
	 * @param key    where the limit is set
	 * @param before the limit before the change, or null for no limit defined
	 * @param after  the limit after the change, or null for no limit defined
	 */
	static void recordAdminChange(User user, ModelUsageLimitKey key, ModelUsageLimit before, ModelUsageLimit after) {
		try {
			if (!Utility.isUserTrackingEnabled() || PermissionBatchUtils.sameLimit(before, after)) {
				return;
			}
			AuditEvent event = event(key, before, after).actorUser(user).actorIsAdmin(true);
			switch (key.type()) {
			case USER:
				event.subject(key.subjectId(), key.subjectType(), null).target(AuditTargetType.USER, key.subjectId(),
						null);
				break;
			case TEAM:
				event.target(AuditTargetType.GROUP, key.subjectId(), key.subjectId());
				break;
			default:
				// the General Platform Limit applies to everyone with no other limit
				event.target(AuditTargetType.PLATFORM, null, null).severity(AuditSeverity.HIGH);
				break;
			}
			UserAuditTrailUtils.recordEvent(event);
		} catch (Exception e) {
			classLogger.warn("Unable to audit a model usage limit change", e);
		}
	}

	/**
	 * Reads a model's name for its events.
	 *
	 * @param engineId the model
	 * @return its name, or null when the catalog cannot be read, so the events are
	 *         still recorded
	 */
	private static String modelName(String engineId) {
		try {
			return SecurityEngineUtils.getEngineDisplayNameForId(engineId);
		} catch (RuntimeException e) {
			classLogger.debug("Unable to read the name of model {} for the audit trail", engineId, e);
			return null;
		}
	}

	/**
	 * Records the usage limits on a model that SEMOSS removes itself, with SEMOSS
	 * as the actor: a person's Direct Limits, a team's Team Limit or an app's App
	 * Limit, removed with a grant that ended or on their own. A failure to record
	 * is logged, since the limits are already removed.
	 *
	 * @param engineId  the model
	 * @param removed   the limits, by key, as they were before the removal
	 * @param reason    why they were removed, such as EXPIRED
	 * @param withGrant whether they went with the grant they were on
	 */
	static void recordRemovedBySemoss(String engineId, Map<ModelUsageLimitKey, ModelUsageLimit> removed, String reason,
			boolean withGrant) {
		try {
			if (removed.isEmpty() || !Utility.isUserTrackingEnabled()) {
				return;
			}
			// usage limits are only on models
			String modelName = modelName(engineId);
			for (Map.Entry<ModelUsageLimitKey, ModelUsageLimit> entry : removed.entrySet()) {
				ModelUsageLimitKey key = entry.getKey();
				Map<String, Object> details = details(key);
				if (withGrant) {
					details.put("removedWithGrant", true);
				}
				details.put("reason", reason);
				AuditEvent event = event(key, entry.getValue(), null).systemActor()
						.target(AuditTargetType.MODEL, engineId, modelName).context(null, engineId, null, null);
				if (key.isDirect()) {
					event.subject(key.subjectId(), key.subjectType(), null);
				}
				UserAuditTrailUtils.recordEvent(event.details(details));
			}
		} catch (Exception e) {
			classLogger.warn("Unable to audit the usage limits SEMOSS removed on model {}", engineId, e);
		}
	}
}
