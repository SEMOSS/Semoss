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
package prerna.usertracking;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AuthProvider;
import prerna.usertracking.UserAuditTrailUtils.AuditEvent;
import prerna.util.Utility;

/**
 * Writes the events that {@code SemossLogUtils.logSecurityAuditEvent} receives,
 * above all the CAC/PIV logins Monolith's filters report, to the security audit
 * trail ({@code USER_AUDIT_EVENTS}) through {@link UserAuditTrailUtils}, so the
 * platform keeps one hash-chained trail rather than a second one beside it.
 * <p>
 * {@code LOGIN_SUCCESS} and {@code LOGIN_FAILURE} become {@link AuditEventType#LOGIN}
 * and {@link AuditEventType#LOGIN_FAILED} with the login type CAC. Any other name
 * that is an {@link AuditEventType} is recorded under that type. A name that is
 * neither is logged and not recorded.
 */
public final class SecurityAuditEvents {

	private static final Logger classLogger = LogManager.getLogger(SecurityAuditEvents.class);

	/** What an event name and outcome become in the trail. */
	record Mapping(AuditEventType type, AuditStatus status, AuditErrorCode errorCode) {
	}

	private SecurityAuditEvents() {
	}

	/**
	 * @return the type, status and error code the event is recorded with, or null
	 *         when the name is not a known event
	 */
	static Mapping map(String eventType, boolean success, String message) {
		if (eventType == null || eventType.isBlank()) {
			return null;
		}
		String name = eventType.trim().toUpperCase(Locale.ROOT);
		switch (name) {
		case "LOGIN_SUCCESS":
			return new Mapping(AuditEventType.LOGIN, AuditStatus.SUCCESS, null);
		case "LOGIN_FAILURE":
			boolean noCertificate = message != null && message.contains("none was presented");
			return new Mapping(AuditEventType.LOGIN_FAILED, AuditStatus.FAILURE,
					noCertificate ? AuditErrorCode.MISSING_CREDENTIALS : AuditErrorCode.INVALID_CREDENTIALS);
		default:
			try {
				return new Mapping(AuditEventType.valueOf(name), success ? AuditStatus.SUCCESS : AuditStatus.FAILURE,
						null);
			} catch (IllegalArgumentException e) {
				return null;
			}
		}
	}

	public static void record(String eventType, String actorUserId, String actorUserName, String actorIp,
			String targetType, String targetId, String targetName, boolean success, String message,
			String detailsJson) {
		Mapping mapping = map(eventType, success, message);
		if (mapping == null) {
			classLogger.warn("The security audit trail has no event type named {}; the event was not recorded",
					Utility.cleanLogString(eventType));
			return;
		}
		String provider = AuthProvider.CAC.getLabel();
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("provider", provider);
		if (message != null && !message.isBlank()) {
			details.put("message", message);
		}
		if (detailsJson != null && !detailsJson.isBlank()) {
			details.put("detail", detailsJson);
		}

		AuditEvent event = new AuditEvent().eventType(mapping.type()).status(mapping.status())
				.source(AuditSourceApp.MONOLITH, "security", "CacAudit");
		if (mapping.type() == AuditEventType.LOGIN_FAILED) {
			event.action(AuditEventType.LOGIN.name()).actor(null, null, null)
					.subject(actorUserId, provider, actorUserName).subjectNameLookup(false)
					.target(AuditTargetType.USER, actorUserId, actorUserName).session(null, null, actorIp)
					.error(mapping.errorCode(), message).details(details);
		} else if (mapping.type() == AuditEventType.LOGIN) {
			event.actor(actorUserId, provider, actorUserName).subject(actorUserId, provider, actorUserName)
					.target(AuditTargetType.USER, actorUserId, actorUserName).session(null, null, actorIp)
					.details(details);
		} else {
			event.actor(actorUserId, null, actorUserName).session(null, null, actorIp).details(details);
			AuditTargetType target = targetType(targetType);
			if (target != null) {
				event.target(target, targetId, targetName);
			}
		}
		UserAuditTrailUtils.recordEvent(event);
	}

	private static AuditTargetType targetType(String name) {
		if (name == null || name.isBlank()) {
			return null;
		}
		try {
			return AuditTargetType.valueOf(name.trim().toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			return null;
		}
	}
}
