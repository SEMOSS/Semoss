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
package prerna.logging;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.impl.LocationAware;

public class SemossLogUtils {

	public static final String LOG_ID = "logId";
	public static final String REQUEST_ID = "requestId";

	public static final String USER_ID = "userId";
	public static final String USER_TYPE = "userType";
	public static final String USER_NAME = "userName";
	public static final String SESSION_ID = "sessionId";
	public static final String CLIENT_IP = "clientIP";

	public static final String SERVICE_NAME = "serviceName";
	public static final String METHOD = "method";
	public static final String ENDPOINT = "endpoint";
	public static final String HOST = "host";
	public static final String USER_AGENT = "userAgent";

	public static final String IS_SUCCESS = "isSuccess";
	public static final String FILTER_NAME = "filterName";
	public static final String ENGINE_ID = "engineId";
	public static final String ENGINE_NAME = "engineName";
	public static final String ENGINE_TYPE = "engineType";
	public static final String ENGINE_SUBTYPE = "engineSubtype";

	public static final String PROJECT_ID = "projectId";
	public static final String PROJECT_NAME = "projectName";
	public static final String INSIGHT_ID = "insightId";
	public static final String ROOM_ID = "roomId";

	public static final String MESSAGE_ID = "messageId";
	public static final String MESSAGE_TYPE = "messageType";
	public static final String NUMBER_OF_TOKENS_IN_PROMPT = "numberOfTokensInPrompt";
	public static final String NUMBER_OF_TOKENS_IN_RESPONSE = "numberOfTokensInResponse";
	// cached-token breakdown (subsets of prompt tokens) for cost tracking
	public static final String NUMBER_OF_CACHE_READ_TOKENS = "numberOfCacheReadTokens";
	public static final String NUMBER_OF_CACHE_CREATION_TOKENS = "numberOfCacheCreationTokens";
	public static final String REQUEST = "request";
	public static final String RESPONSE = "response";
	public static final String METHOD_NAME = "methodName";
	public static final String TIMESTAMP = "timestamp";
	public static final String LEVEL = "logLevel";
	public static final String MESSAGE = "logMessage";
	public static final String REACTOR_SPAN_ID = "reactorSpanId";
	public static final String REACTOR_NAME = "reactorName";
	public static final String SPAN_ID = "spanId";
	public static final String INPUT_REACTOR_NAME = "inputReactorName";
	public static final String OUTPUT_REACTOR_NAME = "outputReactorName";
	// notable action a guardrail took on a row: MASK / BLOCK
	// (null when it ran clean)
	public static final String GUARDRAIL_ACTION = "guardrailAction";
	// the usage limit source a model call was billed to, as the inference logs
	// record it: USER, TEAM, PUBLIC, ALL_MODELS or PLATFORM, with the person's
	// login or the team billed; null when no limit was billed
	public static final String BILLED_SOURCE_TYPE = "billedSourceType";
	public static final String BILLED_SUBJECT_ID = "billedSubjectId";
	public static final String BILLED_SUBJECT_TYPE = "billedSubjectType";
	/**
	 * Why the access check let the call through, or REFUSED for a call it refused,
	 * such as DIRECT, TEAM or DELEGATED; null on rows written before it was kept
	 */
	public static final String ACCESS_REASON = "accessReason";
	/**
	 * The specifics behind the access reason, as JSON: the level, the team, or the
	 * app, agent or engine whose permission let the call through
	 */
	public static final String ACCESS_DETAILS = "accessDetails";
	public static final String REQUEST_START_TIME = "requestStartTime";
	public static final String RESPONSE_END_TIME = "responseEndTime";

	// filters for AuditLogsReport
	public static final String DATE_RANGE_TYPE = "dateRangeType";
	public static final String START_DATE = "startDate";
	public static final String END_DATE = "endDate";
	public static final String DATE_RANGE_VALUE = "dateRangeValue";
	public static final String FILTER_USER_ID = "filterUserId";
	public static final String FILTER_USER_TYPE = "filterUserType";

	/**
	 * Get the engine level logger
	 * 
	 * @return
	 */
	public static Logger getEngineLevelLogger() {
		return LogManager.getLogger("EngineLogger");
	}

	public static final String SECURITY_AUDIT_LOGGER_NAME = "SecurityAuditLogger";

	/**
	 * Get the security audit stream logger. It carries one line per event that the
	 * security audit trail ({@code USER_AUDIT_EVENTS}) records, to the console, the
	 * log file and, when a site configures it, a SIEM over syslog. The trail
	 * itself, not this stream, is the system of record.
	 *
	 * @return
	 */
	public static Logger getSecurityAuditLogger() {
		return LogManager.getLogger(SECURITY_AUDIT_LOGGER_NAME);
	}

	/**
	 * Records a security event, such as a CAC/PIV login, in the security audit
	 * trail. Monolith's CAC and PIV filters call this method by reflection, so its
	 * signature stays as it is; the event is written through
	 * {@link prerna.usertracking.SecurityAuditEvents}.
	 *
	 * @param eventType     LOGIN_SUCCESS or LOGIN_FAILURE, or the name of an
	 *                      {@link prerna.usertracking.AuditEventType}
	 * @param actorUserId   the user id, or null when there is none
	 * @param actorUserName the user's name, or null
	 * @param actorIp       the client address, or null
	 * @param targetType    the name of an {@link prerna.usertracking.AuditTargetType},
	 *                      or null
	 * @param targetId      the id of the target, or null
	 * @param targetName    the name of the target, or null
	 * @param success       whether the event is a success
	 * @param message       what happened
	 * @param detailsJson   more detail as a JSON string, or null
	 */
	public static void logSecurityAuditEvent(String eventType, String actorUserId, String actorUserName,
			String actorIp, String targetType, String targetId, String targetName, boolean success, String message,
			String detailsJson) {
		prerna.usertracking.SecurityAuditEvents.record(eventType, actorUserId, actorUserName, actorIp, targetType,
				targetId, targetName, success, message, detailsJson);
	}

	/**
	 * Safely extracts source information from a LogEvent and appends it to a
	 * StringBuilder. Handles cases where includeLocation="false" is set on the
	 * appender.
	 * 
	 * @param event  The LogEvent to extract source information from
	 * @param buffer
	 * @return
	 */
	public static String appendSourceInfo(LogEvent event) {
		StringBuilder builder = new StringBuilder();
		try {
			// Check if the event implements LocationAware and has location info
			if (event instanceof LocationAware) {
				LocationAware locationAware = (LocationAware) event;
				if (!locationAware.requiresLocation()) {
					builder.append("location:unavailable");
					return builder.toString();
				}
			}

			// Attempt to get the source location
			StackTraceElement source = event.getSource();

			if (source != null) {
				// Extract and append source information
				String className = source.getClassName();
				String methodName = source.getMethodName();
				int lineNumber = source.getLineNumber();

				// Append class name (simple name only)
				if (className != null) {
					builder.append(className);
				} else {
					builder.append("unknown");
				}

				// Append method name
				if (methodName != null) {
					builder.append(".").append(methodName);
				} else {
					builder.append(".unknown");
				}

				if (lineNumber > 0) {
					builder.append(":" + lineNumber);
				} else {
					builder.append(":unknown");
				}
			} else {
				// Source is null - location information not available
				builder.append("location:unavailable");
			}

		} catch (UnsupportedOperationException e) {
			// This can happen when location is disabled
			builder.append("location:disabled");
		} catch (Exception e) {
			// Handle any other unexpected exceptions
			builder.append("location:error - ").append(e.getMessage());
		}

		return builder.toString();
	}

}
