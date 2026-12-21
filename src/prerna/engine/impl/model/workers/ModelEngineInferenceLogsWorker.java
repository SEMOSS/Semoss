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
package prerna.engine.impl.model.workers;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.Collection;

import org.javatuples.Pair;

import com.google.gson.GsonBuilder;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.engine.impl.model.AbstractModelEngine;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.engine.impl.model.usage.ModelUsageBilledTo;
import prerna.engine.impl.vector.AbstractVectorDatabaseEngine;
import prerna.engine.impl.vector.PGVectorDatabaseEngine;
import prerna.om.ThreadStore;
import prerna.project.api.IProject;
import prerna.util.Utility;

public class ModelEngineInferenceLogsWorker implements Runnable {

	public static final String INPUT = "INPUT";
	public static final String RESPONSE = "RESPONSE";

	private String messageId;
	private String transactionId;
	private String messageMethod;
	private IEngine engine;
	private String insightId;
	private String projectContextId;
	private String projectId;
	private User user;
	private String sessionId;
	private String roomId;
	private String context;
	private String prompt;
	private Object fullPrompt;
	private Integer promptTokens;
	private ZonedDateTime inputTime;
	private String response;
	private Integer responseTokens;
	private ZonedDateTime responseTime;
	// per-transaction granular tokens (nullable when provider/cache unavailable)
	private Integer inputTokens;
	private Integer outputTokens;
	private Integer cacheReadTokens;
	private Integer cacheCreationTokens;
	// thinking tokens are recorded on the RESPONSE row only (assistant output)
	private Integer thinkingTokens;
	// the usage limit source the call was billed to, on both rows
	private String billedSourceType;
	private String billedSubjectId;
	private String billedSubjectType;
	// the call's cost in millionths of a dollar, on the RESPONSE row only
	private Long costMicros;
	// the id the provider gave the call, on the RESPONSE row only
	private String providerRequestId;

	// @formatter:off
    public ModelEngineInferenceLogsWorker(
		String messageId,
		String transactionId,
		String messageMethod,
		IEngine engine,
		String insightId,
	    String projectContextId,
	    String projectId,
	    User user,
		String sessionId,
		String roomId,
	   	String context,
	   	String prompt,
	   	Object fullPrompt,
	   	Integer promptTokens,
	   	ZonedDateTime inputTime,
	   	String response,
	   	Integer responseTokens,
	   	ZonedDateTime responseTime
	) {
    	this(messageId, transactionId, messageMethod, engine, insightId, projectContextId, projectId, user,
    			sessionId, roomId, context, prompt, fullPrompt, promptTokens, inputTime, response, responseTokens,
    			responseTime, null, null, null, null, null);
    }

    public ModelEngineInferenceLogsWorker(
		String messageId,
		String transactionId,
		String messageMethod,
		IEngine engine,
		String insightId,
	    String projectContextId,
	    String projectId,
	    User user,
		String sessionId,
		String roomId,
	   	String context,
	   	String prompt,
	   	Object fullPrompt,
	   	Integer promptTokens,
	   	ZonedDateTime inputTime,
	   	String response,
	   	Integer responseTokens,
	   	ZonedDateTime responseTime,
	   	Integer inputTokens,
	   	Integer outputTokens,
	   	Integer cacheReadTokens,
	   	Integer cacheCreationTokens,
	   	Integer thinkingTokens
	) {
    	this.messageId = messageId;
    	this.transactionId = transactionId;
    	this.messageMethod = messageMethod;
    	this.engine = engine;
    	this.insightId = insightId;
    	this.projectContextId = projectContextId;
    	this.projectId = projectId;
    	this.user = user;
    	this.sessionId = sessionId;
    	this.roomId = roomId;
    	this.context = context;
        this.prompt = prompt;
        if(this.prompt != null) {
        	this.prompt = this.prompt.trim();
        }
        this.fullPrompt = fullPrompt;
        this.promptTokens = promptTokens;
        this.inputTime = inputTime;
        this.response = response;
        this.responseTokens = responseTokens;
        this.responseTime = responseTime;
        this.inputTokens = inputTokens;
        this.outputTokens = outputTokens;
        this.cacheReadTokens = cacheReadTokens;
        this.cacheCreationTokens = cacheCreationTokens;
        this.thinkingTokens = thinkingTokens;
    }
    // @formatter:on

	/**
	 * Sets the source the call was billed to and what it cost, which the worker
	 * writes on the call's {@code MESSAGE} rows.
	 *
	 * @param billedTo   the usage limit source the call was billed to, or null when
	 *                   no limit applied
	 * @param costMicros the call's cost in millionths of a dollar, or null when the
	 *                   model has no known prices
	 * @return this worker
	 */
	public ModelEngineInferenceLogsWorker withBilling(ModelUsageBilledTo billedTo, Long costMicros) {
		this.billedSourceType = billedTo == null ? null : billedTo.sourceType();
		this.billedSubjectId = billedTo == null ? null : billedTo.subjectId();
		this.billedSubjectType = billedTo == null ? null : billedTo.subjectType();
		this.costMicros = costMicros;
		return this;
	}

	/**
	 * Sets the id the provider gave the call, which the worker writes on the call's
	 * {@code RESPONSE} row so the call can be matched with the provider's own log or
	 * invoice.
	 *
	 * @param providerRequestId the provider's id for the call, or null when the
	 *                          provider gave none
	 * @return this worker
	 */
	public ModelEngineInferenceLogsWorker withProviderRequestId(String providerRequestId) {
		this.providerRequestId = providerRequestId;
		return this;
	}

	@Override
	public void run() {
		User userOnThread = ThreadStore.getUser();
		ThreadStore.setUser(this.user);
		try {
			recordMessages();
		} finally {
			ThreadStore.setUser(userOnThread);
		}
	}

	/**
	 * Writes the call's rows to the inference logs, on a thread that carries the
	 * user the call was made for.
	 */
	private void recordMessages() {
		String agentType = engine.getCatalogSubType();

		// assumption, if project level, then they will be inferencing through a saved
		// insight or SetContext
		String projectId = this.projectContextId;
		if (projectId == null) {
			projectId = this.projectId;
		}
		String projectName = null;
		if (projectId != null) {
			IProject project = Utility.getProject(projectId);
			if (project != null) {
				projectName = project.getProjectName();
			}
		}

		// usage belongs to the primary login, by its id and type
		AccessToken userToken = user.getPrimaryLoginToken();
		Pair<String, String> userIdAndType = User.getPrimaryUserIdAndTypePair(user);
		String userName = userToken.getName();
		String userUsername = userToken.getUsername();
		String userEmail = userToken.getEmail();

		// try to get the user's actual name otherwise try for username or email address
		if (userName == null) {
			if (userUsername != null) {
				userName = userUsername;
			} else {
				userName = userEmail;
			}
		}

		if (prompt == null || prompt.isEmpty()) {
			if (fullPrompt instanceof Collection && ((Collection) fullPrompt).size() == 1) {
				Object promptObj = ((Collection) fullPrompt).iterator().next();
				if (promptObj instanceof String) {
					prompt = (String) promptObj;
				} else {
					prompt = new GsonBuilder().disableHtmlEscaping().create().toJson(promptObj);
				}
			} else {
				prompt = new GsonBuilder().disableHtmlEscaping().create().toJson(fullPrompt);
			}
		}

		Duration duration = Duration.between(inputTime, responseTime);
		long millisecondsDifference = duration.toMillis();
		Double millisecondsDouble = (double) millisecondsDifference;

		// TODO this needs to be moved to wherever we "publish" a new LLM/agent
		if (!ModelInferenceLogsUtils.doModelIsRegistered(engine.getEngineId())) {
			ModelInferenceLogsUtils.doCreateNewAgent(engine.getEngineId(), engine.getEngineName(), null, agentType,
					userIdAndType);
		}

		// @formatter:off
		if (!ModelInferenceLogsUtils.doCheckRoomExists(roomId)) {
			String roomName = prompt.substring(0, Math.min(prompt.length(), 100));
			ModelInferenceLogsUtils.doCreateNewConversation(
				insightId,
				roomId,
				roomName, 
				null, 
				userIdAndType,
				userName,
				userEmail,
				agentType,
				engine.getEngineId(),
				true, 
				projectId, 
				projectName,
				null
			);
		}
		// @formatter:on

		if (this.context != null) {
			// set the context for the room / insight
			ModelInferenceLogsUtils.setRoomContext(roomId, userIdAndType, context);
		}

		boolean keepInputOutput = false;
		// TODO: ADD TO INTERFACE SO NOT DOING THIS DUMB CASTING
		if (engine instanceof AbstractModelEngine) {
			keepInputOutput = ((AbstractModelEngine) engine).keepInputOutput();
		} else if (engine instanceof AbstractVectorDatabaseEngine) {
			keepInputOutput = ((AbstractVectorDatabaseEngine) engine).keepInputOutput();
		} else if (engine instanceof PGVectorDatabaseEngine) {
			keepInputOutput = ((PGVectorDatabaseEngine) engine).keepInputOutput();
		}

		// @formatter:off
		// Granular tokens split by row type so SUM(<col>) gives correct totals without
		// filtering by MESSAGE_TYPE. INPUT row carries prompt-side counts (input + cache),
		// RESPONSE row carries assistant-side counts (output + thinking), the response
		// time and the cost, so each call's time and cost count once. Both rows carry
		// the source billed.
		String messageBody = keepInputOutput ? this.prompt : null;
		String responseBody = keepInputOutput ? this.response : null;
		ModelInferenceLogsUtils.doRecordMessage(
			this.messageId,
			this.transactionId,
			INPUT,
			messageBody,
			this.messageMethod,
			this.promptTokens,
			this.inputTokens,
			null, // output tokens belong on the RESPONSE row
			this.cacheReadTokens,
			this.cacheCreationTokens,
			null, // thinking tokens belong on the RESPONSE row
			null, // response time belongs on the RESPONSE row
			this.inputTime,
			this.engine.getEngineId(),
			insightId,
			this.sessionId,
			this.roomId,
			userIdAndType,
			userName,
			userEmail,
			this.billedSourceType,
			this.billedSubjectId,
			this.billedSubjectType,
			null, // cost belongs on the RESPONSE row
			null // the provider's request id belongs on the RESPONSE row
		);
		ModelInferenceLogsUtils.doRecordMessage(
			this.transactionId,
			this.transactionId,
			RESPONSE,
			responseBody,
			this.messageMethod,
			this.responseTokens,
			null, // input tokens belong on the INPUT row
			this.outputTokens,
			null, // cache_read belongs on the INPUT row
			null, // cache_creation belongs on the INPUT row
			this.thinkingTokens,
			millisecondsDouble,
			this.responseTime,
			this.engine.getEngineId(),
			insightId,
			this.sessionId,
			this.roomId,
			userIdAndType,
			userName,
			userEmail,
			this.billedSourceType,
			this.billedSubjectId,
			this.billedSubjectType,
			this.costMicros,
			this.providerRequestId
		);
		// @formatter:on
	}
}
