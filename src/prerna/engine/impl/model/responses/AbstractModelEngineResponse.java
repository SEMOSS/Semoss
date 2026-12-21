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
package prerna.engine.impl.model.responses;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public abstract class AbstractModelEngineResponse<T> implements Serializable {

	private static final long serialVersionUID = 1L;

	public static final String RESPONSE = "response";
	public static final String NUMBER_OF_TOKENS_IN_PROMPT = "numberOfTokensInPrompt";
	public static final String NUMBER_OF_TOKENS_IN_RESPONSE = "numberOfTokensInResponse";
	public static final String NUMBER_OF_CACHE_READ_TOKENS = "numberOfCacheReadTokens";
	public static final String NUMBER_OF_CACHE_CREATION_TOKENS = "numberOfCacheCreationTokens";
	public static final String NUMBER_OF_THINKING_TOKENS = "numberOfThinkingTokens";
	/**
	 * The id the provider gave the call (a Bedrock request id, an OpenAI or Anthropic
	 * request id, and so on). A Python client sets it so the call can be matched with
	 * the provider's own log or invoice. It is recorded in the inference logs and is
	 * not sent on to the caller.
	 */
	public static final String PROVIDER_REQUEST_ID = "providerRequestId";
	/** The longest provider request id kept, the width of the log column */
	public static final int MAX_PROVIDER_REQUEST_ID_LENGTH = 255;
	public static final String USAGE_RESTRICTION_KEY = "usageRestriction";
	public static final String USAGE_RESTRICTION_MODE = "restrictedBy";
	public static final String USAGE_RESTRICTION_CURRENT_VALUE = "currentValue";
	public static final String USAGE_RESTRICTION_MAX_VALUE = "maxValue";
	public static final String USAGE_LIMITS_KEY = "usageLimits";
	/**
	 * Set by a Python client when the answer stopped at an output maximum its usage
	 * ceiling lowered
	 */
	public static final String USAGE_CAPPED_KEY = "usageCapped";

	protected T response;
	protected Integer numberOfTokensInPrompt;
	protected Integer numberOfTokensInResponse;
	protected Integer numberOfCacheReadTokens;
	protected Integer numberOfCacheCreationTokens;
	protected Integer numberOfThinkingTokens;
	protected String providerRequestId;
	protected Map<String, Object> usageRestriction = null;
	protected Map<String, Object> usageLimits = null;
	protected boolean usageCapped = false;

	public AbstractModelEngineResponse(T response, Integer numberOfTokensInPrompt, Integer numberOfTokensInResponse) {
		this.response = response;
		this.numberOfTokensInPrompt = numberOfTokensInPrompt;
		this.numberOfTokensInResponse = numberOfTokensInResponse;
	}

	public T getResponse() {
		return response;
	}

	public void setResponse(T response) {
		this.response = response;
	}

	public Integer getNumberOfTokensInPrompt() {
		return numberOfTokensInPrompt;
	}

	public void setNumberOfTokensInPrompt(Integer numberOfTokensInPrompt) {
		this.numberOfTokensInPrompt = numberOfTokensInPrompt;
	}

	public Integer getNumberOfTokensInResponse() {
		return numberOfTokensInResponse;
	}

	public void setNumberOfTokensInResponse(Integer numberOfTokensInResponse) {
		this.numberOfTokensInResponse = numberOfTokensInResponse;
	}

	public Integer getNumberOfCacheReadTokens() {
		return numberOfCacheReadTokens;
	}

	public void setNumberOfCacheReadTokens(Integer numberOfCacheReadTokens) {
		this.numberOfCacheReadTokens = numberOfCacheReadTokens;
	}

	public Integer getNumberOfCacheCreationTokens() {
		return numberOfCacheCreationTokens;
	}

	public void setNumberOfCacheCreationTokens(Integer numberOfCacheCreationTokens) {
		this.numberOfCacheCreationTokens = numberOfCacheCreationTokens;
	}

	public Integer getNumberOfThinkingTokens() {
		return numberOfThinkingTokens;
	}

	public void setNumberOfThinkingTokens(Integer numberOfThinkingTokens) {
		this.numberOfThinkingTokens = numberOfThinkingTokens;
	}

	public String getProviderRequestId() {
		return providerRequestId;
	}

	/**
	 * Sets the id the provider gave the call. Blank is kept as null, and an id longer
	 * than the log column is cut to fit rather than lost.
	 *
	 * @param providerRequestId the provider's id for the call, or null
	 */
	public void setProviderRequestId(String providerRequestId) {
		if (providerRequestId == null || providerRequestId.isBlank()) {
			this.providerRequestId = null;
			return;
		}
		String trimmed = providerRequestId.trim();
		this.providerRequestId = trimmed.length() > MAX_PROVIDER_REQUEST_ID_LENGTH
				? trimmed.substring(0, MAX_PROVIDER_REQUEST_ID_LENGTH)
				: trimmed;
	}

	public Map<String, Object> getUsageRestriction() {
		return usageRestriction;
	}

	public void setUsageRestriction(Map<String, Object> usageRestriction) {
		this.usageRestriction = usageRestriction;
	}

	/**
	 * The usage limits the call was billed under, sent with the response as its
	 * {@code usageLimits}.
	 *
	 * @return the usage limits the call was billed under: the source billed, each
	 *         rule's use and reset time, the ceilings, and whether the answer was
	 *         capped; null when no limit applies
	 */
	public Map<String, Object> getUsageLimits() {
		return usageLimits;
	}

	public void setUsageLimits(Map<String, Object> usageLimits) {
		this.usageLimits = usageLimits;
	}

	/**
	 * Whether the answer was cut short by its usage ceiling, which the usage limits
	 * on the response report as {@code capped}.
	 *
	 * @return whether the answer stopped at an output maximum the call's usage
	 *         ceiling lowered
	 */
	public boolean isUsageCapped() {
		return usageCapped;
	}

	public void setUsageCapped(boolean usageCapped) {
		this.usageCapped = usageCapped;
	}

	public Map<String, Object> toMap() {
		Map<String, Object> responseMap = new HashMap<>();
		responseMap.put(RESPONSE, this.response);
		responseMap.put(NUMBER_OF_TOKENS_IN_PROMPT, this.numberOfTokensInPrompt);
		responseMap.put(NUMBER_OF_TOKENS_IN_RESPONSE, this.numberOfTokensInResponse);
		if (this.numberOfCacheReadTokens != null) {
			responseMap.put(NUMBER_OF_CACHE_READ_TOKENS, this.numberOfCacheReadTokens);
		}
		if (this.numberOfCacheCreationTokens != null) {
			responseMap.put(NUMBER_OF_CACHE_CREATION_TOKENS, this.numberOfCacheCreationTokens);
		}
		if (this.numberOfThinkingTokens != null) {
			responseMap.put(NUMBER_OF_THINKING_TOKENS, this.numberOfThinkingTokens);
		}
		if (this.usageRestriction != null) {
			responseMap.put(USAGE_RESTRICTION_KEY, this.usageRestriction);
		}
		if (this.usageLimits != null) {
			responseMap.put(USAGE_LIMITS_KEY, this.usageLimits);
		}
		return responseMap;
	}

	protected static Integer getTokens(Object numTokens) {
		if (numTokens instanceof Integer) {
			return (Integer) numTokens;
		} else if (numTokens instanceof Long) {
			return ((Long) numTokens).intValue();
		} else if (numTokens instanceof Double) {
			return ((Double) numTokens).intValue();
		} else if (numTokens instanceof Number) {
			return ((Number) numTokens).intValue();
		} else if (numTokens instanceof String) {
			return Integer.valueOf((String) numTokens);
		} else {
			return null;
		}
	}
}
