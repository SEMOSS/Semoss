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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Response object for a multi modal embeddings call. Unlike
 * {@link EmbeddingsModelEngineResponse}, the embeddings are broken out by
 * modality ({@code text}, {@code image}, {@code video}) and each entry is kept
 * at its original input index, so a per-input error lines up with the input
 * that produced it.
 *
 * The object also represents an engine that does not implement multi modal
 * embeddings ({@code implemented == false}). A provider error that fails the
 * whole call is not read here: the engine turns the client's error response
 * into an exception.
 */
public class MultiModalEmbeddingsModelEngineResponse implements Serializable {

	private static final long serialVersionUID = 6903489547668401277L;

	public static final String TEXT = "text";
	public static final String IMAGE = "image";
	public static final String VIDEO = "video";
	public static final String NUMBER_OF_TOKENS_IN_PROMPT = "numberOfTokensInPrompt";
	public static final String METADATA = "metadata";
	public static final String IMPLEMENTED = "implemented";
	public static final String RESPONSE = "response";
	public static final String MESSAGE_TYPE = "messageType";
	public static final String ERROR_MESSAGE_TYPE = "ERROR";

	// per-item keys
	public static final String POSITION = "position";
	public static final String EMBEDDING = "embedding";
	public static final String ERROR = "error";
	public static final String TRUNCATED = "truncated";

	/**
	 * A single per-input embedding result kept at its original input index. On
	 * success {@code embedding} is populated; when the input failed {@code error}
	 * is populated instead. An input the provider failed on carries the client's
	 * error response until the engine gives it the message a user sees
	 * ({@link MultiModalEmbeddingsModelEngineResponse#replaceProviderErrors}); an
	 * input the client could not read carries the client's message.
	 */
	public static class ModalityEmbedding implements Serializable {

		private static final long serialVersionUID = 8874556231455129601L;

		private int position;
		private List<Double> embedding;
		private String error;
		private transient AskErrorModelEngineResponse providerError;
		private Boolean truncated;

		public ModalityEmbedding() {
		}

		public int getPosition() {
			return position;
		}

		public void setPosition(int position) {
			this.position = position;
		}

		public List<Double> getEmbedding() {
			return embedding;
		}

		public void setEmbedding(List<Double> embedding) {
			this.embedding = embedding;
		}

		public String getError() {
			return error;
		}

		public void setError(String error) {
			this.error = error;
		}

		public Boolean getTruncated() {
			return truncated;
		}

		public void setTruncated(Boolean truncated) {
			this.truncated = truncated;
		}

		public Map<String, Object> toMap() {
			Map<String, Object> map = new HashMap<>();
			map.put(POSITION, this.position);
			map.put(EMBEDDING, this.embedding);
			map.put(ERROR, this.error);
			map.put(TRUNCATED, this.truncated);
			return map;
		}

		public static ModalityEmbedding fromMap(Map<?, ?> map) {
			ModalityEmbedding item = new ModalityEmbedding();
			Object positionObj = map.get(POSITION);
			if (positionObj instanceof Number) {
				item.position = ((Number) positionObj).intValue();
			}
			item.embedding = toDoubleList(map.get(EMBEDDING));
			Object errorObj = map.get(ERROR);
			item.providerError = AskErrorModelEngineResponse.fromOutput(errorObj);
			item.error = errorObj == null || item.providerError != null ? null : errorObj.toString();
			Object truncatedObj = map.get(TRUNCATED);
			if (truncatedObj instanceof Boolean) {
				item.truncated = (Boolean) truncatedObj;
			}
			return item;
		}

		private static List<Double> toDoubleList(Object valuesObj) {
			if (!(valuesObj instanceof List)) {
				return null;
			}
			List<?> raw = (List<?>) valuesObj;
			List<Double> values = new ArrayList<>(raw.size());
			for (Object v : raw) {
				if (v instanceof Number) {
					values.add(((Number) v).doubleValue());
				}
			}
			return values;
		}
	}

	private List<ModalityEmbedding> text = new ArrayList<>();
	private List<ModalityEmbedding> image = new ArrayList<>();
	private List<ModalityEmbedding> video = new ArrayList<>();
	private Integer numberOfTokensInPrompt = 0;
	private Map<String, Object> metadata;

	private boolean implemented = true;
	private String message;

	public MultiModalEmbeddingsModelEngineResponse() {
	}

	public List<ModalityEmbedding> getText() {
		return text;
	}

	public void setText(List<ModalityEmbedding> text) {
		this.text = text;
	}

	public List<ModalityEmbedding> getImage() {
		return image;
	}

	public void setImage(List<ModalityEmbedding> image) {
		this.image = image;
	}

	public List<ModalityEmbedding> getVideo() {
		return video;
	}

	public void setVideo(List<ModalityEmbedding> video) {
		this.video = video;
	}

	public Integer getNumberOfTokensInPrompt() {
		return numberOfTokensInPrompt;
	}

	public void setNumberOfTokensInPrompt(Integer numberOfTokensInPrompt) {
		this.numberOfTokensInPrompt = numberOfTokensInPrompt;
	}

	public Map<String, Object> getMetadata() {
		return metadata;
	}

	public void setMetadata(Map<String, Object> metadata) {
		this.metadata = metadata;
	}

	public boolean isImplemented() {
		return implemented;
	}

	public void setImplemented(boolean implemented) {
		this.implemented = implemented;
	}

	public String getMessage() {
		return message;
	}

	public void setMessage(String message) {
		this.message = message;
	}

	/**
	 * Gives each input the provider failed on the message for the user in place of
	 * the provider's error, which can name accounts, users, resources and the
	 * policies that refused the call. An input the client could not read keeps the
	 * client's message, which describes that input.
	 *
	 * @param messageForUser makes the message for the user from the client's error
	 *                       response
	 */
	public void replaceProviderErrors(Function<AskErrorModelEngineResponse, String> messageForUser) {
		for (List<ModalityEmbedding> items : Arrays.asList(this.text, this.image, this.video)) {
			if (items == null) {
				continue;
			}
			for (ModalityEmbedding item : items) {
				if (item.providerError != null) {
					item.error = messageForUser.apply(item.providerError);
					item.providerError = null;
				}
			}
		}
	}

	public Map<String, Object> toMap() {
		if (!this.implemented) {
			Map<String, Object> map = new HashMap<>();
			map.put(RESPONSE, this.message);
			map.put(IMPLEMENTED, false);
			return map;
		}
		Map<String, Object> map = new HashMap<>();
		map.put(TEXT, itemsToMaps(this.text));
		map.put(IMAGE, itemsToMaps(this.image));
		map.put(VIDEO, itemsToMaps(this.video));
		map.put(NUMBER_OF_TOKENS_IN_PROMPT, this.numberOfTokensInPrompt);
		if (this.metadata != null && !this.metadata.isEmpty()) {
			map.put(METADATA, this.metadata);
		}
		return map;
	}

	private static List<Map<String, Object>> itemsToMaps(List<ModalityEmbedding> items) {
		List<Map<String, Object>> maps = new ArrayList<>();
		if (items != null) {
			for (ModalityEmbedding item : items) {
				maps.add(item.toMap());
			}
		}
		return maps;
	}

	public static MultiModalEmbeddingsModelEngineResponse notImplemented(String message) {
		MultiModalEmbeddingsModelEngineResponse response = new MultiModalEmbeddingsModelEngineResponse();
		response.implemented = false;
		response.message = message;
		return response;
	}

	public static MultiModalEmbeddingsModelEngineResponse fromObject(Object responseObject) {
		if (!(responseObject instanceof Map<?, ?> modelResponse)) {
			throw new IllegalArgumentException("Expected map output. Instead received value: " + responseObject);
		}
		return fromMap(modelResponse);
	}

	public static MultiModalEmbeddingsModelEngineResponse fromMap(Map<?, ?> modelResponse) {
		// a client's error response is read with AskErrorModelEngineResponse.fromOutput
		if (ERROR_MESSAGE_TYPE.equals(modelResponse.get(MESSAGE_TYPE))) {
			throw new IllegalArgumentException("Expected multi modal embeddings. Instead received an error response");
		}
		MultiModalEmbeddingsModelEngineResponse response = new MultiModalEmbeddingsModelEngineResponse();

		boolean hasModality = modelResponse.containsKey(TEXT) || modelResponse.containsKey(IMAGE)
				|| modelResponse.containsKey(VIDEO);
		if (Boolean.FALSE.equals(modelResponse.get(IMPLEMENTED)) || !hasModality) {
			response.implemented = false;
			Object messageObj = modelResponse.get(RESPONSE);
			response.message = messageObj != null ? messageObj.toString()
					: "This model does not support multi modal embeddings.";
			return response;
		}

		response.text = parseItems(modelResponse.get(TEXT));
		response.image = parseItems(modelResponse.get(IMAGE));
		response.video = parseItems(modelResponse.get(VIDEO));
		response.numberOfTokensInPrompt = AbstractModelEngineResponse
				.getTokens(modelResponse.get(NUMBER_OF_TOKENS_IN_PROMPT));
		if (modelResponse.get(METADATA) instanceof Map<?, ?> metadata) {
			response.metadata = new HashMap<>();
			metadata.forEach((key, value) -> response.metadata.put(String.valueOf(key), value));
		}
		return response;
	}

	private static List<ModalityEmbedding> parseItems(Object itemsObj) {
		List<ModalityEmbedding> items = new ArrayList<>();
		if (itemsObj instanceof List<?> itemObjs) {
			for (Object itemObj : itemObjs) {
				if (itemObj instanceof Map<?, ?> item) {
					items.add(ModalityEmbedding.fromMap(item));
				}
			}
		}
		return items;
	}
}
