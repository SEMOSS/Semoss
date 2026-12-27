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
package prerna.reactor.model;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.usage.AdmittedModelCall;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

public class LLMReactor extends AbstractReactor {

	/**
	 * One parameter, two accepted names. 'media' is canonical; 'image' is a
	 * deprecated legacy alias, kept only so existing pixels keep working. Keeping
	 * them in a single aliased key definition (rather than two keys) means the
	 * positional argument order is unchanged and the MCP JSON advertises just
	 * 'media'.
	 */
	private static final String MEDIA_KEY = ReactorKeysEnum.MEDIA.getKey() + "," + ReactorKeysEnum.IMAGE.getKey();

	/**
	 * A value that is one link and nothing else, such as
	 * {@code https://example.com/cat.png}, {@code gs://bucket/cat.png} or a data
	 * URI
	 */
	private static final Pattern LINK = Pattern.compile("(?:data:|[A-Za-z][A-Za-z0-9+.-]*://)\\S+");

	/**
	 * Sets the keys the reactor takes: the model and the prompt are required, and
	 * the rest are optional.
	 */
	public LLMReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.COMMAND.getKey(),
				ReactorKeysEnum.CONTEXT.getKey(), ReactorKeysEnum.USE_HISTORY.getKey(),
				ReactorKeysEnum.PARAM_VALUES_MAP.getKey(), ReactorKeysEnum.ROOM_ID.getKey(), MEDIA_KEY,
				ReactorKeysEnum.URL.getKey(), };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(ReactorKeysEnum.ENGINE.getKey());
		String roomId = this.keyValue.get(ReactorKeysEnum.ROOM_ID.getKey());
		User user = this.insight.getUser();

		if (!SecurityEngineUtils.userCanViewEngine(user, engineId)) {
			throw new IllegalArgumentException(
					"Model " + engineId + " does not exist or user does not have access to this model");
		}

		String question = this.keyValue.get(ReactorKeysEnum.COMMAND.getKey());
		String context = this.keyValue.get(ReactorKeysEnum.CONTEXT.getKey());

		Map<String, Object> paramMap = getParamMap();
		IModelEngine modelEngine = Utility.getModel(engineId);
		if (paramMap == null) {
			paramMap = new HashMap<String, Object>();
		}
		// the usage ceiling comes from the usage limits that apply, never from the
		// caller
		paramMap.remove(AdmittedModelCall.USAGE_CEILING);
		Boolean useHistoryParam = Boolean
				.parseBoolean(this.keyValue.getOrDefault(ReactorKeysEnum.USE_HISTORY.getKey(), "true") + "");
		paramMap.put("use_history", useHistoryParam);

		List<String> inputMedia = getMediaInputs();
		List<String> inputMediaURLs = getMediaURLs();

		String parentRoomId = resolveParentRoomId(paramMap, roomId);

		Room room = useHistoryParam
				? RoomUtils.createRoomIfNotExists(roomId, insight, modelEngine, question, null, null, null, null,
						parentRoomId)
				: RoomUtils.createRoomForStatelessAsk(roomId, insight, modelEngine, question, null, null, null, null,
						parentRoomId);
		List<String> copiedMedia = RoomUtils.copyFilesToRoomFolder(inputMedia, room, insight);

		InputMessage msg = InputMessage.builder(room).withSystemPrompt(context).withText(question)
				.withModelType(modelEngine.getModelType()).withParamMap(paramMap).withMediaInputs(copiedMedia, room)
				.withMediaUrls(inputMediaURLs).build();

		ResponseMessage response = room.ask(msg, modelEngine);
		return new NounMetadata(response.getModelEngineResponse().toMap(), PixelDataType.MAP,
				PixelOperationType.OPERATION);
	}

	// ----------- media/file helpers, paramMap etc. -------------
	/**
	 * Media files to attach to the message, from either accepted name, or else from
	 * the values passed without a name that are not links. Not images-only: any
	 * file type the model accepts (pdf, document, spreadsheet, audio, video)
	 * travels the same way.
	 *
	 * @return the files, each as a file name or a base64 data URI; empty when none
	 *         are given
	 */
	private List<String> getMediaInputs() {
		List<String> named = getListStringForAliasedKey(MEDIA_KEY);
		return named.isEmpty() ? getUnnamedMedia(false) : named;
	}

	/**
	 * The URLs of the media to attach to the message, from the {@code url} key, or
	 * else the links passed without a name.
	 *
	 * @return the URLs; empty when none are given
	 */
	private List<String> getMediaURLs() {
		List<String> named = getListStringForAliasedKey(ReactorKeysEnum.URL.getKey());
		return named.isEmpty() ? getUnnamedMedia(true) : named;
	}

	/**
	 * The values passed without a name that may be media, as links or as files. The
	 * ones {@link #organizeKeys()} reads as the model and the prompt are not media,
	 * so {@code LLM("engine id", "question")} attaches nothing.
	 *
	 * @param links true for the links, false for the values that are not links,
	 *              which are file names and the base64 data URIs that are saved as
	 *              files
	 * @return the values as text, in the order they were passed; empty when there
	 *         are none
	 */
	private List<String> getUnnamedMedia(boolean links) {
		// the unnamed values fill the keys that were not named, in the order of the
		// keys: the model comes first and then the prompt
		int next = 0;
		for (String key : List.of(ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.COMMAND.getKey())) {
			GenRowStruct named = this.store.getGenRowStruct(key);
			if (named == null || named.isEmpty()) {
				next++;
			}
		}

		List<String> media = new ArrayList<>();
		for (int i = next; i < this.curRow.size(); i++) {
			String value = this.curRow.get(i) + "";
			// a data URI that is saved as a file is not a link too, so it is attached
			// once
			boolean isLink = LINK.matcher(value.trim()).matches() && !RoomUtils.isBase64MediaDataUri(value);
			if (isLink == links) {
				media.add(value);
			}
		}
		return media;
	}

	/**
	 * Reads the model call's parameters: the {@code paramValues} map, else the
	 * first map passed without a name; null when there is neither.
	 *
	 * @return the parameters, or null when none are given
	 */
	@SuppressWarnings("unchecked")
	private Map<String, Object> getParamMap() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(ReactorKeysEnum.PARAM_VALUES_MAP.getKey());
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<String, Object>) mapInputs.get(0).getValue();
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return (Map<String, Object>) mapInputs.get(0).getValue();
		}
		return null;
	}

	/**
	 * Takes the {@code PARENT_ROOM_ID} entry out of the model call's parameters, so
	 * it is not sent to the model, and reads which room the call's room is a
	 * sub-conversation of.
	 *
	 * @param paramMap the model call's parameters, which the entry is removed from
	 * @param roomId   the room the call is made in, or null when none is given
	 * @return the parent room's id, or null when none is given or it is the call's
	 *         own room
	 */
	private String resolveParentRoomId(Map<String, Object> paramMap, String roomId) {
		Object raw = paramMap.remove("PARENT_ROOM_ID");
		if (raw == null) {
			return null;
		}
		String parentRoomId = raw.toString().trim();
		if (parentRoomId.isEmpty() || parentRoomId.equals(roomId)) {
			return null;
		}
		return parentRoomId;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("This method is used to run an LLM text-generation call").key(
				ReactorKeysEnum.ROOM_ID,
				"This is the room ID that will be used for storing messages. If no room id is passed in, then insight id will be used for the room")
				.key(ReactorKeysEnum.COMMAND, "This is the prompt to execute against the LLM")
				.key(ReactorKeysEnum.CONTEXT, "The system prompt to use for the LLM call")
				.key(ReactorKeysEnum.MEDIA,
						"This is an array of media file names that have already been uploaded to the insight folder, or base64 data URIs (e.g. data:image/jpeg;base64,.... or data:application/pdf;base64,....). "
								+ "Any file type is accepted here - image, pdf, document, spreadsheet, audio, video - and what actually gets used depends on what the model supports.")
				.key(ReactorKeysEnum.URL,
						"This is an array of media file urls whose contents will be fetched when building the message content.")
				.key(ReactorKeysEnum.PARAM_VALUES_MAP,
						"Map containing the key-value pairs for model parameters like 'temperature', 'top_p', etc. "
								+ "In addition, you can pass in 'full_prompt' to represent a full prompt and history via ChatML format which will ignore inputs for "
								+ Arrays.asList(ReactorKeysEnum.COMMAND.getKey(), ReactorKeysEnum.CONTEXT.getKey(),
										ReactorKeysEnum.USE_HISTORY.getKey(), ReactorKeysEnum.MEDIA.getKey(),
										ReactorKeysEnum.URL.getKey())
								+ ". Media for a full_prompt call has to travel inside the prompt as content parts instead.")
				.key(ReactorKeysEnum.USE_HISTORY,
						"Boolean true/false to determine if we should incorporate the user's chat history based on the previous chats in this insight id. "
								+ "Default is true. This is the same as passing 'use_history' in the "
								+ ReactorKeysEnum.PARAM_VALUES_MAP.getKey() + " key-value map");
	}

}
