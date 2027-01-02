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
package prerna.reactor;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.Strings;
import org.apache.commons.text.StringSubstitutor;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONArray;
import org.json.JSONObject;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

import prerna.algorithm.api.ITableDataFrame;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.CustomReactorSecurity;
import prerna.auth.User;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.mcp.MCPUtility.MCPExecution;
import prerna.sablecc2.comm.InMemoryConsole;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.security.TypeReference;
import prerna.util.AssetUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.gson.LocalDateTimeAdapter;
import prerna.util.gson.ZonedDateTimeAdapter;
import prerna.util.sandbox.SandboxPaths;

/**
 * Base class of every reactor. It holds the inputs a pixel passes, gives
 * reactors typed ways to read them, builds the help text and the MCP tool of a
 * reactor from its {@link #getReactorDefinition()}, and has the shared checks
 * for a signed in user and for files of the insight folder.
 *
 * <p>
 * A reactor sets {@link #keysToGet} and {@link #keyRequired} in its
 * constructor, calls {@link #organizeKeys()} in {@code execute()}, and reads
 * the values from {@link #keyValue} or with the {@code read...} and
 * {@code get...} methods.
 * </p>
 */
public abstract class AbstractReactor implements IReactor {

	protected static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
			.registerTypeAdapter(LocalDateTime.class, new LocalDateTimeAdapter())
			.registerTypeAdapter(ZonedDateTime.class, new ZonedDateTimeAdapter()).create();

	private static final Logger classLogger = LogManager.getLogger(AbstractReactor.class);
	// get the directory separator
	public static final String DIR_SEPARATOR = "/";
	protected static final String ALL_NOUN_STORE = "all";

	protected Insight insight = null;
	protected PixelPlanner planner = null;

	// keep track of parent reactor and all children reactors
	protected IReactor parentReactor = null;
	protected List<IReactor> childReactor = Collections.synchronizedList(new ArrayList<IReactor>());

	// keep track of the original signature passed in
	// and the signature when we do basic replacements in the pixel
	protected String signature = null;
	protected String originalSignature = null;
	protected String operationName = null;

	protected String curNoun = null;

	protected NounStore store = null;
	protected IReactor.TYPE type = IReactor.TYPE.FLATMAP;
	protected IReactor.STATUS status = null;
	protected GenRowStruct curRow = null;

	protected String reactorName = "";
	protected String[] asName = null;
	protected List<String> outputFields = null;
	protected List<String> outputTypes = null;

	@Deprecated
	protected Map<String, Object> propStore = new ConcurrentHashMap<>();

	protected Lambda runner = null;

	protected String[] defaultOutputAlias;
	protected boolean evaluate = false;

	// all the different keys to get
	public String[] keysToGet = new String[] {};
	// which of these are optional : 1 means required, 0 means optional
	protected int[] keyRequired = null;
	// single or multi if 1 multi if 0 single
	protected int[] keyMulti = null;

	// defaults if one exists
	protected Object[] keyDefaults = new Object[] {};
	public Map<String, String> keyValue = new ConcurrentHashMap<>();

	public AbstractReactor() {

	}

	/*
	 * Methods for merging up the noun store across reactors
	 */

	@Override
	public void mergeUp() {
		// merge this reactor into the parent reactor
		if (parentReactor != null) {
			NounMetadata data = new NounMetadata(this, PixelDataType.LAMBDA);
			this.parentReactor.getCurRow().add(data);
		}
	}

	@Override
	public List<NounMetadata> getInputs() {
		List<NounMetadata> inputs = Collections.synchronizedList(new ArrayList<NounMetadata>());
		// grab all the nouns in the noun store
		Set<String> nounKeys = this.getNounStore().nounRow.keySet();
		for (String nounKey : nounKeys) {
			// grab the genrowstruct for the noun
			// and add its vector to the inputs list
			GenRowStruct struct = this.getNounStore().getGenRowStruct(nounKey);
			inputs.addAll(struct.vector);
		}

		// we also need to account for some special cases
		// when we have a filter reactor
		// it doesn't get added as an op
		// so we need to go through the child of this reactor
		// and if it has a filter
		// add its nouns to the inputs for this reactor
		for (IReactor child : childReactor) {
			List<NounMetadata> childInputs = child.getInputs();
			if (childInputs != null) {
				inputs.addAll(childInputs);
			}
		}

		return inputs;
	}

	@Override
	public List<NounMetadata> getOutputs() {
		// Default operation for the abstract is to return the asName aliases as the
		// outputs
		if (this.asName != null) {
			List<NounMetadata> outputs = Collections.synchronizedList(new ArrayList<NounMetadata>());
			for (String alias : this.asName) {
				NounMetadata aliasNoun = new NounMetadata(alias, PixelDataType.ALIAS);
				outputs.add(aliasNoun);
			}
			return outputs;
		}
		return null;
	}

	@Override
	public void updatePlan() {
		// at this point, the inner child is still just part of a
		// larger parent
		// we only need to update the plan when the full pixel
		// is loaded
		if (this.parentReactor != null) {
			return;
		}

		// get the inputs and outputs
		// and add this to the plan using the signature
		// of the reactor
		List<NounMetadata> inputs = this.getInputs();
		List<NounMetadata> outputs = this.getOutputs();

		if (inputs != null && !inputs.isEmpty()) {
			List<String> strInputs = new ArrayList<String>();
			for (int inputIndex = 0; inputIndex < inputs.size(); inputIndex++) {

				NounMetadata noun = inputs.get(inputIndex);
				PixelDataType type = noun.getNounType();
				if (type == PixelDataType.COLUMN) {
					strInputs.add(noun.getValue() + "");
				}
			}
			this.planner.addInputs(this.signature, strInputs, TYPE.FLATMAP);
		}

		if (outputs != null && !outputs.isEmpty()) {
			List<String> strOutputs = Collections.synchronizedList(new ArrayList<String>());
			for (int outputIndex = 0; outputIndex < outputs.size(); outputIndex++) {
				NounMetadata noun = outputs.get(outputIndex);
				PixelDataType type = noun.getNounType();
				if (type == PixelDataType.COLUMN) {
					strOutputs.add(noun.getValue() + "");
				}
			}

			this.planner.addOutputs(this.signature, strOutputs, TYPE.FLATMAP);
		}
	}

	@Override
	public Map<String, List<Map>> getStoreMap() {
		Map<String, List<Map>> inputMap = new HashMap<>();

		for (int keyIndex = 0; keyIndex < keysToGet.length; keyIndex++) {
			String key = keysToGet[keyIndex];
			if (this.store.getGenRowStruct(key) != null) {
				GenRowStruct grs = this.store.getGenRowStruct(key);
				if (!grs.isEmpty()) {
					List<Map> inputVals = new ArrayList<>();
					for (int i = 0; i < grs.size(); i++) {
						inputVals.add(processNounMetadata(grs.getNoun(i)));
					}
					inputMap.put(keysToGet[keyIndex], inputVals);
				}
			}
		}

		// fill in order based on whatever is left
		int counter = 0;
		if (this.curRow != null && !this.curRow.isEmpty()) {
			for (int keyIndex = 0; keyIndex < keysToGet.length; keyIndex++) {
				if (!inputMap.containsKey(keysToGet[keyIndex])) {
					List<Map> singleObj = new ArrayList<>();
					singleObj.add(processNounMetadata(this.curRow.getNoun(counter)));
					inputMap.put(keysToGet[keyIndex], singleObj);
					// increase counter index
					counter++;
				}

				if (counter >= this.curRow.size()) {
					break;
				}
			}
		}

		// now go through the noun store for anything else
		// in case the keysToGet is not accurate
		for (String nounKey : this.getNounStore().getNounKeys()) {
			if (nounKey.equals("all")) {
				continue;
			}
			if (!inputMap.containsKey(nounKey)) {
				GenRowStruct grs = this.store.getGenRowStruct(nounKey);
				if (!grs.isEmpty()) {
					List<Map> inputVals = new ArrayList<>();
					for (int i = 0; i < grs.size(); i++) {
						inputVals.add(processNounMetadata(grs.getNoun(i)));
					}
					inputMap.put(nounKey, inputVals);
				}
			}
		}

		return inputMap;
	}

	/**
	 * Describe one input as a map that can be written as JSON, with its
	 * {@code type} and its {@code value}. A nested reactor is described by its own
	 * inputs, and a frame by its type and names.
	 *
	 * @param noun the input to describe
	 * @return the type and value of the input
	 */
	public Map<String, Object> processNounMetadata(NounMetadata noun) {
		PixelDataType type = noun.getNounType();
		if (type == PixelDataType.LAMBDA) {
			return processLambdaNounMap(noun);
		} else if (type == PixelDataType.FRAME) {
			return processFrameNounMap(noun);
		} else {
			return processBasicNounMap(noun);
		}
	}

	/**
	 * Describe a nested reactor, with the inputs of that reactor as the value.
	 *
	 * @param noun an input that holds a reactor
	 * @return the type and value of the input
	 */
	private Map<String, Object> processLambdaNounMap(NounMetadata noun) {
		Map<String, Object> lambdaMap = new HashMap<>();
		lambdaMap.put("type", noun.getNounType().getKey());
		// the value is another PixelOperation
		lambdaMap.put("value", ((IReactor) noun.getValue()).getStoreMap());
		return lambdaMap;
	}

	/**
	 * Describe an input by its type and its value as it is.
	 *
	 * @param noun the input
	 * @return the type and value of the input
	 */
	private Map<String, Object> processBasicNounMap(NounMetadata noun) {
		Map<String, Object> basicInput = new HashMap<>();
		basicInput.put("type", noun.getNounType().getKey());
		basicInput.put("value", noun.getValue());
		return basicInput;
	}

	/**
	 * Describe a frame by its type and its original name, and by its query name
	 * when that is a different one. An input that is already a frame map is given
	 * back as it is.
	 *
	 * @param noun an input that holds a frame or a frame map
	 * @return the type and value of the input
	 */
	private Map<String, Object> processFrameNounMap(NounMetadata noun) {
		if (noun.getOpType().contains(PixelOperationType.FRAME_MAP)) {
			return processBasicNounMap(noun);
		}
		Map<String, Object> frameMap = new HashMap<>();
		ITableDataFrame frame = (ITableDataFrame) noun.getValue();
		frameMap.put(ReactorKeysEnum.FRAME_TYPE.getKey(), frame.getFrameType().getTypeAsString());
		String name = frame.getOriginalName();
		if (name != null) {
			frameMap.put(PixelDataType.ALIAS.getKey(), name);
			if (!name.equals(frame.getName())) {
				frameMap.put("queryName", frame.getName());
			}
		}

		Map<String, Object> nounStructure = new HashMap<>();
		nounStructure.put("type", PixelDataType.FRAME_MAP.getKey());
		nounStructure.put("value", frameMap);
		return nounStructure;
	}

	/////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////

	/*
	 * Noun store methods
	 */

	@Override
	public void In() {
		curNoun(ALL_NOUN_STORE);
	}

	@Override
	public Object Out() {
		return this.parentReactor;
	}

	@Override
	public void curNoun(String noun) {
		this.curNoun = noun;
		curRow = makeNoun(noun);
	}

	@Override
	public GenRowStruct getCurRow() {
		return curRow;
	}

	@Override
	public void closeNoun(String noun) {
		curRow = store.getGenRowStruct(ALL_NOUN_STORE);
	}

	/**
	 * Get the values of a key from the noun store, starting an empty entry for the
	 * key when there is none.
	 *
	 * @param noun the key
	 * @return the values of the key, never null
	 */
	protected GenRowStruct makeNoun(String noun) {
		GenRowStruct newRow = null;
		getNounStore();
		newRow = store.makeGenRowStruct(noun);
		return newRow;
	}

	@Override
	public NounStore getNounStore() {
		if (this.store == null) {
			store = new NounStore(operationName);
		}
		return store;
	}

	@Override
	public void setNounStore(NounStore store) {
		this.store = store;
	}

	/////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////
	/////////////////////////////////////////////////////////////////////////////

	/*
	 * General Setters / Getters
	 */

	@Override
	public void setPixel(String operation, String fullOperation) {
		this.operationName = operation;
		this.signature = fullOperation;
		this.originalSignature = fullOperation;
	}

	@Override
	public void setInsight(Insight insight) {
		this.insight = insight;
	}

	@Override
	public String[] getPixel() {
		return new String[] { operationName, signature };
	}

	@Override
	public void setParentReactor(IReactor parentReactor) {
		this.parentReactor = parentReactor;
	}

	@Override
	public IReactor getParentReactor() {
		return this.parentReactor;
	}

	@Override
	public void setChildReactor(IReactor childReactor) {
		this.childReactor.add(childReactor);
	}

	@Override
	public List<IReactor> getChildReactors() {
		return this.childReactor;
	}

	@Override
	public void setName(String reactorName) {
		this.reactorName = reactorName;
	}

	@Override
	public String getName() {
		if (reactorName.isEmpty()) {
			reactorName = this.getClass().getName().replace("Reactor", "");
		}
		return this.reactorName;
	}

	/**
	 * The name a pixel calls this reactor by: its class name without the
	 * {@code Reactor} suffix, such as {@code ExportEngine}. A subclass gets its own
	 * name, not its parent's.
	 *
	 * @return the pixel name of this reactor
	 */
	protected String getPixelName() {
		String name = this.getClass().getSimpleName();
		return name.endsWith("Reactor") ? name.substring(0, name.length() - "Reactor".length()) : name;
	}

	@Override
	public void setPixelPlanner(PixelPlanner planner) {
		this.planner = planner;
	}

	@Override
	public PixelPlanner getPixelPlanner() {
		return this.planner;
	}

	@Override
	public String getSignature() {
		return this.signature;
	}

	@Override
	public String getOriginalSignature() {
		return this.originalSignature;
	}

	/*
	 * Utility methods
	 */

	@Override
	public void modifySignatureFromLambdas() {
		List<NounMetadata> lamList = curRow.getNounsOfType(PixelDataType.LAMBDA);
		// replace all the values that is inside this. this could be a recursive call
		for (int lamIndex = 0; lamIndex < lamList.size(); lamIndex++) {
			NounMetadata thisLambdaMeta = lamList.get(lamIndex);
			IReactor thisReactor = (IReactor) thisLambdaMeta.getValue();
			String rSignature = thisReactor.getOriginalSignature();
			NounMetadata result = thisReactor.execute();// this might further trigger other things

			// The result of a reactor could be a var, if we are doing string replacing we
			// should just replace with the value of that var instead of the var itself
			// reason being the variable is not initialized in the java runtime class
			// through this flow
			if (result.getNounType() == PixelDataType.COLUMN) {
				NounMetadata resultValue = planner.getVariableValue(result.getValue().toString());
				if (resultValue != null) {
					result = resultValue;
				}
			}
			// for compilation reasons
			// if we have a double
			// we dont want it to print with the exponential
			Object replaceValue = result.getValue();
			PixelDataType replaceType = result.getNounType();
			if (replaceType == PixelDataType.CONST_DECIMAL || replaceType == PixelDataType.CONST_INT) {
				// big decimal is easiest way i have seen to do this formatting
				replaceValue = BigDecimal.valueOf(((Number) replaceValue).doubleValue()).toPlainString();
			} else {
				replaceValue = replaceValue + "";
			}
			modifySignature(rSignature, replaceValue.toString());
		}
	}

	@Override
	public void modifySignature(String stringToFind, String stringReplacement) {
		classLogger.debug("Original signature value = {}", this.signature);
		this.signature = Strings.CS.replaceOnce(this.signature, stringToFind, stringReplacement);
		classLogger.debug("New signature value = {}", this.signature);
	}

	/**
	 * The description a reactor sets by overriding this method, or null. A reactor
	 * that declares its description in {@link #getReactorDefinition()} returns null
	 * here.
	 *
	 * @deprecated Declare the description in {@link #getReactorDefinition()}, and
	 *             read it with {@code getReactorDefinition().getDescription()}. To
	 *             migrate an override, move its text into the definition and delete
	 *             the method:
	 *
	 *             <pre>{@code
	 * // before
	 * &#64;Override
	 * public String getReactorDescription() {
	 * 	return "Stop the current execution of a pixel job";
	 * }
	 *
	 * // after
	 * &#64;Override
	 * public ReactorDefinition getReactorDefinition() {
	 * 	return super.getReactorDefinition().description("Stop the current execution of a pixel job");
	 * }
	 * }
	 *             </pre>
	 *
	 *             An override is still read through the definition, so a reactor
	 *             that has not migrated keeps its description.
	 */
	@Deprecated
	public String getReactorDescription() {
		return null;
	}

	/**
	 * The description a reactor sets for a key by overriding this method, or the
	 * shared {@link ReactorKeysEnum} one. A key described in
	 * {@link #getReactorDefinition()} is not seen here.
	 *
	 * @param key the canonical key
	 * @return its description, or null when there is none
	 * @deprecated Describe the key in {@link #getReactorDefinition()}, and read it
	 *             with {@code getReactorDefinition().getKey(key).getDescription()}.
	 *             To migrate an override, turn each branch into a {@code key(...)}
	 *             call and delete the method; {@code super.getReactorDefinition()}
	 *             already gives every other key its shared description:
	 *
	 *             <pre>
	 *             {@code
	 * // before
	 * &#64;Override
	 * protected String getDescriptionForKey(String key) {
	 * 	if (key.equals(ReactorKeysEnum.ID.getKey())) {
	 * 		return "The id for the job";
	 * 	}
	 * 	return super.getDescriptionForKey(key);
	 * }
	 *
	 * // after
	 * &#64;Override
	 * public ReactorDefinition getReactorDefinition() {
	 * 	return super.getReactorDefinition().key(ReactorKeysEnum.ID, "The id for the job");
	 * }
	 * }
	 *             </pre>
	 *
	 *             An override is still read through the definition, so a reactor
	 *             that has not migrated keeps its descriptions.
	 */
	@Deprecated
	protected String getDescriptionForKey(String key) {
		return ReactorKeysEnum.getDescriptionFromKey(key);
	}

	/**
	 * Describes this reactor for its MCP tool, its help text and the SDKs. It
	 * starts from {@code keysToGet} and {@code keyRequired}, with the shared
	 * {@link ReactorKeysEnum} descriptions, and reads the deprecated methods a
	 * reactor still overrides. Override it, call super, and add to what it returns;
	 * a reactor that does not take its parent's keys starts from
	 * {@link #startDefinition()} instead.
	 *
	 * @return a new definition on every call
	 */
	@Override
	public ReactorDefinition getReactorDefinition() {
		return startDefinition();
	}

	/**
	 * The definition every reactor starts from: its keys from {@code keysToGet} and
	 * {@code keyRequired}, with the shared {@link ReactorKeysEnum} descriptions,
	 * and whatever it still declares through the deprecated methods. A reactor that
	 * does not take its parent's keys starts its {@link #getReactorDefinition()}
	 * from this instead of {@code super}, so the parent's descriptions do not apply
	 * to it.
	 *
	 * @return a new definition on every call
	 */
	protected final ReactorDefinition startDefinition() {
		ReactorDefinition definition = new ReactorDefinition(getClass(), this.keysToGet, this.keyRequired);
		definition.description(getReactorDescription());
		for (ReactorDefinition.Key key : definition.getKeys()) {
			key.description(getDescriptionForKey(key.getName()));
			MCP_KEY_TYPE type = getKeyTypeForMCP(key.getName());
			if (type != null && type != defaultKeyType(key.getName())) {
				key.type(ReactorDefinition.javaType(type));
			}
		}
		return definition;
	}

	@Override
	public String getHelp() {
		if (keysToGet == null) {
			return "No help text created for this reactor";
		}
		ReactorDefinition definition = getReactorDefinition();
		StringBuilder help = new StringBuilder();
		String overallDescription = definition.getDescription();
		if (overallDescription == null) {
			overallDescription = "No description present";
		}
		help.append("Description:\n").append(overallDescription).append("\n");
		help.append("Inputs:\n");
		int size = keysToGet.length;
		for (int i = 0; i < size; i++) {
			String keyDefinition = keysToGet[i];
			String canonicalKey = keyDefinition.split(",")[0];
			String helpKeyName = keyDefinition.replace(",", "/");
			help.append("\tinput ").append(i).append(":\t").append(helpKeyName);
			ReactorDefinition.Key key = definition.getKey(canonicalKey.trim());
			String description = key == null ? null : key.getDescription();
			if (description == null) {
				description = "No description present";
			}
			help.append(" =\t").append(description);
			help.append("\n");
		}
		help.append("\nMCP Schema:\n");
		help.append(this.asMcpTool().toString(4));

		if (definition.getOutput() != null) {
			help.append("\nResponse Schema:\n");
			help.append(definition.getOutput().toJsonSchema().toString(4));
		}

		return help.toString();
	}

	@Override
	public Logger getLogger(String className) {
		return getLogger(className, false);
	}

	@Override
	public Logger getLogger(String className, boolean partial) {
		String jobId = ThreadStore.getJobId();
		if (jobId != null) {
			InMemoryConsole retLogger = new InMemoryConsole(className, ThreadStore.getJobId());
			retLogger.setPartial(partial);
			return retLogger;
		}

		return LogManager.getLogger(className);
	}

	/**
	 * The route id of the request this reactor runs for, which a load balancer uses
	 * to send the calls of one session to the same server.
	 *
	 * @return the route id, or null when the request has none
	 */
	protected String getRouteId() {
		return ThreadStore.getRouteId();
	}

	/**
	 * Check that the user of the insight can view or edit an engine.
	 *
	 * @param databaseId the id of the engine
	 * @param edit       true when the user needs edit access, false when view
	 *                   access is enough
	 * @return the same id
	 * @throws IllegalArgumentException when the engine does not exist or the user
	 *                                  does not have the access
	 */
	protected String testDatabaseId(String databaseId, boolean edit) {
		if (edit) {
			// need edit permission
			if (!SecurityEngineUtils.userCanEditEngine(this.insight.getUser(), databaseId)) {
				throw new IllegalArgumentException(
						"Database " + databaseId + " does not exist or user does not have access to the database");
			}
		} else {
			// just need read access
			if (!SecurityEngineUtils.userCanViewEngine(this.insight.getUser(), databaseId)) {
				throw new IllegalArgumentException(
						"Database " + databaseId + " does not exist or user does not have access to the database");
			}
		}
		return databaseId;
	}

	/**
	 * Resolves the engine/project id a reactor should operate on: the id the caller
	 * passed in, else the insight's app context - its context project, else its own
	 * project.
	 *
	 * <p>
	 * This is the standard precedence for reactors whose {@code project}/
	 * {@code engine} key is optional. The context project is what a pixel run under
	 * an app context (and so every project-scoped MCP tool call) already carries,
	 * so those callers do not have to repeat the id they are already scoped to.
	 *
	 * <p>
	 * Named for engine rather than project because the caller-supplied id may be
	 * any catalog id, while the two context fallbacks are always project ids, which
	 * are themselves engine ids ({@code IProject extends IEngine}).
	 *
	 * @param engineId the caller-supplied id, may be null/blank
	 * @return the resolved, trimmed id, never null
	 * @throws IllegalArgumentException when no id was passed and no app context is
	 *                                  set
	 */
	protected String resolveContextEngineId(String engineId) {
		return resolveContextEngineId(engineId, this.insight);
	}

	/**
	 * {@link #resolveContextEngineId(String)} for callers that hold an
	 * {@link Insight} but are not themselves a reactor (tool/decision handlers, for
	 * example), so the precedence lives in one place.
	 *
	 * @param engineId the caller-supplied id, may be null/blank
	 * @param insight  the insight whose context is consulted, may be null
	 * @return the resolved, trimmed id, never null
	 * @throws IllegalArgumentException when no id was passed and no app context is
	 *                                  set
	 */
	public static String resolveContextEngineId(String engineId, Insight insight) {
		String resolved = resolveContextEngineIdOrNull(engineId, insight);
		if (resolved == null) {
			throw new IllegalArgumentException("Must provide the project id or set the app context");
		}
		return resolved;
	}

	/**
	 * {@link #resolveContextEngineId(String)} for reactors that can carry on
	 * without a project rather than fail: same precedence, but returns null instead
	 * of throwing when nothing resolves.
	 *
	 * @param engineId the caller-supplied id, may be null/blank
	 * @return the resolved, trimmed id, or null when there is none
	 */
	protected String resolveContextEngineIdOrNull(String engineId) {
		return resolveContextEngineIdOrNull(engineId, this.insight);
	}

	/**
	 * {@link #resolveContextEngineIdOrNull(String)} for callers that hold an
	 * {@link Insight} but are not themselves a reactor.
	 *
	 * @param engineId the caller-supplied id, may be null/blank
	 * @param insight  the insight whose context is consulted, may be null
	 * @return the resolved, trimmed id, or null when there is none
	 */
	public static String resolveContextEngineIdOrNull(String engineId, Insight insight) {
		if (ValueUtils.isBlank(engineId) && insight != null) {
			engineId = insight.getContextProjectId();
		}
		if (ValueUtils.isBlank(engineId) && insight != null) {
			engineId = insight.getProjectId();
		}
		return ValueUtils.isBlank(engineId) ? null : engineId.trim();
	}

	/**
	 * Refuses a user who cannot edit an engine or project, as an editor or an
	 * owner.
	 *
	 * @param engine the engine or project
	 * @param user   the user whose access is checked
	 * @throws NullPointerException     when the engine is null
	 * @throws IllegalArgumentException when the user cannot edit it
	 * @deprecated a custom reactor asks
	 *             {@link CustomReactorSecurity#userCanEditEngine} or
	 *             {@link CustomReactorSecurity#userCanEditProject}, and a platform
	 *             reactor calls
	 *             {@link SecurityCachedAccessUtils#checkEngineEditSecurity}
	 */
	@Deprecated
	protected void checkEngineEditSecurity(IEngine engine, User user) {
		SecurityCachedAccessUtils.checkEngineEditSecurity(engine, user);
	}

	/*
	 * Methods to quickly retrieve inputs in the noun store
	 */

	/**
	 * Convenience method to allow order-based or named noun inputs. This method
	 * populates the reactor's internal `keyValue` map from the `NounStore`. It
	 * supports aliasing for keys defined in `keysToGet` using a comma-separated
	 * format (e.g., "key,alias1,alias2"). The first key in the definition is
	 * treated as the canonical key.
	 */
	protected void organizeKeys() {
		// First, process named nouns from the store
		if (this.getNounStore().size() > 0) {
			for (String keyDefinition : keysToGet) {
				String[] keyAliases = keyDefinition.split(",");
				String canonicalKey = keyAliases[0];

				// Don't process if we already found a value for this canonical key
				if (keyValue.containsKey(canonicalKey)) {
					continue;
				}

				for (String alias : keyAliases) {
					GenRowStruct grs = this.store.getGenRowStruct(alias);
					if (grs != null && !grs.isEmpty()) {
						keyValue.put(canonicalKey, grs.get(0) + "");
						// Found a value, break to the next key definition
						break;
					}
				}
			}
		}

		// Second, fill in missing keys from the ordered curRow
		int counter = 0;
		if (this.curRow != null && !this.curRow.isEmpty()) {
			for (String keyDefinition : keysToGet) {
				String canonicalKey = keyDefinition.split(",")[0];
				if (!keyValue.containsKey(canonicalKey)) {
					if (counter < this.curRow.size()) {
						keyValue.put(canonicalKey, this.curRow.get(counter) + "");
						counter++;
					}
				}
			}
		}

		// Finally, check for required keys
		checkOptional();
	}

	/**
	 * Check which inputs are optional or required and throw an error if any
	 * required inputs are not defined. This method supports aliased keys, providing
	 * a more informative error message.
	 */
	protected void checkOptional() {
		StringBuilder nullMessage = new StringBuilder();
		if (keyRequired != null) {
			for (int i = 0; i < keyRequired.length; i++) {
				if (keyRequired[i] == 1) {
					String keyDefinition = keysToGet[i];
					String canonicalKey = keyDefinition.split(",")[0];
					if (!keyValue.containsKey(canonicalKey)) {
						// For the error message, show all possible aliases
						nullMessage.append(keyDefinition.replace(",", "/")).append(" ");
					}
				}
			}
		}

		if (nullMessage.length() > 0) {
			nullMessage.insert(0, "Required input(s) missing: ");
			throw new IllegalArgumentException(nullMessage.toString().trim());
		}
	}

	/**
	 * Check that at least a number of keys have a value, which
	 * {@link #organizeKeys()} has to collect first.
	 *
	 * @param numKey the smallest number of keys that need a value
	 * @throws SemossPixelException when fewer keys have a value
	 */
	public void checkMin(int numKey) {
		if (keyValue.size() < numKey) {
			Map<String, String> details = new HashMap<String, String>();
			details.put("error",
					"Parameters are not present: was expecting " + numKey + " but found only " + keyValue.size());
			details.put("message", "please try help on this command for more details");
			throwLoginError(details);
		}
	}

	/*
	 * MCP
	 */

	@Override
	public JSONObject asMcpTool() {
		ReactorDefinition definition = getReactorDefinition();
		JSONObject tool = new JSONObject();
		String name = getPixelName();
		tool.put("name", name);
		tool.put("title", MCPUtility.formatToTitleCase(name));
		String overallDescription = definition.getDescription();
		if (overallDescription == null) {
			overallDescription = "No description present";
		}
		tool.put("description", overallDescription);
		JSONObject inputSchema = new JSONObject();
		inputSchema.put("properties", getMcpProperties());
		JSONArray required = new JSONArray();
		for (ReactorDefinition.Key key : definition.getKeys()) {
			// with no keyRequired and nothing set in the definition, MCP treats the key as
			// required
			if (key.getRequired() == null || key.getRequired()) {
				required.put(key.getName());
			}
		}
		inputSchema.put("required", required);
		inputSchema.put("type", "object");
		inputSchema.put("title", name + "_Arguments");
		tool.put("inputSchema", inputSchema);
		if (definition.getOutput() != null) {
			tool.put("outputSchema", definition.getOutput().toMcpOutputSchema());
		}

		// Read MCP tool metadata if present and populate _meta
		Map<String, String> mcpMeta = getMcpToolMetadata();
		if (mcpMeta != null) {
			JSONObject meta = new JSONObject();
			meta.put(MCPUtility.SMSS_FUNCTION_NAME, name);
			meta.put(MCPUtility.SMSS_MCP_EXECUTION,
					mcpMeta.getOrDefault(MCPUtility.SMSS_MCP_EXECUTION, MCPExecution.AUTO.getValue()));

			JSONObject uiJson = new JSONObject();
			String displayLocation = mcpMeta.get(MCPUtility.UI_DISPLAY_LOCATION);
			if (displayLocation != null && !displayLocation.isEmpty()) {
				uiJson.put(MCPUtility.UI_DISPLAY_LOCATION, displayLocation);
			}
			String loadingMessage = mcpMeta.get(MCPUtility.UI_LOADING_MESSAGE);
			if (loadingMessage != null && !loadingMessage.isEmpty()) {
				uiJson.put(MCPUtility.UI_LOADING_MESSAGE, loadingMessage);
			}
			String resourceURI = mcpMeta.get(MCPUtility.UI_RESOURCE_URI);
			if (resourceURI != null && !resourceURI.isEmpty()) {
				uiJson.put(MCPUtility.UI_RESOURCE_URI, resourceURI);
			}
			MCPUtility.copyUiHints(mcpMeta, uiJson);
			meta.put(MCPUtility.SMSS_MCP_UI, uiJson);
			tool.put("_meta", meta);
		}

		return tool;
	}

	/**
	 * Returns MCP tool metadata for this reactor, or {@code null} if this reactor
	 * is not an MCP tool. The default is non-null (auto + sidebar), so package and
	 * full scans in {@code MakePixelMCPReactor} include every reactor; override and
	 * return {@code null} to opt out.
	 * <p>
	 * Supported keys (use {@link MCPUtility} constants):
	 * <ul>
	 * <li>{@code SMSS_MCP_EXECUTION} - "auto", "ask", or "disabled" (defaults to
	 * "auto" if omitted)</li>
	 * <li>{@code displayLocation} - "sidebar", "inline", or "hidden"</li>
	 * <li>{@code loadingMessage} - custom loading text shown during execution</li>
	 * <li>{@code resourceURI} - portal page path for the tool's UI</li>
	 * <li>{@code component} - native element name for the tool call</li>
	 * <li>{@code autoOpen} - "true" to open the tool view automatically</li>
	 * </ul>
	 * {@code SMSS_MCP_DEFERRED} is not read here; set it through mcpMetadata.
	 *
	 * @return a map of MCP metadata key-value pairs, or {@code null} if not an MCP
	 *         tool
	 */
	public Map<String, String> getMcpToolMetadata() {
		Map<String, String> meta = new HashMap<>();
		// default to auto execution for reactors
		meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.AUTO.getValue());
		// sidebar to view default json for reactor input+output
		meta.put(MCPUtility.UI_DISPLAY_LOCATION, MCPUtility.MCPDisplayOption.SIDEBAR.getValue());
		// a reactor with its own page or loading text overrides this method and adds
		// UI_RESOURCE_URI, such as index.html, and UI_LOADING_MESSAGE
		return meta;
	}

	/**
	 * The MCP input properties, one per key in the reactor's definition.
	 *
	 * @return the properties by canonical key
	 */
	public JSONObject getMcpProperties() {
		JSONObject properties = new JSONObject();
		for (ReactorDefinition.Key key : getReactorDefinition().getKeys()) {
			JSONObject paramMap;
			if (key.getType() == null || ReactorDefinition.mcpType(key.getType()) == null) {
				// no declared type, or any value, which MCP has no type for
				paramMap = new JSONObject().put("type", defaultKeyType(key.getName()).getValue());
			} else if (key.getItems() != Void.class) {
				paramMap = ReactorDefinition.listSchema(key.getItems());
			} else {
				// an enum brings its values, and a record its fields
				paramMap = ReactorDefinition.schemaOf(key.getType());
			}
			paramMap.put("title", key.getName());
			// wrap writes a list or a map as JSON, so the schema reads the same as one
			// parsed from text
			key.getSchemaKeywords().forEach((keyword, value) -> paramMap.put(keyword, JSONObject.wrap(value)));
			String description = key.getDescription();
			paramMap.put("description", description == null ? "No description present" : description);
			properties.put(key.getName(), paramMap);
		}
		return properties;
	}

	/**
	 * The type a reactor sets for a key by overriding this method, or the default
	 * type. A key typed in {@link #getReactorDefinition()} is not seen here.
	 *
	 * @param key the canonical key
	 * @return its type
	 * @deprecated Type the key in {@link #getReactorDefinition()}, and read it with
	 *             {@code getReactorDefinition().getKey(key).getType()}. To migrate
	 *             an override, give each key its Java type and delete the method.
	 *             {@code ARRAY} is {@code key.list(ItemType.class)}, or
	 *             {@code key.type(List.class)} when the item type is not known;
	 *             {@code OBJECT} is {@code Map.class}; {@code INTEGER} is
	 *             {@code Integer.class}; {@code NUMBER} is {@code Double.class};
	 *             {@code BOOLEAN} is {@code Boolean.class}; {@code STRING} is
	 *             {@code String.class}.
	 *
	 *             <pre>
	 *             {@code
	 * // before
	 * &#64;Override
	 * protected MCP_KEY_TYPE getKeyTypeForMCP(String key) {
	 * 	if (key.equals(OVERRIDE)) {
	 * 		return MCP_KEY_TYPE.BOOLEAN;
	 * 	}
	 * 	return super.getKeyTypeForMCP(key);
	 * }
	 *
	 * // after
	 * &#64;Override
	 * public ReactorDefinition getReactorDefinition() {
	 * 	return super.getReactorDefinition()
	 * 			.key(OVERRIDE, key -> key.type(Boolean.class));
	 * }
	 * }
	 *             </pre>
	 *
	 *             An override is still read through the definition, so a reactor
	 *             that has not migrated keeps its types.
	 */
	@Deprecated
	protected MCP_KEY_TYPE getKeyTypeForMCP(String key) {
		return defaultKeyType(key);
	}

	/**
	 * The type a key has when the reactor does not declare one: an object for the
	 * map and metadata keys, an integer for limit and offset, and a string for the
	 * rest.
	 *
	 * @param key the canonical key
	 * @return its type
	 */
	static MCP_KEY_TYPE defaultKeyType(String key) {
		if (key.equals(ReactorKeysEnum.MAP.getKey()) || key.equals(ReactorKeysEnum.PARAM_VALUES_MAP.getKey())
				|| key.equals(ReactorKeysEnum.METADATA.getKey())) {
			return MCP_KEY_TYPE.OBJECT;
		} else if (key.equals(ReactorKeysEnum.LIMIT.getKey()) || key.equals(ReactorKeysEnum.OFFSET.getKey())) {
			return MCP_KEY_TYPE.INTEGER;
		}

		return MCP_KEY_TYPE.STRING;
	}

	/*
	 * Throwing common errors
	 */

	/**
	 * Throw error since user doesn't have access to publish
	 *
	 * @throws SemossPixelException always, which also stops the rest of the pixel
	 */
	public static void throwUserNotPublisherError() {
		SemossPixelException exception = new SemossPixelException(
				NounMetadata.getErrorNounMessage("User does not have access to publish databases or projects"));
		exception.setContinueThreadOfExecution(false);
		throw exception;
	}

	/**
	 * Throw error if functionality is only provided for admins
	 *
	 * @throws SemossPixelException always, which also stops the rest of the pixel
	 */
	public static void throwFunctionalityOnlyExposedForAdminsError() {
		SemossPixelException exception = new SemossPixelException(
				NounMetadata.getErrorNounMessage("This functionality is limited to only admins"));
		exception.setContinueThreadOfExecution(false);
		throw exception;
	}

	/**
	 * Throw error since user doesn't have access to export
	 *
	 * @throws SemossPixelException always, which also stops the rest of the pixel
	 */
	public static void throwUserNotExporterError() {
		SemossPixelException exception = new SemossPixelException(
				NounMetadata.getErrorNounMessage("User does not have access to export data"));
		exception.setContinueThreadOfExecution(false);
		throw exception;
	}

	/**
	 * Requires a signed in user before reactor work starts. Requests reach a
	 * reactor only with a signed in session, so this guards runs whose insight has
	 * no user.
	 *
	 * @return the insight's user
	 * @throws SemossPixelException when the insight has no user
	 */
	protected User requireUser() {
		User user = this.insight == null ? null : this.insight.getUser();
		if (user == null) {
			SemossPixelException exception = new SemossPixelException(NounMetadata.getErrorNounMessage(
					"Must be logged in to perform this operation", PixelOperationType.LOGGIN_REQUIRED_ERROR));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}
		return user;
	}

	/**
	 * Requires an OAuth login for the requested provider before reactor work
	 * starts. Token refresh, when supported, remains the provider connector's
	 * responsibility.
	 *
	 * @param provider the provider required by the reactor
	 * @return the user's provider token
	 * @throws SemossPixelException when the user has no login for the provider
	 */
	protected AccessToken requireLogin(AuthProvider provider) {
		User user = this.insight == null ? null : this.insight.getUser();
		AccessToken token = user == null ? null : user.getAccessToken(provider);
		if (token == null || token.getAccess_token() == null || token.getAccess_token().isBlank()) {
			Map<String, Object> retMap = new HashMap<>();
			retMap.put("type", provider.getLabel());
			retMap.put("message", "Please login to your " + provider.getDisplayName() + " account");
			throwLoginError(retMap);
		}
		return token;
	}

	/**
	 * Throw login required error, which has the client show its login prompt
	 *
	 * @param details what the client shows, such as the {@code type} of login and a
	 *                {@code message}
	 * @throws SemossPixelException always, which also stops the rest of the pixel
	 */
	public static void throwLoginError(Map<?, ?> details) {
		SemossPixelException exception = new SemossPixelException(
				NounMetadata.getErrorNounMessage(details, PixelOperationType.LOGGIN_REQUIRED_ERROR));
		exception.setContinueThreadOfExecution(false);
		throw exception;
	}

	/*
	 * Methods in interface that are not really used at the moment...
	 */

	@Override
	public void setAs(String[] asName) {
		this.asName = asName;
		// need to set this up on planner as well
		outputFields = Collections.synchronizedList(new ArrayList<String>());
		outputFields.addAll(Arrays.asList(asName));
		// re add this to output
		planner.addOutputs(signature, outputFields, type);
	}

	@Deprecated
	@Override
	public void setProp(String key, Object value) {
		propStore.put(key, value);
	}

	@Deprecated
	@Override
	public Object getProp(String key) {
		return propStore.get(key);
	}

	@Deprecated
	@Override
	public boolean hasProp(String key) {
		return propStore.containsKey(key);
	}

	@Deprecated
	@Override
	public TYPE getType() {
		Object typeProp = getProp("type");
		if (typeProp != null && ((String) typeProp).contains("reduce")) {
			this.type = TYPE.REDUCE;
		}
		return this.type;
	}

	@Override
	public STATUS getStatus() {
		return this.status;
	}

	@Override
	public IHeadersDataRow map(IHeadersDataRow row) {
		return null;
	}

	@Override
	public Object reduce(Iterator iterator) {
		return null;
	}

	@Override
	public boolean canMergeIntoQs() {
		return false;
	}

	@Override
	public Map<String, Object> mergeIntoQsMetadata() {
		return null;
	}

	/**
	 * Gets a success message noun
	 *
	 * @param message the text to show
	 * @return the message as an output of the reactor
	 */
	public static NounMetadata getSuccess(String message) {
		return NounMetadata.getSuccessNounMessage(message);
	}

	/**
	 * Returns an error message noun
	 *
	 * @param message the text to show
	 * @return the message as an output of the reactor
	 */
	public static NounMetadata getError(String message) {
		return NounMetadata.getErrorNounMessage(message);
	}

	/**
	 * Returns a warning message noun
	 *
	 * @param message the text to show
	 * @return the message as an output of the reactor
	 */
	public static NounMetadata getWarning(String message) {
		return NounMetadata.getWarningNounMessage(message);
	}

	/**
	 * Utility method to get the string inputs from a named GenRowStruct entry
	 *
	 * @param key the key to read
	 * @return every value of the key as text, empty when the key was not passed
	 */
	protected List<String> getNounAsStringList(String key) {
		List<String> columns = new ArrayList<>();
		GenRowStruct colGrs = this.store.getGenRowStruct(key);
		if (colGrs != null && !colGrs.isEmpty()) {
			for (int selectIndex = 0; selectIndex < colGrs.size(); selectIndex++) {
				String column = colGrs.get(selectIndex) + "";
				columns.add(column);
			}
		}

		return columns;
	}

	/**
	 * Get the GenRowStruct for a given key from the noun store.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return The GenRowStruct, or null if not found.
	 */
	protected GenRowStruct getGenRowStruct(String key) {
		if (store == null) {
			return null;
		}
		return store.getGenRowStruct(key);
	}

	/**
	 * Get the GenRowStruct for a given index from the noun store.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return The GenRowStruct, or null if not found.
	 */
	protected GenRowStruct getGenRowStruct(int index) {
		if (this.store == null || this.keysToGet == null || index >= this.keysToGet.length) {
			return null;
		}
		return store.getGenRowStruct(this.keysToGet[index]);
	}

	/**
	 * Convert all values in a GenRowStruct into string representations.
	 * 
	 * @param grs The input GenRowStruct.
	 * @return A list of string values (empty when input is null/empty).
	 */
	protected List<String> convertAllValuesToString(GenRowStruct grs) {
		List<String> values = new ArrayList<>();
		if (grs == null || grs.isEmpty()) {
			return values;
		}
		for (Object value : grs.getAllValues()) {
			values.add(value == null ? null : value.toString());
		}
		return values;
	}

	/**
	 * Convert all current row values into string representations.
	 * 
	 * @return A list of string values from the current row.
	 */
	protected List<String> getCurRowValuesAsString() {
		return getCurRowValuesAsString(0);
	}

	/**
	 * Get string noun values from curRow (COLUMN and CONST_STRING).
	 * 
	 * @return A list of string noun values from curRow.
	 */
	protected List<String> getCurRowStringValues() {
		if (this.curRow == null || this.curRow.isEmpty()) {
			return new ArrayList<>();
		}
		return this.curRow.getAllStrValues();
	}

	/**
	 * Convert current row values into string representations starting from a given
	 * index.
	 * 
	 * @param startIndex The starting index in the current row.
	 * @return A list of string values from the current row.
	 */
	protected List<String> getCurRowValuesAsString(int startIndex) {
		List<String> values = new ArrayList<>();
		if (this.curRow == null || this.curRow.isEmpty()) {
			return values;
		}
		int safeStartIndex = Math.max(0, startIndex);
		for (int i = safeStartIndex; i < this.curRow.size(); i++) {
			Object value = this.curRow.get(i);
			values.add(value == null ? null : value.toString());
		}
		return values;
	}

	/**
	 * Get the first value from a keyed GenRowStruct entry, falling back to a value
	 * in curRow at the provided index.
	 * 
	 * @param key         The key to retrieve from noun store.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The value, or null when unavailable.
	 */
	protected Object getValueFromKeyOrCurRow(String key, int curRowIndex) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			return grs.get(0);
		}
		if (this.curRow != null && curRowIndex >= 0 && this.curRow.size() > curRowIndex) {
			return this.curRow.get(curRowIndex);
		}
		return null;
	}

	/**
	 * Get the first value of a given type from a keyed GenRowStruct entry, falling
	 * back to the first value of that type in curRow.
	 *
	 * Unlike the index based overloads, this picks by type rather than by position,
	 * so it is for nouns that were passed without a key and cannot be identified by
	 * where they sit in curRow. The keyed entry wins when it holds a value of the
	 * type; curRow is only consulted when it does not.
	 *
	 * @param key  The key to retrieve from noun store.
	 * @param type The noun type to look for in both the keyed entry and curRow.
	 * @return The first matching value, or null when neither source has one of this
	 *         type.
	 */
	protected Object getValueOfTypeFromKeyOrCurRow(String key, PixelDataType type) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			List<Object> valuesOfType = grs.getValuesOfType(type);
			if (valuesOfType != null && !valuesOfType.isEmpty()) {
				return valuesOfType.get(0);
			}
		}
		if (this.curRow != null) {
			List<Object> valuesOfType = this.curRow.getValuesOfType(type);
			if (valuesOfType != null && !valuesOfType.isEmpty()) {
				return valuesOfType.get(0);
			}
		}
		return null;
	}

	/**
	 * Get the first value from a keyed GenRowStruct entry by key index, falling
	 * back to a value in curRow at the provided index.
	 * 
	 * @param keyIndex    The key index in keysToGet.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The value, or null when unavailable.
	 */
	protected Object getValueFromKeyOrCurRow(int keyIndex, int curRowIndex) {
		GenRowStruct grs = getGenRowStruct(keyIndex);
		if (grs != null && !grs.isEmpty()) {
			return grs.get(0);
		}
		if (this.curRow != null && curRowIndex >= 0 && this.curRow.size() > curRowIndex) {
			return this.curRow.get(curRowIndex);
		}
		return null;
	}

	/**
	 * Get a string by key, falling back to curRow index 0.
	 * 
	 * @param key The key to retrieve from noun store.
	 * @return The string value, or null if not found.
	 */
	protected String getStringFromKeyOrCurRow(String key) {
		return getStringFromKeyOrCurRow(key, 0);
	}

	/**
	 * Get a string by key index, falling back to curRow index 0.
	 * 
	 * @param keyIndex The key index in keysToGet.
	 * @return The string value, or null if not found.
	 */
	protected String getStringFromKeyOrCurRow(int keyIndex) {
		return getStringFromKeyOrCurRow(keyIndex, 0);
	}

	/**
	 * Get a string by key, falling back to the provided curRow index.
	 * 
	 * @param key         The key to retrieve from noun store.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The string value, or null if not found.
	 */
	protected String getStringFromKeyOrCurRow(String key, int curRowIndex) {
		Object value = getValueFromKeyOrCurRow(key, curRowIndex);
		return value != null ? value.toString() : null;
	}

	/**
	 * Get a string by key, falling back to the first string noun value in curRow.
	 * 
	 * @param key The key to retrieve from noun store.
	 * @return The string value, or null if not found.
	 */
	protected String getStringFromKeyOrCurRowStringValue(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object value = grs.get(0);
			return value != null ? value.toString() : null;
		}
		List<String> curRowStringValues = getCurRowStringValues();
		if (!curRowStringValues.isEmpty()) {
			return curRowStringValues.get(0);
		}
		return null;
	}

	/**
	 * Get a string by key index, falling back to the first string noun value in
	 * curRow.
	 * 
	 * @param keyIndex The key index in keysToGet.
	 * @return The string value, or null if not found.
	 */
	protected String getStringFromKeyOrCurRowStringValue(int keyIndex) {
		GenRowStruct grs = getGenRowStruct(keyIndex);
		if (grs != null && !grs.isEmpty()) {
			Object value = grs.get(0);
			return value != null ? value.toString() : null;
		}
		List<String> curRowStringValues = getCurRowStringValues();
		if (!curRowStringValues.isEmpty()) {
			return curRowStringValues.get(0);
		}
		return null;
	}

	/**
	 * Get a string by key index, falling back to the provided curRow index.
	 * 
	 * @param keyIndex    The key index in keysToGet.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The string value, or null if not found.
	 */
	protected String getStringFromKeyOrCurRow(int keyIndex, int curRowIndex) {
		Object value = getValueFromKeyOrCurRow(keyIndex, curRowIndex);
		return value != null ? value.toString() : null;
	}

	/**
	 * Get a boolean by key, falling back to curRow index 0.
	 * 
	 * @param key The key to retrieve from noun store.
	 * @return The boolean value, or null if not found.
	 */
	protected Boolean getBooleanFromKeyOrCurRow(String key) {
		return getBooleanFromKeyOrCurRow(key, 0);
	}

	/**
	 * Get a boolean by key index, falling back to curRow index 0.
	 * 
	 * @param keyIndex The key index in keysToGet.
	 * @return The boolean value, or null if not found.
	 */
	protected Boolean getBooleanFromKeyOrCurRow(int keyIndex) {
		return getBooleanFromKeyOrCurRow(keyIndex, 0);
	}

	/**
	 * Get a boolean by key, falling back to the provided curRow index.
	 * 
	 * @param key         The key to retrieve from noun store.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The boolean value, or null if not found.
	 */
	protected Boolean getBooleanFromKeyOrCurRow(String key, int curRowIndex) {
		Object value = getValueFromKeyOrCurRow(key, curRowIndex);
		if (value == null) {
			return null;
		}
		if (value instanceof Boolean) {
			return (Boolean) value;
		}
		return Boolean.parseBoolean(value.toString());
	}

	/**
	 * Get a boolean by key index, falling back to the provided curRow index.
	 * 
	 * @param keyIndex    The key index in keysToGet.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The boolean value, or null if not found.
	 */
	protected Boolean getBooleanFromKeyOrCurRow(int keyIndex, int curRowIndex) {
		Object value = getValueFromKeyOrCurRow(keyIndex, curRowIndex);
		if (value == null) {
			return null;
		}
		if (value instanceof Boolean) {
			return (Boolean) value;
		}
		return Boolean.parseBoolean(value.toString());
	}

	/**
	 * Get an integer by key, falling back to curRow index 0.
	 * 
	 * @param key The key to retrieve from noun store.
	 * @return The integer value, or null if not found.
	 */
	protected Integer getIntFromKeyOrCurRow(String key) {
		return getIntFromKeyOrCurRow(key, 0);
	}

	/**
	 * Get an integer by key index, falling back to curRow index 0.
	 * 
	 * @param keyIndex The key index in keysToGet.
	 * @return The integer value, or null if not found.
	 */
	protected Integer getIntFromKeyOrCurRow(int keyIndex) {
		return getIntFromKeyOrCurRow(keyIndex, 0);
	}

	/**
	 * Get an integer by key, falling back to the provided curRow index.
	 * 
	 * @param key         The key to retrieve from noun store.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The integer value, or null if not found.
	 */
	protected Integer getIntFromKeyOrCurRow(String key, int curRowIndex) {
		Object value = getValueFromKeyOrCurRow(key, curRowIndex);
		if (value == null) {
			return null;
		}
		if (value instanceof Number) {
			return ((Number) value).intValue();
		}
		return Integer.parseInt(value.toString());
	}

	/**
	 * Get an integer by key index, falling back to the provided curRow index.
	 * 
	 * @param keyIndex    The key index in keysToGet.
	 * @param curRowIndex The fallback index in curRow.
	 * @return The integer value, or null if not found.
	 */
	protected Integer getIntFromKeyOrCurRow(int keyIndex, int curRowIndex) {
		Object value = getValueFromKeyOrCurRow(keyIndex, curRowIndex);
		if (value == null) {
			return null;
		}
		if (value instanceof Number) {
			return ((Number) value).intValue();
		}
		return Integer.parseInt(value.toString());
	}

	/**
	 * Get list values as strings by key, falling back to all curRow values.
	 * 
	 * @param key The key to retrieve from noun store.
	 * @return A list of string values.
	 */
	protected List<String> getListStringFromKeyOrCurRow(String key) {
		return getListStringFromKeyOrCurRow(key, 0);
	}

	/**
	 * Get list string noun values by key, falling back to string noun values from
	 * curRow.
	 * 
	 * @param key The key to retrieve from noun store.
	 * @return A list of string noun values.
	 */
	protected List<String> getListStringNounsFromKeyOrCurRow(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			return grs.getAllStrValues();
		}
		return getCurRowStringValues();
	}

	/**
	 * Get list string noun values by key index, falling back to string noun values
	 * from curRow.
	 * 
	 * @param keyIndex The key index in keysToGet.
	 * @return A list of string noun values.
	 */
	protected List<String> getListStringNounsFromKeyOrCurRow(int keyIndex) {
		GenRowStruct grs = getGenRowStruct(keyIndex);
		if (grs != null && !grs.isEmpty()) {
			return grs.getAllStrValues();
		}
		return getCurRowStringValues();
	}

	/**
	 * Get list values as strings by key index, falling back to all curRow values.
	 * 
	 * @param keyIndex The key index in keysToGet.
	 * @return A list of string values.
	 */
	protected List<String> getListStringFromKeyOrCurRow(int keyIndex) {
		return getListStringFromKeyOrCurRow(keyIndex, 0);
	}

	/**
	 * Get list values as strings by key, falling back to curRow values from a start
	 * index.
	 * 
	 * @param key              The key to retrieve from noun store.
	 * @param curRowStartIndex The fallback start index in curRow.
	 * @return A list of string values.
	 */
	protected List<String> getListStringFromKeyOrCurRow(String key, int curRowStartIndex) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			return convertAllValuesToString(grs);
		}
		return getCurRowValuesAsString(curRowStartIndex);
	}

	/**
	 * Get list values as strings by key index, falling back to curRow values from a
	 * start index.
	 * 
	 * @param keyIndex         The key index in keysToGet.
	 * @param curRowStartIndex The fallback start index in curRow.
	 * @return A list of string values.
	 */
	protected List<String> getListStringFromKeyOrCurRow(int keyIndex, int curRowStartIndex) {
		GenRowStruct grs = getGenRowStruct(keyIndex);
		if (grs != null && !grs.isEmpty()) {
			return convertAllValuesToString(grs);
		}
		return getCurRowValuesAsString(curRowStartIndex);
	}

	/**
	 * Get a string value from the noun store. Assumes the GenRowStruct for the key
	 * contains a single value.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return The string value, or null if the key has no value or a null value.
	 */
	protected String getString(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			return val == null ? null : val.toString();
		}
		return null;
	}

	/**
	 * Get a string value from the noun store by index. Assumes the GenRowStruct for
	 * the key contains a single value.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return The string value, or null if the key has no value or a null value.
	 */
	protected String getString(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			return val == null ? null : val.toString();
		}
		return null;
	}

	/**
	 * Get a boolean value from the noun store. Assumes the GenRowStruct for the key
	 * contains a single value.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return The boolean value, or null if the key has no value or a null value.
	 */
	protected Boolean getBoolean(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Boolean) {
				return (Boolean) val;
			}
			return Boolean.parseBoolean(val.toString());
		}
		return null;
	}

	/**
	 * Get a boolean value from the noun store by index. Assumes the GenRowStruct
	 * for the key contains a single value.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return The boolean value, or null if the key has no value or a null value.
	 */
	protected Boolean getBoolean(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Boolean) {
				return (Boolean) val;
			}
			return Boolean.parseBoolean(val.toString());
		}
		return null;
	}

	/**
	 * Get an integer value from the noun store. Assumes the GenRowStruct for the
	 * key contains a single value.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return The integer value, or null if the key has no value or a null value.
	 */
	protected Integer getInt(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Number) {
				return ((Number) val).intValue();
			}
			return Integer.parseInt(val.toString());
		}
		return null;
	}

	/**
	 * Get an integer value from the noun store by index. Assumes the GenRowStruct
	 * for the key contains a single value.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return The integer value, or null if the key has no value or a null value.
	 */
	protected Integer getInt(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Number) {
				return ((Number) val).intValue();
			}
			return Integer.parseInt(val.toString());
		}
		return null;
	}

	/**
	 * Get a double value from the noun store. Assumes the GenRowStruct for the key
	 * contains a single value.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return The double value, or null if the key has no value or a null value.
	 */
	protected Double getDouble(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Number) {
				return ((Number) val).doubleValue();
			}
			return Double.parseDouble(val.toString());
		}
		return null;
	}

	/**
	 * Get a double value from the noun store by index. Assumes the GenRowStruct for
	 * the key contains a single value.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return The double value, or null if the key has no value or a null value.
	 */
	protected Double getDouble(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Number) {
				return ((Number) val).doubleValue();
			}
			return Double.parseDouble(val.toString());
		}
		return null;
	}

	/**
	 * Get a long value from the noun store. Assumes the GenRowStruct for the key
	 * contains a single value.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return The long value, or null if the key has no value or a null value.
	 */
	protected Long getLong(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Number) {
				return ((Number) val).longValue();
			}
			return Long.parseLong(val.toString());
		}
		return null;
	}

	/**
	 * Get a long value from the noun store by index. Assumes the GenRowStruct for
	 * the key contains a single value.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return The long value, or null if the key has no value or a null value.
	 */
	protected Long getLong(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val == null) {
				return null;
			}
			if (val instanceof Number) {
				return ((Number) val).longValue();
			}
			return Long.parseLong(val.toString());
		}
		return null;
	}

	/**
	 * Get a list of objects from the noun store.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return A list of objects, or null if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected List getList(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null) {
			return grs.getAllValues();
		}
		return null;
	}

	/**
	 * Get a list of objects from the noun store by index.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return A list of objects, or null if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected List getList(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null) {
			return grs.getAllValues();
		}
		return null;
	}

	/**
	 * Get a list of strings from the noun store.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return A list of strings, or null if not found.
	 */
	protected List<String> getListString(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null) {
			return grs.getAllStrValues();
		}
		return null;
	}

	/**
	 * Get every string value supplied for an aliased key definition, e.g.
	 * "media,image". {@link #organizeKeys()} resolves aliases only into
	 * {@link #keyValue}, and only for the first value of a key, so a multi-valued
	 * key has to be read off the noun store directly - which means the alias
	 * resolution has to be repeated here. Values from every alias are combined, so
	 * supplying more than one accepted name is additive rather than one silently
	 * winning.
	 *
	 * @param keyDefinition A key definition, optionally comma-separated aliases.
	 * @return Every value supplied under any of the aliases; empty when none were
	 *         supplied.
	 */
	protected List<String> getListStringForAliasedKey(String keyDefinition) {
		List<String> values = new ArrayList<>();
		if (keyDefinition == null) {
			return values;
		}
		for (String alias : keyDefinition.split(",")) {
			GenRowStruct grs = getGenRowStruct(alias.trim());
			if (grs != null && !grs.isEmpty()) {
				values.addAll(grs.getAllStrValues());
			}
		}
		return values;
	}

	/**
	 * Get a list of strings from the noun store by index.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return A list of strings, or null if not found.
	 */
	protected List<String> getListString(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null) {
			return grs.getAllStrValues();
		}
		return null;
	}

	/**
	 * Get a map from the noun store. Assumes the GenRowStruct for the key contains
	 * a single map value.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return A map, or null if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected Map getMap(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val instanceof Map) {
				return (Map) val;
			}
		}
		return null;
	}

	/**
	 * Get a map from the noun store by index. Assumes the GenRowStruct for the key
	 * contains a single map value.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return A map, or null if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected Map getMap(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null && !grs.isEmpty()) {
			Object val = grs.get(0);
			if (val instanceof Map) {
				return (Map) val;
			}
		}
		return null;
	}

	/**
	 * Get a map from the noun store, falling back to the first map in curRow.
	 *
	 * @param param   The key to retrieve from the noun store.
	 * @param typeRef Names the map's types for the compiler. It is not read, and
	 *                the entries are not checked against it, so it can be null.
	 * @return A map, or null if not found.
	 */
	@SuppressWarnings("unchecked")
	protected <K, V> Map<K, V> getGenericMap(String param, TypeReference<Map<K, V>> typeRef) {
		GenRowStruct mapGrs = this.store.getGenRowStruct(param);
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<K, V>) mapInputs.get(0).getValue();
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return (Map<K, V>) mapInputs.get(0).getValue();
		}
		return null;
	}

	/**
	 * Converts the text of a JSON object to a map.
	 *
	 * @param json The JSON string (must be a JSON object: { ... })
	 * @return The parsed Map
	 * @throws IllegalArgumentException when the text is blank or does not start as
	 *                                  a JSON object
	 */
	public Map<String, Object> jsonToMap(String json) {
		if (json == null || json.trim().isEmpty() || !json.trim().startsWith("{")) {
			throw new IllegalArgumentException("Input must be a valid JSON object string.");
		}
		return GSON.fromJson(json, new TypeToken<Map<String, Object>>() {
		}.getType());
	}

	/**
	 * Get a string value from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The string value, or the default value if not found.
	 */
	protected String getString(String key, String defaultValue) {
		String value = getString(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a string value from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The string value, or the default value if not found.
	 */
	protected String getString(int index, String defaultValue) {
		String value = getString(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a boolean value from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The boolean value, or the default value if not found.
	 */
	protected Boolean getBoolean(String key, Boolean defaultValue) {
		Boolean value = getBoolean(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a boolean value from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The boolean value, or the default value if not found.
	 */
	protected Boolean getBoolean(int index, Boolean defaultValue) {
		Boolean value = getBoolean(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get an integer value from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The integer value, or the default value if not found.
	 */
	protected Integer getInt(String key, Integer defaultValue) {
		Integer value = getInt(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get an integer value from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The integer value, or the default value if not found.
	 */
	protected Integer getInt(int index, Integer defaultValue) {
		Integer value = getInt(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a double value from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The double value, or the default value if not found.
	 */
	protected Double getDouble(String key, Double defaultValue) {
		Double value = getDouble(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a double value from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The double value, or the default value if not found.
	 */
	protected Double getDouble(int index, Double defaultValue) {
		Double value = getDouble(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a long value from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The long value, or the default value if not found.
	 */
	protected Long getLong(String key, Long defaultValue) {
		Long value = getLong(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a long value from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return The long value, or the default value if not found.
	 */
	protected Long getLong(int index, Long defaultValue) {
		Long value = getLong(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of objects from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of objects, or the default value if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected List getList(String key, List defaultValue) {
		List value = getList(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of objects from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of objects, or the default value if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected List getList(int index, List defaultValue) {
		List value = getList(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of strings from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of strings, or the default value if not found.
	 */
	protected List<String> getListString(String key, List<String> defaultValue) {
		List<String> value = getListString(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of strings from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of strings, or the default value if not found.
	 */
	protected List<String> getListString(int index, List<String> defaultValue) {
		List<String> value = getListString(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a map from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A map, or the default value if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected Map getMap(String key, Map defaultValue) {
		Map value = getMap(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a map from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A map, or the default value if not found.
	 */
	@SuppressWarnings("rawtypes")
	protected Map getMap(int index, Map defaultValue) {
		Map value = getMap(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a map by key, falling back to the first map in curRow.
	 *
	 * The fallback is by type rather than by curRow index, since a map noun passed
	 * without a key has no fixed position.
	 *
	 * @param key The key to retrieve from noun store.
	 * @return The map value, or null if neither the key nor curRow holds one.
	 */
	@SuppressWarnings("unchecked")
	protected Map<String, Object> getMapFromKeyOrCurRow(String key) {
		Object value = getValueOfTypeFromKeyOrCurRow(key, PixelDataType.MAP);
		return value instanceof Map ? (Map<String, Object>) value : null;
	}

	/**
	 * Get a list of integers from the noun store.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return A list of integers, or null if not found.
	 */
	protected List<Integer> getListInteger(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null) {
			return grs.getAllNumericColumnsAsInteger();
		}
		return null;
	}

	/**
	 * Get a list of integers from the noun store by index.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return A list of integers, or null if not found.
	 */
	protected List<Integer> getListInteger(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null) {
			return grs.getAllNumericColumnsAsInteger();
		}
		return null;
	}

	/**
	 * Get a list of integers from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of integers, or the default value if not found.
	 */
	protected List<Integer> getListInteger(String key, List<Integer> defaultValue) {
		List<Integer> value = getListInteger(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of integers from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of integers, or the default value if not found.
	 */
	protected List<Integer> getListInteger(int index, List<Integer> defaultValue) {
		List<Integer> value = getListInteger(index);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of doubles from the noun store.
	 * 
	 * @param key The key to retrieve from the noun store.
	 * @return A list of doubles, or null if not found.
	 */
	protected List<Double> getListDouble(String key) {
		GenRowStruct grs = getGenRowStruct(key);
		if (grs != null) {
			return grs.getAllNumericColumnsAsDouble();
		}
		return null;
	}

	/**
	 * Get a list of doubles from the noun store by index.
	 * 
	 * @param index The index of the key to retrieve from the noun store.
	 * @return A list of doubles, or null if not found.
	 */
	protected List<Double> getListDouble(int index) {
		GenRowStruct grs = getGenRowStruct(index);
		if (grs != null) {
			return grs.getAllNumericColumnsAsDouble();
		}
		return null;
	}

	/**
	 * Get a list of doubles from the noun store, with a default value.
	 * 
	 * @param key          The key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of doubles, or the default value if not found.
	 */
	protected List<Double> getListDouble(String key, List<Double> defaultValue) {
		List<Double> value = getListDouble(key);
		return value != null ? value : defaultValue;
	}

	/**
	 * Get a list of doubles from the noun store by index, with a default value.
	 * 
	 * @param index        The index of the key to retrieve from the noun store.
	 * @param defaultValue The default value to return if the key is not found.
	 * @return A list of doubles, or the default value if not found.
	 */
	protected List<Double> getListDouble(int index, List<Double> defaultValue) {
		List<Double> value = getListDouble(index);
		return value != null ? value : defaultValue;
	}

	/*
	 * Reading the keys a reactor declares in keysToGet. These read the values
	 * organizeKeys collected into keyValue, trimmed, so a key left out or left
	 * blank reads as null, and a value that cannot be read says which key it was.
	 */

	/**
	 * Put keys a reactor takes after the ones a family of reactors shares, for
	 * keysToGet.
	 *
	 * @param standard the keys the family shares
	 * @param extra    the keys only this reactor takes
	 * @return the keys, the shared ones first
	 */
	protected static String[] withExtraKeys(String[] standard, String... extra) {
		if (extra == null || extra.length == 0) {
			return standard.clone();
		}
		String[] keys = new String[standard.length + extra.length];
		System.arraycopy(standard, 0, keys, 0, standard.length);
		System.arraycopy(extra, 0, keys, standard.length, extra.length);
		return keys;
	}

	/**
	 * Mark which keys have to be passed, for keyRequired.
	 *
	 * @param keys     every key the reactor takes
	 * @param required the keys that have to be passed
	 * @return the required flags, in the order of the keys
	 */
	protected static int[] requiredKeys(String[] keys, String... required) {
		int[] flags = new int[keys.length];
		for (int i = 0; i < keys.length; i++) {
			for (String key : required) {
				if (key.equals(keys[i])) {
					flags[i] = 1;
				}
			}
		}
		return flags;
	}

	/**
	 * Read a key as text.
	 *
	 * @param key the key to read
	 * @return the value, trimmed, or null when the caller left it out or blank
	 */
	protected String readString(String key) {
		return ValueUtils.trimToNull(this.keyValue.get(key));
	}

	/**
	 * Read a key that has to have a value.
	 *
	 * @param key     the key to read
	 * @param message what to say when it was left out
	 * @return the value, trimmed
	 * @throws SemossPixelException with the message, when the key was left out or
	 *                              blank
	 */
	protected String requireString(String key, String message) {
		String value = readString(key);
		if (value == null) {
			throw new SemossPixelException(message);
		}
		return value;
	}

	/**
	 * Read a key as true or false. Any text other than true, in any case, reads as
	 * false.
	 *
	 * @param key the key to read
	 * @return the value, or null when the caller left it out, which lets a change
	 *         leave a field as it was rather than setting it to false
	 */
	protected Boolean readOptionalBoolean(String key) {
		String value = readString(key);
		return value == null ? null : Boolean.valueOf(Boolean.parseBoolean(value));
	}

	/**
	 * Read a key as true or false, as {@link #readOptionalBoolean(String)} does.
	 *
	 * @param key      the key to read
	 * @param fallback what it is when the caller left it out
	 * @return the value
	 */
	protected boolean readBoolean(String key, boolean fallback) {
		Boolean value = readOptionalBoolean(key);
		return value == null ? fallback : value;
	}

	/**
	 * Read a key that has to be a whole number when it is there at all.
	 *
	 * <p>
	 * A number can arrive written as a decimal, such as 10.0, when it came through
	 * JSON, so a decimal with nothing after the point is taken as the whole number
	 * it is.
	 * </p>
	 *
	 * @param key the key to read
	 * @return the value, or null when the caller left it out
	 * @throws SemossPixelException when the value is not a whole number
	 */
	protected Integer readOptionalInt(String key) {
		String value = readString(key);
		try {
			return ValueUtils.parseWholeNumber(value);
		} catch (NumberFormatException e) {
			throw new SemossPixelException(key + " must be a whole number but received: " + value);
		}
	}

	/**
	 * Read a key that has to be a positive whole number, such as a limit.
	 *
	 * @param key      the key to read
	 * @param fallback what it is when the caller left it out
	 * @param cap      the largest value allowed, which the value is held down to
	 * @return the value
	 * @throws SemossPixelException when the value is not a whole number above 0
	 */
	protected int readCount(String key, int fallback, int cap) {
		Integer value = readOptionalInt(key);
		if (value == null) {
			return fallback;
		}
		if (value <= 0) {
			throw new SemossPixelException(key + " must be greater than 0.");
		}
		if (value > cap) {
			classLogger.warn("A {} of {} was asked for, using {} instead", key, value, cap);
			return cap;
		}
		return value;
	}

	/**
	 * Read one set of values, which a caller may pass as several values, as a list,
	 * as one comma separated value, or as any mixture of them.
	 *
	 * @param key the key to read
	 * @return the values, or null when none were passed
	 */
	protected List<String> readValues(String key) {
		return readValues(key, true);
	}

	/**
	 * Read one set of values.
	 *
	 * @param key         the key to read
	 * @param splitCommas whether one value can be a comma separated list, which a
	 *                    file name cannot be, since it can hold a comma
	 * @return the values, or null when none were passed
	 */
	protected List<String> readValues(String key, boolean splitCommas) {
		GenRowStruct grs = this.store == null ? null : this.store.getGenRowStruct(key);
		if (grs == null || grs.isEmpty()) {
			return null;
		}
		List<String> values = new ArrayList<>();
		for (int i = 0; i < grs.size(); i++) {
			values.addAll(ValueUtils.splitValues(grs.getNoun(i).getValue(), splitCommas));
		}
		return values.isEmpty() ? null : values;
	}

	/**
	 * Find a file to read that the caller names in the insight folder, such as one
	 * to upload or to attach.
	 *
	 * <p>
	 * A leading slash is the root of the insight folder rather than of the server,
	 * so {@code /report.pdf} and {@code report.pdf} name the same file. A path or a
	 * symbolic link that leads out of the folder is refused.
	 * </p>
	 *
	 * @param path the path the caller sent
	 * @return the real location of the file
	 * @throws SemossPixelException when the path does not name a file in the
	 *                              insight folder
	 */
	protected File getInsightFile(String path) {
		String folder = requireInsightFolder();
		String relative = toInsightPath(path);
		try {
			return Utility.resolveContainedFile(folder, relative).toFile();
		} catch (IOException | IllegalArgumentException e) {
			// the reason can name the folder on the server, so it is only logged
			classLogger.warn("Could not read a file from the insight folder: {}",
					Utility.cleanLogString(e.getMessage()));
			throw new SemossPixelException("No file exists in the insight folder at: " + relative
					+ ". Paths are relative to the insight folder");
		}
	}

	/**
	 * Find where to save a file the caller names in the insight folder, such as a
	 * download. The path is read as {@link #getInsightFile} reads it. A file that
	 * is already there is returned as it is, and the folders the path names may not
	 * exist yet.
	 *
	 * @param path the path the caller sent, ending in the name to save the file as
	 * @return the file to write
	 * @throws SemossPixelException when the path leads out of the insight folder,
	 *                              names a folder, or uses a file as a folder
	 */
	protected File getInsightFileToSave(String path) {
		return resolveFileToSave(requireInsightFolder(), toInsightPath(path)).toFile();
	}

	/**
	 * Find the file or folder the caller names in the space the caller names, for a
	 * reactor with a {@code space} key. The space is the insight, the assets of the
	 * user or a project, and its permission is checked first.
	 *
	 * <p>
	 * A leading slash is the root of the space, and a blank path is the space
	 * itself. A path or a symbolic link that leads out of the space is refused.
	 * </p>
	 *
	 * @param path         the path the caller sent, which may not exist yet
	 * @param space        the space the caller sent, or null or blank for the
	 *                     insight
	 * @param editRequired whether the caller changes something in the space
	 * @return the file or folder in the space
	 * @throws IllegalArgumentException when the user may not use the space, or the
	 *                                  path leads out of it
	 */
	protected File getSpaceFile(String path, String space, boolean editRequired) {
		String rootFolder = AssetUtility.getRootFolderPath(this.insight, space, editRequired);
		if (!editRequired) {
			AssetUtility.checkReadPath(path);
		}
		return Utility.fileInFolder(rootFolder, path);
	}

	/**
	 * Find where to save an export, such as a spreadsheet, in a folder the caller
	 * can ask for. The path is read as {@link #getExportFile(String)} reads it.
	 *
	 * @param folder   the folder the caller asked for, or null or blank for the
	 *                 insight folder itself
	 * @param fileName the name to save the export as
	 * @return the file to write, in a folder that exists
	 * @throws SemossPixelException when the path leads out of the insight folder,
	 *                              names a folder, or uses a file as a folder
	 */
	protected File getExportFile(String folder, String fileName) {
		return getExportFile(ValueUtils.isBlank(folder) ? fileName : folder.trim() + "/" + fileName);
	}

	/**
	 * Find where to save an export. The path is one in the insight folder, read as
	 * {@link #getInsightFileToSave} reads it. The folders the path names are made
	 * when they are missing.
	 *
	 * @param path the path to save the export at, ending in its name
	 * @return the file to write, in a folder that exists
	 * @throws SemossPixelException when the path leads out of the insight folder,
	 *                              names a folder, or uses a file as a folder
	 */
	protected File getExportFile(String path) {
		String folder = requireInsightFolder();
		String relative = toInsightPath(path);
		Path target = resolveFileToSave(folder, relative);
		try {
			if (!Files.isDirectory(target.getParent())) {
				Files.createDirectories(target.getParent());
			}
		} catch (IOException e) {
			classLogger.error("Could not make the folder of the export {}", Utility.cleanLogString(target.toString()),
					e);
			throw new SemossPixelException("The folder to save the export in could not be made.");
		}
		// the same file below the folder as the insight names it, since a link above
		// the folder would make its real location look like one outside the insight
		return Path.of(folder).toAbsolutePath().resolve(relative).normalize().toFile();
	}

	/**
	 * Check that a file to save stays inside the insight folder.
	 *
	 * @param folder   the insight folder
	 * @param relative the path below it, ending in the name to save the file as
	 * @return the real location to save the file at
	 * @throws SemossPixelException when the path leads out of the folder, names a
	 *                              folder, or uses a file as a folder
	 */
	private static Path resolveFileToSave(String folder, String relative) {
		Path target;
		try {
			target = Utility.resolveWithin(Path.of(folder), relative);
		} catch (IllegalArgumentException e) {
			// Utility.resolveWithin logs the refusal
			throw new SemossPixelException("The file path does not name a file in the insight folder: " + relative);
		}
		if (Files.isDirectory(target)) {
			throw new SemossPixelException(
					"The file path names a folder, so it has to end in the name to save the file as: " + relative);
		}
		// the folders of the path may not exist yet, but what does exist has to be a
		// folder
		Path parent = target.getParent();
		while (parent != null && !Files.exists(parent)) {
			parent = parent.getParent();
		}
		if (parent != null && !Files.isDirectory(parent)) {
			throw new SemossPixelException("The file path uses a file as a folder: " + relative);
		}
		return target;
	}

	/**
	 * Read a plot that a Python or R script has just saved directly in the insight
	 * folder, and delete its file.
	 *
	 * <p>
	 * The name is the one the reactor gave the script, so the file that is read is
	 * always the one in the insight folder.
	 * </p>
	 *
	 * @param fileName the name of the file in the insight folder
	 * @return an image tag that holds the plot itself, or an empty text when it
	 *         cannot be read, which is logged
	 * @throws IllegalArgumentException when the name is not one safe file name
	 */
	protected String takePlotImage(String fileName) {
		String folder = requireInsightFolder();
		String plotFile = Utility.childPath(folder, fileName, "plot file name");
		// a sandboxed worker leaves the plot in its own copy of the folder
		SandboxPaths.pullFromWorker(this.insight.getUser(), plotFile);
		try {
			Path plot = Utility.resolveContainedFile(folder, fileName);
			String mimeType = Files.probeContentType(plot);
			String image = Base64.getEncoder().encodeToString(Files.readAllBytes(plot));
			Files.delete(plot);
			return "<img src='data:" + (mimeType == null ? "image/png" : mimeType) + ";base64," + image + "'>";
		} catch (IOException | IllegalArgumentException e) {
			classLogger.error("Could not read the plot {} from the insight folder", fileName, e);
			return "";
		}
	}

	/**
	 * The folder of the insight this reactor runs in.
	 *
	 * @return the path of the folder
	 * @throws SemossPixelException when there is no insight, or it has no folder
	 */
	private String requireInsightFolder() {
		String folder = this.insight == null ? null : this.insight.getInsightFolder();
		if (folder == null) {
			throw new SemossPixelException("Files can only be used from within an insight that holds them.");
		}
		return folder;
	}

	/**
	 * Turn a path the caller sent into one below the insight folder. Backslashes
	 * become slashes, and a leading slash is dropped, since it stands for the root
	 * of the insight folder.
	 *
	 * @param path the path the caller sent
	 * @return the path relative to the insight folder
	 * @throws SemossPixelException when the path names nothing
	 */
	private static String toInsightPath(String path) {
		String relative = path == null ? "" : toSlashes(path).replaceFirst("^/+", "");
		if (relative.isEmpty()) {
			throw new SemossPixelException("A path to a file in the insight folder is required.");
		}
		return relative;
	}

	/**
	 * Trim a path and write it with slashes instead of backslashes.
	 *
	 * @param path the path, not null
	 * @return the path with slashes
	 */
	private static String toSlashes(String path) {
		return path.trim().replace('\\', '/');
	}

	/**
	 * Find every file a key names in the insight folder, as {@link #getInsightFile}
	 * does for one.
	 *
	 * @param key the key naming the files
	 * @return the files, or null when none were named
	 * @throws SemossPixelException when a path does not name a file in the insight
	 *                              folder
	 */
	protected List<File> readInsightFiles(String key) {
		List<String> requested = readValues(key, false);
		if (requested == null) {
			return null;
		}
		return requested.stream().map(this::getInsightFile).toList();
	}

	/**
	 * Check whether a page that is being exported may load an address it refers to,
	 * such as the one of a picture, a style sheet or a frame. A web address and
	 * data written in the page itself may be loaded. A file on the server may only
	 * be loaded from the insight folder, and a symbolic link that leads out of the
	 * folder is refused.
	 *
	 * @param address the full address, such as {@code https://...} or
	 *                {@code file:///...}
	 * @return whether the page may load it
	 */
	protected boolean exportCanLoad(String address) {
		String trimmed = address == null ? "" : address.trim();
		String scheme = trimmed.substring(0, Math.max(trimmed.indexOf(':'), 0)).toLowerCase(Locale.ROOT);
		switch (scheme) {
		case "http", "https", "data":
			return true;
		case "file":
			try {
				// what follows ? or # is not part of the name of the file, and a browser
				// leaves some characters of a name as they are that a URI has to encode
				String encoded = trimmed.replaceFirst("(?s)[?#].*", "").replaceAll("%(?![0-9A-Fa-f]{2})", "%25")
						.replace("[", "%5B").replace("]", "%5D").replace("|", "%7C").replace("^", "%5E");
				Path file = Path.of(URI.create(encoded)).toRealPath();
				Path folder = Path.of(requireInsightFolder()).toRealPath();
				Utility.resolveContainedFile(folder.toString(), folder.relativize(file).toString());
				return true;
			} catch (IOException | IllegalArgumentException e) {
				classLogger.warn("Left a file out of an export, since it is not in the insight folder: {}",
						Utility.cleanLogString(trimmed));
				return false;
			}
		default:
			classLogger.warn("Left an address out of an export, since it is not one of the web: {}",
					Utility.cleanLogString(trimmed));
			return false;
		}
	}

	/**
	 * Check that a page to take a picture of for an export, such as the page of an
	 * insight, is on the web: its address starts with http:// or https://.
	 *
	 * @param address the address of the page
	 * @throws SemossPixelException when it is not a web address
	 */
	protected static void requireScreenshotAddress(String address) {
		if (!Utility.isWebAddress(address)) {
			throw new SemossPixelException(
					"The page to take a picture of needs a web address that starts with http:// or https://");
		}
	}

	/**
	 * Write bytes to a file directly in the insight folder, under the last part of
	 * the requested name. A file that already has that name is replaced.
	 *
	 * @param requestedName the name the caller asked for, or null
	 * @param fallbackName  the name to use when the caller asked for none
	 * @param bytes         what to write
	 * @return the name the file was written as, relative to the insight folder
	 * @throws IOException when the file cannot be written
	 */
	protected String saveToInsightFolder(String requestedName, String fallbackName, byte[] bytes) throws IOException {
		String name = Utility.baseName(requestedName);
		if (name == null) {
			name = Utility.baseName(fallbackName);
		}
		if (name == null) {
			name = "attachment";
		}
		try (FileOutputStream out = new FileOutputStream(getInsightFileToSave(name))) {
			out.write(bytes);
			out.flush();
		}
		return name;
	}

	/**
	 * Fill in the insight and project variables of a text, such as
	 * {@code ${insight_id}}. A variable with any other name stays in the text as it
	 * is.
	 *
	 * @param input the text with variables, may be null
	 * @return the text with its variables filled in, or null for null
	 * @deprecated Python code already knows its insight id, folder and project, so
	 *             the text it runs does not need them filled in.
	 */
	@Deprecated()
	public String fillVars(String input) {
		// ${i}, ${iid}, ${i_id}, ${insight_id} - insight id
		// ${if}, ${i_f} - insight folder
		// ${p}, ${pid} - project id, or the insight id without a project
		// ${pf}, ${p_f} - project folder, or the insight folder without one

		String insightId = this.insight.getInsightId();
		String insightFolder = this.insight.getInsightFolder()
				.replace(java.nio.file.FileSystems.getDefault().getSeparator(), "/");
		String projectId = this.insight.getProjectId();
		String projectFolder = this.insight.getAppFolder();
		if (projectId == null) {
			projectId = insightId;
		}

		if (projectFolder == null) {
			projectFolder = insightFolder;
		} else {
			projectFolder = projectFolder.replace(java.nio.file.FileSystems.getDefault().getSeparator(), "/");
		}

		Map<String, String> varMap = new HashMap<String, String>();
		varMap.put("i", insightId);
		varMap.put("iid", insightId);
		varMap.put("i_id", insightId);
		varMap.put("insight_id", insightId);
		varMap.put("if", insightFolder);
		varMap.put("i_f", insightFolder);
		varMap.put("p", projectId);
		varMap.put("pid", projectId);
		varMap.put("pf", projectFolder);
		varMap.put("p_f", projectFolder);

		StringSubstitutor sub = new StringSubstitutor(varMap);
		String resolvedString = sub.replace(input);
		return resolvedString;
	}
}
