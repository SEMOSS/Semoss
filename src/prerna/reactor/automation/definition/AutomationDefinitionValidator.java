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
package prerna.reactor.automation.definition;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import com.google.gson.JsonParseException;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.delete.Delete;
import net.sf.jsqlparser.statement.insert.Insert;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.update.Update;

import prerna.ds.py.PyUtils;
import prerna.reactor.automation.AutomationConstants;
import prerna.reactor.automation.utils.AutomationRuntimeUtils;

/**
 * Validates the typed-graph automation document before Python source is
 * generated.
 *
 * <p>
 * The graph structure remains separate from implementation source. The graph is
 * the business-editable contract; typed Java/direct implementations and explicit
 * developer.python blocks implement that contract without changing its node,
 * port, or capability declarations.
 */
public final class AutomationDefinitionValidator {

	private AutomationDefinitionValidator() {
	}

	/**
	 * Parses and validates an automation graph document.
	 *
	 * @param json graph document JSON
	 * @return immutable-by-convention validated graph metadata
	 */
	public static ValidatedDefinition parseAndValidate(String json) {
		return parseAndValidate(json, true);
	}

	/**
	 * Parses and validates a definition while allowing incomplete or detached
	 * control paths.
	 *
	 * <p>
	 * Authoring tools persist drafts incrementally; execution must continue to use
	 * {@link #parseAndValidate(String)} so an incomplete branch cannot run.
	 *
	 * @param json graph document JSON
	 * @return validated graph metadata
	 */
	public static ValidatedDefinition parseAndValidateForAuthoring(String json) {
		return parseAndValidate(json, false);
	}

	private static ValidatedDefinition parseAndValidate(String json, boolean requireExecutableGraph) {
		if (json == null || json.isBlank()) {
			throw new IllegalArgumentException("Python automation definition must be a nonblank JSON object.");
		}
		try {
			Map<String, Object> definition = AutomationRuntimeUtils.GSON.fromJson(json,
					AutomationRuntimeUtils.MAP_TYPE);
			return validate(definition, requireExecutableGraph);
		} catch (JsonParseException e) {
			throw new IllegalArgumentException("Python automation definition must be valid JSON.", e);
		}
	}

	/**
	 * Validates the graph shape, typed-node identity, edge endpoints, and code
	 * ownership state.
	 *
	 * @param definition parsed graph document
	 * @return validated definition and deterministic provenance fields
	 */
	public static ValidatedDefinition validate(Map<String, Object> definition) {
		return validate(definition, true);
	}

	private static ValidatedDefinition validate(Map<String, Object> definition, boolean requireExecutableGraph) {
		if (definition == null) {
			throw new IllegalArgumentException("Python automation definition must be a JSON object.");
		}
		validateVersion(definition.get(AutomationConstants.DOC_FORMAT_VERSION));
		Map<String, Object> graph = requireMap(definition.get(AutomationConstants.DOC_GRAPH), "graph");
		List<Map<String, Object>> nodes = requireMapList(graph.get(AutomationConstants.DOC_NODES), "graph.nodes");
		List<Map<String, Object>> edges = requireMapList(graph.get(AutomationConstants.DOC_EDGES), "graph.edges");

		Map<String, String> nodeTypes = validateNodes(nodes, true);
		Map<String, Set<String>> branchPorts = branchPorts(nodes);
		validateEdges(edges, nodeTypes, branchPorts);
		validateControlPath(edges, nodeTypes, branchPorts, requireExecutableGraph);
		validateLoopBodies(nodes, nodeTypes.keySet(), requireExecutableGraph);
		validateTriggerBindings(definition.get(AutomationConstants.DOC_TRIGGER_BINDINGS));

		String snapshot = AutomationRuntimeUtils.GSON.toJson(canonicalize(definition));
		return new ValidatedDefinition(definition, nodes, edges, snapshot, sha256(snapshot));
	}

	private static void validateVersion(Object value) {
		if (!(value instanceof Number number) || number.intValue() != AutomationConstants.PYTHON_DOC_CURRENT_VERSION
				|| number.doubleValue() != number.intValue()) {
			throw new IllegalArgumentException("Python automation definition formatVersion must be "
					+ AutomationConstants.PYTHON_DOC_CURRENT_VERSION + ".");
		}
	}

	private static Map<String, String> validateNodes(List<Map<String, Object>> nodes, boolean requireStart) {
		Map<String, String> nodeTypes = new LinkedHashMap<>();
		Set<String> outputVariables = new HashSet<>();
		int startCount = 0;
		for (int index = 0; index < nodes.size(); index++) {
			Map<String, Object> node = nodes.get(index);
			String nodeId = requireNonblankString(node.get(AutomationConstants.NODE_FIELD_ID),
					"graph.nodes[" + index + "].id");
			String nodeType = requireNonblankString(node.get(AutomationConstants.NODE_FIELD_TYPE),
					"graph.nodes[" + index + "].type");
			if (!AutomationNodeType.isSupported(nodeType)) {
				throw new IllegalArgumentException("Unsupported Python automation node type: " + nodeType + ".");
			}
			AutomationNodeType typedNode = AutomationNodeType.fromType(nodeType);
			if (nodeTypes.putIfAbsent(nodeId, nodeType) != null) {
				throw new IllegalArgumentException(
						"Python automation definition has duplicate node id: " + nodeId + ".");
			}
			if (typedNode == AutomationNodeType.TRIGGER_START) {
				startCount++;
			} else if (isRoutingNode(typedNode)
					&& node.containsKey(AutomationConstants.NODE_FIELD_OUTPUT_VAR)) {
				throw new IllegalArgumentException(
						"Routing node '" + nodeId + "' cannot declare an outputVar.");
			} else if (node.containsKey(AutomationConstants.NODE_FIELD_OUTPUT_VAR)) {
				String outputVar = requireNonblankString(node.get(AutomationConstants.NODE_FIELD_OUTPUT_VAR),
						"graph.nodes[" + index + "].outputVar");
				if (!PyUtils.isValidPythonVariableName(outputVar)) {
					throw new IllegalArgumentException(
							"Node '" + nodeId + "' outputVar '" + outputVar + "' must be a valid Python identifier.");
				}
				if (AutomationConstants.RESERVED_SCOPE_KEYS.contains(outputVar)) {
					throw new IllegalArgumentException("Node '" + nodeId + "' outputVar '" + outputVar
							+ "' is reserved for automation runtime metadata.");
				}
				if (!outputVariables.add(outputVar)) {
					throw new IllegalArgumentException(
							"Python automation definition has duplicate outputVar: " + outputVar + ".");
				}
			}
			Object config = node.get(AutomationConstants.NODE_FIELD_CONFIG);
			if (config != null && !(config instanceof Map<?, ?>)) {
				throw new IllegalArgumentException("Node '" + nodeId + "' config must be an object.");
			}
			@SuppressWarnings("unchecked")
			Map<String, Object> nodeConfig = config instanceof Map<?, ?> map ? (Map<String, Object>) map : Map.of();
			validateNodeConfig(nodeId, typedNode, nodeConfig);
			if (typedNode != AutomationNodeType.DEVELOPER_PYTHON
					&& nodeConfig.containsKey(AutomationConstants.CONFIG_PYTHON_SOURCE)) {
				throw new IllegalArgumentException("Only developer.python nodes may own Python source; node '"
						+ nodeId + "' is type '" + nodeType + "'.");
			}
			Object codeMode = node.get(AutomationConstants.NODE_FIELD_CODE_MODE);
			if (codeMode != null && !AutomationConstants.NODE_CODE_MODE_GENERATED.equals(codeMode)
					&& !AutomationConstants.NODE_CODE_MODE_CUSTOM.equals(codeMode)) {
				throw new IllegalArgumentException("Node '" + nodeId + "' has unsupported codeMode: " + codeMode + ".");
			}
			if (typedNode == AutomationNodeType.DEVELOPER_PYTHON
					&& !AutomationConstants.NODE_CODE_MODE_CUSTOM.equals(codeMode)) {
				throw new IllegalArgumentException(
						"Explicit Python node '" + nodeId + "' must use custom mode.");
			}
			if (typedNode != AutomationNodeType.DEVELOPER_PYTHON
					&& !AutomationConstants.NODE_CODE_MODE_GENERATED.equals(codeMode)) {
				throw new IllegalArgumentException(
						"Typed node '" + nodeId + "' must use generated mode; only developer.python may be custom.");
			}
			if (AutomationConstants.NODE_CODE_MODE_CUSTOM.equals(codeMode) && !(config instanceof Map<?, ?>)) {
				throw new IllegalArgumentException("Custom node '" + nodeId + "' must declare a config object.");
			}
			if (!AutomationConstants.NODE_CODE_MODE_CUSTOM.equals(codeMode)) {
				validateGeneratedSql(nodeId, nodeType, nodeConfig);
				validateGeneratedAppPixel(nodeId, nodeType, nodeConfig);
			}
		}
		if (requireStart && startCount != 1) {
			throw new IllegalArgumentException("Python automation definition must contain exactly one start node.");
		}
		if (!requireStart && startCount != 0) {
			throw new IllegalArgumentException("A loop body cannot contain a trigger.start node.");
		}
		return nodeTypes;
	}

	private static void validateNodeConfig(String nodeId, AutomationNodeType nodeType, Map<String, Object> config) {
		if (nodeType == AutomationNodeType.TRIGGER_START) {
			validateTriggerConfig(nodeId, config);
			return;
		}
		if (nodeType == AutomationNodeType.DEVELOPER_PYTHON) {
			return;
		}
		if (nodeType.getEngineType() != null && nodeType != AutomationNodeType.AGENT_RUN) {
			requireConfigString(nodeId, config, AutomationConstants.CONFIG_ENGINE_ID);
		}

		switch (nodeType) {
		case DATABASE_QUERY -> {
			requireConfigString(nodeId, config, "query");
			validateDatabaseQueryLimit(nodeId, config);
		}
		case DATABASE_INSERT, DATABASE_UPDATE, DATABASE_DELETE -> requireConfigString(nodeId, config, "query");
		case MODEL_CHAT -> {
			requireConfigString(nodeId, config, "prompt");
			validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
		}
		case MODEL_EMBEDDINGS -> {
			requireConfigString(nodeId, config, "text");
			validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
		}
		case MODEL_VISION -> {
			requireConfigString(nodeId, config, "prompt");
			validateOptionalConfigString(nodeId, config, "image");
			validateOptionalStringListOrPlaceholder(nodeId, config, "urls");
			if (!hasNonblankConfigString(config, "image") && !hasNonemptyConfigList(config, "urls")) {
				throw new IllegalArgumentException(
						"Node '" + nodeId + "' must provide config.image or config.urls for a vision model.");
			}
			validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
		}
		case STORAGE_READ -> {
			requireConfigString(nodeId, config, "path");
			validateOptionalConfigBoolean(nodeId, config, "convertToPdf");
		}
		case STORAGE_DELETE -> {
			requireConfigString(nodeId, config, "path");
			validateOptionalConfigBoolean(nodeId, config, "leaveFolderStructure");
		}
		case STORAGE_UPLOAD -> {
			requireConfigString(nodeId, config, "path");
			requireConfigString(nodeId, config, "destination");
			validateOptionalConfigObject(nodeId, config, "metadata");
		}
		case STORAGE_DOWNLOAD -> {
			requireConfigString(nodeId, config, "path");
			validateOptionalConfigString(nodeId, config, "version");
		}
		case DATA_EXTRACT -> validateDataExtractConfig(nodeId, config);
		case DATA_TRANSFORM -> validateTransformConfig(nodeId, config);
		case CLEAN_PROCESS -> validateCleanProcessConfig(nodeId, config);
		case VECTOR_SEARCH -> {
			requireConfigString(nodeId, config, "value");
			validateOptionalConfigObject(nodeId, config, "filters");
			validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
		}
		case VECTOR_ADD, VECTOR_DELETE -> {
			requireConfigString(nodeId, config, "value");
			validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
		}
		case FUNCTION_EXECUTE -> requireConfigObject(nodeId, config, "arguments");
		case APP_PIXEL -> requireConfigString(nodeId, config, "pixel");
		case AGENT_RUN -> {
			validateOptionalConfigString(nodeId, config, AutomationConstants.CONFIG_WORKSPACE_ID);
			requireConfigString(nodeId, config, AutomationConstants.CONFIG_COMMAND);
			validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
			validateOptionalConfigObject(nodeId, config, "paramMap");
			validateOptionalConfigObject(nodeId, config, "agentParams");
			Object skills = config.get(AutomationConstants.CONFIG_SKILLS);
			if (skills != null && !(skills instanceof List<?> list && list.stream().allMatch(String.class::isInstance))) {
				throw new IllegalArgumentException(
						"Automation agent node '" + nodeId + "' skills configuration must be a list of skill ids.");
			}
			// the room's mcp option shape: a run reads the id, the room's settings show the name and type
			Object mcps = config.get(AutomationConstants.CONFIG_MCPS);
			if (mcps != null && !(mcps instanceof List<?> list && list.stream().allMatch(mcp -> mcp instanceof Map<?, ?> ref
					&& ref.get("id") instanceof String && ref.get("name") instanceof String
					&& ref.get("type") instanceof String))) {
				throw new IllegalArgumentException("Automation agent node '" + nodeId
						+ "' mcps configuration must be a list of {id, name, type} engines or projects.");
			}
			Object routine = config.get(AutomationConstants.CONFIG_COLLABORATION_ROUTINE);
			if (routine != null && !(routine instanceof Boolean)) {
				throw new IllegalArgumentException("Automation agent node '" + nodeId
						+ "' collaborationRoutine configuration must be a boolean when provided.");
			}
			Object routineId = config.get(AutomationConstants.CONFIG_ROUTINE_ID);
			if (routineId != null && !(routineId instanceof String)) {
				throw new IllegalArgumentException("Automation agent node '" + nodeId
						+ "' routineId configuration must be a string when provided.");
			}
			Object routineDelivery = config.get(AutomationConstants.CONFIG_ROUTINE_DELIVERY);
			if (routineDelivery != null && !(routineDelivery instanceof String)) {
				throw new IllegalArgumentException("Automation agent node '" + nodeId
						+ "' routineDelivery configuration must be a string when provided.");
			}
			Object wait = config.get(AutomationConstants.CONFIG_WAIT);
			if (wait != null && !(wait instanceof Boolean)) {
				throw new IllegalArgumentException(
						"Automation agent node '" + nodeId + "' wait configuration must be a boolean when provided.");
			}
		}
		case CONTROL_WAIT -> validateWaitConfig(nodeId, config);
		case CONTROL_IF -> validateBranchConfig(nodeId, config);
		case CONTROL_JEV -> validateJevBranchConfig(nodeId, config);
		case CONTROL_LOOP -> validateLoopConfig(nodeId, config);
		case STORAGE_LIST -> validateOptionalStringListOrPlaceholder(nodeId, config, "extensions");
		case TRIGGER_START, DEVELOPER_PYTHON -> {
			// These node types have no additional required configuration here.
		}
		}
	}

	private static void validateCleanProcessConfig(String nodeId, Map<String, Object> config) {
		requireConfigString(nodeId, config, "operation");
		AutomationFrameOperation operation = AutomationFrameOperation.fromValue((String) config.get("operation"));
		if (operation.isTransform()) {
			throw new IllegalArgumentException("Transform operations must use the data.transform node.");
		}
		validateFrameOperationConfig(nodeId, operation, config);
	}

	private static void validateTransformConfig(String nodeId, Map<String, Object> config) {
		requireConfigString(nodeId, config, "operation");
		AutomationFrameOperation operation = AutomationFrameOperation.fromValue((String) config.get("operation"));
		if (!operation.isTransform()) {
			throw new IllegalArgumentException("Clean operations must use the clean.process node.");
		}
		validateFrameOperationConfig(nodeId, operation, config);
	}

	private static void validateFrameOperationConfig(String nodeId, AutomationFrameOperation type,
			Map<String, Object> config) {
		requireConfigString(nodeId, config, "source");
		if (!isScopePlaceholder(((String) config.get("source")).trim())) {
			throw new IllegalArgumentException("Automation frame node '" + nodeId
					+ "' source must be an exact upstream table reference.");
		}
		if (type == AutomationFrameOperation.PURGE) {
			if (!(config.get("filters") instanceof List<?> filters) || filters.isEmpty() || filters.size() > 100) {
				throw new IllegalArgumentException("Clean node '" + nodeId + "' requires 1 to 100 row filters.");
			}
			for (Object item : filters) {
				if (!(item instanceof Map<?, ?> filter) || !(filter.get("column") instanceof String column)
						|| !column.matches("[A-Za-z_][A-Za-z0-9_]*")
						|| !List.of("==", "!=", ">", ">=", "<", "<=").contains(filter.get("operator"))
						|| !filter.containsKey("value") || filter.get("value") instanceof Map<?, ?>) {
					throw new IllegalArgumentException("Clean node '" + nodeId + "' has an invalid row filter.");
				}
				Object value = filter.get("value");
				if (!(value instanceof String || value instanceof Boolean
						|| value instanceof Number number && Double.isFinite(number.doubleValue()))) {
					throw new IllegalArgumentException(
							"Clean node '" + nodeId + "' filter values must be non-null scalars.");
				}
			}
		} else if (type == AutomationFrameOperation.IMPUTE_NULLS
				|| type == AutomationFrameOperation.DROP_COLUMN
				|| type == AutomationFrameOperation.TRIM
				|| type == AutomationFrameOperation.REPLACE
				|| type == AutomationFrameOperation.FILTER_EMPTY
				|| type == AutomationFrameOperation.LOWER_CASE
				|| type == AutomationFrameOperation.PROPER_CASE
				|| type == AutomationFrameOperation.UPPER_CASE
				|| type == AutomationFrameOperation.UNPIVOT) {
			validateTransformColumns(nodeId, config, "columns", true);
		} else if (type == AutomationFrameOperation.CHANGE_TYPE) {
			requireColumnIdentifier(nodeId, config, "column");
			Object dataType = config.get("dataType");
			if (!(dataType instanceof String value)
					|| !List.of("STRING", "FACTOR", "DOUBLE", "DATE").contains(value)) {
				throw new IllegalArgumentException("Clean node '" + nodeId + "' dataType is unsupported.");
			}
		} else if (type == AutomationFrameOperation.ADD_COLUMN) {
			requireNewColumnIdentifier(nodeId, config);
			requireTransformDataType(nodeId, config);
		} else if (type == AutomationFrameOperation.DUPLICATE_COLUMN) {
			requireColumnIdentifier(nodeId, config, "column");
			requireNewColumnIdentifier(nodeId, config);
		} else if (type == AutomationFrameOperation.RENAME_COLUMN) {
			requireColumnIdentifier(nodeId, config, "column");
			requireNewColumnIdentifier(nodeId, config);
		} else if (type == AutomationFrameOperation.CONCATENATE) {
			validateTransformColumns(nodeId, config, "columns", true);
			requireNewColumnIdentifier(nodeId, config);
			validateTransformScriptLiteral(nodeId, config, "delimiter", true);
		} else if (type == AutomationFrameOperation.PIVOT) {
			requireColumnIdentifier(nodeId, config, "pivotColumn");
			requireColumnIdentifier(nodeId, config, "valueColumn");
			validateTransformColumns(nodeId, config, "maintainColumns", false);
			validateOptionalConfigString(nodeId, config, "aggregateFunction");
			String aggregate = config.get("aggregateFunction") instanceof String value ? value.toLowerCase(java.util.Locale.ROOT) : "";
			if (!List.of("", "sum", "mean", "median").contains(aggregate)) {
				throw new IllegalArgumentException("Transform node '" + nodeId + "' aggregateFunction is unsupported.");
			}
		} else if (type == AutomationFrameOperation.SPLIT
				|| type == AutomationFrameOperation.SPLIT_UNPIVOT) {
			validateTransformColumns(nodeId, config, "columns", true);
			validateTransformScriptLiteral(nodeId, config, "delimiter", true);
		} else if (type == AutomationFrameOperation.TIMESTAMP_DATA) {
			requireNewColumnIdentifier(nodeId, config);
			validateOptionalConfigBoolean(nodeId, config, "includeTime");
		} else if (type == AutomationFrameOperation.TO_PERCENT) {
			requireColumnIdentifier(nodeId, config, "column");
			requireNewColumnIdentifier(nodeId, config);
			Object digits = config.get("sigDigits");
			if (!(digits instanceof Number number) || !Double.isFinite(number.doubleValue())
					|| number.intValue() < 0 || number.intValue() > 20
					|| number.doubleValue() != number.intValue()) {
				throw new IllegalArgumentException("Transform node '" + nodeId + "' sigDigits must be an integer from 0 to 20.");
			}
			validateOptionalConfigBoolean(nodeId, config, "by100");
		} else if (type == AutomationFrameOperation.JOIN) {
			requireScopeTableReference(nodeId, config, "rightSource");
			requireColumnIdentifier(nodeId, config, "column");
			requireColumnIdentifier(nodeId, config, "rightColumn");
			String joinType = config.get("joinType") instanceof String value ? value : "inner.join";
			if (!List.of("inner.join", "left.outer.join", "right.outer.join").contains(joinType)) {
				throw new IllegalArgumentException("Transform node '" + nodeId + "' joinType is unsupported.");
			}
		} else if (type != AutomationFrameOperation.REMOVE_DUPLICATES
				&& type != AutomationFrameOperation.TRANSPOSE) {
			validateTransformColumns(nodeId, config, "columns", true);
		}
		if (type == AutomationFrameOperation.REPLACE) {
			validateOptionalConfigString(nodeId, config, "value");
			validateOptionalConfigString(nodeId, config, "newValue");
		}
	}

	private static void requireTransformDataType(String nodeId, Map<String, Object> config) {
		Object dataType = config.get("dataType");
		if (!(dataType instanceof String value)
				|| !List.of("STRING", "FACTOR", "DOUBLE", "DATE").contains(value)) {
			throw new IllegalArgumentException("Transform node '" + nodeId + "' dataType is unsupported.");
		}
	}

	private static void requireNewColumnIdentifier(String nodeId, Map<String, Object> config) {
		requireConfigString(nodeId, config, "newColumn");
		if (!((String) config.get("newColumn")).matches("[A-Za-z_][A-Za-z0-9_]*")) {
			throw new IllegalArgumentException("Transform node '" + nodeId
					+ "' newColumn must contain only letters, digits, and underscores.");
		}
	}

	private static void requireColumnIdentifier(String nodeId, Map<String, Object> config, String key) {
		requireConfigString(nodeId, config, key);
		if (!((String) config.get(key)).matches("[A-Za-z_][A-Za-z0-9_]*")) {
			throw new IllegalArgumentException("Transform node '" + nodeId + "' " + key
					+ " must contain only letters, digits, and underscores.");
		}
	}

	private static void requireScopeTableReference(String nodeId, Map<String, Object> config, String key) {
		requireConfigString(nodeId, config, key);
		if (!isScopePlaceholder(((String) config.get(key)).trim())) {
			throw new IllegalArgumentException("Transform node '" + nodeId + "' " + key
					+ " must be an exact upstream table reference.");
		}
	}

	private static void validateTransformColumns(String nodeId, Map<String, Object> config, String key,
			boolean required) {
		Object value = config.get(key);
		if (!(value instanceof List<?> columns) || required && columns.isEmpty() || columns.size() > 1000) {
			throw new IllegalArgumentException("Transform node '" + nodeId + "' config." + key
					+ " must be " + (required ? "a non-empty" : "an") + " array of valid column names.");
		}
		for (Object column : columns) {
			if (!(column instanceof String name) || !name.matches("[A-Za-z_][A-Za-z0-9_]*")) {
				throw new IllegalArgumentException("Transform node '" + nodeId + "' config." + key
						+ " contains an invalid column name.");
			}
		}
	}

	private static void validateTransformScriptLiteral(String nodeId, Map<String, Object> config, String key,
			boolean required) {
		Object value = config.get(key);
		if (value == null && !required) return;
		if (!(value instanceof String string) || required && string.isEmpty()
				|| string.length() > 100 || string.contains("'") || string.contains("\"") || string.contains("\\")
				|| string.chars().anyMatch(Character::isISOControl)) {
			throw new IllegalArgumentException("Transform node '" + nodeId + "' config." + key
					+ " contains an unsupported value.");
		}
	}

	private static void validateDataExtractConfig(String nodeId, Map<String, Object> config) {
		Object source = config.get(AutomationConstants.CONFIG_SOURCE);
		if (source == null || source instanceof String string && string.isBlank()) {
			throw new IllegalArgumentException(
					"Node '" + nodeId + "' config.source must contain data, a scope reference, or a file path.");
		}
		requireConfigString(nodeId, config, AutomationConstants.CONFIG_PATH);
		String format = config.get(AutomationConstants.CONFIG_FORMAT) instanceof String value ? value : "auto";
		if (!("auto".equals(format) || "json".equals(format) || "xml".equals(format))) {
			throw new IllegalArgumentException(
					"Node '" + nodeId + "' config.format must be auto, json, or xml.");
		}
	}

	private static boolean isRoutingNode(AutomationNodeType nodeType) {
		return nodeType == AutomationNodeType.CONTROL_IF || nodeType == AutomationNodeType.CONTROL_JEV;
	}

	private static boolean isJavaOwnedNode(AutomationNodeType nodeType) {
		return isRoutingNode(nodeType) || nodeType == AutomationNodeType.CONTROL_LOOP;
	}

	private static void validateLoopConfig(String nodeId, Map<String, Object> config) {
		Object mode = config.getOrDefault(AutomationConstants.CONFIG_LOOP_MODE,
				AutomationConstants.LOOP_MODE_FOR_EACH);
		validateBoundedInteger(nodeId, config, AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 1,
				AutomationConstants.LOOP_MAX_ITERATIONS);
		if (AutomationConstants.LOOP_MODE_FOR_EACH.equals(mode)) {
			Object items = config.get(AutomationConstants.CONFIG_LOOP_ITEMS);
			boolean scopeReference = items instanceof String value && isScopePlaceholder(value.trim());
			if (!(items instanceof List<?>) && !scopeReference) {
				throw new IllegalArgumentException("Loop node '" + nodeId
						+ "' config.items must be an array or an exact scope reference such as ${files} or ${download.files}.");
			}
			validateBoundedInteger(nodeId, config, AutomationConstants.CONFIG_LOOP_BATCH_SIZE,
					AutomationConstants.LOOP_MIN_BATCH_SIZE, AutomationConstants.LOOP_MAX_BATCH_SIZE);
			return;
		}
		if (AutomationConstants.LOOP_MODE_REPEAT.equals(mode)) {
			validateBoundedInteger(nodeId, config, AutomationConstants.CONFIG_LOOP_COUNT, 1,
					AutomationConstants.LOOP_MAX_ITERATIONS);
			int count = ((Number) config.get(AutomationConstants.CONFIG_LOOP_COUNT)).intValue();
			int maximumIterations = ((Number) config.get(AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS)).intValue();
			if (count > maximumIterations) {
				throw new IllegalArgumentException("Loop node '" + nodeId
						+ "' config.count cannot exceed config.maxIterations.");
			}
			return;
		}
		if (AutomationConstants.LOOP_MODE_WHILE.equals(mode)) {
			String condition = requireNonblankString(config.get(AutomationConstants.CONFIG_LOOP_CONDITION),
					"Loop node '" + nodeId + "' config.condition");
			AutomationConditionEvaluator.validate(condition);
			return;
		}
		throw new IllegalArgumentException("Loop node '" + nodeId
				+ "' config.mode must be 'forEach', 'repeat', or 'while'.");
	}

	private static void validateBoundedInteger(String nodeId, Map<String, Object> config, String key, int minimum,
			int maximum) {
		Object value = config.get(key);
		if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue())
				|| number.doubleValue() != Math.rint(number.doubleValue()) || number.intValue() < minimum
				|| number.intValue() > maximum) {
			throw new IllegalArgumentException("Node '" + nodeId + "' config." + key
					+ " must be a whole number from " + minimum + " through " + maximum + ".");
		}
	}

	/**
	 * Require generated database reads to declare a finite integer row bound. The
	 * limit is enforced again by the server-owned {@code SqlQuery} execution path.
	 *
	 * @param nodeId node whose configuration is being validated
	 * @param config generated node configuration
	 */
	private static void validateDatabaseQueryLimit(String nodeId, Map<String, Object> config) {
		Object value = config.get(AutomationConstants.CONFIG_LIMIT);
		if (!(value instanceof Number number)) {
			throw new IllegalArgumentException("Database query node '" + nodeId
					+ "' config.limit must be a number from " + AutomationConstants.DB_QUERY_MIN_LIMIT + " through "
					+ AutomationConstants.DB_QUERY_MAX_LIMIT + ".");
		}

		double limit = number.doubleValue();
		if (!Double.isFinite(limit) || limit != Math.rint(limit) || limit < AutomationConstants.DB_QUERY_MIN_LIMIT
				|| limit > AutomationConstants.DB_QUERY_MAX_LIMIT) {
			throw new IllegalArgumentException("Database query node '" + nodeId
					+ "' config.limit must be a whole number from " + AutomationConstants.DB_QUERY_MIN_LIMIT
					+ " through " + AutomationConstants.DB_QUERY_MAX_LIMIT + ".");
		}
	}

	private static void validateTriggerConfig(String nodeId, Map<String, Object> config) {
		if (!config.containsKey(AutomationConstants.CONFIG_GLOBALS)) {
			return;
		}
		Object rawGlobals = config.get(AutomationConstants.CONFIG_GLOBALS);
		if (!(rawGlobals instanceof List<?> globals)) {
			throw new IllegalArgumentException("Trigger node '" + nodeId + "' config.globals must be an array.");
		}
		Set<String> names = new HashSet<>();
		for (int index = 0; index < globals.size(); index++) {
			Map<String, Object> global = requireMap(globals.get(index),
					"Trigger node '" + nodeId + "' config.globals[" + index + "]");
			String name = requireNonblankString(global.get("name"),
					"Trigger node '" + nodeId + "' config.globals[" + index + "].name");
			if (!name.matches("[A-Za-z][A-Za-z0-9_]*")) {
				throw new IllegalArgumentException(
						"Trigger global '" + name + "' must be a non-private Python identifier.");
			}
			if (AutomationConstants.RESERVED_SCOPE_KEYS.contains(name)) {
				throw new IllegalArgumentException(
						"Trigger global '" + name + "' is reserved for automation runtime metadata.");
			}
			if (!names.add(name)) {
				throw new IllegalArgumentException(
						"Trigger node '" + nodeId + "' has duplicate global name: " + name + ".");
			}
			if (!global.containsKey(AutomationConstants.CONFIG_DEFAULT_VALUE)) {
				throw new IllegalArgumentException("Trigger global '" + name + "' must provide defaultValue.");
			}
			Object description = global.get(AutomationConstants.CONFIG_DESCRIPTION);
			if (description != null && !(description instanceof String)) {
				throw new IllegalArgumentException("Trigger global '" + name + "' description must be a string.");
			}
		}
	}

	private static void validateOptionalSource(String nodeId, Map<String, Object> config, String key) {
		Object source = config.get(key);
		if (source != null && !(source instanceof String)) {
			throw new IllegalArgumentException("Trigger node '" + nodeId + "' config." + key + " must be a string.");
		}
	}

	private static void validateWaitConfig(String nodeId, Map<String, Object> config) {
		Object value = config.get("durationSeconds");
		if (value instanceof Number number && number.doubleValue() >= AutomationConstants.WAIT_MIN_SECONDS
				&& number.doubleValue() <= AutomationConstants.WAIT_MAX_SECONDS) {
			return;
		}
		if (value instanceof String string) {
			try {
				double seconds = Double.parseDouble(string);
				if (seconds >= AutomationConstants.WAIT_MIN_SECONDS
						&& seconds <= AutomationConstants.WAIT_MAX_SECONDS) {
					return;
				}
			} catch (NumberFormatException ignored) {
				// Report the shared validation error below.
			}
		}
		throw new IllegalArgumentException("Node '" + nodeId + "' durationSeconds must be between "
				+ AutomationConstants.WAIT_MIN_SECONDS + " and " + AutomationConstants.WAIT_MAX_SECONDS + ".");
	}

	private static void validateBranchConfig(String nodeId, Map<String, Object> config) {
		Object value = config.get(AutomationConstants.CONFIG_CLAUSES);
		if (!(value instanceof List<?> clauses) || clauses.isEmpty()) {
			throw new IllegalArgumentException("If node '" + nodeId + "' config.clauses must be a non-empty array.");
		}
		Set<String> clauseIds = new HashSet<>();
		for (int index = 0; index < clauses.size(); index++) {
			Map<String, Object> clause = requireMap(clauses.get(index),
					"If node '" + nodeId + "' config.clauses[" + index + "]");
			String clauseId = requireNonblankString(clause.get(AutomationConstants.CONFIG_CLAUSE_ID),
					"If node '" + nodeId + "' config.clauses[" + index + "].id");
			if (!clauseIds.add(clauseId)) {
				throw new IllegalArgumentException(
						"If node '" + nodeId + "' has duplicate clause id: " + clauseId + ".");
			}
			String condition = requireNonblankString(clause.get(AutomationConstants.CONFIG_CONDITION),
					"If node '" + nodeId + "' config.clauses[" + index + "].condition");
			AutomationConditionEvaluator.validate(condition);
		}
	}

	private static void validateJevBranchConfig(String nodeId, Map<String, Object> config) {
		requireConfigString(nodeId, config, AutomationConstants.CONFIG_ENGINE_ID);
		requireConfigString(nodeId, config, AutomationConstants.CONFIG_STATE);
		validateOptionalConfigObject(nodeId, config, AutomationConstants.CONFIG_PARAM_VALUES);
		if (config.containsKey(AutomationConstants.CONFIG_QUESTIONS)) {
			validateJevQuestionsAndRoutes(nodeId, config);
			return;
		}
		validateLegacyJevBranchConfig(nodeId, config);
	}

	/** Validates the original single-question routing contract for saved graphs. */
	private static void validateLegacyJevBranchConfig(String nodeId, Map<String, Object> config) {
		requireConfigString(nodeId, config, AutomationConstants.CONFIG_QUESTION);
		String questionType = jevQuestionType(nodeId, config);

		Object thresholdValue = config.get(AutomationConstants.CONFIG_CONFIDENCE_THRESHOLD);
		if (thresholdValue != null) {
			double minimum = AutomationConstants.JEV_QUESTION_TYPE_NOUL.equals(questionType) ? 0.5 : 0.0;
			if (!(thresholdValue instanceof Number threshold) || !Double.isFinite(threshold.doubleValue())
					|| threshold.doubleValue() < minimum || threshold.doubleValue() > 1) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId
						+ "' config.confidenceThreshold must be a number from " + minimum + " through 1.");
			}
		}

		Object value = config.get(AutomationConstants.CONFIG_CLAUSES);
		if (!(value instanceof List<?> clauses) || clauses.isEmpty()) {
			throw new IllegalArgumentException(
					"Jev decision node '" + nodeId + "' config.clauses must be a non-empty array.");
		}
		Set<String> clauseIds = new HashSet<>();
		for (int index = 0; index < clauses.size(); index++) {
			Map<String, Object> clause = requireMap(clauses.get(index),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "]");
			String clauseId = requireNonblankString(clause.get(AutomationConstants.CONFIG_CLAUSE_ID),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "].id");
			if (!clauseIds.add(clauseId)) {
				throw new IllegalArgumentException(
						"Jev decision node '" + nodeId + "' has duplicate route id: " + clauseId + ".");
			}
			requireNonblankString(clause.get(AutomationConstants.CONFIG_DESCRIPTION),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "].description");
		}
		if (AutomationConstants.JEV_QUESTION_TYPE_NOUL.equals(questionType)) {
			validateJevNoulRoutes(nodeId, clauses);
		}
	}

	private record JevQuestionDefinition(String type, Set<String> options) {
	}

	/** Validates the multi-question TypeSafe request and its deterministic routes. */
	private static void validateJevQuestionsAndRoutes(String nodeId, Map<String, Object> config) {
		Object rawQuestions = config.get(AutomationConstants.CONFIG_QUESTIONS);
		if (!(rawQuestions instanceof List<?> questions) || questions.isEmpty()
				|| questions.size() > AutomationConstants.JEV_MAX_QUESTIONS) {
			throw new IllegalArgumentException("Jev decision node '" + nodeId + "' config.questions must contain 1 through "
					+ AutomationConstants.JEV_MAX_QUESTIONS + " questions.");
		}

		Map<String, JevQuestionDefinition> questionDefinitions = new LinkedHashMap<>();
		for (int index = 0; index < questions.size(); index++) {
			Map<String, Object> question = requireMap(questions.get(index),
					"Jev decision node '" + nodeId + "' config.questions[" + index + "]");
			String key = requireNonblankString(question.get(AutomationConstants.CONFIG_KEY),
					"Jev decision node '" + nodeId + "' config.questions[" + index + "].key");
			if (!PyUtils.isValidPythonVariableName(key)) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId + "' question key '" + key
						+ "' must be a non-keyword identifier.");
			}
			if (questionDefinitions.containsKey(key)) {
				throw new IllegalArgumentException(
						"Jev decision node '" + nodeId + "' has duplicate question key: " + key + ".");
			}
			String type = requireNonblankString(question.get(AutomationConstants.CONFIG_TYPE),
					"Jev decision node '" + nodeId + "' config.questions[" + index + "].type");
			if (!Set.of(AutomationConstants.JEV_QUESTION_TYPE_CHOICE, AutomationConstants.JEV_QUESTION_TYPE_SCORE,
					AutomationConstants.JEV_QUESTION_TYPE_NOUL).contains(type)) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId + "' question '" + key
						+ "' type must be 'choice', 'score', or 'noul'.");
			}
			requireNonblankString(question.get(AutomationConstants.CONFIG_INSTRUCTIONS),
					"Jev decision node '" + nodeId + "' question '" + key + "' instructions");
			questionDefinitions.put(key, new JevQuestionDefinition(type, validateJevCriteria(nodeId, key, type,
					question.get(AutomationConstants.CONFIG_CRITERIA))));
		}

		Object rawRoutes = config.get(AutomationConstants.CONFIG_CLAUSES);
		if (!(rawRoutes instanceof List<?> routes) || routes.isEmpty()
				|| routes.size() > AutomationConstants.JEV_MAX_ROUTES) {
			throw new IllegalArgumentException("Jev decision node '" + nodeId + "' config.clauses must contain 1 through "
					+ AutomationConstants.JEV_MAX_ROUTES + " routes.");
		}
		Set<String> routeIds = new HashSet<>();
		for (int index = 0; index < routes.size(); index++) {
			Map<String, Object> route = requireMap(routes.get(index),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "]");
			String routeId = requireNonblankString(route.get(AutomationConstants.CONFIG_CLAUSE_ID),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "].id");
			if (!routeIds.add(routeId)) {
				throw new IllegalArgumentException(
						"Jev decision node '" + nodeId + "' has duplicate route id: " + routeId + ".");
			}
			requireNonblankString(route.get(AutomationConstants.CONFIG_DESCRIPTION),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "].description");
			String match = route.getOrDefault(AutomationConstants.CONFIG_MATCH, AutomationConstants.JEV_ROUTE_MATCH_ALL)
					.toString();
			if (!AutomationConstants.JEV_ROUTE_MATCH_ALL.equals(match)
					&& !AutomationConstants.JEV_ROUTE_MATCH_ANY.equals(match)) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId + "' route '" + routeId
						+ "' match must be 'all' or 'any'.");
			}
			Object rawConditions = route.get(AutomationConstants.CONFIG_CONDITIONS);
			if (!(rawConditions instanceof List<?> conditions) || conditions.isEmpty()
					|| conditions.size() > AutomationConstants.JEV_MAX_ROUTE_CONDITIONS) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId + "' route '" + routeId
						+ "' must contain 1 through " + AutomationConstants.JEV_MAX_ROUTE_CONDITIONS + " conditions.");
			}
			for (int conditionIndex = 0; conditionIndex < conditions.size(); conditionIndex++) {
				validateJevRouteCondition(nodeId, routeId, conditionIndex,
						requireMap(conditions.get(conditionIndex), "Jev decision node '" + nodeId + "' route '"
								+ routeId + "' condition " + conditionIndex), questionDefinitions);
			}
		}
	}

	private static Set<String> validateJevCriteria(String nodeId, String key, String type, Object rawCriteria) {
		if (AutomationConstants.JEV_QUESTION_TYPE_CHOICE.equals(type)) {
			if (!(rawCriteria instanceof Map<?, ?> criteria) || criteria.isEmpty()
					|| criteria.size() > AutomationConstants.JEV_MAX_CRITERIA) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId + "' choice question '" + key
						+ "' must contain 1 through " + AutomationConstants.JEV_MAX_CRITERIA + " choices.");
			}
			Set<String> options = new HashSet<>();
			for (Map.Entry<?, ?> entry : criteria.entrySet()) {
				if (!(entry.getKey() instanceof String option) || option.isBlank()) {
					throw new IllegalArgumentException("Jev decision node '" + nodeId + "' choice question '" + key
							+ "' contains a blank choice key.");
				}
				requireNonblankString(entry.getValue(), "Jev decision node '" + nodeId + "' choice '" + option
						+ "' description");
				options.add(option);
			}
			return Set.copyOf(options);
		}
		if (AutomationConstants.JEV_QUESTION_TYPE_SCORE.equals(type)) {
			if (!(rawCriteria instanceof List<?> criteria) || criteria.size() < 2
					|| criteria.size() > AutomationConstants.JEV_MAX_CRITERIA) {
				throw new IllegalArgumentException("Jev decision node '" + nodeId + "' score question '" + key
						+ "' must contain 2 through " + AutomationConstants.JEV_MAX_CRITERIA + " rubric levels.");
			}
			Set<String> options = new HashSet<>();
			for (int index = 0; index < criteria.size(); index++) {
				requireNonblankString(criteria.get(index), "Jev decision node '" + nodeId + "' score question '" + key
						+ "' rubric level " + index);
				options.add(String.valueOf(index));
			}
			return Set.copyOf(options);
		}
		if (rawCriteria == null) {
			return Set.of();
		}
		if (!(rawCriteria instanceof Map<?, ?> criteria) || !criteria.keySet().equals(Set.of("true", "false"))) {
			throw new IllegalArgumentException("Jev decision node '" + nodeId + "' Noul question '" + key
					+ "' criteria must describe exactly the 'true' and 'false' outcomes.");
		}
		for (Map.Entry<?, ?> entry : criteria.entrySet()) {
			requireNonblankString(entry.getValue(), "Jev decision node '" + nodeId + "' Noul question '" + key
					+ "' " + entry.getKey() + " description");
		}
		return Set.of();
	}

	private static void validateJevRouteCondition(String nodeId, String routeId, int conditionIndex,
			Map<String, Object> condition, Map<String, JevQuestionDefinition> questionDefinitions) {
		String prefix = "Jev decision node '" + nodeId + "' route '" + routeId + "' condition " + conditionIndex;
		String questionKey = requireNonblankString(condition.get(AutomationConstants.CONFIG_QUESTION_KEY),
				prefix + " questionKey");
		JevQuestionDefinition question = questionDefinitions.get(questionKey);
		if (question == null) {
			throw new IllegalArgumentException(prefix + " references unknown question '" + questionKey + "'.");
		}
		String field = requireNonblankString(condition.get(AutomationConstants.CONFIG_FIELD), prefix + " field");
		if (!jevFieldsForType(question.type()).contains(field)) {
			throw new IllegalArgumentException(prefix + " field '" + field + "' is not valid for " + question.type()
					+ " questions.");
		}
		String operator = requireNonblankString(condition.get(AutomationConstants.CONFIG_OPERATOR),
				prefix + " operator");
		Object value = condition.get(AutomationConstants.CONFIG_VALUE);
		if (AutomationConstants.JEV_FIELD_CHOICE.equals(field)) {
			if (!(value instanceof String choice) || !question.options().contains(choice)) {
				throw new IllegalArgumentException(prefix + " value must name a configured choice.");
			}
			validateJevStringOperator(prefix, operator);
			return;
		}
		if (AutomationConstants.JEV_FIELD_PROBABILITY.equals(field)) {
			String option = requireNonblankString(condition.get(AutomationConstants.CONFIG_OPTION), prefix + " option");
			if (!question.options().contains(option)) {
				throw new IllegalArgumentException(prefix + " option must name configured criteria.");
			}
		}
		validateJevNumericOperator(prefix, operator);
		if (!(value instanceof Number number) || !Double.isFinite(number.doubleValue()) || number.doubleValue() < 0
				|| number.doubleValue() > 1) {
			throw new IllegalArgumentException(prefix + " value must be a number from 0 through 1.");
		}
	}

	private static Set<String> jevFieldsForType(String type) {
		if (AutomationConstants.JEV_QUESTION_TYPE_CHOICE.equals(type)) {
			return Set.of(AutomationConstants.JEV_FIELD_CHOICE, AutomationConstants.JEV_FIELD_CONFIDENCE,
					AutomationConstants.JEV_FIELD_PROBABILITY);
		}
		if (AutomationConstants.JEV_QUESTION_TYPE_SCORE.equals(type)) {
			return Set.of(AutomationConstants.JEV_FIELD_SCORE, AutomationConstants.JEV_FIELD_CONFIDENCE,
					AutomationConstants.JEV_FIELD_PROBABILITY);
		}
		return Set.of(AutomationConstants.JEV_FIELD_NOUL);
	}

	private static void validateJevStringOperator(String prefix, String operator) {
		if (!AutomationConstants.JEV_OPERATOR_EQUALS.equals(operator)
				&& !AutomationConstants.JEV_OPERATOR_NOT_EQUALS.equals(operator)) {
			throw new IllegalArgumentException(prefix + " operator must be 'equals' or 'notEquals'.");
		}
	}

	private static void validateJevNumericOperator(String prefix, String operator) {
		if (!Set.of(AutomationConstants.JEV_OPERATOR_EQUALS, AutomationConstants.JEV_OPERATOR_NOT_EQUALS,
				AutomationConstants.JEV_OPERATOR_GREATER_THAN, AutomationConstants.JEV_OPERATOR_GREATER_THAN_OR_EQUAL,
				AutomationConstants.JEV_OPERATOR_LESS_THAN, AutomationConstants.JEV_OPERATOR_LESS_THAN_OR_EQUAL)
				.contains(operator)) {
			throw new IllegalArgumentException(prefix + " contains an unsupported numeric operator.");
		}
	}

	/** Returns the supported Jev question type, defaulting older definitions to choice. */
	private static String jevQuestionType(String nodeId, Map<String, Object> config) {
		Object value = config.getOrDefault(AutomationConstants.CONFIG_QUESTION_TYPE,
				AutomationConstants.JEV_QUESTION_TYPE_CHOICE);
		if (!(value instanceof String questionType)
				|| (!AutomationConstants.JEV_QUESTION_TYPE_CHOICE.equals(questionType)
						&& !AutomationConstants.JEV_QUESTION_TYPE_NOUL.equals(questionType))) {
			throw new IllegalArgumentException("Jev decision node '" + nodeId
					+ "' config.questionType must be 'choice' or 'noul'.");
		}
		return questionType;
	}

	/** A Noul decision has one explicit Yes route and one explicit No route. */
	private static void validateJevNoulRoutes(String nodeId, List<?> clauses) {
		if (clauses.size() != 2) {
			throw new IllegalArgumentException(
					"Jev Noul decision node '" + nodeId + "' must define exactly two routes.");
		}
		Set<Boolean> answers = new HashSet<>();
		for (int index = 0; index < clauses.size(); index++) {
			Map<String, Object> clause = requireMap(clauses.get(index),
					"Jev decision node '" + nodeId + "' config.clauses[" + index + "]");
			Object answer = clause.get(AutomationConstants.CONFIG_ANSWER);
			if (!(answer instanceof Boolean booleanAnswer) || !answers.add(booleanAnswer)) {
				throw new IllegalArgumentException("Jev Noul decision node '" + nodeId
						+ "' must define one route with answer=true and one route with answer=false.");
			}
		}
	}

	private static void requireConfigString(String nodeId, Map<String, Object> config, String key) {
		Object value = config.get(key);
		if (!(value instanceof String string) || string.isBlank()) {
			throw new IllegalArgumentException("Node '" + nodeId + "' config." + key + " must be a nonblank string.");
		}
	}

	private static void validateOptionalConfigObject(String nodeId, Map<String, Object> config, String key) {
		if (!config.containsKey(key) || config.get(key) == null) {
			return;
		}
		requireConfigObject(nodeId, config, key);
	}

	private static void validateOptionalConfigString(String nodeId, Map<String, Object> config, String key) {
		if (!config.containsKey(key) || config.get(key) == null || "".equals(config.get(key))) {
			return;
		}
		requireConfigString(nodeId, config, key);
	}

	private static void validateOptionalConfigBoolean(String nodeId, Map<String, Object> config, String key) {
		Object value = config.get(key);
		if (value != null && !(value instanceof Boolean)) {
			throw new IllegalArgumentException("Node '" + nodeId + "' config." + key + " must be a boolean.");
		}
	}

	private static void validateOptionalStringListOrPlaceholder(String nodeId, Map<String, Object> config,
			String key) {
		if (!config.containsKey(key) || config.get(key) == null
				|| config.get(key) instanceof List<?> list && list.isEmpty()) {
			return;
		}
		requireConfigStringListOrPlaceholder(nodeId, config, key);
	}

	private static boolean hasNonblankConfigString(Map<String, Object> config, String key) {
		return config.get(key) instanceof String value && !value.isBlank();
	}

	private static boolean hasNonemptyConfigList(Map<String, Object> config, String key) {
		Object value = config.get(key);
		return value instanceof List<?> list && !list.isEmpty()
				|| value instanceof String placeholder && isScopePlaceholder(placeholder);
	}

	private static void requireConfigObject(String nodeId, Map<String, Object> config, String key) {
		Object value = config.get(key);
		if (value instanceof Map<?, ?>) {
			return;
		}
		if (value instanceof String string && !string.isBlank()) {
			try {
				Object parsed = AutomationRuntimeUtils.GSON.fromJson(string, Object.class);
				if (parsed instanceof Map<?, ?>) {
					return;
				}
			} catch (JsonParseException ignored) {
				// Report the shared validation error below.
			}
		}
		throw new IllegalArgumentException("Node '" + nodeId + "' config." + key
				+ " must be a JSON object or a nonblank string containing a JSON object.");
	}

	private static void requireConfigStringListOrPlaceholder(String nodeId, Map<String, Object> config, String key) {
		Object value = config.get(key);
		if (value instanceof String placeholder && isScopePlaceholder(placeholder)) {
			return;
		}
		if (value instanceof List<?> values && !values.isEmpty()
				&& values.stream().allMatch(item -> item instanceof String string && !string.isBlank())) {
			return;
		}
		throw new IllegalArgumentException("Node '" + nodeId + "' config." + key
				+ " must be a non-empty array of nonblank strings or an exact ${upstream_list} reference.");
	}

	private static boolean isScopePlaceholder(String value) {
		return value.matches("\\$\\{[A-Za-z_][A-Za-z0-9_]*(?:\\.(?:[A-Za-z_][A-Za-z0-9_]*|[0-9]+))*\\}");
	}

	private static void validateGeneratedSql(String nodeId, String nodeType, Map<String, Object> config) {
		if (!AutomationConstants.NODE_DATABASE_QUERY.equals(nodeType)
				&& !AutomationConstants.NODE_DATABASE_INSERT.equals(nodeType)
				&& !AutomationConstants.NODE_DATABASE_UPDATE.equals(nodeType)
				&& !AutomationConstants.NODE_DATABASE_DELETE.equals(nodeType)) {
			return;
		}
		String query = (String) config.get("query");
		if (query.contains("${")) {
			throw new IllegalArgumentException("Generated database node '" + nodeId
					+ "' cannot use unresolved placeholders until bound SQL parameters are supported.");
		}
		if (AutomationConstants.NODE_DATABASE_QUERY.equals(nodeType)
				&& query.toLowerCase(Locale.ROOT).contains("</encode>")) {
			throw new IllegalArgumentException(
					"Generated database node '" + nodeId + "' query cannot contain the reserved </encode> token.");
		}

		List<Statement> statements;
		try {
			statements = CCJSqlParserUtil.parseStatements(query).getStatements();
		} catch (JSQLParserException e) {
			throw new IllegalArgumentException(
					"Generated database node '" + nodeId + "' contains invalid SQL: " + e.getMessage(), e);
		}
		if (statements == null || statements.size() != 1) {
			throw new IllegalArgumentException(
					"Generated database node '" + nodeId + "' must contain exactly one SQL statement.");
		}

		Statement statement = statements.get(0);
		if (AutomationConstants.NODE_DATABASE_QUERY.equals(nodeType) && !(statement instanceof Select)) {
			throw new IllegalArgumentException(
					"Database query node '" + nodeId + "' must contain a SELECT or WITH statement.");
		}
		if (AutomationConstants.NODE_DATABASE_INSERT.equals(nodeType) && !(statement instanceof Insert)) {
			throw new IllegalArgumentException(
					"Database insert node '" + nodeId + "' must contain an INSERT statement.");
		}
		if (AutomationConstants.NODE_DATABASE_UPDATE.equals(nodeType)) {
			if (!(statement instanceof Update update)) {
				throw new IllegalArgumentException(
						"Database update node '" + nodeId + "' must contain an UPDATE statement.");
			}
			if (update.getWhere() == null) {
				throw new IllegalArgumentException("Database update node '" + nodeId + "' requires a WHERE clause.");
			}
		}
		if (AutomationConstants.NODE_DATABASE_DELETE.equals(nodeType)) {
			if (!(statement instanceof Delete delete)) {
				throw new IllegalArgumentException(
						"Database delete node '" + nodeId + "' must contain a DELETE statement.");
			}
			// An unqualified DELETE empties the table, and an automation runs unattended,
			// so the same guard the update node carries applies here.
			if (delete.getWhere() == null) {
				throw new IllegalArgumentException("Database delete node '" + nodeId + "' requires a WHERE clause.");
			}
		}
	}

	private static void validateGeneratedAppPixel(String nodeId, String nodeType, Map<String, Object> config) {
		if (!AutomationConstants.NODE_APP_PIXEL.equals(nodeType)) {
			return;
		}
		String pixel = (String) config.get(AutomationConstants.CONFIG_PIXEL);
		if (pixel.contains("${")) {
			throw new IllegalArgumentException("Generated app.pixel node '" + nodeId
					+ "' cannot use ${...} placeholders in config.pixel. Use concrete Pixel values or a "
					+ "developer.python node with Insight().run_pixel(...) for dynamic Pixel.");
		}
	}

	private static Map<String, Set<String>> branchPorts(List<Map<String, Object>> nodes) {
		Map<String, Set<String>> portsByNode = new HashMap<>();
		for (Map<String, Object> node : nodes) {
			Object nodeType = node.get(AutomationConstants.NODE_FIELD_TYPE);
			if (!AutomationConstants.NODE_CONTROL_IF.equals(nodeType)
					&& !AutomationConstants.NODE_CONTROL_JEV.equals(nodeType)) {
				continue;
			}
			String nodeId = (String) node.get(AutomationConstants.NODE_FIELD_ID);
			@SuppressWarnings("unchecked")
			Map<String, Object> config = (Map<String, Object>) node.get(AutomationConstants.NODE_FIELD_CONFIG);
			Set<String> ports = new HashSet<>();
			ports.add(AutomationConstants.CONTROL_PORT_ELSE);
			@SuppressWarnings("unchecked")
			List<Map<String, Object>> clauses = (List<Map<String, Object>>) config
					.get(AutomationConstants.CONFIG_CLAUSES);
			for (Map<String, Object> clause : clauses) {
				ports.add(AutomationConstants.CONTROL_PORT_CASE_PREFIX
						+ clause.get(AutomationConstants.CONFIG_CLAUSE_ID));
			}
			portsByNode.put(nodeId, ports);
		}
		return portsByNode;
	}

	private static void validateEdges(List<Map<String, Object>> edges, Map<String, String> nodeTypes,
			Map<String, Set<String>> branchPorts) {
		Set<String> edgeIds = new HashSet<>();
		for (int index = 0; index < edges.size(); index++) {
			Map<String, Object> edge = edges.get(index);
			String edgeId = requireNonblankString(edge.get(AutomationConstants.NODE_FIELD_ID),
					"graph.edges[" + index + "].id");
			if (!edgeIds.add(edgeId)) {
				throw new IllegalArgumentException(
						"Python automation definition has duplicate edge id: " + edgeId + ".");
			}
			String kind = requireNonblankString(edge.get(AutomationConstants.EDGE_FIELD_KIND),
					"graph.edges[" + index + "].kind");
			if (!AutomationConstants.EDGE_KIND_CONTROL.equals(kind)
					&& !AutomationConstants.EDGE_KIND_DATA.equals(kind)) {
				throw new IllegalArgumentException(
						"Automation edge '" + edgeId + "' must have kind 'control' or 'data'.");
			}
			String source = requireNonblankString(edge.get(AutomationConstants.EDGE_FIELD_SOURCE),
					"graph.edges[" + index + "].source");
			String target = requireNonblankString(edge.get(AutomationConstants.EDGE_FIELD_TARGET),
					"graph.edges[" + index + "].target");
			if (!nodeTypes.containsKey(source) || !nodeTypes.containsKey(target)) {
				throw new IllegalArgumentException("Automation edge '" + edgeId + "' references an unknown node.");
			}
			if (source.equals(target)) {
				throw new IllegalArgumentException(
						"Automation edge '" + edgeId + "' cannot reference the same source and target node.");
			}
			String sourcePort = requireNonblankString(edge.get(AutomationConstants.EDGE_FIELD_SOURCE_PORT),
					"graph.edges[" + index + "].sourcePort");
			String targetPort = requireNonblankString(edge.get(AutomationConstants.EDGE_FIELD_TARGET_PORT),
					"graph.edges[" + index + "].targetPort");
			if (AutomationConstants.EDGE_KIND_CONTROL.equals(kind)) {
				if (!AutomationConstants.CONTROL_PORT_IN.equals(targetPort)) {
					throw new IllegalArgumentException("Control edge '" + edgeId + "' targetPort must be 'in'.");
				}
				boolean routingNode = AutomationConstants.NODE_CONTROL_IF.equals(nodeTypes.get(source))
						|| AutomationConstants.NODE_CONTROL_JEV.equals(nodeTypes.get(source));
				if (routingNode && !branchPorts.getOrDefault(source, Set.of()).contains(sourcePort)) {
					throw new IllegalArgumentException("Control edge '" + edgeId + "' from routing node '" + source
							+ "' must use a configured 'case:<clause-id>' port or 'else'.");
				}
				if (!routingNode && !AutomationConstants.CONTROL_PORT_OUT.equals(sourcePort)) {
					throw new IllegalArgumentException(
							"Control edge '" + edgeId + "' from node '" + source + "' must use sourcePort 'out'.");
				}
			}
		}
	}

	private static void validateControlPath(List<Map<String, Object>> edges, Map<String, String> nodeTypes,
			Map<String, Set<String>> branchPorts, boolean requireExecutableGraph) {
		String start = null;
		for (Map.Entry<String, String> node : nodeTypes.entrySet()) {
			if (AutomationConstants.NODE_START.equals(node.getValue())) {
				start = node.getKey();
				break;
			}
		}

		Map<String, Map<String, String>> outgoing = new HashMap<>();
		Map<String, Integer> incomingCounts = new HashMap<>();
		for (String nodeId : nodeTypes.keySet()) {
			incomingCounts.put(nodeId, 0);
		}
		for (Map<String, Object> edge : edges) {
			if (!AutomationConstants.EDGE_KIND_CONTROL.equals(edge.get(AutomationConstants.EDGE_FIELD_KIND))) {
				continue;
			}
			String source = (String) edge.get(AutomationConstants.EDGE_FIELD_SOURCE);
			String target = (String) edge.get(AutomationConstants.EDGE_FIELD_TARGET);
			String sourcePort = (String) edge.get(AutomationConstants.EDGE_FIELD_SOURCE_PORT);
			Map<String, String> targetsByPort = outgoing.computeIfAbsent(source, ignored -> new HashMap<>());
			if (targetsByPort.putIfAbsent(sourcePort, target) != null) {
				String guidance = AutomationConstants.NODE_CONTROL_IF.equals(nodeTypes.get(source))
						|| AutomationConstants.NODE_CONTROL_JEV.equals(nodeTypes.get(source))
						? "Routing nodes allow one edge for each configured case and one else edge."
						: "Use a control.if node for branching.";
				throw new IllegalArgumentException("Node '" + source + "' has more than one outgoing '" + sourcePort
						+ "' control edge. " + guidance);
			}
			incomingCounts.compute(target, (ignored, count) -> count == null ? 1 : count + 1);
		}

		if (incomingCounts.getOrDefault(start, 0) != 0) {
			throw new IllegalArgumentException("trigger.start cannot have an incoming control edge.");
		}
		for (Map.Entry<String, String> node : nodeTypes.entrySet()) {
			Map<String, String> targets = outgoing.getOrDefault(node.getKey(), Map.of());
			if (requireExecutableGraph
					&& (AutomationConstants.NODE_CONTROL_IF.equals(node.getValue())
							|| AutomationConstants.NODE_CONTROL_JEV.equals(node.getValue()))
					&& !targets.keySet().containsAll(branchPorts.getOrDefault(node.getKey(), Set.of()))) {
				throw new IllegalArgumentException("Routing node '" + node.getKey()
						+ "' requires one control edge for every configured case and one else edge.");
			}
		}

		Set<String> reachable = new HashSet<>();
		ArrayDeque<String> pending = new ArrayDeque<>();
		pending.add(start);
		while (!pending.isEmpty()) {
			String current = pending.removeFirst();
			if (reachable.add(current)) {
				pending.addAll(outgoing.getOrDefault(current, Map.of()).values());
			}
		}
		if (requireExecutableGraph && reachable.size() != nodeTypes.size()) {
			throw new IllegalArgumentException(
					"Every automation node must be connected to trigger.start by control edges.");
		}

		Map<String, Integer> remainingIncoming = new HashMap<>(incomingCounts);
		ArrayDeque<String> roots = new ArrayDeque<>();
		remainingIncoming.forEach((nodeId, count) -> {
			if (count == 0) {
				roots.add(nodeId);
			}
		});
		int visitedCount = 0;
		while (!roots.isEmpty()) {
			String current = roots.removeFirst();
			visitedCount++;
			for (String target : outgoing.getOrDefault(current, Map.of()).values()) {
				int remaining = remainingIncoming.compute(target, (ignored, count) -> count - 1);
				if (remaining == 0) {
					roots.add(target);
				}
			}
		}
		if (visitedCount != nodeTypes.size()) {
			throw new IllegalArgumentException("Automation control edges must not contain a cycle.");
		}
	}

	/**
	 * Validates each loop as a container around its own acyclic graph. The body is
	 * deliberately not represented by a back-edge in the parent graph: Java owns
	 * iteration, cancellation, and bounds while the ordinary node executors own the
	 * work inside one iteration.
	 */
	private static void validateLoopBodies(List<Map<String, Object>> nodes, Set<String> parentNodeIds,
			boolean requireExecutableGraph) {
		Set<String> allNodeIds = new HashSet<>(parentNodeIds);
		Set<String> parentOutputVariables = new HashSet<>();
		for (Map<String, Object> node : nodes) {
			Object outputVariable = node.get(AutomationConstants.NODE_FIELD_OUTPUT_VAR);
			if (outputVariable instanceof String value) {
				parentOutputVariables.add(value);
			}
		}
		for (Map<String, Object> node : nodes) {
			if (!AutomationConstants.NODE_CONTROL_LOOP.equals(node.get(AutomationConstants.NODE_FIELD_TYPE))) {
				continue;
			}
			String loopNodeId = (String) node.get(AutomationConstants.NODE_FIELD_ID);
			Object rawBody = node.get(AutomationConstants.NODE_FIELD_BODY);
			if (rawBody == null && !requireExecutableGraph) {
				continue;
			}
			Map<String, Object> body = requireMap(rawBody, "Loop node '" + loopNodeId + "' body");
			List<Map<String, Object>> bodyNodes = requireMapList(body.get(AutomationConstants.DOC_NODES),
					"Loop node '" + loopNodeId + "' body.nodes");
			List<Map<String, Object>> bodyEdges = requireMapList(body.get(AutomationConstants.DOC_EDGES),
					"Loop node '" + loopNodeId + "' body.edges");
			if (bodyNodes.isEmpty()) {
				if (requireExecutableGraph) {
					throw new IllegalArgumentException("Loop node '" + loopNodeId + "' requires at least one body node.");
				}
				continue;
			}
			if (bodyNodes.size() > AutomationConstants.LOOP_MAX_BODY_NODES) {
				throw new IllegalArgumentException("Loop node '" + loopNodeId + "' body exceeds the maximum of "
						+ AutomationConstants.LOOP_MAX_BODY_NODES + " nodes.");
			}
			for (Map<String, Object> bodyNode : bodyNodes) {
				String bodyType = String.valueOf(bodyNode.get(AutomationConstants.NODE_FIELD_TYPE));
				if (AutomationConstants.NODE_CONTROL_LOOP.equals(bodyType)) {
					throw new IllegalArgumentException(
							"Loop node '" + loopNodeId + "' cannot contain a nested loop in phase 1.");
				}
				if (AutomationConstants.NODE_AGENT_RUN.equals(bodyType)) {
					throw new IllegalArgumentException("Loop node '" + loopNodeId
							+ "' cannot contain an agent.run node because durable input waits inside iterations are not supported.");
				}
			}

			Map<String, String> bodyNodeTypes = validateNodes(bodyNodes, false);
			for (String bodyNodeId : bodyNodeTypes.keySet()) {
				if (!allNodeIds.add(bodyNodeId)) {
					throw new IllegalArgumentException(
							"Automation definition has duplicate node id: " + bodyNodeId + ".");
				}
			}

			for (Map<String, Object> bodyNode : bodyNodes) {
				Object outputVariable = bodyNode.get(AutomationConstants.NODE_FIELD_OUTPUT_VAR);
				if (outputVariable instanceof String value && parentOutputVariables.contains(value)) {
					throw new IllegalArgumentException("Loop node '" + loopNodeId + "' body outputVar '" + value
							+ "' cannot shadow a parent graph outputVar.");
				}
			}
			Map<String, Set<String>> bodyBranchPorts = branchPorts(bodyNodes);
			validateEdges(bodyEdges, bodyNodeTypes, bodyBranchPorts);
			validateLoopBodyControlPath(loopNodeId, bodyEdges, bodyNodeTypes, bodyBranchPorts,
					requireExecutableGraph);
		}
	}

	private static void validateLoopBodyControlPath(String loopNodeId, List<Map<String, Object>> edges,
			Map<String, String> nodeTypes, Map<String, Set<String>> branchPorts, boolean requireExecutableGraph) {
		Map<String, Integer> incoming = new LinkedHashMap<>();
		for (String nodeId : nodeTypes.keySet()) {
			incoming.put(nodeId, 0);
		}
		for (Map<String, Object> edge : edges) {
			if (AutomationConstants.EDGE_KIND_CONTROL.equals(edge.get(AutomationConstants.EDGE_FIELD_KIND))) {
				incoming.compute((String) edge.get(AutomationConstants.EDGE_FIELD_TARGET),
						(ignored, count) -> count + 1);
			}
		}
		List<String> roots = incoming.entrySet().stream().filter(entry -> entry.getValue() == 0).map(Map.Entry::getKey)
				.toList();
		if (requireExecutableGraph && roots.size() != 1) {
			throw new IllegalArgumentException(
					"Loop node '" + loopNodeId + "' body must have exactly one entry node.");
		}

		String virtualStart = "__loop_body_start__";
		while (nodeTypes.containsKey(virtualStart)) {
			virtualStart += "_";
		}
		Map<String, String> augmentedTypes = new LinkedHashMap<>();
		augmentedTypes.put(virtualStart, AutomationConstants.NODE_START);
		augmentedTypes.putAll(nodeTypes);
		List<Map<String, Object>> augmentedEdges = new ArrayList<>(edges);
		if (requireExecutableGraph) {
			augmentedEdges.add(Map.of(AutomationConstants.NODE_FIELD_ID, virtualStart + "-edge",
					AutomationConstants.EDGE_FIELD_KIND, AutomationConstants.EDGE_KIND_CONTROL,
					AutomationConstants.EDGE_FIELD_SOURCE, virtualStart, AutomationConstants.EDGE_FIELD_SOURCE_PORT,
					AutomationConstants.CONTROL_PORT_OUT, AutomationConstants.EDGE_FIELD_TARGET, roots.get(0),
					AutomationConstants.EDGE_FIELD_TARGET_PORT, AutomationConstants.CONTROL_PORT_IN));
		}
		validateControlPath(augmentedEdges, augmentedTypes, branchPorts, requireExecutableGraph);
	}

	private static void validateTriggerBindings(Object value) {
		if (value == null) {
			return;
		}
		List<Map<String, Object>> bindings = requireMapList(value, "triggerBindings");
		Set<String> ids = new HashSet<>();
		for (int index = 0; index < bindings.size(); index++) {
			String id = requireNonblankString(bindings.get(index).get(AutomationConstants.NODE_FIELD_ID),
					"triggerBindings[" + index + "].id");
			if (!ids.add(id)) {
				throw new IllegalArgumentException(
						"Python automation definition has duplicate trigger binding id: " + id + ".");
			}
			requireNonblankString(bindings.get(index).get(AutomationConstants.NODE_FIELD_TYPE),
					"triggerBindings[" + index + "].type");
		}
	}

	private static Map<String, Object> requireMap(Object value, String field) {
		if (!(value instanceof Map<?, ?> map)) {
			throw new IllegalArgumentException("Python automation definition field '" + field + "' must be an object.");
		}
		Map<String, Object> result = new LinkedHashMap<>();
		for (Map.Entry<?, ?> entry : map.entrySet()) {
			if (!(entry.getKey() instanceof String key)) {
				throw new IllegalArgumentException(
						"Python automation definition field '" + field + "' has a non-string key.");
			}
			result.put(key, entry.getValue());
		}
		return result;
	}

	private static List<Map<String, Object>> requireMapList(Object value, String field) {
		if (!(value instanceof List<?> values)) {
			throw new IllegalArgumentException("Python automation definition field '" + field + "' must be an array.");
		}
		List<Map<String, Object>> result = new ArrayList<>();
		for (int index = 0; index < values.size(); index++) {
			result.add(requireMap(values.get(index), field + "[" + index + "]"));
		}
		return result;
	}

	private static String requireNonblankString(Object value, String field) {
		if (!(value instanceof String string) || string.isBlank()) {
			throw new IllegalArgumentException(
					"Python automation definition field '" + field + "' must be a nonblank string.");
		}
		return string;
	}

	private static Object canonicalize(Object value) {
		if (value instanceof Map<?, ?> map) {
			Map<String, Object> sorted = new TreeMap<>();
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				sorted.put((String) entry.getKey(), canonicalize(entry.getValue()));
			}
			return sorted;
		}
		if (value instanceof List<?> list) {
			List<Object> values = new ArrayList<>();
			for (Object entry : list) {
				values.add(canonicalize(entry));
			}
			return values;
		}
		return value;
	}

	private static String sha256(String value) {
		try {
			byte[] digest = MessageDigest.getInstance("SHA-256")
					.digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
			StringBuilder hash = new StringBuilder(digest.length * 2);
			for (byte entry : digest) {
				hash.append(String.format("%02x", entry));
			}
			return hash.toString();
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("SHA-256 is unavailable.", e);
		}
	}

	/**
	 * Validated graph and deterministic provenance snapshot.
	 *
	 * @param definition parsed graph document
	 * @param nodes      validated node maps
	 * @param edges      validated edge maps
	 * @param snapshot   canonical JSON snapshot
	 * @param hash       lowercase SHA-256 hash of {@code snapshot}
	 */
	public record ValidatedDefinition(Map<String, Object> definition, List<Map<String, Object>> nodes,
			List<Map<String, Object>> edges, String snapshot, String hash) {
	}
}
