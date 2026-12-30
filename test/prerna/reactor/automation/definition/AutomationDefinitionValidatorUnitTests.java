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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.reactor.automation.AutomationConstants;
import prerna.reactor.automation.utils.AutomationRuntimeUtils;

/**
 * Covers the authoring and execution contracts for an Automation graph. Drafts
 * may be incomplete, while anything accepted for execution must be runnable.
 */
public class AutomationDefinitionValidatorUnitTests {

	private static Map<String, Object> startNode(Map<String, Object> config) {
		Map<String, Object> node = new LinkedHashMap<>();
		node.put(AutomationConstants.NODE_FIELD_ID, "start");
		node.put(AutomationConstants.NODE_FIELD_TYPE, AutomationConstants.NODE_START);
		node.put(AutomationConstants.NODE_FIELD_LABEL, "Start");
		node.put("position", Map.of("x", 0, "y", 0));
		node.put(AutomationConstants.NODE_FIELD_CODE_MODE, AutomationConstants.NODE_CODE_MODE_GENERATED);
		node.put(AutomationConstants.NODE_FIELD_CONFIG, config);
		return node;
	}

	private static Map<String, Object> workNode(String type, Map<String, Object> config) {
		Map<String, Object> node = new LinkedHashMap<>();
		node.put(AutomationConstants.NODE_FIELD_ID, "work");
		node.put(AutomationConstants.NODE_FIELD_TYPE, type);
		node.put(AutomationConstants.NODE_FIELD_LABEL, "Work");
		node.put(AutomationConstants.NODE_FIELD_OUTPUT_VAR, "work_1");
		node.put("position", Map.of("x", 300, "y", 0));
		node.put(AutomationConstants.NODE_FIELD_CODE_MODE, AutomationConstants.NODE_CODE_MODE_GENERATED);
		node.put(AutomationConstants.NODE_FIELD_CONFIG, config);
		return node;
	}

	private static Map<String, Object> controlEdge() {
		Map<String, Object> edge = new LinkedHashMap<>();
		edge.put(AutomationConstants.NODE_FIELD_ID, "e-start-work");
		edge.put(AutomationConstants.EDGE_FIELD_KIND, AutomationConstants.EDGE_KIND_CONTROL);
		edge.put(AutomationConstants.EDGE_FIELD_SOURCE, "start");
		edge.put(AutomationConstants.EDGE_FIELD_SOURCE_PORT, AutomationConstants.CONTROL_PORT_OUT);
		edge.put(AutomationConstants.EDGE_FIELD_TARGET, "work");
		edge.put(AutomationConstants.EDGE_FIELD_TARGET_PORT, AutomationConstants.CONTROL_PORT_IN);
		return edge;
	}

	private static String definition(Map<String, Object> startConfig) {
		return document(startConfig, null, AutomationConstants.PYTHON_DOC_CURRENT_VERSION, true);
	}

	private static String definition(Map<String, Object> startConfig, Map<String, Object> workNode) {
		return document(startConfig, workNode, AutomationConstants.PYTHON_DOC_CURRENT_VERSION, true);
	}

	/**
	 * @param startConfig trigger node configuration under test
	 * @param workNode    optional second node, connected to the trigger when linked
	 * @param version     document format version
	 * @param linked      whether the work node is wired to the trigger
	 * @return serialized definition
	 */
	private static String document(Map<String, Object> startConfig, Map<String, Object> workNode, int version,
			boolean linked) {
		List<Map<String, Object>> nodes = new ArrayList<>();
		nodes.add(startNode(startConfig));
		List<Map<String, Object>> edges = new ArrayList<>();
		if (workNode != null) {
			nodes.add(workNode);
			if (linked) {
				edges.add(controlEdge());
			}
		}

		Map<String, Object> graph = new LinkedHashMap<>();
		graph.put(AutomationConstants.DOC_NODES, nodes);
		graph.put(AutomationConstants.DOC_EDGES, edges);

		Map<String, Object> definition = new LinkedHashMap<>();
		definition.put(AutomationConstants.DOC_FORMAT_VERSION, version);
		definition.put(AutomationConstants.DOC_DESCRIPTION, "");
		definition.put(AutomationConstants.DOC_TRIGGER_BINDINGS, List.of(Map.of("id", "manual", "type", "manual")));
		definition.put(AutomationConstants.DOC_GRAPH, graph);
		return AutomationRuntimeUtils.GSON.toJson(definition);
	}

	@Test
	void validatesCleanSourcesColumnsAndPurgeFilters() {
		for (String operation : List.of("trim", "replace", "filterEmpty", "imputeNulls")) {
			Map<String, Object> config = new LinkedHashMap<>();
			config.put("source", "${table}");
			config.put("operation", operation);
			config.put("columns", List.of("NAME"));
			assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
					definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS, config))));
			Map<String, Object> missingSource = new LinkedHashMap<>(config);
			missingSource.put("source", "table");
			assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
					definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS, missingSource))));
			Map<String, Object> missingColumns = new LinkedHashMap<>(config);
			missingColumns.put("columns", List.of());
			assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
					definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS, missingColumns))));
		}
		assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_CLEAN_PROCESS, Map.of("source", "${table}", "operation", "removeDuplicates")))));
		assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_CLEAN_PROCESS, Map.of("source", "${table}", "operation", "purge", "filters",
						List.of(Map.of("column", "AGE", "operator", ">=", "value", 18)))))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS, Map.of("source", "${table}", "operation", "purge", "filters", List.of())))));
	}

	@Test
	void validatesTransformOperationsOnlyOnDataTransformNode() {
		assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_DATA_TRANSFORM, Map.of("source", "${table}", "operation", "changeType",
						"column", "AGE", "dataType", "DOUBLE")))));
		assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_DATA_TRANSFORM, Map.of("source", "${table}", "operation", "dropColumn",
						"columns", List.of("AGE"))))));
		assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_DATA_TRANSFORM, Map.of("source", "${table}", "operation", "renameColumn",
						"column", "AGE", "newColumn", "AGE_YEARS")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_DATA_TRANSFORM, Map.of("source", "${table}", "operation", "changeType",
						"column", "AGE", "dataType", "INVALID")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_DATA_TRANSFORM, Map.of("source", "${table}", "operation", "changeType",
						"column", "AGE", "dataType", "INT")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
				workNode(AutomationConstants.NODE_DATA_TRANSFORM, Map.of("source", "${table}", "operation", "renameColumn",
						"column", "AGE", "newColumn", "AGE YEARS")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_DATA_TRANSFORM,
						Map.of("source", "${table}", "operation", "trim", "columns", List.of("NAME"))))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS,
						Map.of("source", "${table}", "operation", "changeType", "column", "AGE", "dataType", "DOUBLE")))));
	}

	@Test
	void validatesTheNewSingleFrameTransformContracts() {
		List<Map<String, Object>> configs = List.of(
				Map.of("source", "${table}", "operation", "addColumn", "newColumn", "FLAG", "dataType", "STRING"),
				Map.of("source", "${table}", "operation", "duplicateColumn", "column", "NAME", "newColumn", "NAME_COPY"),
				Map.of("source", "${table}", "operation", "concatenate", "columns", List.of("FIRST", "LAST"), "newColumn", "FULL_NAME", "delimiter", " "),
				Map.of("source", "${table}", "operation", "pivot", "pivotColumn", "STATUS", "valueColumn", "AMOUNT", "maintainColumns", List.of("ID"), "aggregateFunction", "sum"),
				Map.of("source", "${table}", "operation", "lowerCase", "columns", List.of("NAME")),
				Map.of("source", "${table}", "operation", "properCase", "columns", List.of("NAME")),
				Map.of("source", "${table}", "operation", "split", "columns", List.of("NAME"), "delimiter", " "),
				Map.of("source", "${table}", "operation", "splitUnpivot", "columns", List.of("NAME"), "delimiter", ","),
				Map.of("source", "${table}", "operation", "timestampData", "newColumn", "CREATED_AT", "includeTime", true),
				Map.of("source", "${table}", "operation", "toPercent", "column", "RATE", "newColumn", "RATE_PCT", "sigDigits", 2, "by100", true),
				Map.of("source", "${table}", "operation", "transpose"),
				Map.of("source", "${table}", "operation", "unpivot", "columns", List.of("Q1", "Q2")),
				Map.of("source", "${table}", "operation", "upperCase", "columns", List.of("NAME")),
				Map.of("source", "${table}", "operation", "join", "column", "ID", "rightSource", "${other_table}", "rightColumn", "ID", "joinType", "left.outer.join"));
		for (Map<String, Object> config : configs) {
			assertDoesNotThrow(() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
					workNode(AutomationConstants.NODE_DATA_TRANSFORM, config))), String.valueOf(config.get("operation")));
		}
	}

	@Test
	void rejectsUnsafeOrIncompleteTransformSettings() {
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_DATA_TRANSFORM,
						Map.of("source", "${table}", "operation", "dropColumn", "columns", "${column_names}")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS,
						Map.of("source", "${table}", "operation", "purge", "filters",
								List.of(Map.of("column", "bad column", "operator", "==", "value", "x")))))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_DATA_TRANSFORM,
						Map.of("source", "${table}", "operation", "addColumn", "newColumn", "bad name", "dataType", "STRING")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_DATA_TRANSFORM,
						Map.of("source", "${table}", "operation", "split", "columns", List.of("NAME"), "delimiter", "' ); system('bad') #")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_DATA_TRANSFORM,
						Map.of("source", "${table}", "operation", "pivot", "pivotColumn", "STATUS", "valueColumn", "AMOUNT", "aggregateFunction", "system('bad')")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
			definition(Map.of(), workNode(AutomationConstants.NODE_DATA_TRANSFORM,
				Map.of("source", "${table}", "operation", "join", "column", "ID", "rightSource", "other_table", "rightColumn", "ID")))));
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
			definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS,
				Map.of("source", "${table}", "operation", "join", "column", "ID", "rightSource", "${other_table}", "rightColumn", "ID")))));
	}

	private static Map<String, Object> databaseConfig(String query) {

		Map<String, Object> config = new LinkedHashMap<>();
		config.put("engineId", "engine-1");
		config.put("query", query);
		return config;
	}

	@Test
	void rejectsPurgeListsAndNullsBeforeSaving() {
		for (Object value : List.of(List.of(1, 2), Map.of("invalid", true))) {
			assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
					workNode(AutomationConstants.NODE_CLEAN_PROCESS, Map.of("source", "${table}", "operation", "purge", "filters", List.of(Map.of("column", "ID", "operator", "==", "value", value)))))));
		}
		Map<String, Object> nullFilter = new LinkedHashMap<>();
		nullFilter.put("column", "ID");
		nullFilter.put("operator", "==");
		nullFilter.put("value", null);
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_CLEAN_PROCESS,
						Map.of("source", "${table}", "operation", "purge", "filters", List.of(nullFilter))))));
	}

	private static Map<String, Object> databaseQueryConfig() {
		Map<String, Object> config = databaseConfig("SELECT * FROM CLAIMS ORDER BY ID");
		config.put(AutomationConstants.CONFIG_LIMIT, 100);
		return config;
	}

	private static Map<String, Object> jevConfig() {
		Map<String, Object> config = new LinkedHashMap<>();
		config.put(AutomationConstants.CONFIG_ENGINE_ID, "typesafe-engine");
		config.put(AutomationConstants.CONFIG_STATE, "${request}");
		config.put(AutomationConstants.CONFIG_QUESTION, "Which route best matches this request?");
		config.put(AutomationConstants.CONFIG_CLAUSES,
				List.of(Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "research",
						AutomationConstants.CONFIG_DESCRIPTION, "Research and summarize information")));
		config.put(AutomationConstants.CONFIG_CONFIDENCE_THRESHOLD, 0.6);
		config.put(AutomationConstants.CONFIG_PARAM_VALUES, Map.of());
		return config;
	}

	private static Map<String, Object> jevNoulConfig() {
		Map<String, Object> config = jevConfig();
		config.put(AutomationConstants.CONFIG_QUESTION_TYPE, AutomationConstants.JEV_QUESTION_TYPE_NOUL);
		config.put(AutomationConstants.CONFIG_CLAUSES,
				List.of(
						Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "yes-route",
								AutomationConstants.CONFIG_DESCRIPTION, "Continue automatically",
								AutomationConstants.CONFIG_ANSWER, true),
						Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "no-route",
								AutomationConstants.CONFIG_DESCRIPTION, "Send for review",
								AutomationConstants.CONFIG_ANSWER, false)));
		return config;
	}

	private static Map<String, Object> mixedJevConfig() {
		Map<String, Object> config = new LinkedHashMap<>();
		config.put(AutomationConstants.CONFIG_ENGINE_ID, "typesafe-engine");
		config.put(AutomationConstants.CONFIG_STATE, "${request}");
		config.put(AutomationConstants.CONFIG_QUESTIONS,
				List.of(
						Map.of(AutomationConstants.CONFIG_KEY, "department",
								AutomationConstants.CONFIG_TYPE, AutomationConstants.JEV_QUESTION_TYPE_CHOICE,
								AutomationConstants.CONFIG_INSTRUCTIONS, "Which team should handle this?",
								AutomationConstants.CONFIG_CRITERIA,
								Map.of("billing", "Payments", "technical", "Bugs")),
						Map.of(AutomationConstants.CONFIG_KEY, "frustration",
								AutomationConstants.CONFIG_TYPE, AutomationConstants.JEV_QUESTION_TYPE_SCORE,
								AutomationConstants.CONFIG_INSTRUCTIONS, "How frustrated is the customer?",
								AutomationConstants.CONFIG_CRITERIA, List.of("Calm", "Frustrated", "Very angry")),
						Map.of(AutomationConstants.CONFIG_KEY, "urgent",
								AutomationConstants.CONFIG_TYPE, AutomationConstants.JEV_QUESTION_TYPE_NOUL,
								AutomationConstants.CONFIG_INSTRUCTIONS, "Does this require action today?",
								AutomationConstants.CONFIG_CRITERIA,
								Map.of("true", "Requires action today", "false", "Can wait"))));
		config.put(AutomationConstants.CONFIG_CLAUSES,
				List.of(Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "billing_urgent",
						AutomationConstants.CONFIG_DESCRIPTION, "Urgent billing",
						AutomationConstants.CONFIG_MATCH, AutomationConstants.JEV_ROUTE_MATCH_ALL,
						AutomationConstants.CONFIG_CONDITIONS,
						List.of(
								Map.of(AutomationConstants.CONFIG_QUESTION_KEY, "department",
										AutomationConstants.CONFIG_FIELD, AutomationConstants.JEV_FIELD_CHOICE,
										AutomationConstants.CONFIG_OPERATOR, AutomationConstants.JEV_OPERATOR_EQUALS,
										AutomationConstants.CONFIG_VALUE, "billing"),
								Map.of(AutomationConstants.CONFIG_QUESTION_KEY, "urgent",
										AutomationConstants.CONFIG_FIELD, AutomationConstants.JEV_FIELD_NOUL,
										AutomationConstants.CONFIG_OPERATOR,
										AutomationConstants.JEV_OPERATOR_GREATER_THAN_OR_EQUAL,
										AutomationConstants.CONFIG_VALUE, 0.8)))));
		config.put(AutomationConstants.CONFIG_PARAM_VALUES, Map.of("timeout", 30, "max_retries", 2));
		return config;
	}

	/** The statement a generated node of this type is required to carry. */
	private static String statementFor(String type) {
		if (AutomationConstants.NODE_DATABASE_INSERT.equals(type)) {
			return "INSERT INTO CLAIMS (ID) VALUES (1)";
		}
		if (AutomationConstants.NODE_DATABASE_UPDATE.equals(type)) {
			return "UPDATE CLAIMS SET STATUS = 'OPEN' WHERE ID = 1";
		}
		return "DELETE FROM CLAIMS WHERE ID = 1";
	}

	@Test
	void acceptsATriggerOnlyGraph() {
		AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of()));
		assertEquals(1, validated.nodes().size());
	}

	@Test
	void acceptsEveryDatabaseWriteNode() {
		for (String type : new String[] { AutomationConstants.NODE_DATABASE_INSERT,
				AutomationConstants.NODE_DATABASE_UPDATE, AutomationConstants.NODE_DATABASE_DELETE }) {
			AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
					.parseAndValidateForAuthoring(
							definition(Map.of(), workNode(type, databaseConfig(statementFor(type)))));
			assertEquals(2, validated.nodes().size(), type + " should validate");
		}
	}

	@Test
	void acceptsDatabaseQueryPagingOptions() {
		AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_DATABASE_QUERY, databaseQueryConfig())));
		assertEquals(2, validated.nodes().size());
	}

	@Test
	void rejectsInvalidDatabaseQueryLimit() {
		Map<String, Object> invalidLimit = databaseQueryConfig();
		invalidLimit.put(AutomationConstants.CONFIG_LIMIT, AutomationConstants.DB_QUERY_MAX_LIMIT + 1);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_DATABASE_QUERY, invalidLimit))));
	}

	@Test
	void acceptsTheMaximumDatabaseQueryLimit() {
		Map<String, Object> maximumLimit = databaseQueryConfig();
		maximumLimit.put(AutomationConstants.CONFIG_LIMIT, AutomationConstants.DB_QUERY_MAX_LIMIT);
		AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_DATABASE_QUERY, maximumLimit)));

		assertEquals(2, validated.nodes().size());
	}

	@Test
	void acceptsAJevDecisionDraft() {
		Map<String, Object> node = workNode(AutomationConstants.NODE_CONTROL_JEV, jevConfig());
		node.remove(AutomationConstants.NODE_FIELD_OUTPUT_VAR);
		AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of(), node));
		assertEquals(2, validated.nodes().size());
	}

	@Test
	void acceptsAJevNoulDecisionWithExplicitYesAndNoRoutes() {
		Map<String, Object> node = workNode(AutomationConstants.NODE_CONTROL_JEV, jevNoulConfig());
		node.remove(AutomationConstants.NODE_FIELD_OUTPUT_VAR);
		AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of(), node));
		assertEquals(2, validated.nodes().size());
	}

	@Test
	void acceptsAMultiQuestionJevDecisionWithTypedRouteRules() {
		Map<String, Object> node = workNode(AutomationConstants.NODE_CONTROL_JEV, mixedJevConfig());
		node.remove(AutomationConstants.NODE_FIELD_OUTPUT_VAR);
		AutomationDefinitionValidator.ValidatedDefinition validated = AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of(), node));
		assertEquals(2, validated.nodes().size());
	}

	@Test
	void rejectsAFieldThatDoesNotBelongToTheJevQuestionType() {
		Map<String, Object> config = mixedJevConfig();
		config.put(AutomationConstants.CONFIG_CLAUSES,
				List.of(Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "invalid",
						AutomationConstants.CONFIG_DESCRIPTION, "Invalid",
						AutomationConstants.CONFIG_CONDITIONS,
						List.of(Map.of(AutomationConstants.CONFIG_QUESTION_KEY, "urgent",
								AutomationConstants.CONFIG_FIELD, AutomationConstants.JEV_FIELD_CONFIDENCE,
								AutomationConstants.CONFIG_OPERATOR,
								AutomationConstants.JEV_OPERATOR_GREATER_THAN_OR_EQUAL,
								AutomationConstants.CONFIG_VALUE, 0.8)))));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
						definition(Map.of(), workNode(AutomationConstants.NODE_CONTROL_JEV, config))));
	}

	@Test
	void jevDecisionRequiresDescribedRoutesAndBoundedConfidence() {
		Map<String, Object> missingDescription = jevConfig();
		missingDescription.put(AutomationConstants.CONFIG_CLAUSES,
				List.of(Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "research",
						AutomationConstants.CONFIG_DESCRIPTION, "")));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_CONTROL_JEV, missingDescription))));

		Map<String, Object> invalidConfidence = jevConfig();
		invalidConfidence.put(AutomationConstants.CONFIG_CONFIDENCE_THRESHOLD, 1.1);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_CONTROL_JEV, invalidConfidence))));
	}

	@Test
	void jevNoulDecisionRequiresOneYesRouteOneNoRouteAndMajorityConfidence() {
		Map<String, Object> duplicateAnswers = jevNoulConfig();
		duplicateAnswers.put(AutomationConstants.CONFIG_CLAUSES,
				List.of(
						Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "first",
								AutomationConstants.CONFIG_DESCRIPTION, "First path",
								AutomationConstants.CONFIG_ANSWER, true),
						Map.of(AutomationConstants.CONFIG_CLAUSE_ID, "second",
								AutomationConstants.CONFIG_DESCRIPTION, "Second path",
								AutomationConstants.CONFIG_ANSWER, true)));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_CONTROL_JEV, duplicateAnswers))));

		Map<String, Object> lowThreshold = jevNoulConfig();
		lowThreshold.put(AutomationConstants.CONFIG_CONFIDENCE_THRESHOLD, 0.49);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_CONTROL_JEV, lowThreshold))));
	}

	@Test
	void jevDecisionRejectsUnknownQuestionType() {
		Map<String, Object> config = jevConfig();
		config.put(AutomationConstants.CONFIG_QUESTION_TYPE, "score");
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
						definition(Map.of(), workNode(AutomationConstants.NODE_CONTROL_JEV, config))));
	}

	/** A write with no statement would render a call against Python None. */
	@Test
	void databaseWritesRequireAStatement() {
		for (String type : new String[] { AutomationConstants.NODE_DATABASE_INSERT,
				AutomationConstants.NODE_DATABASE_UPDATE, AutomationConstants.NODE_DATABASE_DELETE }) {
			assertThrows(IllegalArgumentException.class,
					() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(
							definition(Map.of(), workNode(type, Map.of("engineId", "engine-1")))),
					type + " must require a query");
		}
	}

	/** A generated node must carry the statement its operation actually performs. */
	@Test
	void databaseNodesRejectTheWrongStatementType() {
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), workNode(
						AutomationConstants.NODE_DATABASE_DELETE, databaseConfig("SELECT * FROM CLAIMS")))));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_DATABASE_QUERY,
								databaseConfig("DELETE FROM CLAIMS WHERE ID = 1")))));
	}

	/**
	 * An unqualified DELETE or UPDATE empties or rewrites the whole table, and an
	 * automation runs unattended, so a WHERE clause is required.
	 */
	@Test
	void destructiveWritesRequireAWhereClause() {
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), workNode(
						AutomationConstants.NODE_DATABASE_DELETE, databaseConfig("DELETE FROM CLAIMS")))));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(),
						workNode(AutomationConstants.NODE_DATABASE_UPDATE,
								databaseConfig("UPDATE CLAIMS SET STATUS = 'OPEN'")))));
	}

	@Test
	void triggerSetupSourceMustBeAString() {
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator
				.parseAndValidateForAuthoring(definition(Map.of(AutomationConstants.CONFIG_PYTHON_SOURCE, 42))));
	}

	@Test
	void triggerRejectsSetupSourceEvenWhenGlobalsAreValid() {
		Map<String, Object> config = new LinkedHashMap<>();
		config.put(AutomationConstants.CONFIG_PYTHON_SOURCE, "def run(scope):\n    return {}\n");
		config.put(AutomationConstants.CONFIG_GLOBALS,
				List.of(Map.of("name", "lookback_days", AutomationConstants.CONFIG_DEFAULT_VALUE, "7")));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(config)));
	}

	/** Globals become Python identifiers in scope, so the name has to be one. */
	@Test
	void triggerGlobalNamesMustBeIdentifiers() {
		Map<String, Object> config = Map.of(AutomationConstants.CONFIG_GLOBALS,
				List.of(Map.of("name", "not a name", AutomationConstants.CONFIG_DEFAULT_VALUE, "7")));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(config)));
	}

	/** Editors may persist a detached draft, but the runtime cannot execute it. */
	@Test
	void detachedNodesAreDraftOnly() {
		String json = document(Map.of(),
				workNode(AutomationConstants.NODE_DATABASE_DELETE,
						databaseConfig(statementFor(AutomationConstants.NODE_DATABASE_DELETE))),
				AutomationConstants.PYTHON_DOC_CURRENT_VERSION, false);

		AutomationDefinitionValidator.parseAndValidateForAuthoring(json);
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidate(json));
	}

	@Test
	void visionAcceptsNestedScopeReferencesForMediaUrls() {
		Map<String, Object> config = new LinkedHashMap<>();
		config.put(AutomationConstants.CONFIG_ENGINE_ID, "model-1");
		config.put("prompt", "Describe every downloaded image.");
		config.put("image", "");
		config.put("urls", "${download.files}");

		AutomationDefinitionValidator.parseAndValidateForAuthoring(
				definition(Map.of(), workNode(AutomationConstants.NODE_MODEL_VISION, config)));
	}

	@Test
	void rejectsAnUnknownFormatVersion() {
		String json = document(Map.of(), null, AutomationConstants.PYTHON_DOC_CURRENT_VERSION + 1, true);
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(json));
	}

	@Test
	void acceptsAnAgentRunWithoutAWorkspace() {
		AutomationDefinitionValidator.parseAndValidate(definition(Map.of(),
				workNode(AutomationConstants.NODE_AGENT_RUN, Map.of(AutomationConstants.CONFIG_COMMAND, "Summarize"))));
		AutomationDefinitionValidator.parseAndValidate(definition(Map.of(), workNode(AutomationConstants.NODE_AGENT_RUN,
				Map.of(AutomationConstants.CONFIG_WORKSPACE_ID, "", AutomationConstants.CONFIG_COMMAND, "Summarize"))));
	}

	@Test
	void anAgentRunTakesExtraToolsAsTheRoomsMcpEntries() {
		AutomationDefinitionValidator.parseAndValidate(definition(Map.of(), workNode(AutomationConstants.NODE_AGENT_RUN,
				Map.of(AutomationConstants.CONFIG_COMMAND, "Summarize", AutomationConstants.CONFIG_MCPS,
						List.of(Map.of("id", "engine-1", "name", "Sales DB", "type", "DATABASE"))))));
		for (Object mcps : List.of("engine-1", List.of("engine-1"), List.of(Map.of("id", "engine-1")))) {
			assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidate(
					definition(Map.of(), workNode(AutomationConstants.NODE_AGENT_RUN,
							Map.of(AutomationConstants.CONFIG_COMMAND, "Summarize", AutomationConstants.CONFIG_MCPS, mcps)))));
		}
	}

	@Test
	void acceptsABoundedLoopWithAnAcyclicBody() {
		Map<String, Object> bodyNode = workNode(AutomationConstants.NODE_DEVELOPER_PYTHON, Map.of());
		bodyNode.put(AutomationConstants.NODE_FIELD_ID, "body-python");
		bodyNode.put(AutomationConstants.NODE_FIELD_OUTPUT_VAR, "body_result");
		bodyNode.put(AutomationConstants.NODE_FIELD_CODE_MODE, AutomationConstants.NODE_CODE_MODE_CUSTOM);
		Map<String, Object> loop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, List.of(1, 2, 3),
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		loop.put(AutomationConstants.NODE_FIELD_BODY,
				Map.of(AutomationConstants.DOC_NODES, List.of(bodyNode), AutomationConstants.DOC_EDGES, List.of()));

		AutomationDefinitionValidator.parseAndValidate(definition(Map.of(), loop));
	}

	@Test
	void acceptsGeneratedDatabaseQueryInsideExecutableLoop() {
		Map<String, Object> bodyNode = workNode(AutomationConstants.NODE_DATABASE_QUERY, databaseQueryConfig());
		bodyNode.put(AutomationConstants.NODE_FIELD_ID, "body-query");
		bodyNode.put(AutomationConstants.NODE_FIELD_OUTPUT_VAR, "query_result");
		Map<String, Object> loop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, List.of(1, 2),
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		loop.put(AutomationConstants.NODE_FIELD_BODY,
				Map.of(AutomationConstants.DOC_NODES, List.of(bodyNode), AutomationConstants.DOC_EDGES, List.of()));
		String json = definition(Map.of(), loop);

		AutomationDefinitionValidator.parseAndValidateForAuthoring(json);
		AutomationDefinitionValidator.parseAndValidate(json);
	}

	@Test
	void acceptsDottedForEachRepeatAndWhileLoopConfiguration() {
		Map<String, Object> dottedForEach = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, "${download.files}",
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), dottedForEach));

		Map<String, Object> repeat = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_REPEAT,
						AutomationConstants.CONFIG_LOOP_COUNT, 5,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), repeat));

		Map<String, Object> whileLoop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_WHILE,
						AutomationConstants.CONFIG_LOOP_CONDITION, "${status} != \"complete\"",
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), whileLoop));
	}

	@Test
	void rejectsRepeatCountAboveItsSafetyLimitAndInvalidWhileCondition() {
		Map<String, Object> repeat = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_REPEAT,
						AutomationConstants.CONFIG_LOOP_COUNT, 11,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), repeat)));

		Map<String, Object> whileLoop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_WHILE,
						AutomationConstants.CONFIG_LOOP_CONDITION, "status is complete",
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), whileLoop)));
	}

	@Test
	void permitsAnIncompleteLoopBodyOnlyWhileAuthoring() {
		Map<String, Object> loop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, List.of(),
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		String json = definition(Map.of(), loop);

		AutomationDefinitionValidator.parseAndValidateForAuthoring(json);
		assertThrows(IllegalArgumentException.class, () -> AutomationDefinitionValidator.parseAndValidate(json));
	}

	@Test
	void rejectsNestedLoops() {
		Map<String, Object> nested = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, List.of(1),
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		nested.put(AutomationConstants.NODE_FIELD_ID, "nested-loop");
		Map<String, Object> loop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, List.of(1),
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS, 10));
		loop.put(AutomationConstants.NODE_FIELD_BODY,
				Map.of(AutomationConstants.DOC_NODES, List.of(nested), AutomationConstants.DOC_EDGES, List.of()));

		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidate(definition(Map.of(), loop)));
	}

	@Test
	void rejectsAnUnboundedLoop() {
		Map<String, Object> loop = workNode(AutomationConstants.NODE_CONTROL_LOOP,
				Map.of(AutomationConstants.CONFIG_LOOP_MODE, AutomationConstants.LOOP_MODE_FOR_EACH,
						AutomationConstants.CONFIG_LOOP_ITEMS, List.of(1),
						AutomationConstants.CONFIG_LOOP_BATCH_SIZE, 1,
						AutomationConstants.CONFIG_LOOP_MAX_ITERATIONS,
						AutomationConstants.LOOP_MAX_ITERATIONS + 1));

		assertThrows(IllegalArgumentException.class,
				() -> AutomationDefinitionValidator.parseAndValidateForAuthoring(definition(Map.of(), loop)));
	}
}
