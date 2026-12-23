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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.gson.JsonParser;
import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.quartz.CronExpression;
import org.quartz.CronTrigger;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.Trigger;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.ds.py.PyUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.inferencetracking.ModelInferenceLogsUtils;
import prerna.io.connector.ms.MicrosoftGraphCredentialStore;
import prerna.io.connector.ms.MicrosoftGraphSubscriptionRegistry;
import prerna.io.connector.ms.MicrosoftGraphSubscriptionRegistry.Subscription;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.io.connector.ms.outlook.MicrosoftOutlookMailHelper;
import prerna.om.Insight;
import prerna.reactor.automation.AutomationConstants;
import prerna.reactor.automation.AutomationRuntime;
import prerna.reactor.automation.definition.AutomationDefinitionService;
import prerna.reactor.automation.definition.AutomationDefinitionValidator;
import prerna.reactor.automation.run.AutomationRunStore;
import prerna.reactor.automation.run.RunAutomationDefinitionReactor;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.reactor.automation.utils.AutomationRuntimeUtils;
import prerna.reactor.collaboration.WorkSaveChatCustomRoutineReactor;
import prerna.reactor.scheduler.SchedulerDatabaseUtility;
import prerna.reactor.scheduler.SchedulerFactorySingleton;
import prerna.rpa.config.JobConfigKeys;
import prerna.rpa.quartz.jobs.insight.RunPixelJobFromDB;
import prerna.sablecc2.om.NounStore;
import prerna.util.Constants;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

class WorkInboxRoutineUnitTests {
	private Connection connection;
	private MockedStatic<SystemEngineRegistry> registry;
	private MockedStatic<Utility> utility;
	private MockedStatic<BrainTopicModel> models;
	private MockedStatic<MicrosoftGraphSubscriptionRegistry> subscriptions;
	private MockedStatic<MicrosoftGraphCredentialStore> credentials;
	private MockedStatic<PyUtils> python;
	private MockedStatic<BrainMailHeaderSource> headers;
	private MockedStatic<RunAutomationDefinitionReactor> automations;
	private MockedStatic<AutomationRunStore> store;
	private BrainMailHeaderSource headerSource;
	private Map<String, AccessToken> savedTokens;
	private User user;
	private IRDBMSEngine engine;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:inbox_routine_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		engine = mock(IRDBMSEngine.class);
		when(engine.getConnection()).thenReturn(connection);
		when(engine.getQueryUtil()).thenReturn(queryUtil);
		when(engine.getPreparedStatement(anyString()))
				.thenAnswer(call -> connection.prepareStatement(call.getArgument(0)));
		registry = mockStatic(SystemEngineRegistry.class);
		registry.when(SystemEngineRegistry::getCollaborationDb).thenReturn(engine);
		try (Statement statement = connection.createStatement()) {
			for (Pair<String, List<Pair<String, String>>> table : new CollaborationOwlCreator(queryUtil)
					.getDBSchema()) {
				List<String> columns = new ArrayList<>();
				for (Pair<String, String> column : table.getValue1()) {
					// quoted as the server quotes them: H2 2.x reserves words such as VALUE
					String name = column.getValue0();
					columns.add((queryUtil.isSelectorKeyword(name) ? queryUtil.getEscapeKeyword(name) : name) + " "
							+ column.getValue1());
				}
				statement.execute("CREATE TABLE " + table.getValue0() + " (" + String.join(", ", columns) + ")");
			}
		}
		user = owner("owner-one");
		utility = mockStatic(Utility.class);
		utility.when(Utility::getCurrentSqlTimestampUTC)
				.thenAnswer(call -> java.sql.Timestamp.valueOf(java.time.LocalDateTime.now(java.time.ZoneOffset.UTC)));
		// the brief reads imported mail only on a server with Brain on
		utility.when(() -> Utility.getDIHelperProperty(Constants.COLLAB_BRAIN)).thenReturn("true");
		models = mockStatic(BrainTopicModel.class);
		subscriptions = mockStatic(MicrosoftGraphSubscriptionRegistry.class);
		credentials = mockStatic(MicrosoftGraphCredentialStore.class);
		savedTokens = new HashMap<>();
		credentials.when(() -> MicrosoftGraphCredentialStore.isRefreshable(any())).thenCallRealMethod();
		credentials.when(() -> MicrosoftGraphCredentialStore.get(any()))
				.thenAnswer(call -> savedTokens.get(call.getArgument(0)));
		credentials.when(() -> MicrosoftGraphCredentialStore.save(any())).thenAnswer(call -> {
			AccessToken token = call.getArgument(0);
			savedTokens.put(token.getId(), AccessToken.copyToken(token));
			return null;
		});
		// as the store does: a renewed pair replaces a stored one and never stores one
		// anew
		credentials.when(() -> MicrosoftGraphCredentialStore.update(any())).thenAnswer(call -> {
			AccessToken token = call.getArgument(0);
			savedTokens.computeIfPresent(token.getId(), (id, saved) -> AccessToken.copyToken(token));
			return null;
		});
		credentials.when(() -> MicrosoftGraphCredentialStore.accessToken(anyString()))
				.thenAnswer(call -> savedTokens.get(call.getArgument(0)).getAccess_token());
		// pyEnabled caches its first answer; the validator still needs the real
		// identifier check.
		python = mockStatic(PyUtils.class);
		python.when(PyUtils::pyEnabled).thenReturn(true);
		python.when(() -> PyUtils.isValidPythonVariableName(anyString())).thenCallRealMethod();
		headerSource = mock(BrainMailHeaderSource.class);
		when(headerSource.me(any())).thenReturn(Map.of("mail", "owner@example.com"));
		headers = mockStatic(BrainMailHeaderSource.class);
		headers.when(BrainMailHeaderSource::current).thenReturn(headerSource);
		automations = mockStatic(RunAutomationDefinitionReactor.class);
		store = mockStatic(AutomationRunStore.class);
	}

	@AfterEach
	void tearDown() throws Exception {
		store.close();
		automations.close();
		headers.close();
		python.close();
		credentials.close();
		subscriptions.close();
		models.close();
		utility.close();
		registry.close();
		connection.close();
	}

	@Test
	void newRoutineDefaultsToOptedOutAndNeverStartsWork() {
		Map<String, Object> result = WorkInboxRoutine.get(user);
		assertEquals(false, result.get("enabled"));
		assertEquals(false, result.get("configured"));
		assertEquals(24, result.get("lookbackHours"));
		assertFalse(result.containsKey("emailCount"));
		assertNull(result.get("nextRunAt"));
		assertNull(result.get("lastRun"));
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
	}

	@Test
	void loadingRoutineChecksSchedulerAvailabilityWithoutRequestingDatabaseAccess() {
		registry.when(SystemEngineRegistry::getSchedulerDb).thenThrow(new SecurityException(
				"Unauthorized access to SchedulerDb from: prerna.collaboration.WorkInboxRoutine"));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		utility.when(() -> Utility.getDIHelperProperty(Constants.SCHEDULER_ENDPOINT))
				.thenReturn("https://semoss.test/Monolith");
		assertEquals(true, WorkInboxRoutine.get(user).get("schedulerAvailable"));
		registry.verify(SystemEngineRegistry::getSchedulerDb, never());
	}

	@Test
	void ownerCanSaveDisabledPreferencesWithoutMailboxModelOrScheduler() {
		Map<String, Object> result = WorkInboxRoutine.save(user, config(false));
		assertEquals(true, result.get("configured"));
		assertEquals(false, result.get("enabled"));
		assertEquals(false, result.get("mailboxAvailable"));
		assertEquals(false, result.get("assistantAvailable"));
		assertEquals(false, result.get("schedulerAvailable"));
		assertEquals(false, WorkInboxRoutine.get(owner("someone-else")).get("configured"));
	}

	@ParameterizedTest
	@ValueSource(ints = { 1, 24, 168, 720 })
	void lookbackHoursCanBeSavedAcrossTheSupportedRange(int hours) {
		Map<String, Object> input = config(false);
		input.put("lookbackHours", hours);
		Map<String, Object> result = WorkInboxRoutine.save(user, input);
		assertEquals(hours, ((Number) result.get("lookbackHours")).intValue());
		assertFalse(result.containsKey("emailCount"));
	}

	@Test
	void olderSavedEmailCountUsesADayLookbackWithoutExposingTheRetiredSetting() {
		Map<String, Object> legacy = config(false);
		legacy.remove("lookbackHours");
		legacy.put("emailCount", 100);
		WorkInboxRoutine.save(user, config(false));
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET SETTINGS_JSON = ?",
				CollaborationDbUtils.toJson(legacy));
		Map<String, Object> result = WorkInboxRoutine.get(user);
		assertEquals(24, result.get("lookbackHours"));
		assertFalse(result.containsKey("emailCount"));
		assertEquals(legacy.get("time"), result.get("time"));
		assertEquals(legacy.get("days"), result.get("days"));
		assertEquals(legacy.get("timezone"), result.get("timezone"));
	}

	@Test
	void savedCustomRoutineKeepsAllOfItsSettingsWhenLoaded() {
		Map<String, Object> custom = new HashMap<>(WorkCustomRoutine.KIND.defaults());
		custom.putAll(Map.of("enabled", false, "name", "Project summary", "prompt", "Summarize my project updates",
				"delivery", "none", "agentId", "chosen-agent", "skills", List.of("chosen-skill"), "tools",
				List.of(Map.of("id", "sales-db", "name", "Sales DB", "type", "DATABASE"))));
		Map<String, Object> result = WorkRoutine.save(WorkCustomRoutine.KIND, user, "custom-routine", custom);
		custom.forEach((key, value) -> assertEquals(value, result.get(key), key));
	}

	@Test
	void customRoutineToolsAreAShortListOfDistinctToolboxes() {
		Map<String, Object> salesDb = Map.of("id", "sales-db", "name", "Sales DB", "type", "DATABASE");
		List<Object> invalid = new ArrayList<>(List.of("sales-db", List.of("sales-db"), List.of(salesDb, salesDb),
				List.of(Map.of("name", "No id", "type", "DATABASE")),
				List.of(Map.of("id", "checks", "name", "Checks", "type", "GUARDRAIL")), List.of(Map.of("id", "sales-db",
						"name", "x".repeat(WorkCustomRoutine.MAX_TOOL_NAME + 1), "type", "DATABASE"))));
		List<Map<String, Object>> eleven = new ArrayList<>();
		for (int i = 0; i <= WorkCustomRoutine.MAX_TOOLS; i++) {
			eleven.add(Map.of("id", "tool-" + i, "name", "Tool " + i, "type", "FUNCTION"));
		}
		invalid.add(eleven);
		for (Object tools : invalid) {
			Map<String, Object> custom = new HashMap<>(WorkCustomRoutine.KIND.defaults());
			custom.putAll(
					Map.of("enabled", false, "name", "Pipeline", "prompt", "Summarize the pipeline", "tools", tools));
			assertThrows(IllegalArgumentException.class,
					() -> WorkRoutine.save(WorkCustomRoutine.KIND, user, "custom-routine", custom),
					String.valueOf(tools));
		}
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_CUSTOM_ROUTINE"));
	}

	@Test
	void customRoutineTakesOnlySkillsAndToolsTheOwnerCanUseAndARunDropsOnesTheyLost() {
		Map<String, Object> salesDb = Map.of("id", "sales-db", "name", "Sales DB", "type", "DATABASE");
		Map<String, Object> jira = Map.of("id", "jira-app", "name", "Jira", "type", "PROJECT");
		Map<String, Object> policies = Map.of("id", "policies", "name", "Policy library", "type", "VECTOR");
		try (MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
				MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			skills.when(() -> SkillProjects.isSkillProject(anyString())).thenReturn(true);
			engines.when(() -> SecurityEngineUtils.userCanViewEngine(user, "sales-db")).thenReturn(true);
			engines.when(() -> SecurityEngineUtils.userCanViewEngine(user, "policies")).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "jira-app")).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "shared-skill")).thenReturn(true);
			Map<String, Object> changes = new HashMap<>(
					Map.of("enabled", false, "name", "Pipeline", "prompt", "Summarize the pipeline", "skills",
							List.of("shared-skill"), "tools", List.of(salesDb, jira, policies)));
			Map<String, Object> saved = WorkCustomRoutine.save(user, null, changes);
			assertEquals(List.of("shared-skill"), saved.get("skills"));
			assertEquals(List.of(salesDb, jira, policies), saved.get("tools"));

			// a skill or tool never shared with the owner, or an engine named as a project,
			// is refused
			for (Map.Entry<String, Object> refused : List.of(
					Map.entry("skills", (Object) List.of("someone-elses-skill")),
					Map.entry("tools", (Object) List.of(Map.of("id", "hr-db", "name", "HR", "type", "DATABASE"))),
					Map.entry("tools",
							(Object) List.of(Map.of("id", "sales-db", "name", "Sales DB", "type", "PROJECT"))))) {
				Map<String, Object> attempt = new HashMap<>(changes);
				attempt.put(refused.getKey(), refused.getValue());
				assertThrows(IllegalArgumentException.class, () -> WorkCustomRoutine.save(user, null, attempt),
						String.valueOf(refused));
			}
			assertEquals(1, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_CUSTOM_ROUTINE"));

			// access to the database was taken away after the owner added it
			engines.when(() -> SecurityEngineUtils.userCanViewEngine(user, "sales-db")).thenReturn(false);
			Map<String, Object> settings = new HashMap<>(WorkCustomRoutine.KIND.defaults());
			settings.putAll(Map.of("name", "Pipeline", "prompt", "Summarize the pipeline", "tools",
					List.of(salesDb, jira, policies)));
			assertEquals(List.of(jira, policies), WorkCustomRoutine.KIND.agent().config(user, settings).get("mcps"));
		}
	}

	@Test
	void chatAddsSkillsWithoutRemovingExistingOnesAndEditorCanStillReplaceThem() {
		try (MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class)) {
			skills.when(() -> SkillProjects.isSkillProject(anyString())).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(eq(user), anyString())).thenReturn(true);
			String id = (String) WorkCustomRoutine.saveAddingSkills(user, null,
					Map.of("enabled", false, "name", "Pipeline", "prompt", "Summarize", "skills",
							List.of("first"))).get("id");
			WorkSaveChatCustomRoutineReactor chat = new WorkSaveChatCustomRoutineReactor() {
				@Override
				protected User getUser() {
					return user;
				}
			};
			chat.setNounStore(new NounStore("routine"));
			chat.getNounStore().makeGenRowStruct("routineId").addLiteral(id);
			chat.getNounStore().makeGenRowStruct("skills").addLiteral("second,second");
			assertEquals(List.of("first", "second"), ((Map<?, ?>) chat.execute().getValue()).get("skills"));
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "first")).thenReturn(false);
			assertEquals(List.of("first", "second", "third"), WorkCustomRoutine.saveAddingSkills(user, id,
					Map.of("skills", List.of("first", "third"))).get("skills"));
			assertEquals(List.of("first", "second", "third"),
					WorkCustomRoutine.saveAddingSkills(user, id, Map.of("skills", List.of())).get("skills"));
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "unavailable")).thenReturn(false);
			assertThrows(IllegalArgumentException.class,
					() -> WorkCustomRoutine.saveAddingSkills(user, id, Map.of("skills", List.of("unavailable"))));
			assertThrows(IllegalArgumentException.class,
					() -> WorkCustomRoutine.saveAddingSkills(user, id, Map.of("skills", List.of(Map.of("id", "third")))));
			assertEquals(List.of("first", "second", "third"), WorkRoutine.get(WorkCustomRoutine.KIND, user, id).get("skills"));
			// as many as the owner wants
			assertEquals(11, ((List<?>) WorkCustomRoutine.saveAddingSkills(user, id,
					Map.of("skills", List.of("4", "5", "6", "7", "8", "9", "10", "11"))).get("skills")).size());
			assertEquals(List.of("second"), WorkCustomRoutine.save(user, id, Map.of("skills", List.of("second")))
					.get("skills"));
		}
	}

	@Test
	void customRoutineWebSearchNeedsBothTheServerSettingAndTheOwnersSelection() {
		Map<String, Object> web = Map.of("id", Constants.MCP_WEB_SEARCH, "name", "Web Search MCP", "type", "PROJECT");
		Map<String, Object> jira = Map.of("id", "jira-app", "name", "Jira", "type", "PROJECT");
		try (MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<CollaborationUtils> collaboration = mockStatic(CollaborationUtils.class);
				MockedStatic<WorkTwinAvatar> avatar = mockStatic(WorkTwinAvatar.class)) {
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "jira-app")).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, Constants.MCP_WEB_SEARCH)).thenReturn(true);
			utility.when(Utility::isWebSearchEnabled).thenCallRealMethod();
			utility.when(() -> Utility.getDIHelperProperty(Constants.WEB_SEARCH_ENABLED)).thenReturn("true");
			assertEquals(true, BrainProfileUtils.getSettings(user).get("webSearchEnabled"));
			Map<String, Object> created = WorkCustomRoutine.save(user, null,
					Map.of("enabled", false, "name", "News", "prompt", "Summarize today's news"));
			assertFalse(WorkCustomRoutine.KIND.agent().config(user, created).containsKey("mcps"));

			String id = (String) created.get("id");
			WorkCustomRoutine.save(user, id, Map.of("tools", List.of(jira, web)));
			Map<String, Object> saved = WorkRoutine.get(WorkCustomRoutine.KIND, user, id);
			assertEquals(List.of(jira, web), WorkCustomRoutine.KIND.agent().config(user, saved).get("mcps"));

			// Even an already saved selection stops working when the flag is turned off.
			utility.when(() -> Utility.getDIHelperProperty(Constants.WEB_SEARCH_ENABLED)).thenReturn("false");
			assertEquals(false, BrainProfileUtils.getSettings(user).get("webSearchEnabled"));
			assertEquals(List.of(jira), WorkCustomRoutine.KIND.agent().config(user, saved).get("mcps"));
			WorkCustomRoutine.save(user, id, Map.of("tools", List.of(jira)));
			assertThrows(IllegalArgumentException.class,
					() -> WorkCustomRoutine.save(user, id, Map.of("tools", List.of(jira, web))));
		}
	}

	@Test
	void aCustomRoutineWhoseSkillToolOrAgentWasTakenAwayCanStillBePausedAndEdited() {
		Map<String, Object> salesDb = Map.of("id", "sales-db", "name", "Sales DB", "type", "DATABASE");
		try (MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
				MockedStatic<SecurityProjectUtils> projects = mockStatic(SecurityProjectUtils.class);
				MockedStatic<SkillProjects> skills = mockStatic(SkillProjects.class);
				MockedStatic<ModelInferenceLogsUtils> agents = mockStatic(ModelInferenceLogsUtils.class)) {
			skills.when(() -> SkillProjects.isSkillProject(anyString())).thenReturn(true);
			engines.when(() -> SecurityEngineUtils.userCanViewEngine(user, "sales-db")).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "shared-skill")).thenReturn(true);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(user, "chosen-agent")).thenReturn(true);
			agents.when(() -> ModelInferenceLogsUtils.getWorkspaceEntry(anyString())).thenReturn(Map.of());
			Map<String, Object> settings = new HashMap<>(
					Map.of("enabled", false, "name", "Pipeline", "prompt", "Summarize the pipeline", "skills",
							List.of("shared-skill"), "tools", List.of(salesDb), "agentId", "chosen-agent"));
			String routineId = (String) WorkCustomRoutine.save(user, null, settings).get("id");

			// the skill, the database and the agent are all taken away from the owner
			engines.when(() -> SecurityEngineUtils.userCanViewEngine(eq(user), anyString())).thenReturn(false);
			projects.when(() -> SecurityProjectUtils.userCanViewProject(eq(user), anyString())).thenReturn(false);
			assertEquals(false, WorkCustomRoutine.setEnabled(user, routineId, false).get("enabled"));
			// Routines saves every setting at once, here with a new task
			settings.put("prompt", "Summarize the pipeline by region");
			assertEquals("Summarize the pipeline by region",
					WorkCustomRoutine.save(user, routineId, settings).get("prompt"));

			// what a save adds is still checked
			for (Map.Entry<String, Object> added : List.of(
					Map.entry("skills", (Object) List.of("shared-skill", "new-skill")),
					Map.entry("tools",
							(Object) List.of(salesDb, Map.of("id", "hr-db", "name", "HR", "type", "DATABASE"))),
					Map.entry("agentId", (Object) "another-agent"))) {
				Map<String, Object> attempt = new HashMap<>(settings);
				attempt.put(added.getKey(), added.getValue());
				assertThrows(IllegalArgumentException.class, () -> WorkCustomRoutine.save(user, routineId, attempt),
						added.getKey());
			}
			assertEquals("Summarize the pipeline by region",
					WorkRoutine.get(WorkCustomRoutine.KIND, user, routineId).get("prompt"));
		}
	}

	@Test
	void invalidSettingsCannotCreateOrChangeAStoredRoutine() {
		List<Map<String, Object>> invalid = new ArrayList<>();
		for (Object days : List.of(List.of(), List.of("MON", "MON"), List.of("MON", "BOGUS"))) {
			Map<String, Object> input = config(false);
			input.put("days", days);
			invalid.add(input);
		}
		for (Object hours : List.of(-1, 0, 721, 1.5, "24", Double.NaN, Double.POSITIVE_INFINITY)) {
			Map<String, Object> input = config(false);
			input.put("lookbackHours", hours);
			invalid.add(input);
		}
		Map<String, Object> missingHours = config(false);
		missingHours.remove("lookbackHours");
		invalid.add(missingHours);
		Map<String, Object> nullHours = config(false);
		nullHours.put("lookbackHours", null);
		invalid.add(nullHours);
		Map<String, Object> retiredCount = config(false);
		retiredCount.put("emailCount", 25);
		invalid.add(retiredCount);
		for (String time : List.of("24:00", "08:60", "8:00", "12:00:30")) {
			Map<String, Object> input = config(false);
			input.put("time", time);
			invalid.add(input);
		}
		Map<String, Object> timezone = config(false);
		timezone.put("timezone", "Missing/Zone");
		invalid.add(timezone);
		Map<String, Object> enabled = config(false);
		enabled.put("enabled", "true");
		invalid.add(enabled);
		Map<String, Object> owner = config(false);
		owner.put("ownerId", "another-user");
		invalid.add(owner);
		invalid.forEach(
				input -> assertThrows(IllegalArgumentException.class, () -> WorkInboxRoutine.save(user, input)));
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
	}

	@Test
	void scheduleUsesSelectedDaysAndLocalTimeAcrossDaylightSaving() throws Exception {
		Map<String, Object> input = config(true);
		input.put("days", List.of("FRI", "MON"));
		Map<String, Object> valid = WorkInboxRoutine.validate(input);
		assertEquals("0 0 8 ? * MON,FRI", WorkInboxRoutine.cron(valid));
		CronExpression expression = new CronExpression(WorkInboxRoutine.cron(valid));
		expression.setTimeZone(TimeZone.getTimeZone("America/New_York"));
		assertEquals(Instant.parse("2026-10-30T12:00:00Z"),
				expression.getNextValidTimeAfter(Date.from(Instant.parse("2026-10-30T11:59:59Z"))).toInstant());
		assertEquals(Instant.parse("2026-11-02T13:00:00Z"),
				expression.getNextValidTimeAfter(Date.from(Instant.parse("2026-10-30T12:00:01Z"))).toInstant());
	}

	@Test
	void enablingRequiresDurableMailboxAccessNotOnlyALoggedInBrowser() {
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		utility.when(() -> Utility.getDIHelperProperty(Constants.SCHEDULER_ENDPOINT))
				.thenReturn("https://semoss.test/Monolith");
		AccessToken microsoft = new AccessToken();
		microsoft.setId("ms-owner");
		microsoft.setProvider(AuthProvider.MICROSOFT);
		microsoft.setAccess_token("session-token");
		user.setAccessToken(microsoft);
		CollaborationDbUtils.update("INSERT INTO COLLAB_OWNER (OWNER_ID, OWNER_TYPE, MS_USER_ID) VALUES (?, ?, ?)",
				"owner-one", AuthProvider.NATIVE.getLabel(), "ms-owner");
		assertThrows(IllegalArgumentException.class, () -> WorkInboxRoutine.save(user, config(true)));
		assertTrue(((String) WorkInboxRoutine.get(user).get("availabilityMessage"))
				.contains("renewable Microsoft sign-in"));
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
	}

	@Test
	void matchingBrowserConnectionIsSavedOnlyWhenOptingInWithoutAnyWebhook() throws Exception {
		backgroundAvailable();
		subscriptions.when(() -> MicrosoftGraphSubscriptionRegistry.forUser("ms-owner")).thenReturn(List.of());
		AccessToken token = microsoftToken("ms-owner");
		user.setAccessToken(token);
		assertEquals(true, WorkInboxRoutine.get(user).get("mailboxAvailable"));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		WorkInboxRoutine.save(user, config(false));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		credentials.verify(() -> MicrosoftGraphCredentialStore.save(any()), never());
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			database.when(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(anyString(), anyString(),
					anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(), anyString(),
					anyBoolean(), isNull(), anyList())).thenReturn(true);
			doAnswer(call -> {
				assertTrue(savedTokens.containsKey("ms-owner"));
				return null;
			}).when(scheduler).addJob(any(JobDetail.class), eq(true));
			Map<String, Object> result = WorkInboxRoutine.save(user, config(true));
			assertEquals(true, result.get("enabled"));
			credentials.verify(() -> MicrosoftGraphCredentialStore.save(user.getAccessToken(AuthProvider.MICROSOFT)));
			assertFalse(CollaborationDbUtils.toJson(result).contains("secret"));
			user.dropAccessToken(AuthProvider.MICROSOFT);
			assertEquals(true, WorkInboxRoutine.get(user).get("mailboxAvailable"));
			assertEquals(false, WorkInboxRoutine.get(owner("someone-else")).get("mailboxAvailable"));
		}
	}

	@Test
	void anotherMicrosoftSessionCannotAuthorizeTheLinkedMailbox() {
		backgroundAvailable();
		subscriptions.when(() -> MicrosoftGraphSubscriptionRegistry.forUser("ms-owner")).thenReturn(List.of());
		user.setAccessToken(microsoftToken("another-ms-account"));
		assertEquals(false, WorkInboxRoutine.get(user).get("mailboxAvailable"));
		assertThrows(IllegalArgumentException.class, () -> WorkInboxRoutine.save(user, config(true)));
		assertTrue(savedTokens.isEmpty());
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
	}

	@Test
	void settingsMailAndCalendarCredentialsWorkWithoutBrainFolderSubscriptions() {
		backgroundAvailable();
		for (String resource : List.of("me/messages", "me/events")) {
			Subscription subscription = mock(Subscription.class);
			when(subscription.getResource()).thenReturn(resource);
			User credentialUser = owner("unused");
			credentialUser.setAccessToken(microsoftToken("ms-owner"));
			when(subscription.getUser()).thenReturn(credentialUser);
			subscriptions.when(() -> MicrosoftGraphSubscriptionRegistry.forUser("ms-owner"))
					.thenReturn(List.of(subscription));
			assertEquals(true, WorkInboxRoutine.get(user).get("mailboxAvailable"), resource);
		}
		assertTrue(savedTokens.isEmpty());
	}

	@Test
	void credentialSaveFailureCannotEnableOrScheduleTheRoutine() throws Exception {
		backgroundAvailable();
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		WorkInboxRoutine.save(user, config(false));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		credentials.when(() -> MicrosoftGraphCredentialStore.save(any()))
				.thenThrow(new IllegalStateException("Database unavailable"));
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			assertThrows(IllegalStateException.class, () -> WorkInboxRoutine.save(user, config(true)));
			assertEquals(false, WorkInboxRoutine.get(user).get("enabled"));
			verify(scheduler, never()).addJob(any(), anyBoolean());
			database.verifyNoInteractions();
		}
	}

	@Test
	void repeatedSavesUseOneQuartzJobAndPausingRevokesConsentFirst() throws Exception {
		backgroundAvailable();
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			database.when(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(anyString(), anyString(),
					anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(), anyString(),
					anyBoolean(), isNull(), anyList())).thenReturn(true);
			WorkInboxRoutine.save(user, config(true));
			Map<String, Object> changed = config(true);
			changed.put("time", "09:45");
			WorkInboxRoutine.save(user, changed);
			ArgumentCaptor<JobDetail> jobs = ArgumentCaptor.forClass(JobDetail.class);
			verify(scheduler, times(2)).addJob(jobs.capture(), eq(true));
			assertEquals(jobs.getAllValues().get(0).getKey(), jobs.getAllValues().get(1).getKey());
			JobDetail job = jobs.getValue();
			assertEquals(RunPixelJobFromDB.class, job.getJobClass());
			assertEquals("WorkRunInboxRoutine();", job.getJobDataMap().getString(JobConfigKeys.PIXEL));
			assertFalse(job.getJobDataMap().toString().contains("secret-token"));
			ArgumentCaptor<Trigger> triggers = ArgumentCaptor.forClass(Trigger.class);
			verify(scheduler, times(2)).scheduleJob(triggers.capture());
			assertEquals("0 45 9 ? * MON,TUE,WED,THU,FRI", ((CronTrigger) triggers.getValue()).getCronExpression());
			assertEquals(CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING, triggers.getValue().getMisfireInstruction());
			doAnswer(call -> {
				assertEquals(false, WorkInboxRoutine.get(user).get("enabled"));
				return null;
			}).when(scheduler).pauseJob(any(JobKey.class));
			WorkInboxRoutine.save(user, config(false));
			assertEquals(1, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
		}
	}

	@Test
	void schedulerFailureLeavesExistingRoutinePausedAndPreferencesIntact() throws Exception {
		WorkInboxRoutine.save(user, config(false));
		backgroundAvailable();
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			// A failed recipe insertion must not leave an opted-in routine behind.
			assertThrows(IllegalStateException.class, () -> WorkInboxRoutine.save(user, config(true)));
			assertEquals(false, WorkInboxRoutine.get(user).get("enabled"));
			verify(scheduler, atLeastOnce()).pauseJob(any(JobKey.class));
		}
	}

	// shortcut: the "duplicate delivery is skipped" check was removed with the
	// once-per-day guard; restore it with the guard.
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void completedBriefIsStoredPrivately(boolean alreadySaved) throws Exception {
		String scanAt = "2026-10-12T12:00:00.123Z";
		at(scanAt);
		backgroundAvailable();
		if (alreadySaved) {
			savedTokens.put("ms-owner", microsoftToken("ms-owner"));
			subscriptions.when(() -> MicrosoftGraphSubscriptionRegistry.forUser("ms-owner")).thenReturn(List.of());
		}
		Map<String, Object> everyDay = config(false);
		everyDay.put("days", List.of("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"));
		// Persist a previously enabled schedule without touching a real Quartz
		// scheduler.
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		WorkInboxRoutine.save(user, everyDay);
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET ENABLED = ?", true);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		automations.when(() -> RunAutomationDefinitionReactor.runDefinition(any(), anyString(), anyString(), any(),
				anyMap(), anyString(), isNull())).thenAnswer(call -> {
					// The run id is attached before anything runs, and the run sees the stored
					// mailbox token.
					String started = call.getArgument(1);
					assertEquals(started, runId());
					assertEquals("secret-token", user.getAccessToken(AuthProvider.MICROSOFT).getAccess_token());
					AccessToken refreshed = microsoftToken("ms-owner");
					refreshed.setAccess_token("refreshed-token");
					user.setAccessToken(refreshed);
					at("2026-10-12T12:05:00Z");
					return Map.of();
				});
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS,
				"Your private daily brief.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("completed", WorkInboxRoutine.run(insight).get("status"));
			credentials.verify(() -> MicrosoftGraphCredentialStore.accessToken("ms-owner"),
					times(alreadySaved ? 1 : 0));
			// The refreshed pair the run left behind replaces the
			// saved one; a subscription's sign-in served this run
			// only and is never saved as background access.
			credentials.verify(() -> MicrosoftGraphCredentialStore.save(any()), never());
			if (alreadySaved) {
				assertEquals("refreshed-token", savedTokens.get("ms-owner").getAccess_token());
			} else {
				assertFalse(savedTokens.containsKey("ms-owner"));
			}
			assertNull(user.getAccessToken(AuthProvider.MICROSOFT));
			Map<?, ?> brief = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
			assertEquals("completed", brief.get("status"));
			assertEquals("Your private daily brief.", brief.get("summary"));
			assertEquals("brief-room", brief.get("roomId"));
			assertNull(brief.get("error"));
			// in whole hundredths, which SQL Server's DATETIME holds exactly
			assertEquals("2026-10-12T12:00:00.120Z", lastSuccess());
			assertEquals("2026-10-12T12:05:00Z", brief.get("finishedAt"));
			assertNull(WorkInboxRoutine.get(owner("another-owner")).get("lastRun"));
			ArgumentCaptor<AutomationDefinitionService.DefinitionFiles> files = ArgumentCaptor
					.forClass(AutomationDefinitionService.DefinitionFiles.class);
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(eq(insight), anyString(),
					eq(WorkInboxRoutine.AUTOMATION_ID), files.capture(),
					eq(Map.ofEntries(Map.entry("owner_email", "owner@example.com"),
							Map.entry("brand", CollaborationBrand.asInputs()),
							Map.entry("timezone", "America/New_York"), Map.entry("lookback_hours", 24),
							Map.entry("preferences", ""),
							Map.entry("sections", List.of("priorities", "replies", "meetings", "actions")),
							Map.entry("priority_count", 5), Map.entry("write_drafts", true),
							Map.entry("skip_reply_subjects", List.of("Meeting Approval", "Business Approval")),
							Map.entry("drafted", Map.of()), Map.entry("section_wait_seconds", 660),
							Map.entry("brain_enabled", true))),
					eq(AutomationConstants.TRIGGER_SCHEDULED), isNull()));
			// once, as brief_model, which the meeting notes and the reply drafts both read
			assertEquals(1, files.getValue().definition().split("\"text-model\"", -1).length - 1);
		}
	}

	@Test
	void aRunIsClaimedAndFinishedWhereStartTimesKeepLessThanMillisecondsAsSqlServerDatetimeDoes() throws Exception {
		Insight insight = enabledRoutine();
		// DATETIME keeps 1/300 s; two decimals stand in for it, so a start between them
		// reads back as another time
		try (Statement statement = connection.createStatement()) {
			statement.execute("ALTER TABLE WORK_INBOX_ROUTINE ALTER COLUMN STARTED_AT TIMESTAMP(2)");
		}
		at("2026-10-12T08:00:00.125Z");
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS,
				"Your private daily brief.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("completed", WorkInboxRoutine.run(insight).get("status"));
			assertEquals("completed", ((Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun")).get("status"));
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void failedBriefPreservesTheLastSuccessAndAnUnsentBriefIsStillKept(boolean legacyCompletedRow) throws Exception {
		Insight insight = enabledRoutine();
		String prior = "2026-10-10T08:00:00Z";
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET LAST_SUCCESS_AT = ?, RUN_STATUS = ?, STARTED_AT = ?",
				legacyCompletedRow ? null : CollaborationDbUtils.toTimestamp(prior, "prior"),
				legacyCompletedRow ? "completed" : "failed", CollaborationDbUtils.toTimestamp(prior, "prior"));
		at("2026-10-12T08:00:00Z");
		finished(AutomationConstants.STATUS_FAILED, AutomationConstants.NODE_STATUS_FAILED, null);
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("failed", WorkInboxRoutine.run(insight).get("status"));
			assertEquals(prior, lastSuccess());
			Map<?, ?> failed = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
			assertEquals("failed", failed.get("status"));
			assertEquals("brief-room", failed.get("roomId"));
			// Simulate the next scheduled day's database claim without changing the host
			// clock.
			CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET LAST_DATE = NULL");
			at("2026-10-13T08:00:00Z");
			finished(AutomationConstants.STATUS_FAILED, AutomationConstants.NODE_STATUS_SUCCESS, "Caught up.");
			assertEquals("completed", WorkInboxRoutine.run(insight).get("status"));
			assertEquals("2026-10-13T08:00:00Z", lastSuccess());
			Map<?, ?> unsent = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
			assertEquals("Caught up.", unsent.get("summary"));
			assertEquals("The brief was saved but could not be delivered.", unsent.get("error"));
			assertEquals("brief-room", unsent.get("roomId"));
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(any(), anyString(), anyString(),
					any(), anyMap(), anyString(), isNull()), times(2));
		}
	}

	@Test
	void aBriefCutOffByItsTimeLimitSaysSoAndTellsTheOwner() throws Exception {
		Insight insight = enabledRoutine();
		at("2026-10-12T08:00:00Z");
		finished(AutomationConstants.STATUS_FAILED, AutomationConstants.NODE_STATUS_FAILED, null);
		// the agent node's error as the automation writes it when waitTimeoutMs runs
		// out
		store.when(() -> AutomationRunStore.getNodeOutputsForRun(anyString()))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "brief", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_FAILED, AutomationConstants.ROOM_ID, "brief-room",
						AutomationConstants.ERROR_MESSAGE,
						"Agent run 'agent-1'" + AutomationConstants.AGENT_WAIT_TIMEOUT_ERROR)));
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class);
				MockedStatic<MicrosoftLoginUtils> login = mockStatic(MicrosoftLoginUtils.class);
				MockedConstruction<MicrosoftOutlookMailHelper> mail = mockConstruction(
						MicrosoftOutlookMailHelper.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			login.when(() -> MicrosoftLoginUtils.getValidAccessToken(user)).thenReturn("owner-token");
			assertEquals("failed", WorkInboxRoutine.run(insight).get("status"));
			Map<?, ?> failed = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
			assertTrue(((String) failed.get("error")).startsWith("The inbox brief ran out of time"));
			assertEquals("brief-room", failed.get("roomId"));
			ArgumentCaptor<Map<String, Object>> message = ArgumentCaptor.captor();
			verify(mail.constructed().get(0)).sendThroughDraft(eq("owner-token"), isNull(), message.capture(), any());
			assertEquals("Your inbox brief ran out of time", message.getValue().get("subject"));
			// marked and recorded like a routine's results, so the import keeps the note
			// out of Work
			assertTrue(BrainOwnMail.marked(message.getValue()));
			assertEquals(1, mail.constructed().size());
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void briefUsesTheLookbackIndependentOfLastSuccessAndOwnerModel(boolean legacyConfig) throws Exception {
		Insight insight = enabledRoutine();
		at("2026-10-12T08:00:00Z");
		Map<String, Object> limited = config(false);
		limited.put("days", List.of("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"));
		limited.put("lookbackHours", 72);
		if (legacyConfig) {
			limited.remove("lookbackHours");
			limited.put("emailCount", 1);
		}
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET SETTINGS_JSON = ?, LAST_SUCCESS_AT = ?",
				CollaborationDbUtils.toJson(limited), CollaborationDbUtils.toTimestamp("2026-10-11T08:00:00Z", "last"));
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS, "Nothing urgent today.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("completed", WorkInboxRoutine.run(insight).get("status"));
			ArgumentCaptor<AutomationDefinitionService.DefinitionFiles> files = ArgumentCaptor
					.forClass(AutomationDefinitionService.DefinitionFiles.class);
			ArgumentCaptor<Map<String, Object>> inputs = ArgumentCaptor.captor();
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(any(), anyString(), anyString(),
					files.capture(), inputs.capture(), anyString(), isNull()));
			assertEquals(legacyConfig ? 24 : 72, inputs.getValue().get("lookback_hours"));
			assertFalse(inputs.getValue().containsKey("email_count"));
			assertFalse(inputs.getValue().containsKey("since"));
			assertTrue(files.getValue().definition().contains("\"text-model\""));
		}
	}

	@Test
	void assembledBriefIsSavedWithoutAnAgentRoom() {
		WorkInboxRoutine.save(user, config(false));
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?, RUN_ID = ?, STARTED_AT = ?",
				"running", "assembled-run", CollaborationDbUtils.toTimestamp("2026-10-12T08:00:00Z", "startedAt"));
		store.when(() -> AutomationRunStore.getRunDetail("assembled-run"))
				.thenReturn(Map.of(AutomationConstants.STATUS, AutomationConstants.STATUS_SUCCESS));
		store.when(() -> AutomationRunStore.getNodeOutputsForRun("assembled-run"))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "brief", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_SUCCESS, AutomationConstants.OUTPUT_VALUE,
						"\"Assembled daily brief.\"")));
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		Map<?, ?> result = (Map<?, ?>) WorkInboxRoutine.get(insight).get("lastRun");
		assertEquals("completed", result.get("status"));
		assertEquals("Assembled daily brief.", result.get("summary"));
		assertNull(result.get("roomId"));
		assertNull(result.get("error"));
	}

	@Test
	void recoveredFinishedRunAdvancesOnlyItsOwnersCutoff() {
		WorkInboxRoutine.save(user, config(false));
		WorkInboxRoutine.save(owner("another-owner"), config(false));
		CollaborationDbUtils.update(
				"UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?, RUN_ID = ?, STARTED_AT = ? WHERE OWNER_ID = ?",
				"running", "completed-run", CollaborationDbUtils.toTimestamp("2026-10-11T08:00:00Z", "startedAt"),
				"owner-one");
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS, "Recovered brief.");
		Map<?, ?> last = (Map<?, ?>) WorkInboxRoutine.get(insight).get("lastRun");
		assertEquals("Recovered brief.", last.get("summary"));
		assertEquals("brief-room", last.get("roomId"));
		assertEquals("2026-10-11T08:00:00Z", lastSuccess());
		assertNull(CollaborationDbUtils.queryOne("SELECT LAST_SUCCESS_AT FROM WORK_INBOX_ROUTINE WHERE OWNER_ID = ?",
				rs -> CollaborationDbUtils.getTimestamp(rs, "LAST_SUCCESS_AT"), "another-owner"));
		store.verify(() -> AutomationRunStore.getNodeOutputsForRun("completed-run"), times(2));
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void supersededOrPausedExecutionNeverStartsTheAutomation(boolean paused) throws Exception {
		Insight insight = enabledRoutine();
		at("2026-10-12T08:00:00Z");
		when(headerSource.me(user)).thenAnswer(call -> {
			if (paused) {
				CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET ENABLED = ?", false);
			} else {
				CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET STARTED_AT = ?, RUN_ID = ?, ROOM_ID = ?",
						CollaborationDbUtils.toTimestamp("2026-10-13T08:00:00Z", "newStart"), "newer-run",
						"newer-room");
			}
			return Map.of("mail", "owner@example.com");
		});
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("skipped", WorkInboxRoutine.run(insight).get("status"));
			Map<?, ?> last = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
			if (paused) {
				assertEquals("failed", last.get("status"));
				assertEquals("Routine was paused before the brief started.", last.get("error"));
				assertNull(runId());
			} else {
				assertEquals("running", last.get("status"));
				assertEquals("newer-room", last.get("roomId"));
				assertEquals("2026-10-13T08:00:00Z", last.get("startedAt"));
				assertEquals("newer-run", runId());
			}
			assertNull(lastSuccess());
			automations.verifyNoInteractions();
			assertNull(user.getAccessToken(AuthProvider.MICROSOFT));
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void mailboxDenialOrMissingAddressFailsBeforeStartingTheAutomation(boolean denied) throws Exception {
		Insight insight = enabledRoutine();
		// An interactive caller keeps their own Microsoft session afterwards.
		user.setAccessToken(microsoftToken("session-account"));
		if (denied) {
			when(headerSource.me(user)).thenThrow(new IllegalArgumentException("Microsoft denied mail access"));
		} else {
			when(headerSource.me(user)).thenReturn(Map.of("displayName", "Owner"));
		}
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertThrows(IllegalStateException.class, () -> WorkInboxRoutine.run(insight));
			Map<?, ?> last = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
			assertEquals("failed", last.get("status"));
			assertFalse(String.valueOf(last.get("error")).contains("denied"));
			automations.verifyNoInteractions();
			assertEquals("session-account", user.getAccessToken(AuthProvider.MICROSOFT).getId());
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void stillRunningBrainSyncKeepsTheLentTokenItReadsGraphWith(boolean bareSchedulerToken) throws Exception {
		Insight insight = enabledRoutine();
		if (bareSchedulerToken) {
			// The scheduler rebuilds a Microsoft login as an id-only token with no access
			// token.
			AccessToken bare = new AccessToken();
			bare.setId("ms-owner");
			bare.setProvider(AuthProvider.MICROSOFT);
			user.setAccessToken(bare);
		}
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS,
				"Your private daily brief.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class);
				MockedStatic<CollaborationJobUtils> jobs = mockStatic(CollaborationJobUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			// The sync node's background job outlived the agent and delivery steps.
			jobs.when(() -> CollaborationJobUtils.latest("owner-one", AuthProvider.NATIVE.getLabel(), BrainSync.KIND))
					.thenReturn(Map.of("status", CollaborationJobUtils.RUNNING));
			assertEquals("completed", WorkInboxRoutine.run(insight).get("status"));
			assertEquals("ms-owner", user.getAccessToken(AuthProvider.MICROSOFT).getId());
			assertEquals("secret-token", user.getAccessToken(AuthProvider.MICROSOFT).getAccess_token());
		}
	}

	// shortcut: the already-completed-day case was removed with the once-per-day
	// guard; restore it with the guard.
	@Test
	void disabledRoutineCannotReadMail() {
		WorkInboxRoutine.save(user, config(false));
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		assertEquals("skipped", WorkInboxRoutine.run(insight).get("status"));
		subscriptions.verifyNoInteractions();
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void interruptedRunBecomesRetryableAndOnlyAnAutomationRunIsCancelled(boolean automationRun) {
		WorkInboxRoutine.save(user, config(false));
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?, RUN_ID = ?, STARTED_AT = ?",
				"running", "old-run", CollaborationDbUtils.toTimestamp("2020-01-01T00:00:00Z", "startedAt"));
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		// A pre-upgrade agent-run id has no automation row.
		store.when(() -> AutomationRunStore.getRunDetail("old-run")).thenReturn(
				automationRun ? Map.of(AutomationConstants.STATUS, AutomationConstants.STATUS_RUNNING) : null);
		Map<?, ?> last = (Map<?, ?>) WorkInboxRoutine.get(insight).get("lastRun");
		assertEquals("failed", last.get("status"));
		assertNotNull(last.get("finishedAt"));
		automations.verify(() -> RunAutomationDefinitionReactor.cancelRun("old-run"), times(automationRun ? 1 : 0));
	}

	@Test
	void disabledPythonBlocksOptInAndExplainsWhy() {
		backgroundAvailable();
		python.when(PyUtils::pyEnabled).thenReturn(false);
		Map<String, Object> result = WorkInboxRoutine.get(user);
		assertEquals(true, result.get("mailboxAvailable"));
		assertEquals(false, result.get("assistantAvailable"));
		assertEquals("Python is disabled on this server; the inbox brief needs it.", result.get("availabilityMessage"));
		IllegalArgumentException rejected = assertThrows(IllegalArgumentException.class,
				() -> WorkInboxRoutine.save(user, config(true)));
		assertEquals("Python is disabled on this server; the inbox brief needs it.", rejected.getMessage());
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
	}

	@Test
	void briefKnobsDefaultToTheWholeBriefWithDraftsAndAreBounded() {
		Map<String, Object> result = WorkInboxRoutine.validate(config(false));
		assertEquals(WorkInboxRoutine.SECTIONS, result.get("sections"));
		assertEquals(5, result.get("priorityCount"));
		assertEquals(true, result.get("writeDrafts"));
		Map<String, Object> older = config(false);
		older.remove("sections");
		older.remove("priorityCount");
		older.remove("writeDrafts");
		assertEquals(result, WorkInboxRoutine.validate(older));
		Map<String, Object> chosen = config(false);
		chosen.put("sections", List.of("actions", "priorities"));
		chosen.put("priorityCount", 10);
		chosen.put("writeDrafts", false);
		Map<String, Object> valid = WorkInboxRoutine.validate(chosen);
		assertEquals(List.of("priorities", "actions"), valid.get("sections"));
		assertEquals(10, valid.get("priorityCount"));
		assertEquals(false, valid.get("writeDrafts"));
		BiConsumer<String, Object> rejects = (key, value) -> {
			Map<String, Object> input = config(false);
			input.put(key, value);
			assertThrows(IllegalArgumentException.class, () -> WorkInboxRoutine.validate(input), key + "=" + value);
		};
		rejects.accept("sections", List.of());
		rejects.accept("sections", List.of("replies", "replies"));
		rejects.accept("sections", List.of("news"));
		rejects.accept("sections", "replies");
		rejects.accept("priorityCount", 0);
		rejects.accept("priorityCount", 11);
		rejects.accept("priorityCount", 2.5);
		rejects.accept("writeDrafts", "yes");
	}

	@Test
	void preferencesAreOptionalTrimmedAndBounded() {
		assertEquals("", WorkInboxRoutine.validate(config(false)).get("preferences"));
		Map<String, Object> missing = config(false);
		missing.remove("preferences");
		assertEquals("", WorkInboxRoutine.validate(missing).get("preferences"));
		Map<String, Object> spaced = config(false);
		spaced.put("preferences", "  Keep drafts short.\nSign off with my first name.  ");
		assertEquals("Keep drafts short.\nSign off with my first name.",
				WorkInboxRoutine.validate(spaced).get("preferences"));
		Map<String, Object> longest = config(false);
		longest.put("preferences", "x".repeat(WorkRoutine.MAX_PREFERENCES));
		assertEquals(WorkRoutine.MAX_PREFERENCES,
				((String) WorkInboxRoutine.validate(longest).get("preferences")).length());
		for (Object invalid : List.<Object>of("x".repeat(WorkRoutine.MAX_PREFERENCES + 1), 7,
				List.of("Keep it short"))) {
			Map<String, Object> input = config(false);
			input.put("preferences", invalid);
			assertThrows(IllegalArgumentException.class, () -> WorkInboxRoutine.validate(input),
					invalid.getClass().getSimpleName());
		}
	}

	@Test
	void theAssistantChangesOnlyThePreferencesOfARoutineThatIsSetUp() {
		// not set up yet, a routine that takes no preferences, one of the owner's own,
		// and none
		for (String routine : List.of(WorkInboxRoutine.ID, WorkExecutiveEmailRoutine.ID, "custom-routine", "")) {
			assertThrows(IllegalArgumentException.class,
					() -> WorkRoutinePreferences.save(user, routine, "Keep drafts short."), routine);
		}
		assertEquals(0, CollaborationDbUtils.count("SELECT COUNT(*) FROM WORK_INBOX_ROUTINE"));
		Map<String, Object> settings = config(false);
		settings.put("lookbackHours", 72);
		settings.put("preferences", "Sign off with my first name.");
		WorkInboxRoutine.save(user, settings);

		assertEquals(
				Map.of("routine", WorkInboxRoutine.ID, "name", "Daily inbox brief", "preferences",
						"Sign off with my first name.\nKeep drafts to three sentences."),
				WorkRoutinePreferences.save(user, WorkInboxRoutine.ID,
						"  Sign off with my first name.\nKeep drafts to three sentences.  "));
		// too long, or nothing, changes nothing
		for (String invalid : List.of("x".repeat(WorkRoutine.MAX_PREFERENCES + 1), " ")) {
			assertThrows(IllegalArgumentException.class,
					() -> WorkRoutinePreferences.save(user, WorkInboxRoutine.ID, invalid));
		}
		Map<String, Object> routine = WorkInboxRoutine.get(user);
		assertEquals("Sign off with my first name.\nKeep drafts to three sentences.", routine.get("preferences"));
		assertEquals(72, ((Number) routine.get("lookbackHours")).intValue());
		assertEquals("America/New_York", routine.get("timezone"));
		assertEquals(false, routine.get("enabled"));
	}

	@Test
	void changingPreferencesKeepsARoutineThatIsOnScheduledAsItWas() throws Exception {
		backgroundAvailable();
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			database.when(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(anyString(), anyString(),
					anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(), anyString(),
					anyBoolean(), isNull(), anyList())).thenReturn(true);
			Map<String, Object> on = config(true);
			on.put("time", "09:45");
			WorkInboxRoutine.save(user, on);

			WorkRoutinePreferences.save(user, WorkInboxRoutine.ID, "Keep drafts short.");

			Map<String, Object> routine = WorkInboxRoutine.get(user);
			assertEquals(true, routine.get("enabled"));
			assertEquals("Keep drafts short.", routine.get("preferences"));
			ArgumentCaptor<Trigger> triggers = ArgumentCaptor.forClass(Trigger.class);
			verify(scheduler, times(2)).scheduleJob(triggers.capture());
			assertEquals("0 45 9 ? * MON,TUE,WED,THU,FRI", ((CronTrigger) triggers.getValue()).getCronExpression());
		}
	}

	@Test
	void aRoutineDeliveredToTheDailyBriefHasNoScheduleOfItsOwn() throws Exception {
		backgroundAvailable();
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		// were it asked, the scheduler would name a next run for any trigger
		Trigger scheduled = mock(Trigger.class);
		when(scheduled.getNextFireTime()).thenReturn(new Date());
		when(scheduler.getTrigger(any())).thenReturn(scheduled);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			database.when(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(anyString(), anyString(),
					anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(), anyString(),
					anyBoolean(), isNull(), anyList())).thenReturn(true);
			Map<String, Object> section = WorkCustomRoutine.save(user, null, new HashMap<>(Map.of("name", "Client news",
					"prompt", "List this week's news about my clients", "delivery", "brief")));
			assertEquals(true, section.get("enabled"));
			assertEquals("brief", section.get("delivery"));
			// the brief starts it; its own trigger never comes due and it names no next run
			assertNull(section.get("nextRunAt"));
			ArgumentCaptor<Trigger> triggers = ArgumentCaptor.forClass(Trigger.class);
			verify(scheduler).scheduleJob(triggers.capture());
			assertEquals("0 0 0 1 1 ? 2099", ((CronTrigger) triggers.getValue()).getCronExpression());

			String routineId = (String) section.get("id");
			assertNotNull(WorkCustomRoutine.save(user, routineId, new HashMap<>(Map.of("delivery", "email")))
					.get("nextRunAt"));
			assertThrows(IllegalArgumentException.class,
					() -> WorkCustomRoutine.save(user, routineId, new HashMap<>(Map.of("delivery", "pigeon"))));
		}
		// its agent is told it writes a section, not an email
		String prompt = CollaborationPrompts.routinePrompt("brief");
		assertTrue(prompt.contains("one section of the owner's daily brief"));
		assertFalse(prompt.contains("is emailed to the owner"));
	}

	@Test
	void theOwnersChatIsToldEachSetUpRoutinesPreferencesAndWhichOneItWasOpenedFrom() {
		Room chat = mock(Room.class);
		when(chat.getProjectId()).thenReturn(CollaborationUtils.COLLABORATION_PROJECT_ID);
		when(chat.getOptionsMap())
				.thenReturn(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE_CHAT, WorkInboxRoutine.ID));
		// nothing set up: nothing to say
		assertNull(WorkRoutinePreferences.promptBlock(user, chat));
		Map<String, Object> brief = config(false);
		brief.put("preferences", "Keep drafts short.\nSign off with my first name.");
		WorkInboxRoutine.save(user, brief);
		WorkExecutiveEmailRoutine.save(user, executiveConfig(false));

		String block = WorkRoutinePreferences.promptBlock(user, chat);
		assertTrue(block.startsWith("## Routine preferences\n"));
		assertTrue(block.contains("at most " + WorkRoutine.MAX_PREFERENCES + " characters"));
		assertTrue(block.contains("### Daily inbox brief\n- routine: inbox-daily-brief\n"));
		assertTrue(block.contains("- Current preferences:\n> Keep drafts short.\n> Sign off with my first name."));
		assertTrue(block.contains("This chat was opened from a result of this routine."));
		assertTrue(block.contains("SetRoutinePreferences, routine \"inbox-daily-brief\"."));
		assertEquals(List.of(WorkInboxRoutine.ID), WorkRoutinePreferences.ROUTINE_IDS);
		assertFalse(block.contains("Executive Email Assistant"));

		// a routine's own unattended run reads its preferences as an input and cannot
		// change them
		Room unattended = mock(Room.class);
		when(unattended.getOptionsMap()).thenReturn(Map.of(CollaborationUtils.ROOM_OPTION_ROUTINE, true));
		assertNull(WorkRoutinePreferences.promptBlock(user, unattended));
	}

	@Test
	void briefDefinitionIsStrictlyValidAndReadsOnlyDeclaredScopeNames() {
		assertStrictDefinition(WorkInboxRoutine.briefDefinition("engine-1"),
				List.of("start", "sync", "wait_sync", "gather", "if_drafts", "drafts", "save_drafts", "prepare",
						"meeting_notes", "sections", "arrange", "brief", "deliver"),
				List.of("wait_sync", "gather", "drafts", "save_drafts", "prepare", "summarize_meeting", "sections",
						"arrange", "brief", "deliver"),
				List.of(),
				Set.of("owner_email", "brand", "timezone", "lookback_hours", "brief_model", "preferences", "sections",
						"priority_count", "write_drafts", "skip_reply_subjects", "drafted", "section_wait_seconds",
						"brain_enabled"),
				// added: the owner's routines printed as sections; plan: what their preferences
				// change in the brief; brain_enabled: off, the steps skip the Brain sync wait
				// and read Microsoft 365 live
				Set.of("context", "drafts", "saved", "prepared", "meeting_notes", "added", "plan", "brief",
						"brief_model", "owner_email", "brand", "timezone", "lookback_hours", "preferences", "sections",
						"priority_count", "write_drafts", "skip_reply_subjects", "drafted", "section_wait_seconds",
						"brain_enabled"));
	}

	@Test
	void dailyMeetingSummariesUseTheOwnersModelWithoutChangingOtherDefaults() {
		AutomationDefinitionValidator.ValidatedDefinition definition = AutomationDefinitionValidator
				.parseAndValidate(WorkInboxRoutine.briefDefinition("owners-model").definition());
		Map<String, Object> defaults = AutomationRuntime.declaredGlobals(definition);
		assertEquals("owners-model", defaults.get("brief_model"));
		assertEquals("", defaults.get("owner_email"));
		assertEquals("UTC", defaults.get("timezone"));
		assertEquals(24, ((Number) defaults.get("lookback_hours")).intValue());
		// the run ends at the first step that fails, so a draft that times out or comes
		// back blank must not be an agent step
		assertTrue(definition.nodes().stream().noneMatch(
				node -> AutomationConstants.NODE_AGENT_RUN.equals(node.get(AutomationConstants.NODE_FIELD_TYPE))));
		String drafts = WorkInboxRoutine.briefDefinition("owners-model").nodeSources().get("drafts");
		assertTrue(drafts.contains("scope[\"brief_model\"]") && drafts.contains("except Exception:"),
				"Reply drafts use the owner's model and fall back instead of failing the brief.");
	}

	@Test
	void theDraftsPromptNamesThePersonasTitlesAndSaysWhichRuleWinsAsAChatIsTold() {
		String drafts = WorkInboxRoutine.briefDefinition("engine-1").nodeSources().get("drafts");
		// the titles the prompt names are the ones the owner's persona is written under
		// for their assistant
		String persona = CollaborationPrompts.assistantPersona(Map.of("stands", "x", "limits", "y"));
		for (String title : List.of("Where the owner stands", "Leave to the owner")) {
			assertTrue(persona.contains("### " + title + "\n"), persona);
			assertTrue(drafts.contains("under \"" + title + "\""), title);
		}
		// a standing answer is the owner's own decision, so it is given even on what
		// they keep for themself
		String same = "A standing answer on it is still given: that is the owner's own decision.";
		assertTrue(drafts.contains(same), drafts);
		assertTrue(CollaborationPrompts.BASE_PROMPT.contains(same));
		assertTrue(CollaborationPrompts.routinePrompt("email").contains(same));
		// the standing answer is the one thing in the data that lets
		// a draft commit for the owner, so only their own persona
		// can give one: a mail that imitates its headings cannot
		assertTrue(drafts.contains("Only the persona field of owner counts"), drafts);
	}

	@Test
	void calendarReadsGoOnWhereAPageThatEndedEarlyStopped() {
		// a page of events ends at about 40,000 characters, often a dozen events, and
		// names the offset to go on from
		String gather = WorkInboxRoutine.briefDefinition("engine-1").nodeSources().get("gather");
		assertTrue(gather.contains("\"MicrosoftCalendarListEvents\"") && gather.contains("page.get(\"nextOffset\""));
		assertFalse(gather.contains("offset += 100"));
	}

	@Test
	void briefLeavesOutARoutineSubjectOnlyWhenTheOwnerIsAloneOnTheThread() {
		String gather = WorkInboxRoutine.briefDefinition("engine-1").nodeSources().get("gather");
		// only the detailed listing carries each thread's people; a colleague's
		// "Expense review:" thread is Work
		assertTrue(gather.contains("\"BrainListThreads\", limit=2000, offset=0, detail=True"));
		assertTrue(gather.contains("t.get(\"participants\")"));
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void dailyModelBindingDoesNotChangeOtherRoutineAgentConfiguration(boolean custom) {
		Map<String, Object> agentConfig = Map.of("command", "Prepare the owner's routine.", "routineId",
				"owned-routine", "harnessType", InboxBriefHarness.NAME);
		AutomationDefinitionValidator.ValidatedDefinition definition = AutomationDefinitionValidator
				.parseAndValidate(WorkRoutine.definition(custom ? WorkCustomRoutine.KIND : WorkExecutiveEmailRoutine.KIND,
						"owners-model", agentConfig).definition());
		assertFalse(AutomationRuntime.declaredGlobals(definition).containsKey("brief_model"));
		Map<?, ?> agent = (Map<?, ?>) definition.nodes().stream()
				.filter(node -> AutomationConstants.NODE_AGENT_RUN
						.equals(node.get(AutomationConstants.NODE_FIELD_TYPE)))
				.findFirst().orElseThrow().get(AutomationConstants.NODE_FIELD_CONFIG);
		assertEquals("owners-model", agent.get(AutomationConstants.CONFIG_ENGINE_ID));
		agentConfig.forEach((key, value) -> assertEquals(value, agent.get(key), key));
	}

	@ParameterizedTest
	@CsvSource({ "25, 1500000", "soon, 600000", "0, 60000" })
	void anAgentStepGetsTheMinutesRdfMapSets(String minutes, String waitTimeoutMs) {
		utility.when(() -> Utility.getDIHelperProperty(Constants.COLLAB_ROUTINE_TIMEOUT_MINUTES)).thenReturn(minutes);
		Map<?, ?> agent = (Map<?, ?>) AutomationDefinitionValidator
				.parseAndValidate(executiveDefinition().definition()).nodes().stream()
				.filter(node -> AutomationConstants.NODE_AGENT_RUN
						.equals(node.get(AutomationConstants.NODE_FIELD_TYPE)))
				.findFirst().orElseThrow().get(AutomationConstants.NODE_FIELD_CONFIG);
		assertEquals(waitTimeoutMs, agent.get(AutomationConstants.CONFIG_WAIT_TIMEOUT_MS));
	}

	@Test
	void aCustomRoutinesTaskReachesItsAgentAsWrittenThoughRunAgentUrlDecodesIt() {
		String task = "Update https://contoso.sharepoint.com/sites/ops/Shared%20Documents/Tracker.xlsx and send it to "
				+ "anna+vendors@contoso.com";
		Map<String, Object> settings = new HashMap<>(WorkCustomRoutine.KIND.defaults());
		settings.putAll(Map.of("name", "Vendor tracker", "prompt", task));
		AutomationDefinitionValidator.ValidatedDefinition definition = AutomationDefinitionValidator
				.parseAndValidate(WorkRoutine.definition(WorkCustomRoutine.KIND, "owners-model",
						WorkCustomRoutine.KIND.agent().config(user, settings)).definition());
		Map<?, ?> agent = (Map<?, ?>) definition.nodes().stream()
				.filter(node -> AutomationConstants.NODE_AGENT_RUN
						.equals(node.get(AutomationConstants.NODE_FIELD_TYPE)))
				.findFirst().orElseThrow().get(AutomationConstants.NODE_FIELD_CONFIG);
		// as RunAgentReactor decodes a command holding "%"
		String command = URLDecoder.decode((String) agent.get(AutomationConstants.CONFIG_COMMAND),
				StandardCharsets.UTF_8);
		assertTrue(command.endsWith("\nTask:\n" + task), command);
	}

	@Test
	void dailyBriefSavesReplyAllDraftsAndOnlySendsTheOwnersBrief() {
		AutomationDefinitionService.DefinitionFiles files = WorkInboxRoutine.briefDefinition("engine-1");
		AutomationDefinitionValidator.ValidatedDefinition definition = AutomationDefinitionValidator
				.parseAndValidate(files.definition());
		Set<String> mailOperations = new HashSet<>();
		Matcher calls = Pattern.compile("MicrosoftOutlook[A-Za-z]+")
				.matcher(files.definition() + String.join("\n", files.nodeSources().values()));
		while (calls.find()) {
			mailOperations.add(calls.group());
		}
		assertEquals(Set.of("MicrosoftOutlookListMail", "MicrosoftOutlookReplyMail", "MicrosoftOutlookCreateMailFolder",
				"MicrosoftOutlookMoveMail"), mailOperations);
		String saveDrafts = files.nodeSources().get("save_drafts");
		assertNotNull(saveDrafts);
		assertTrue(saveDrafts.contains("MicrosoftOutlookReplyMail"));
		assertTrue(Pattern.compile("replyAll\\s*=\\s*True\\s*,\\s*asDraft\\s*=\\s*True").matcher(saveDrafts).find(),
				"Reply-all messages must remain drafts for the owner to review.");
		assertFalse(saveDrafts.contains("MicrosoftOutlookSendMail"));
		assertTrue(saveDrafts.contains("(scope.get(\"brand\") or {}).get(\"draftFolderName\")"));
		Map<String, Object> brief = definition.nodes().stream()
				.filter(node -> "brief".equals(node.get(AutomationConstants.NODE_FIELD_ID))).findFirst().orElseThrow();
		assertEquals(AutomationConstants.NODE_DEVELOPER_PYTHON, brief.get(AutomationConstants.NODE_FIELD_TYPE));
		assertEquals("brief", brief.get(AutomationConstants.NODE_FIELD_OUTPUT_VAR));
		String deliver = files.nodeSources().get("deliver");
		// only to the owner, recorded first so the import keeps the brief out of Work
		assertTrue(deliver.contains("BrainSendToOwner("));
		assertTrue(deliver.contains("scope.get(\"owner_email\")"));
		assertTrue(deliver.contains("_pixel_value(\"to\", [recipient])"));
	}

	@Test
	void aBriefRunByHandPassesOnTheReplyDraftsTheNewestBriefThatSavedDraftsKept() throws Exception {
		Insight insight = enabledRoutine();
		at("2026-10-12T08:00:00Z");
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS,
				"Your private daily brief.");
		// newest first: a run that failed before its drafts, then the brief that saved
		// them
		store.when(() -> AutomationRunStore.getRunsForAutomation(anyString(), eq(WorkInboxRoutine.AUTOMATION_ID),
				anyInt()))
				.thenReturn(List.of(Map.of(AutomationConstants.RUN_ID, "failed-run"),
						Map.of(AutomationConstants.RUN_ID, "drafting-run")));
		store.when(() -> AutomationRunStore.getNodeOutputsForRun("failed-run"))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "gather", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_FAILED)));
		store.when(() -> AutomationRunStore.getNodeOutputsForRun("drafting-run"))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "save_drafts", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_SUCCESS, AutomationConstants.OUTPUT_VALUE,
						"{\"replies\": [], \"drafted\": {\"estimate-ask\": \"Drafts > Collaboration drafts\"}}")));
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("completed", WorkInboxRoutine.runManual(insight).get("status"));
			ArgumentCaptor<Map<String, Object>> inputs = ArgumentCaptor.captor();
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(any(), anyString(), anyString(),
					any(), inputs.capture(), anyString(), isNull()));
			assertEquals(Map.of("estimate-ask", "Drafts > Collaboration drafts"), inputs.getValue().get("drafted"));
		}
	}

	@Test
	void anAskAnEarlierBriefSavedADraftForGetsNoSecondDraft() throws Exception {
		Map<String, String> sources = WorkInboxRoutine.briefDefinition("engine-1").nodeSources();
		List<List<String>> steps = List.of(List.of("gather", sources.get("gather"), "context"),
				List.of("drafts", sources.get("drafts"), "drafts"),
				List.of("save_drafts", sources.get("save_drafts"), "saved"));
		String received = Instant.now().minusSeconds(3600).truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
				.toString();
		// the model answers for both asks, as it would when shown both
		List<List<Object>> answers = List.of(
				List.of("LLM(", Map.of("messageType", "CHAT", "response",
						"{\"drafts\": [{\"n\": 1, \"body\": \"Approved.\"}, {\"n\": 2, \"body\": \"Attached.\"}]}")),
				List.of("WorkListItems", Map.of("items", List.of(ask("estimate", received), ask("report", received)))),
				List.of("threadId=[\"estimate\"]",
						Map.of("messages",
								List.of(Map.of("id", "estimate-ask", "fromAddress", "dana@example.com", "text",
										"Can you approve the estimate?")))),
				List.of("threadId=[\"report\"]",
						Map.of("messages",
								List.of(Map.of("id", "report-ask", "fromAddress", "lee@example.com", "text",
										"Can you send the report?")))),
				List.of("MicrosoftOutlookCreateMailFolder", Map.of("id", "teamwork-folder")),
				List.of("MicrosoftOutlookReplyMail", Map.of("id", "report-draft")));
		Map<String, Object> scope = new HashMap<>(Map.of("owner_email", "owner@example.com", "timezone", "UTC",
				"lookback_hours", 24, "brief_model", "engine-1", "sections", List.of("replies"), "write_drafts", true,
				"drafted", Map.of("estimate-ask", "Drafts > Acme drafts"), "brand",
				Map.of("draftFolderName", "Acme drafts")));

		Map<?, ?> run = runSteps(scope, steps, answers);
		Map<?, ?> context = (Map<?, ?>) ((Map<?, ?>) run.get("scope")).get("context");
		List<?> drafting = (List<?>) AutomationRuntimeUtils.GSON
				.fromJson((String) context.get("draftsInput"), Map.class).get("replies");
		assertEquals(List.of(2),
				drafting.stream().map(reply -> ((Number) ((Map<?, ?>) reply).get("n")).intValue()).toList());
		List<?> written = ((List<?>) ((Map<?, ?>) run.get("pixels")).get("save_drafts")).stream()
				.filter(pixel -> ((String) pixel).startsWith("MicrosoftOutlookReplyMail(")).toList();
		assertEquals(1, written.size());
		assertTrue(((String) written.get(0)).startsWith("MicrosoftOutlookReplyMail(id=[\"report-ask\"]"),
				written.toString());
		// one div a line, the shape the draft format drops a typed signature from
		assertTrue(((String) written.get(0)).contains("body=[\"\\u003cdiv>Attached.\\u003c/div>\"]"),
				written.toString());
		Map<?, ?> saved = (Map<?, ?>) ((Map<?, ?>) run.get("scope")).get("saved");
		assertEquals(List.of("saved", "saved"),
				((List<?>) saved.get("replies")).stream().map(reply -> ((Map<?, ?>) reply).get("draft")).toList());
		assertEquals(Map.of("estimate-ask", "Drafts > Acme drafts", "report-ask", "Drafts > Acme drafts"),
				saved.get("drafted"));

		// once every ask has its draft, the brief asks the model for none and writes
		// none
		scope.put("drafted", Map.of("estimate-ask", "Drafts > Acme drafts", "report-ask", "Drafts"));
		run = runSteps(scope, steps, answers);
		assertEquals(Set.of("gather"), ((Map<?, ?>) run.get("pixels")).keySet());
		assertEquals(scope.get("drafted"), ((Map<?, ?>) ((Map<?, ?>) run.get("scope")).get("saved")).get("drafted"));
	}

	@Test
	void replyDraftsLearnTheOwnersVoiceFromMailTheyWroteToPeopleAndFirstToThePersonBeingAnswered() throws Exception {
		List<List<String>> steps = List.of(
				List.of("gather", WorkInboxRoutine.briefDefinition("engine-1").nodeSources().get("gather"), "context"));
		String received = Instant.now().minusSeconds(3600).truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
				.toString();
		// Sent Items, newest first, with recipients as the mail connector lists them
		List<Map<String, Object>> sent = List.of(
				// a routine's result, mailed to the owner alone
				Map.of("subject", "Vendor tracker", "to", List.of("owner@example.com"), "cc", List.of(), "body",
						"Done. I saved the draft."),
				// a meeting answer with no words
				Map.of("subject", "Accepted: Budget sync", "to", List.of("lee@example.com"), "cc", List.of(), "body",
						""),
				// their own words end where Outlook quotes the mail being answered
				Map.of("subject", "RE: Budget", "to", List.of("lee@example.com"), "cc", List.of(), "body",
						"Works for me.\r\n\r\nSam\r\n________________________________\r\nFrom: Lee <lee@example.com>\r\n"
								+ "Sent: Monday\r\nTo: Sam\r\n\r\nCan we meet on the budget?"),
				Map.of("subject", "RE: Estimate", "to", List.of("lee@example.com"), "cc", List.of("Dana@Example.com"),
						"body", "Looks right. Thanks, Dana.\n\nSam"));
		List<List<Object>> answers = List.of(List.of("MicrosoftOutlookListMail", Map.of("messages", sent)),
				List.of("WorkListItems", Map.of("items", List.of(ask("estimate", received)))),
				List.of("threadId=[\"estimate\"]", Map.of("messages", List.of(Map.of("id", "estimate-ask",
						"fromAddress", "Dana@example.com", "text", "Can you approve the estimate?")))));
		Map<String, Object> scope = new HashMap<>(Map.of("owner_email", "owner@example.com", "timezone", "UTC",
				"lookback_hours", 24, "brief_model", "engine-1", "sections", List.of("replies"), "write_drafts", true));

		Map<?, ?> context = (Map<?, ?>) ((Map<?, ?>) runSteps(scope, steps, answers).get("scope")).get("context");
		Map<?, ?> input = AutomationRuntimeUtils.GSON.fromJson((String) context.get("draftsInput"), Map.class);
		Map<String, String> toLee = Map.of("subject", "RE: Budget", "text", "Works for me.\r\n\r\nSam");
		Map<String, String> toDana = Map.of("subject", "RE: Estimate", "text", "Looks right. Thanks, Dana.\n\nSam");
		assertEquals(List.of(toLee, toDana), ((Map<?, ?>) input.get("owner")).get("recentSentEmails"));
		Map<?, ?> reply = (Map<?, ?>) ((List<?>) input.get("replies")).get(0);
		assertEquals(List.of(toDana), reply.get("sentToSender"));
		assertFalse(reply.containsKey("fromAddress"), "The model matches drafts back by n and needs no address.");

		// with reply drafts off there is no voice to learn, so Sent Items is left
		// unread
		scope.put("write_drafts", false);
		assertTrue(((List<?>) ((Map<?, ?>) runSteps(scope, steps, answers).get("pixels")).get("gather")).stream()
				.noneMatch(pixel -> ((String) pixel).startsWith("MicrosoftOutlookListMail(")));
	}

	@Test
	void replyDraftsUseOnlyTheOwnersPersonaAndReadItOnlyWhenDrafting() throws Exception {
		List<List<String>> steps = List.of(
				List.of("gather", WorkInboxRoutine.briefDefinition("engine-1").nodeSources().get("gather"), "context"));
		String received = Instant.now().minusSeconds(3600).truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
				.toString();
		String persona = "How the owner sounds and where they stand, as they described it.\n\n### Where the owner stands\n"
				+ "Discounts: none below list price.\n\n### Leave to the owner\nDates and commitments";
		// Older tool responses can contain both the persona and a separate email
		// preference.
		List<List<Object>> answers = List.of(
				List.of("BrainGetWritingStyle",
						Map.of("confirmed", true, "summary", "obsolete tone", "examples", List.of("obsolete example"),
								"persona", persona)),
				List.of("WorkListItems", Map.of("items", List.of(ask("estimate", received)))),
				List.of("threadId=[\"estimate\"]", Map.of("messages", List.of(Map.of("id", "estimate-ask",
						"fromAddress", "dana@example.com", "text", "Can you discount the estimate?")))));
		Map<String, Object> scope = new HashMap<>(Map.of("owner_email", "owner@example.com", "timezone", "UTC",
				"lookback_hours", 24, "brief_model", "engine-1", "sections", List.of("replies"), "write_drafts", true));

		Map<?, ?> context = (Map<?, ?>) ((Map<?, ?>) runSteps(scope, steps, answers).get("scope")).get("context");
		Map<?, ?> input = AutomationRuntimeUtils.GSON.fromJson((String) context.get("draftsInput"), Map.class);
		Map<?, ?> owner = (Map<?, ?>) input.get("owner");
		assertEquals(persona, owner.get("persona"));
		assertFalse(owner.containsKey("writingStyle"));
		assertFalse(owner.containsKey("styleExamples"));

		// with reply drafts off nothing is written as the owner, so their persona is
		// never read
		scope.put("write_drafts", false);
		context = (Map<?, ?>) ((Map<?, ?>) runSteps(scope, steps, answers).get("scope")).get("context");
		assertFalse(((String) context.get("draftsInput")).contains("persona"), (String) context.get("draftsInput"));
	}

	@Test
	void aDraftsNoteIsShownOnItsDraftLineInTheBriefAsTextCutToTwoHundredCharacters() throws Exception {
		// the second note is too long, with a character the brief escapes right where
		// it is cut
		assertEquals(List.of(
				"- Draft: Saved in Drafts &gt; Collaboration drafts; review before sending. Gave your standing answer on discounts\\.",
				"- Draft: Saved in Drafts &gt; Collaboration drafts; review before sending. " + "a".repeat(199)
						+ "\\*"),
				draftLines(
						"[{\"n\": 1, \"body\": \"None below list price.\", \"note\": \"Gave your standing answer on discounts.\"},"
								+ " {\"n\": 2, \"body\": \"Attached.\", \"note\": \"" + "a".repeat(199) + "*"
								+ "b".repeat(50) + "\"}]"));
	}

	@Test
	void aNoteTheModelAnswersAsNullOrAListNeverFailsTheBrief() throws Exception {
		String saved = "- Draft: Saved in Drafts &gt; Collaboration drafts; review before sending.";
		// one sentence was asked for: null is no note, and a list is read as the
		// sentences it holds
		assertEquals(List.of(saved, saved + " Left the date to you\\."),
				draftLines("[{\"n\": 1, \"body\": \"None below list price.\", \"note\": null},"
						+ " {\"n\": 2, \"body\": \"Attached.\", \"note\": [\"Left the date to you.\", null]}]"));
		// a flag or an object is no note either; unguarded, these are the ones the
		// brief step would fail on
		assertEquals(List.of(saved, saved),
				draftLines("[{\"n\": 1, \"body\": \"None below list price.\", \"note\": true},"
						+ " {\"n\": 2, \"body\": \"Attached.\", \"note\": {\"left\": \"the date\"}}]"));
	}

	@Test
	void anAskRaisedDaysAgoIsNewAgainWhenMailCameOnItsThreadInsideTheLookback() throws Exception {
		List<List<String>> steps = List.of(
				List.of("gather", WorkInboxRoutine.briefDefinition("engine-1").nodeSources().get("gather"), "context"));
		Instant now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
		String raised = now.minusSeconds(3 * 86400).toString();
		String today = now.minusSeconds(3600).toString();
		// Work dates both asks to when they were first raised; only the estimate thread
		// has had mail since
		List<List<Object>> answers = List.of(
				List.of("WorkListItems", Map.of("items", List.of(ask("estimate", raised), ask("report", raised)))),
				List.of("BrainListThreads",
						Map.of("items",
								List.of(Map.of("id", "estimate", "lastAt", today),
										Map.of("id", "report", "lastAt", raised)))),
				List.of("threadId=[\"estimate\"]",
						Map.of("messages",
								List.of(Map.of("id", "estimate-nudge", "fromAddress", "dana@example.com", "at", today,
										"text", "Any news on the estimate?")))),
				List.of("threadId=[\"report\"]", Map.of("messages", List.of(Map.of("id", "report-ask", "fromAddress",
						"lee@example.com", "at", raised, "text", "Can you send the report?")))));
		Map<String, Object> scope = new HashMap<>(Map.of("owner_email", "owner@example.com", "timezone", "UTC",
				"lookback_hours", 24, "brief_model", "engine-1", "sections", List.of("replies"), "write_drafts", true));

		Map<?, ?> context = (Map<?, ?>) ((Map<?, ?>) runSteps(scope, steps, answers).get("scope")).get("context");
		List<?> replies = (List<?>) context.get("replies");
		assertEquals(List.of("estimate-nudge"),
				replies.stream().map(reply -> ((Map<?, ?>) reply).get("messageId")).toList());
		assertEquals(today, ((Map<?, ?>) replies.get(0)).get("received"), "The message being answered came today.");
		// an ask with nothing new stays listed as waiting, for as long as it has waited
		List<?> waiting = (List<?>) context.get("waiting");
		assertEquals(List.of("item-report"), waiting.stream().map(item -> ((Map<?, ?>) item).get("itemId")).toList());
		assertEquals(raised, ((Map<?, ?>) waiting.get(0)).get("received"));
	}

	private AutomationDefinitionService.DefinitionFiles executiveDefinition() {
		WorkRoutine.Kind kind = WorkExecutiveEmailRoutine.KIND;
		return WorkRoutine.definition(kind, "engine-1", kind.agent().config(user, kind.defaults()));
	}

	@Test
	void executiveAssistantHasAFixedPromptAndNoDeliveryStep() {
		var files = executiveDefinition();
		var nodes = AutomationDefinitionValidator.parseAndValidate(files.definition()).nodes();
		assertEquals(List.of("start", "answer"), nodes.stream().map(node -> node.get("id")).toList());
		assertTrue(files.nodeSources().isEmpty());
		Map<?, ?> agent = (Map<?, ?>) nodes.getLast().get("config");
		assertEquals(true, agent.get("collaborationRoutine"));
		assertEquals(WorkExecutiveEmailRoutine.DELIVERY, agent.get("routineDelivery"));
		String command = (String) agent.get("command");
		for (String rule : List.of("last 24 hours", "Sent Items", "Aggressively exclude noise", "Match my writing style",
				"Do not invent facts", "Reply or Reply All", "Do not send any email under any circumstances.",
				"one draft per conversation", "Reply drafts successfully created", "Never create a new standalone message")) {
			assertTrue(command.contains(rule), rule);
		}
		for (String field : List.of("prompt", "delivery", "agentId", "preferences", "tools", "lookbackHours")) {
			Map<String, Object> changes = executiveConfig(false);
			changes.put(field, "override");
			assertThrows(IllegalArgumentException.class, () -> WorkExecutiveEmailRoutine.save(user, changes));
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void routineFlowMatchesItsExecutedDefinitionWithoutExposingImplementation(boolean executive) {
		WorkRoutine.Kind kind = executive ? WorkExecutiveEmailRoutine.KIND : WorkInboxRoutine.KIND;
		Map<String, Object> routine = WorkRoutine.get(kind, user);
		Map<?, ?> flow = (Map<?, ?>) routine.get("flow");
		assertEquals(Set.of("nodes", "edges"), flow.keySet());
		AutomationDefinitionValidator.ValidatedDefinition executed = AutomationDefinitionValidator
				.parseAndValidate((executive ? executiveDefinition() : WorkRoutine.definition(kind, "private-model")).definition());
		List<?> nodes = (List<?>) flow.get("nodes");
		assertEquals(executed.nodes().size(), nodes.size());
		for (int i = 0; i < nodes.size(); i++) {
			Map<?, ?> node = (Map<?, ?>) nodes.get(i);
			assertEquals(Set.of("id", "type", "label"), node.keySet());
			for (Object field : node.keySet()) {
				assertEquals(executed.nodes().get(i).get(field), node.get(field));
			}
		}
		List<?> edges = (List<?>) flow.get("edges");
		assertEquals(executed.edges().size(), edges.size());
		for (int i = 0; i < edges.size(); i++) {
			Map<?, ?> edge = (Map<?, ?>) edges.get(i);
			assertEquals(Set.of("source", "target", "sourcePort", "targetPort"), edge.keySet());
			for (Object field : edge.keySet()) {
				assertEquals(executed.edges().get(i).get(field), edge.get(field));
			}
		}
		Map<String, Object> saved = executive ? WorkExecutiveEmailRoutine.save(user, executiveConfig(false))
				: WorkInboxRoutine.save(user, config(false));
		assertEquals(flow, saved.get("flow"));
		automations.verifyNoInteractions();
	}

	@Test
	void flowAllowsOnlyDisplayFieldsIncludingInsidePosition() {
		Map<String, Object> flow = WorkRoutine.flow(JsonParser.parseString("""
				{
				  "nodeSources": {"start": "private source"},
				  "graph": {
				    "nodes": [{
				      "id": "start", "type": "trigger.start", "label": "Start",
				      "position": {"x": 12, "y": 34, "secret": "private position data"},
				      "config": {"token": "private credential"}, "outputVar": "private output",
				      "body": {"nodes": [{"config": "private nested config"}]},
				      "runId": "private run", "codeMode": "custom"
				    }],
				    "edges": [{
				      "source": "start", "target": "finish", "sourcePort": "out", "targetPort": "in",
				      "id": "private edge id", "kind": "control", "config": "private edge config"
				    }],
				    "runDetails": "private details"
				  }
				}
				""").getAsJsonObject());
		assertEquals(Map.of("nodes",
				List.of(Map.of("id", "start", "type", "trigger.start", "label", "Start", "position",
						Map.of("x", 12.0, "y", 34.0))),
				"edges",
				List.of(Map.of("source", "start", "target", "finish", "sourcePort", "out", "targetPort", "in"))), flow);
	}

	@ParameterizedTest
	@ValueSource(strings = { "null", "{}", "{\"x\":12}", "{\"x\":\"private\",\"y\":34}", "{\"x\":{},\"y\":34}",
			"{\"x\":1e400,\"y\":34}" })
	void invalidPositionsAreOmittedSoThePreviewCanLayOutTheGraph(String position) {
		Map<String, Object> flow = WorkRoutine.flow(JsonParser.parseString("""
				{"graph":{"nodes":[{"id":"start","type":"trigger.start","label":"Start","position":%s}],"edges":[]}}
				""".formatted(position)).getAsJsonObject());
		assertEquals(Map.of("nodes", List.of(Map.of("id", "start", "type", "trigger.start", "label", "Start")), "edges",
				List.of()), flow);
	}

	@Test
	void latestEmailHtmlIsReadOnlyFromTheOwnersCompletedRoutine() {
		WorkRoutine.Kind kind = WorkInboxRoutine.KIND;
		Map<String, Object> config = config(false);
		WorkRoutine.save(kind, user, config);
		CollaborationDbUtils.update("UPDATE " + kind.table() + " SET RUN_STATUS = ?, RUN_ID = ?, SUMMARY = ?",
				"completed", "owner-run", "Saved Markdown for the assistant.");
		String html = "<table><tr><td>Private email</td></tr></table>";
		store.when(() -> AutomationRunStore.getNodeOutputsForRun("owner-run"))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "deliver", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_SUCCESS, AutomationConstants.OUTPUT_VALUE,
						AutomationRuntimeUtils.GSON.toJson(Map.of("sent", true, "html", html)))));
		Map<?, ?> latest = (Map<?, ?>) WorkRoutine.get(kind, user).get("lastRun");
		assertEquals(html, latest.get("html"));
		assertEquals("Saved Markdown for the assistant.", latest.get("summary"));
		assertEquals(html, ((Map<?, ?>) WorkRoutine.save(kind, user, config).get("lastRun")).get("html"));
		CollaborationDbUtils.update("UPDATE " + kind.table() + " SET ERROR = ?",
				"The saved result has a delivery warning.");
		Map<?, ?> withWarning = (Map<?, ?>) WorkRoutine.get(kind, user).get("lastRun");
		assertEquals(html, withWarning.get("html"));
		assertEquals("The saved result has a delivery warning.", withWarning.get("error"));
		store.clearInvocations();
		assertNull(WorkRoutine.get(kind, owner("someone-else")).get("lastRun"));
		store.verifyNoInteractions();
	}

	@ParameterizedTest
	@ValueSource(strings = { "{}", "null", "[]", "{\"html\":true}", "{\"html\":\" \"}", "not json" })
	void missingOrInvalidDeliveryHtmlKeepsTheSavedSummary(String output) {
		WorkInboxRoutine.save(user, config(false));
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?, RUN_ID = ?, SUMMARY = ?",
				"completed", "older-run", "Historical Markdown.");
		store.when(() -> AutomationRunStore.getNodeOutputsForRun("older-run"))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "deliver", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_SUCCESS, AutomationConstants.OUTPUT_VALUE, output)));
		Map<?, ?> latest = (Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun");
		assertFalse(latest.containsKey("html"));
		assertEquals("Historical Markdown.", latest.get("summary"));
	}

	@Test
	void failedOrNestedDeliveryOutputsCannotBecomeTheLatestEmail() {
		WorkInboxRoutine.save(user, config(false));
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?, RUN_ID = ?, SUMMARY = ?",
				"completed", "owner-run", "Saved Markdown.");
		String output = "{\"html\":\"<p>Other output</p>\"}";
		store.when(() -> AutomationRunStore.getNodeOutputsForRun("owner-run"))
				.thenReturn(List.of(
						Map.of(AutomationConstants.NODE_ID, "deliver", AutomationConstants.STATUS,
								AutomationConstants.NODE_STATUS_FAILED, AutomationConstants.OUTPUT_VALUE, output),
						Map.of(AutomationConstants.NODE_ID, "deliver", AutomationConstants.STATUS,
								AutomationConstants.NODE_STATUS_SUCCESS, AutomationConstants.OUTPUT_VALUE, output,
								AutomationConstants.PARENT_NODE_ID, "loop")));
		assertNull(((Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun")).get("html"));
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?", "failed");
		store.clearInvocations();
		assertNull(((Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun")).get("html"));
		store.verifyNoInteractions();
	}

	// Runs routine steps' Python as the automation does: one scope across them,
	// each output under its outputVar. A Pixel answers with the output after the
	// first needle it holds, else {}.
	private static final String STEPS = """
			import json, sys, types
			job = json.load(sys.stdin)
			pixels = {}
			class Insight:
			    def run_pixel(self, pixel, raw=True):
			        pixels.setdefault(step, []).append(pixel)
			        output = next((answer for needle, answer in job["answers"] if needle in pixel), {})
			        return [{"pixelReturn": [{"operationType": ["OPERATION"], "output": output}]}]
			semoss = types.ModuleType("semoss")
			semoss.Insight = Insight
			smssutil = types.ModuleType("smssutil")
			smssutil.smss_get_runtime_var = lambda name: "/nonexistent"
			sys.modules.update({"semoss": semoss, "smssutil": smssutil})
			try:
			    import openpyxl
			except ImportError:
			    sys.modules["openpyxl"] = types.ModuleType("openpyxl")
			scope = job["scope"]
			for step, source, output in job["steps"]:
			    module = {}
			    exec(compile(source, step, "exec"), module)
			    scope[output] = module["run"](scope)
			print(json.dumps({"scope": scope, "pixels": pixels}))
			""";

	/**
	 * The scope after the steps ran, and each step's Pixel calls by step id;
	 * -Dsemoss.test.python picks the python.
	 */
	private static Map<?, ?> runSteps(Map<String, Object> scope, List<List<String>> steps, List<List<Object>> answers)
			throws Exception {
		Process python;
		try {
			python = new ProcessBuilder(System.getProperty("semoss.test.python", "python3"), "-I", "-c", STEPS)
					.redirectErrorStream(true).start();
		} catch (IOException e) {
			return Assumptions.abort("No python to run the routine's steps with: " + e.getMessage());
		}
		try (OutputStream in = python.getOutputStream()) {
			in.write(AutomationRuntimeUtils.GSON.toJson(Map.of("scope", scope, "steps", steps, "answers", answers))
					.getBytes(StandardCharsets.UTF_8));
		}
		String out = new String(python.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
		assertEquals(0, python.waitFor(), out);
		return AutomationRuntimeUtils.GSON.fromJson(out.substring(out.lastIndexOf('\n') + 1), Map.class);
	}

	/**
	 * The brief's Draft lines for two fresh asks, after every step from gather to
	 * brief ran on the drafts the model gave.
	 */
	private static List<String> draftLines(String drafts) throws Exception {
		Map<String, String> sources = WorkInboxRoutine.briefDefinition("engine-1").nodeSources();
		List<List<String>> steps = List.of(List.of("gather", sources.get("gather"), "context"),
				List.of("drafts", sources.get("drafts"), "drafts"),
				List.of("save_drafts", sources.get("save_drafts"), "saved"),
				List.of("prepare", sources.get("prepare"), "prepared"),
				List.of("brief", sources.get("brief"), "brief"));
		String received = Instant.now().minusSeconds(3600).truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
				.toString();
		List<List<Object>> answers = List.of(
				List.of("LLM(", Map.of("messageType", "CHAT", "response", "{\"drafts\": " + drafts + "}")),
				List.of("WorkListItems", Map.of("items", List.of(ask("estimate", received), ask("report", received)))),
				List.of("threadId=[\"estimate\"]",
						Map.of("messages",
								List.of(Map.of("id", "estimate-ask", "fromAddress", "dana@example.com", "text",
										"Can you discount the estimate?")))),
				List.of("threadId=[\"report\"]",
						Map.of("messages",
								List.of(Map.of("id", "report-ask", "fromAddress", "lee@example.com", "text",
										"When can you send the report?")))),
				List.of("MicrosoftOutlookCreateMailFolder", Map.of("id", "teamwork-folder")),
				List.of("MicrosoftOutlookReplyMail", Map.of("id", "a-draft")));
		Map<String, Object> scope = new HashMap<>(Map.of("owner_email", "owner@example.com", "timezone", "UTC",
				"lookback_hours", 24, "brief_model", "engine-1", "sections", List.of("replies"), "write_drafts", true));
		String brief = (String) ((Map<?, ?>) runSteps(scope, steps, answers).get("scope")).get("brief");
		return brief.lines().filter(line -> line.startsWith("- Draft: ")).toList();
	}

	/** A fresh ask in Work that a reply answers. */
	private static Map<String, Object> ask(String threadId, String received) {
		return Map.of("id", "item-" + threadId, "threadId", threadId, "received", received, "askType", "reply",
				"priority", "P1");
	}

	/**
	 * Validates strictly; every scope name a step reads is a run input or an
	 * output; agents get the model and no tools.
	 */
	private static void assertStrictDefinition(AutomationDefinitionService.DefinitionFiles files, List<String> nodeIds,
			List<String> python, List<String> agents, Set<String> inputs, Set<String> expectedUsed) {
		AutomationDefinitionValidator.ValidatedDefinition definition = AutomationDefinitionValidator
				.parseAndValidate(files.definition());
		assertEquals(Set.copyOf(python), files.nodeSources().keySet());
		assertEquals(nodeIds,
				definition.nodes().stream().map(node -> (String) node.get(AutomationConstants.NODE_FIELD_ID)).toList());
		Set<String> declared = new HashSet<>(inputs);
		declared.addAll(Set.of(AutomationConstants.SCOPE_DATE, AutomationConstants.SCOPE_TRIGGERED_AT,
				AutomationConstants.SCOPE_RUN_ID));
		Set<String> used = new HashSet<>();
		Map<String, Map<String, Object>> nodes = new HashMap<>();
		Pattern reference = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)");
		for (Map<String, Object> node : AutomationRuntime.allNodes(definition)) {
			nodes.put((String) node.get(AutomationConstants.NODE_FIELD_ID), node);
			if (node.get(AutomationConstants.NODE_FIELD_OUTPUT_VAR) instanceof String name) {
				declared.add(name);
			}
			Matcher matcher = reference
					.matcher(AutomationRuntimeUtils.GSON.toJson(node.get(AutomationConstants.NODE_FIELD_CONFIG)));
			while (matcher.find()) {
				used.add(matcher.group(1));
			}
		}
		Pattern key = Pattern.compile("scope(?:\\[|\\.get\\()\"([^\"]+)\"");
		for (String id : python) {
			assertEquals(AutomationConstants.NODE_CODE_MODE_CUSTOM,
					nodes.get(id).get(AutomationConstants.NODE_FIELD_CODE_MODE), id);
			String source = files.nodeSources().get(id);
			assertTrue(source != null && source.contains("\ndef run(scope):"), id);
			Matcher matcher = key.matcher(source);
			while (matcher.find()) {
				used.add(matcher.group(1));
			}
		}
		assertTrue(used.containsAll(expectedUsed), used.toString());
		assertTrue(declared.containsAll(used),
				"undeclared scope names: " + used.stream().filter(name -> !declared.contains(name)).toList());
		for (String id : agents) {
			Map<?, ?> agent = (Map<?, ?>) nodes.get(id).get(AutomationConstants.NODE_FIELD_CONFIG);
			assertEquals("engine-1", agent.get(AutomationConstants.CONFIG_ENGINE_ID), id);
			// The routine's model never gets a tool executor; any mailbox write is a Python
			// step.
			assertEquals(InboxBriefHarness.NAME, agent.get(AutomationConstants.CONFIG_HARNESS_TYPE), id);
		}
	}

	@Test
	void pixelSerializerOmitsNullableFieldsSoFrontendMustAcceptMissingValues() {
		String json = prerna.util.gson.GsonUtility.getDefaultGson().toJson(WorkInboxRoutine.get(user));
		assertFalse(json.contains("lastRun"));
		assertFalse(json.contains("nextRunAt"));
		assertTrue(json.contains("availabilityMessage"));
	}

	private void backgroundAvailable() {
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		utility.when(() -> Utility.getDIHelperProperty(Constants.SCHEDULER_ENDPOINT))
				.thenReturn("https://semoss.test/Monolith");
		models.when(() -> BrainTopicModel.engine(any(User.class))).thenReturn("text-model");
		CollaborationDbUtils.update("INSERT INTO COLLAB_OWNER (OWNER_ID, OWNER_TYPE, MS_USER_ID) VALUES (?, ?, ?)",
				"owner-one", AuthProvider.NATIVE.getLabel(), "ms-owner");
		User microsoftUser = owner("unused");
		microsoftUser.setAccessToken(microsoftToken("ms-owner"));
		Subscription subscription = mock(Subscription.class);
		when(subscription.getResource()).thenReturn("me/messages");
		when(subscription.getUser()).thenReturn(microsoftUser);
		subscriptions.when(() -> MicrosoftGraphSubscriptionRegistry.forUser("ms-owner"))
				.thenReturn(List.of(subscription));
	}

	private Insight enabledRoutine() {
		backgroundAvailable();
		savedTokens.put("ms-owner", microsoftToken("ms-owner"));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		Map<String, Object> everyDay = config(false);
		everyDay.put("days", List.of("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"));
		WorkInboxRoutine.save(user, everyDay);
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET ENABLED = ?", true);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		return insight;
	}

	private void at(String instant) {
		utility.when(Utility::getCurrentSqlTimestampUTC)
				.thenAnswer(call -> CollaborationDbUtils.toTimestamp(instant, "now"));
	}

	/**
	 * Durable run state as the automation leaves it: run status plus the brief
	 * node's row.
	 */
	private void finished(String runStatus, String briefStatus, String text) {
		finished("brief", runStatus, briefStatus, text);
	}

	private void finished(String resultNode, String runStatus, String briefStatus, String text) {
		store.when(() -> AutomationRunStore.getRunDetail(anyString()))
				.thenReturn(Map.of(AutomationConstants.STATUS, runStatus));
		Map<String, Object> brief = new HashMap<>(Map.of(AutomationConstants.NODE_ID, resultNode,
				AutomationConstants.STATUS, briefStatus, AutomationConstants.ROOM_ID, "brief-room"));
		if (text != null) {
			brief.put(AutomationConstants.OUTPUT_VALUE, AutomationRuntimeUtils.GSON.toJson(text));
		}
		store.when(() -> AutomationRunStore.getNodeOutputsForRun(anyString()))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "threads", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_SUCCESS, AutomationConstants.OUTPUT_VALUE, "{\"items\":[]}"),
						brief));
	}

	private String runId() {
		return CollaborationDbUtils.queryOne("SELECT RUN_ID FROM WORK_INBOX_ROUTINE WHERE OWNER_ID = ?",
				rs -> rs.getString("RUN_ID"), "owner-one");
	}

	private String lastSuccess() {
		return CollaborationDbUtils.queryOne(
				"SELECT LAST_SUCCESS_AT FROM WORK_INBOX_ROUTINE WHERE OWNER_ID = ? AND OWNER_TYPE = ?",
				rs -> CollaborationDbUtils.getTimestamp(rs, "LAST_SUCCESS_AT"), "owner-one",
				AuthProvider.NATIVE.getLabel());
	}

	private static AccessToken microsoftToken(String id) {
		AccessToken token = new AccessToken();
		token.setId(id);
		token.setProvider(AuthProvider.MICROSOFT);
		token.setAccess_token("secret-token");
		token.setRefresh_token("refresh-secret");
		return token;
	}

	private static User owner(String id) {
		AccessToken token = new AccessToken();
		token.setId(id);
		token.setProvider(AuthProvider.NATIVE);
		User owner = new User();
		owner.setAccessToken(token);
		return owner;
	}

	@Test
	void forceDisabledSchedulerLetsTheOwnerSaveAPausedExecutiveScheduleButNotOptIn() {
		backgroundAvailable();
		utility.when(Utility::schedulerForceDisable).thenCallRealMethod();
		utility.when(() -> Utility.getDIHelperProperty(Constants.SCHEDULER_FORCE_DISABLE)).thenReturn("true");
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class)) {
			Map<String, Object> settings = executiveConfig(false);
			settings.put("time", "07:30");
			Map<String, Object> paused = WorkExecutiveEmailRoutine.save(user, settings);
			assertEquals(true, paused.get("configured"));
			assertEquals(false, paused.get("enabled"));
			assertEquals(false, paused.get("schedulerAvailable"));
			assertEquals(true, paused.get("mailboxAvailable"));
			assertEquals(true, paused.get("assistantAvailable"));
			assertEquals("07:30", paused.get("time"));
			assertNull(paused.get("nextRunAt"));

			settings.put("enabled", true);
			settings.put("time", "09:15");
			IllegalArgumentException rejected = assertThrows(IllegalArgumentException.class,
					() -> WorkExecutiveEmailRoutine.save(user, settings));
			assertTrue(rejected.getMessage().contains("scheduler is unavailable"));
			assertEquals(paused, WorkExecutiveEmailRoutine.get(insight));
			credentials.verify(() -> MicrosoftGraphCredentialStore.save(any()), never());
			factories.verifyNoInteractions();
		}
	}

	@Test
	void executiveScheduleIsItsOwnJobBesideTheBrief() throws Exception {
		backgroundAvailable();
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			database.when(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(anyString(), anyString(),
					anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(), anyString(),
					anyBoolean(), isNull(), anyList())).thenReturn(true);
			WorkInboxRoutine.save(user, config(true));
			Map<String, Object> executive = executiveConfig(true);
			executive.put("days", List.of("FRI"));
			executive.put("time", "07:30");
			assertEquals(true, WorkExecutiveEmailRoutine.save(user, executive).get("enabled"));
			ArgumentCaptor<JobDetail> jobs = ArgumentCaptor.forClass(JobDetail.class);
			verify(scheduler, times(2)).addJob(jobs.capture(), eq(true));
			assertNotEquals(jobs.getAllValues().get(0).getKey(), jobs.getAllValues().get(1).getKey());
			assertEquals("WorkRunExecutiveEmailRoutine();", jobs.getValue().getJobDataMap().getString(JobConfigKeys.PIXEL));
			ArgumentCaptor<Trigger> triggers = ArgumentCaptor.forClass(Trigger.class);
			verify(scheduler, times(2)).scheduleJob(triggers.capture());
			assertEquals("0 30 7 ? * FRI", ((CronTrigger) triggers.getValue()).getCronExpression());
			assertEquals(true, WorkInboxRoutine.get(user).get("enabled"));
		}
	}

	@Test
	void executiveTimeoutIsReportedInRoutinesWithoutEmailingTheOwner() {
		Insight insight = enabledRoutine();
		WorkExecutiveEmailRoutine.save(user, executiveConfig(false));
		CollaborationDbUtils.update("UPDATE WORK_EXECUTIVE_EMAIL_ROUTINE SET ENABLED = ?", true);
		finished("answer", AutomationConstants.STATUS_FAILED, AutomationConstants.NODE_STATUS_FAILED, null);
		store.when(() -> AutomationRunStore.getNodeOutputsForRun(anyString()))
				.thenReturn(List.of(Map.of(AutomationConstants.NODE_ID, "answer", AutomationConstants.STATUS,
						AutomationConstants.NODE_STATUS_FAILED, AutomationConstants.ERROR_MESSAGE,
						"Agent run 'agent-1'" + AutomationConstants.AGENT_WAIT_TIMEOUT_ERROR)));
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class);
				MockedStatic<BrainOwnMail> mail = mockStatic(BrainOwnMail.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("failed", WorkExecutiveEmailRoutine.run(insight, true).get("status"));
			Map<?, ?> failed = (Map<?, ?>) WorkExecutiveEmailRoutine.get(insight).get("lastRun");
			assertTrue(((String) failed.get("error")).contains("Check Outlook Drafts"));
			mail.verifyNoInteractions();
		}
	}

	@Test
	void savingARoutineAlreadyOnNeverTurnsBackgroundAccessBackOn() throws Exception {
		backgroundAvailable();
		subscriptions.when(() -> MicrosoftGraphSubscriptionRegistry.forUser("ms-owner")).thenReturn(List.of());
		user.setAccessToken(microsoftToken("ms-owner"));
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			database.when(() -> SchedulerDatabaseUtility.insertIntoJobRecipesTable(anyString(), anyString(),
					anyString(), anyString(), anyString(), anyString(), any(), anyString(), anyString(), anyString(),
					anyBoolean(), isNull(), anyList())).thenReturn(true);
			// turning the routine on is the owner's consent to background access
			WorkInboxRoutine.save(user, config(true));
			credentials.verify(() -> MicrosoftGraphCredentialStore.save(any()), times(1));
			// the owner turns background access off in Connections, then edits the routine,
			// still on
			savedTokens.clear();
			assertEquals(true, WorkInboxRoutine.save(user, config(true)).get("enabled"));
			credentials.verify(() -> MicrosoftGraphCredentialStore.save(any()), times(1));
			assertFalse(savedTokens.containsKey("ms-owner"));
		}
	}

	@Test
	void turningBackgroundAccessOffDuringARunKeepsItOff() throws Exception {
		Insight insight = enabledRoutine();
		automations.when(() -> RunAutomationDefinitionReactor.runDefinition(any(), anyString(), anyString(), any(),
				anyMap(), anyString(), isNull())).thenAnswer(call -> {
					// a Graph call renews the lent token, and the owner turns background access off
					// in Connections
					AccessToken refreshed = microsoftToken("ms-owner");
					refreshed.setAccess_token("refreshed-token");
					user.setAccessToken(refreshed);
					savedTokens.clear();
					return Map.of();
				});
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS,
				"Your private daily brief.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("completed", WorkInboxRoutine.run(insight).get("status"));
			assertFalse(savedTokens.containsKey("ms-owner"));
		}
	}

	@Test
	void turningBackgroundAccessOffDuringAScheduledSyncKeepsItOff() throws Exception {
		// a Microsoft owner with mail connected and imported, and background access
		// saved
		String ownerType = AuthProvider.MICROSOFT.getLabel();
		CollaborationDbUtils.update("INSERT INTO COLLAB_OWNER (OWNER_ID, OWNER_TYPE, MS_USER_ID) VALUES (?, ?, ?)",
				"ms-owner", ownerType, "ms-owner");
		CollaborationDbUtils
				.update("INSERT INTO SOURCE_CONNECTION (OWNER_ID, OWNER_TYPE, SOURCE, ENABLED, REAUTH_NEEDED) "
						+ "VALUES (?, ?, 'email', TRUE, FALSE)", "ms-owner", ownerType);
		java.sql.Timestamp imported = CollaborationDbUtils.toTimestamp("2026-10-12T08:00:00Z", "imported");
		CollaborationDbUtils.update(
				"INSERT INTO COLLAB_JOB (OWNER_ID, OWNER_TYPE, JOB_ID, KIND, STATUS, STARTED_AT, "
						+ "FINISHED_AT) VALUES (?, ?, 'import-1', 'import', 'done', ?, ?)",
				"ms-owner", ownerType, imported, imported);
		savedTokens.put("ms-owner", microsoftToken("ms-owner"));
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class);
				MockedStatic<BrainSync> sync = mockStatic(BrainSync.class, CALLS_REAL_METHODS)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("ms-owner", ownerType))
					.thenReturn(Map.of("id", "ms-owner"));
			sync.when(() -> BrainSync.start(any())).thenAnswer(call -> {
				// a Graph call renews the token, and the owner turns background access off in
				// Connections
				AccessToken refreshed = microsoftToken("ms-owner");
				refreshed.setAccess_token("refreshed-token");
				((User) call.getArgument(0)).setAccessToken(refreshed);
				savedTokens.clear();
				return Map.of("id", "sync-1", "status", CollaborationJobUtils.DONE);
			});
			assertEquals(CollaborationJobUtils.DONE,
					BrainSync.syncInBackground("ms-owner", ownerType, "ms-owner", Instant.now()));
			assertFalse(savedTokens.containsKey("ms-owner"));
		}
	}

	@Test
	void runNowStartsTheBriefOnItsOwnJobAsARunByHand() throws Exception {
		enabledRoutine();
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		at("2026-10-12T08:00:00Z");
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		// the fired job marks its run as it starts
		doAnswer(call -> {
			CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET RUN_STATUS = ?, STARTED_AT = ?", "running",
					CollaborationDbUtils.now());
			return null;
		}).when(scheduler).triggerJob(any(JobKey.class), any(JobDataMap.class));
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			WorkInboxRoutine.runNow(user);
			// a scheduler left standing by after a restart would hold the run
			database.verify(() -> SchedulerDatabaseUtility.startScheduler(scheduler));
			verify(scheduler).triggerJob(any(JobKey.class),
					argThat((JobDataMap data) -> "WorkRunInboxRoutine(manual=[true]);"
							.equals(data.getString(JobConfigKeys.PIXEL))));
			assertEquals("running", ((Map<?, ?>) WorkInboxRoutine.get(user).get("lastRun")).get("status"));
			assertThrows(IllegalArgumentException.class, () -> WorkInboxRoutine.runNow(user));
		}
	}

	@Test
	void aRunByHandGoesAheadOnADayTheScheduleLeavesOut() throws Exception {
		backgroundAvailable();
		savedTokens.put("ms-owner", microsoftToken("ms-owner"));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		Map<String, Object> notToday = config(false);
		// midnight can pass before the run, so a day that is neither today nor tomorrow
		notToday.put("days", List.of(weekday(3)));
		WorkInboxRoutine.save(user, notToday);
		CollaborationDbUtils.update("UPDATE WORK_INBOX_ROUTINE SET ENABLED = ?", true);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		at("2026-10-12T08:00:00Z");
		finished(AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS,
				"Your brief, run by hand.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			assertEquals("skipped", WorkInboxRoutine.run(insight).get("status"));
			assertEquals("completed", WorkInboxRoutine.runManual(insight).get("status"));
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(eq(insight), anyString(),
					eq(WorkInboxRoutine.AUTOMATION_ID), any(), anyMap(), eq(AutomationConstants.TRIGGER_MANUAL),
					isNull()));
		}
	}

	@Test
	void executiveAssistantRequiresOptInAndSkipsOverlappingRuns() {
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		Map<String, Object> initial = WorkExecutiveEmailRoutine.get(insight);
		assertEquals(false, initial.get("enabled"));
		assertEquals(false, initial.get("configured"));
		assertEquals("skipped", WorkExecutiveEmailRoutine.run(insight, true).get("status"));

		Map<String, Object> settings = executiveConfig(false);
		settings.put("days", WorkRoutine.WEEKDAYS);
		WorkExecutiveEmailRoutine.save(user, settings);
		assertEquals("skipped", WorkExecutiveEmailRoutine.run(insight, false).get("status"));
		CollaborationDbUtils.update(
				"UPDATE WORK_EXECUTIVE_EMAIL_ROUTINE SET ENABLED = ?, RUN_STATUS = ?, STARTED_AT = ?",
				true, "running", CollaborationDbUtils.now());
		assertEquals("skipped", WorkExecutiveEmailRoutine.run(insight, false).get("status"));
		assertEquals("skipped", WorkExecutiveEmailRoutine.run(insight, true).get("status"));
		automations.verifyNoInteractions();
	}

	@Test
	void executiveAssistantOnItsDayIsRecordedAsScheduledAndARunByHandAsByHand() throws Exception {
		backgroundAvailable();
		savedTokens.put("ms-owner", microsoftToken("ms-owner"));
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		Map<String, Object> today = executiveConfig(false);
		// tomorrow too, as midnight can pass before the run
		today.put("days", List.of(weekday(0), weekday(1)));
		WorkExecutiveEmailRoutine.save(user, today);
		CollaborationDbUtils.update("UPDATE WORK_EXECUTIVE_EMAIL_ROUTINE SET ENABLED = ?", true);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		finished("answer", AutomationConstants.STATUS_SUCCESS, AutomationConstants.NODE_STATUS_SUCCESS, "Saved one reply.");
		try (MockedStatic<SecurityQueryUtils> accounts = mockStatic(SecurityQueryUtils.class)) {
			accounts.when(() -> SecurityQueryUtils.getUnlockedUser("owner-one", AuthProvider.NATIVE.getLabel()))
					.thenReturn(Map.of("id", "owner-one"));
			// Keep scheduled and manual runs distinct in History.
			assertEquals("completed", WorkExecutiveEmailRoutine.run(insight, false).get("status"));
			Map<?, ?> latest = (Map<?, ?>) WorkExecutiveEmailRoutine.get(insight).get("lastRun");
			assertEquals("Saved one reply.", latest.get("summary"));
			assertNull(WorkInboxRoutine.get(user).get("lastRun"));
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(eq(insight), anyString(), anyString(),
					any(), anyMap(), eq(AutomationConstants.TRIGGER_SCHEDULED), isNull()));
			assertEquals("completed", WorkExecutiveEmailRoutine.run(insight, true).get("status"));
			automations.verify(() -> RunAutomationDefinitionReactor.runDefinition(eq(insight), anyString(), anyString(),
					any(), anyMap(), eq(AutomationConstants.TRIGGER_MANUAL), isNull()));
		}
	}

	@Test
	void runNowStartsExecutiveEmailAndACustomRoutineAsRunsByHand() throws Exception {
		backgroundAvailable();
		// saved with no scheduler to keep in step, as enabledRoutine does
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(false);
		WorkExecutiveEmailRoutine.save(user, executiveConfig(false));
		CollaborationDbUtils.update("UPDATE WORK_EXECUTIVE_EMAIL_ROUTINE SET ENABLED = ?", true);
		String routineId = (String) WorkCustomRoutine
				.save(user, null,
						new HashMap<>(Map.of("enabled", false, "name", "Pipeline", "prompt", "Summarize the pipeline")))
				.get("id");
		CollaborationDbUtils.update("UPDATE WORK_CUSTOM_ROUTINE SET ENABLED = ?", true);
		registry.when(SystemEngineRegistry::isSchedulerDbLoaded).thenReturn(true);
		Scheduler scheduler = mock(Scheduler.class);
		SchedulerFactorySingleton factory = mock(SchedulerFactorySingleton.class);
		when(factory.getScheduler()).thenReturn(scheduler);
		// the fired job marks its run as it starts
		doAnswer(call -> {
			String pixel = ((JobDataMap) call.getArgument(1)).getString(JobConfigKeys.PIXEL);
			CollaborationDbUtils.update(
					"UPDATE " + (pixel.startsWith("WorkRunExecutiveEmailRoutine") ? "WORK_EXECUTIVE_EMAIL_ROUTINE"
							: "WORK_CUSTOM_ROUTINE") + " SET RUN_STATUS = ?, STARTED_AT = ?",
					"running", CollaborationDbUtils.now());
			return null;
		}).when(scheduler).triggerJob(any(JobKey.class), any(JobDataMap.class));
		try (MockedStatic<SchedulerFactorySingleton> factories = mockStatic(SchedulerFactorySingleton.class);
				MockedStatic<SchedulerDatabaseUtility> database = mockStatic(SchedulerDatabaseUtility.class)) {
			factories.when(SchedulerFactorySingleton::getInstance).thenReturn(factory);
			WorkExecutiveEmailRoutine.runNow(user);
			WorkCustomRoutine.runNow(user, routineId);
			verify(scheduler).triggerJob(any(JobKey.class),
					argThat((JobDataMap data) -> "WorkRunExecutiveEmailRoutine(manual=[true]);"
							.equals(data.getString(JobConfigKeys.PIXEL))));
			verify(scheduler).triggerJob(any(JobKey.class), argThat(
					(JobDataMap data) -> ("WorkRunCustomRoutine(routineId=[\"" + routineId + "\"], manual=[true]);")
							.equals(data.getString(JobConfigKeys.PIXEL))));
		}
	}

	/** The weekday some days from now where the routines here keep their clock. */
	private static String weekday(int daysFromNow) {
		return WorkRoutine.WEEKDAYS
				.get(LocalDate.now(ZoneId.of("America/New_York")).plusDays(daysFromNow).getDayOfWeek().getValue() - 1);
	}

	private static Map<String, Object> executiveConfig(boolean enabled) {
		Map<String, Object> config = new HashMap<>(WorkExecutiveEmailRoutine.KIND.defaults());
		config.put("timezone", "America/New_York");
		config.put("enabled", enabled);
		return config;
	}

	private static Map<String, Object> config(boolean enabled) {
		Map<String, Object> config = new HashMap<>(WorkInboxRoutine.defaults());
		config.put("timezone", "America/New_York");
		config.put("enabled", enabled);
		return config;
	}
}
