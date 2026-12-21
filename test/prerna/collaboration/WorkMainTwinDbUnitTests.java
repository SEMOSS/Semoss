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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiFunction;

import javax.imageio.ImageIO;

import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IRDBMSEngine;
import prerna.reactor.agent.skill.SkillProjects;
import prerna.util.SystemEngineRegistry;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * A person's own Digital Twin against an in-memory H2 Collaboration schema: the name it starts with, what a save
 * keeps, what its prompt is given, and what a data reset leaves.
 */
class WorkMainTwinDbUnitTests {

	private Connection connection;
	private MockedStatic<SystemEngineRegistry> registry;
	private User user;
	private String ownerId;
	private String ownerType;

	@BeforeEach
	void setUp() throws Exception {
		connection = DriverManager.getConnection("jdbc:h2:mem:collab_main_twin_" + UUID.randomUUID());
		AbstractSqlQueryUtil queryUtil = SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB);
		IRDBMSEngine engine = mock(IRDBMSEngine.class);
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
		user = user("ownerid", "Owner");
		Pair<String, String> owner = User.getPrimaryUserIdAndTypePair(user);
		ownerId = owner.getValue0();
		ownerType = owner.getValue1();
		CollaborationDbUtils.initialized = true;
	}

	@AfterEach
	void tearDown() throws Exception {
		CollaborationDbUtils.initialized = false;
		registry.close();
		connection.close();
	}

	@Test
	void aTwinStartsUnderItsOwnersFirstName() throws Exception {
		assertEquals("Robin's Digital Twin", WorkMainTwin.defaultName("Reyes, Robin"));
		assertEquals("Robin's Digital Twin", WorkMainTwin.defaultName("Reyes, Robin M."));
		assertEquals("Robin's Digital Twin", WorkMainTwin.defaultName("  Robin\nReyes "));
		assertEquals("Robin's Digital Twin", WorkMainTwin.defaultName("Robin"));
		// no word to name it by
		assertNull(WorkMainTwin.defaultName(null));
		assertNull(WorkMainTwin.defaultName("  "));
		assertNull(WorkMainTwin.defaultName("Reyes,"));

		// with no profile yet, the name they signed in with; reading it writes nothing
		assertEquals(Map.of("name", "Owner's Digital Twin", "skills", List.of()), WorkMainTwin.get(user));
		assertEquals(List.of(), WorkMainTwin.skills(user));
		assertEquals("Owner's Digital Twin", WorkMainTwin.name(user));
		assertEquals(0, count("BRAIN_PERSONA"));
		assertEquals(0, count("BRAIN_PROFILE"));

		// the name on their Collaboration profile comes first
		sql("INSERT INTO BRAIN_PROFILE (OWNER_ID, OWNER_TYPE, DISPLAY_NAME) VALUES (?, ?, ?)", ownerId, ownerType,
				"Reyes, Robin");
		assertEquals("Robin's Digital Twin", WorkMainTwin.get(user).get("name"));
		assertEquals("Robin's Digital Twin", WorkMainTwin.name(user));

		// someone with no name at all still has a twin; its prompt is given no name
		User nameless = user("nameless", null);
		assertEquals(Map.of("name", "Your Digital Twin", "skills", List.of()), WorkMainTwin.get(nameless));
		assertNull(WorkMainTwin.name(nameless));
	}

	@Test
	void onlyTheOwnersLoginGetsItsSelectionsAndRunsRecheckAccess() throws Exception {
		User otherLogin = user(ownerId, "Other", AuthProvider.MICROSOFT);
		try (var projects = mockStatic(SkillProjects.class); var permissions = mockStatic(SecurityProjectUtils.class)) {
			projects.when(() -> SkillProjects.isSkillProject(anyString())).thenReturn(true);
			permissions.when(() -> SecurityProjectUtils.userCanViewProject(user, "first")).thenReturn(true);
			permissions.when(() -> SecurityProjectUtils.userCanViewProject(user, "second")).thenReturn(true);
			List<String> selected = List.of("second", "first");
			assertEquals(selected,
					WorkMainTwin.save(user, null, null, List.of("second", " first ", "second")).get("skills"));
			assertEquals(selected, WorkMainTwin.skills(user));
			assertEquals(selected, WorkMainTwin.save(user, "Ops", picture(32, 32)).get("skills"));
			assertEquals(List.of(), WorkMainTwin.get(otherLogin).get("skills"));
			WorkMainTwin.save(otherLogin, "Other", null, List.of());
			assertEquals(2, count("BRAIN_PERSONA"));
			assertEquals(0, count("BRAIN_SETTINGS"));

			// Losing access prevents use but the owner can still see and remove the saved reference.
			permissions.when(() -> SecurityProjectUtils.userCanViewProject(user, "second")).thenReturn(false);
			assertEquals(List.of("first"), WorkMainTwin.skills(user));
			assertEquals(selected, WorkMainTwin.get(user).get("skills"));
			assertEquals(List.of("first"), WorkMainTwin.save(user, null, null, List.of("first")).get("skills"));
			Map<String, Object> cleared = WorkMainTwin.save(user, null, null, List.of());
			assertEquals(List.of(), cleared.get("skills"));
			assertEquals(List.of(), WorkMainTwin.skills(user));
			assertEquals("Ops", cleared.get("name"));
			assertNotNull(cleared.get("image"));
		}
	}

	@Test
	void refusedSkillsLeaveTheWholeTwinAlone() throws Exception {
		Map<String, Object> original = WorkMainTwin.save(user, "Ops", picture(32, 32));
		try (var projects = mockStatic(SkillProjects.class); var permissions = mockStatic(SecurityProjectUtils.class)) {
			projects.when(() -> SkillProjects.isSkillProject(anyString())).thenReturn(true);
			projects.when(() -> SkillProjects.isSkillProject("not-a-skill")).thenReturn(false);
			permissions.when(() -> SecurityProjectUtils.userCanViewProject(user, "not-a-skill")).thenReturn(true);
			for (String id : List.of("private", "not-a-skill")) {
				assertThrows(IllegalArgumentException.class,
						() -> WorkMainTwin.save(user, "New name", "", List.of(id)));
			}
			permissions.when(() -> SecurityProjectUtils.userCanViewProject(eq(user), anyString())).thenReturn(true);
			List<String> tooMany = List.of("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k");
			assertThrows(IllegalArgumentException.class, () -> WorkMainTwin.save(user, "New name", "", tooMany));
			assertEquals(original, WorkMainTwin.get(user));
		}
	}

	@Test
	void unreadableSkillsNeverStopAChatOrHideTheIdentity() throws Exception {
		sql("INSERT INTO BRAIN_PERSONA (OWNER_ID, OWNER_TYPE, TWIN_NAME, TWIN_SKILLS_JSON) VALUES (?, ?, ?, ?)",
				ownerId, ownerType, "Ops", "not json");
		assertEquals(Map.of("name", "Ops", "skills", List.of()), WorkMainTwin.get(user));
		assertEquals(List.of(), WorkMainTwin.skills(user));
		assertEquals(List.of(), WorkMainTwin.skills(null));
		sql("DROP TABLE BRAIN_PERSONA");
		assertEquals(List.of(), WorkMainTwin.skills(user));
	}

	@Test
	void aSavedNameIsOneLineAndTheDefaultIsNeverStored() throws Exception {
		assertEquals("Ops Twin #1", WorkMainTwin.save(user, "  Ops\r\nTwin\u2028 #1\u0007 ", null).get("name"));
		assertEquals("Ops Twin #1", storedName());
		assertEquals("Ops Twin #1", WorkMainTwin.name(user));
		assertEquals(80, ((String) WorkMainTwin.save(user, "x".repeat(200), null).get("name")).length());

		// empty goes back to the default
		assertEquals("Owner's Digital Twin", WorkMainTwin.save(user, "", null).get("name"));
		assertNull(storedName());

		// the default itself is kept as not set, so it goes on following the person's own name
		WorkMainTwin.save(user, "Named", null);
		assertEquals("Owner's Digital Twin", WorkMainTwin.save(user, " Owner's  Digital Twin ", null).get("name"));
		assertNull(storedName());
		sql("INSERT INTO BRAIN_PROFILE (OWNER_ID, OWNER_TYPE, DISPLAY_NAME) VALUES (?, ?, ?)", ownerId, ownerType,
				"Reyes, Robin");
		assertEquals("Robin's Digital Twin", WorkMainTwin.get(user).get("name"));
		assertEquals(1, count("BRAIN_PERSONA"));
	}

	@Test
	void aPictureIsKeptAsASmallPngUntilItIsRemoved() throws Exception {
		Map<String, Object> saved = WorkMainTwin.save(user, null, picture(800, 400));
		// a save of the picture alone leaves the name as it was
		assertEquals("Owner's Digital Twin", saved.get("name"));
		byte[] png = Base64.getDecoder().decode((String) saved.get("image"));
		assertEquals((byte) 0x89, png[0]);
		assertEquals('P', png[1]);
		BufferedImage kept = ImageIO.read(new ByteArrayInputStream(png));
		assertEquals(192, kept.getWidth());
		assertEquals(96, kept.getHeight());
		// a small picture is not made larger
		kept = ImageIO.read(new ByteArrayInputStream(
				Base64.getDecoder().decode((String) WorkMainTwin.save(user, null, picture(100, 50)).get("image"))));
		assertEquals(100, kept.getWidth());

		// a save of the name alone leaves the picture
		assertTrue(WorkMainTwin.save(user, "Ops Twin", null).containsKey("image"));
		// and an empty picture removes it, leaving the name
		assertEquals(Map.of("name", "Ops Twin", "skills", List.of()), WorkMainTwin.save(user, null, ""));
		assertEquals(1, count("BRAIN_PERSONA"));
	}

	@Test
	void aPictureThatCannotBeUsedIsRefusedAndNothingIsWritten() throws Exception {
		assertRefused("That picture could not be read. Choose another one.", "New name", "not base64 !!");
		assertRefused("That picture could not be read. Choose another one.", "New name",
				Base64.getEncoder().encodeToString("plain text, not a picture".getBytes()));
		assertRefused("That picture is too large. Choose a smaller one.", "New name",
				"A".repeat(WorkMainTwin.MAX_IMAGE_CHARS + 1));
		assertRefused("Give a name, picture or list of skills to save.", null, null);
		// the name that came with a refused picture was not saved either
		assertEquals(0, count("BRAIN_PERSONA"));
		assertEquals("Owner's Digital Twin", WorkMainTwin.get(user).get("name"));
	}

	@Test
	void theTwinAndThePersonaLeaveEachOtherAloneAndADataResetKeepsBoth() throws Exception {
		WorkTwinPersona.save(user, Map.of("voice", "Direct."));
		WorkMainTwin.save(user, "Ops Twin", picture(64, 64));
		assertEquals("Direct.", ((Map<?, ?>) WorkTwinPersona.get(user).get("sections")).get("voice"));
		assertEquals(1, count("BRAIN_PERSONA"));

		// deleting the persona is not deleting the twin
		WorkTwinPersona.delete(user);
		Map<String, Object> twin = WorkMainTwin.get(user);
		assertEquals("Ops Twin", twin.get("name"));
		assertNotNull(twin.get("image"));

		try (MockedStatic<WorkRoutineRoom> rooms = mockStatic(WorkRoutineRoom.class);
				MockedStatic<BrainMailWebhook> webhook = mockStatic(BrainMailWebhook.class)) {
			BrainResetUtils.resetMyData(user);
		}
		assertEquals(twin, WorkMainTwin.get(user));

		// it is the signed-in person's own: nobody else reads it
		assertEquals(Map.of("name", "Dana's Digital Twin", "skills", List.of()),
				WorkMainTwin.get(user("someone-else", "Dana Smith")));
	}

	@Test
	void theTwinsPromptSaysWhoItIsAndHowItsOwnerThinks() throws Exception {
		String unnamedRule = "When the owner asks who you are, say you are their Digital Twin.";
		String prompt = WorkMainTwin.promptBlock(user);
		assertTrue(prompt.startsWith("## Who you are\nYou are the owner's Digital Twin"), prompt);
		assertTrue(prompt.contains("\n- Name: Owner's Digital Twin\n"), prompt);
		assertFalse(prompt.contains(unnamedRule), prompt);
		// no persona: who it is, and nothing about how they think
		assertFalse(prompt.contains("## How the owner thinks"), prompt);

		WorkMainTwin.save(user, "Ops Twin", null);
		WorkTwinPersona.save(user, Map.of("decide", "Quality wins.", "voice", "Direct."));
		prompt = WorkMainTwin.promptBlock(user);
		assertTrue(prompt.contains("\n- Name: Ops Twin\n"), prompt);
		assertTrue(prompt.indexOf("## Who you are") < prompt.indexOf("\n\n## How the owner thinks\n"), prompt);
		assertTrue(prompt.endsWith("### How the owner decides\nQuality wins."), prompt);
		// how they sound is not part of how it thinks
		assertFalse(prompt.contains("Direct."), prompt);

		// the switch for their own twin takes the persona out and leaves who it is
		WorkTwinPersona.setAssistant(user, false);
		prompt = WorkMainTwin.promptBlock(user);
		assertTrue(prompt.contains("\n- Name: Ops Twin\n"), prompt);
		assertFalse(prompt.contains("## How the owner thinks"), prompt);

		// what cannot be read is left out, never a failed run
		assertNull(WorkMainTwin.name(null));
		sql("DROP TABLE BRAIN_PERSONA");
		assertNull(WorkMainTwin.name(user));
		prompt = WorkMainTwin.promptBlock(user);
		assertTrue(prompt.startsWith("## Who you are\n"), prompt);
		assertFalse(prompt.contains("- Name:"), prompt);
		assertTrue(prompt.contains(unnamedRule), prompt);
		// Collaboration is off: nothing is read
		CollaborationDbUtils.initialized = false;
		assertNull(WorkMainTwin.name(user));
	}

	@Test
	void theirSettingsCarryTheTwinAndAFailedReadLeavesItOut() throws Exception {
		try (MockedStatic<CollaborationUtils> collaboration = mockStatic(CollaborationUtils.class);
				MockedStatic<PersonaLimits> limits = mockStatic(PersonaLimits.class);
				MockedStatic<WorkTwinAvatar> avatar = mockStatic(WorkTwinAvatar.class)) {
			var apps = List.of(Map.of("id", "billing", "name", "Billing", "type", "PROJECT"));
			collaboration.when(() -> CollaborationUtils.mainTwinMcpApps(user)).thenReturn(apps);
			limits.when(PersonaLimits::maxActive).thenReturn(12, -1);
			assertEquals(12, BrainProfileUtils.getSettings(user).get("personaMaxActive"));
			assertEquals(-1, BrainProfileUtils.getSettings(user).get("personaMaxActive"));
			assertEquals(apps, BrainProfileUtils.getSettings(user).get("digitalTwinMcpApps"));
			assertEquals(true, BrainProfileUtils.getSettings(user).get("twinStudio"));
			assertEquals(Map.of("name", "Owner's Digital Twin", "skills", List.of()),
					BrainProfileUtils.getSettings(user).get("mainTwin"));

			sql("INSERT INTO BRAIN_PERSONA (OWNER_ID, OWNER_TYPE, TWIN_NAME, TWIN_IMAGE, TWIN_SKILLS_JSON) "
					+ "VALUES (?, ?, ?, ?, ?)", ownerId, ownerType, "Ops Twin", "aGVsbG8=", "[\"summary\"]");
			assertEquals(Map.of("name", "Ops Twin", "image", "aGVsbG8=", "skills", List.of("summary")),
					BrainProfileUtils.getSettings(user).get("mainTwin"));
			assertEquals(List.of(), BrainProfileUtils.getSettings(user).get("assistantSkills"));

			// the web's first load reads these settings: a twin that cannot be read never fails them
			sql("DROP TABLE BRAIN_PERSONA");
			Map<String, Object> settings = BrainProfileUtils.getSettings(user);
			assertFalse(settings.containsKey("mainTwin"), settings.toString());
			assertTrue(settings.containsKey("version") && settings.containsKey("avatarGeneration"), settings.toString());
		}
	}

	@Test
	void aStudioSaveKeepsTheLargePicturesOutOfSettingsAndOtherLogins() throws Exception {
		List<Runnable> jobs = new ArrayList<>();
		ByteArrayOutputStream jpeg = new ByteArrayOutputStream();
		ImageIO.write(new BufferedImage(600, 900, BufferedImage.TYPE_INT_RGB), "jpg", jpeg);
		String body = Base64.getEncoder().encodeToString(jpeg.toByteArray());
		try (var avatar = studioModel((reference, index) -> reference)) {
			Map<String, Object> saved = WorkTwinStudio.save(user, picture(800, 800), body, "warm", jobs::add);
			assertEquals(3, jobs.size());
			assertEquals(4, saved.size());
			assertEquals(List.of(), saved.get("skills"));
			assertEquals(true, saved.get("hasStudio"));
			assertEquals(192, read(saved.get("image")).getWidth());
			assertEquals(saved, WorkMainTwin.get(user));
			assertEquals(1, count("BRAIN_PERSONA"));
			Map<String, Object> studio = WorkTwinStudio.get(user, null, null);
			assertEquals(512, read(studio.get("headshot")).getWidth());
			assertEquals(768, read(studio.get("body")).getHeight());
			assertEquals(512, read(studio.get("body")).getWidth());
			assertEquals("warm", studio.get("mood"));
			String revision = (String) studio.get("revision");
			assertEquals(Map.of("unchanged", true),
					WorkTwinStudio.get(user, revision, "pending,pending,pending"));
			assertEquals(studio, WorkTwinStudio.get(user, "older", "pending,pending,pending"));
			assertEquals(saved.get("image"), WorkMainTwin.save(user, "New name", null).get("image"));
			assertEquals(true, WorkMainTwin.save(user, null, null, List.of()).get("hasStudio"));
			WorkTwinPersona.delete(user);
			try (var rooms = mockStatic(WorkRoutineRoom.class); var webhook = mockStatic(BrainMailWebhook.class)) {
				BrainResetUtils.resetMyData(user);
			}
			assertEquals(studio, WorkTwinStudio.get(user, null, null));
			assertEquals(Map.of(), WorkTwinStudio.get(user("another", "Owner"), null, null));

			User otherLogin = user(ownerId, "Other", AuthProvider.MICROSOFT);
			assertEquals(Map.of(), WorkTwinStudio.get(otherLogin, revision, "pending,pending,pending"));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.retry(otherLogin, revision, jobs::add));
			jobs.get(0).run();
			assertEquals(0, WorkTwinStudio.scene(user, 0).get("index"));
			assertEquals(Map.of(), WorkTwinStudio.scene(otherLogin, 0));
			assertEquals(Map.of(), WorkTwinStudio.scene(user("another", "Owner"), 0));
			assertThrows(IllegalArgumentException.class,
					() -> WorkTwinStudio.regenerate(otherLogin, revision, 0, jobs::add));
			assertThrows(IllegalArgumentException.class,
					() -> WorkTwinStudio.regenerate(user("another", "Owner"), revision, 0, jobs::add));
			assertEquals(3, jobs.size());
		}
	}

	@Test
	void aRedrawReplacesOnlyTheChosenReadySceneAndOtherJobsCanStillFinish() throws Exception {
		List<Runnable> jobs = new ArrayList<>();
		List<Integer> calls = new ArrayList<>();
		String png = picture(32, 32);
		String replacement = picture(64, 36);
		try (var avatar = studioModel((reference, index) -> {
			calls.add(index);
			if (index == 0) {
				return null;
			}
			return index == 1 && calls.size() > 2 ? replacement : png;
		})) {
			WorkTwinStudio.save(user, png, png, "warm", jobs::add);
			jobs.get(0).run();
			jobs.get(1).run();
			Map<String, Object> gallery = WorkTwinStudio.get(user, null, null);
			assertEquals(true, gallery.get("supportsRedraw"));
			String revision = (String) gallery.get("revision");
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.regenerate(user, "stale", 1, jobs::add));
			for (int unavailable : List.of(-1, 0, 2, 3)) {
				assertThrows(IllegalArgumentException.class,
						() -> WorkTwinStudio.regenerate(user, revision, unavailable, jobs::add));
			}
			Map<String, Object> pending = WorkTwinStudio.regenerate(user, revision, 1, jobs::add);
			assertEquals(List.of(Map.of("status", "failed"), Map.of("status", "pending", "image", png),
					Map.of("status", "pending")), pending.get("scenes"));
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "failed,pending,pending"));
			assertPreview(WorkTwinStudio.scene(user, 1), 1, 32, 32);
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.regenerate(user, revision, 1, jobs::add));
			assertEquals(4, jobs.size());
			jobs.get(2).run();
			jobs.get(3).run();
			assertEquals(List.of(0, 1, 2, 1), calls);
			assertEquals(List.of(Map.of("status", "failed"), Map.of("status", "ready", "image", replacement),
					Map.of("status", "ready", "image", png)),
					WorkTwinStudio.get(user, revision, "failed,pending,ready").get("scenes"));
		}
	}

	@Test
	void aFailedRejectedOrExpiredRedrawKeepsTheImageAndNeedsAnExplicitNewRequest() throws Exception {
		String png = picture(40, 40);
		List<Runnable> jobs = new ArrayList<>();
		try (var avatar = studioModel((reference, index) -> png)) {
			WorkTwinStudio.save(user, png, png, "warm", Runnable::run);
		}
		String revision = (String) WorkTwinStudio.get(user, null, null).get("revision");
		Map<String, String> ready = Map.of("status", "ready", "image", png);
		List<?> kept = List.of(ready, ready, Map.of("status", "ready", "image", png, "redrawFailed", true));
		try (var avatar = studioModel((reference, index) -> {
			throw new IllegalArgumentException("unavailable");
		})) {
			assertEquals(kept, WorkTwinStudio.regenerate(user, revision, 2, Runnable::run).get("scenes"));
			assertEquals(kept, WorkTwinStudio.regenerate(user, revision, 2, task -> {
				throw new RejectedExecutionException();
			}).get("scenes"));
			WorkTwinStudio.regenerate(user, revision, 2, jobs::add);
			sql("UPDATE BRAIN_PERSONA SET TWIN_STUDIO_STATE = REGEXP_REPLACE(TWIN_STUDIO_STATE, '[0-9]{13}', '1')");
			assertEquals(kept, WorkTwinStudio.get(user, revision, "ready,ready,pending").get("scenes"));
			assertPreview(WorkTwinStudio.scene(user, 2), 2, 40, 40);
			WorkTwinStudio.retry(user, revision, jobs::add);
			assertEquals(1, jobs.size());
			jobs.get(0).run();
			WorkTwinStudio.regenerate(user, revision, 2, jobs::add);
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "ready,ready,pending"));
			WorkMainTwin.save(user, null, "");
			jobs.get(1).run();
			assertEquals(Map.of(), WorkTwinStudio.get(user, null, null));
		}
	}

	@Test
	void homeReadsOneJpegAtATimeAndKeepsTheOriginalScenePictures() throws Exception {
		List<Runnable> jobs = new ArrayList<>();
		String square = picture(512, 512);
		String wide = picture(1536, 864);
		try (var avatar = studioModel((reference, index) -> index == 0 ? square : index == 1 ? null : wide)) {
			WorkTwinStudio.save(user, square, square, "warm", jobs::add);
			jobs.get(1).run();
			assertEquals(Map.of("pending", true), WorkTwinStudio.scene(user, 1));
			jobs.get(0).run();
			assertPreview(WorkTwinStudio.scene(user, 1), 0, 512, 512);
			jobs.get(2).run();
		}
		assertPreview(WorkTwinStudio.scene(user, 1), 2, 1024, 576);
		assertPreview(WorkTwinStudio.scene(user, 0), 0, 512, 512);
		assertEquals(List.of(Map.of("status", "ready", "image", square), Map.of("status", "failed"),
				Map.of("status", "ready", "image", wide)), WorkTwinStudio.get(user, null, null).get("scenes"));
		assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.scene(user, -1));
		assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.scene(user, 3));
	}

	private static void assertPreview(Map<String, Object> scene, int index, int width, int height) throws Exception {
		assertEquals(2, scene.size());
		assertEquals(index, scene.get("index"));
		byte[] jpeg = Base64.getDecoder().decode((String) scene.get("image"));
		assertEquals((byte) 0xff, jpeg[0]);
		assertEquals((byte) 0xd8, jpeg[1]);
		BufferedImage image = ImageIO.read(new ByteArrayInputStream(jpeg));
		assertEquals(width, image.getWidth());
		assertEquals(height, image.getHeight());
	}

	@Test
	void homeSkipsUnreadableScenesAndOnlyPollsWhileWorkIsPending() throws Exception {
		String png = picture(32, 32);
		List<Runnable> jobs = new ArrayList<>();
		try (var avatar = studioModel((reference, index) -> index == 0 ? "" : index == 1 ? "bad" : png)) {
			WorkTwinStudio.save(user, png, png, "warm", jobs::add);
			jobs.get(0).run();
			jobs.get(1).run();
			assertEquals(Map.of("pending", true), WorkTwinStudio.scene(user, 0));
			jobs.get(2).run();
			assertEquals(2, WorkTwinStudio.scene(user, 0).get("index"));

			WorkTwinStudio.save(user, png, png, "warm", jobs::add);
			// A poll with no ready slots should never parse the large picture column.
			sql("UPDATE BRAIN_PERSONA SET TWIN_STUDIO = 'broken'");
			assertEquals(Map.of("pending", true), WorkTwinStudio.scene(user, 0));
			sql("UPDATE BRAIN_PERSONA SET TWIN_STUDIO_STATE = REGEXP_REPLACE(TWIN_STUDIO_STATE, '[0-9]{13}', '1')");
			assertEquals(Map.of(), WorkTwinStudio.scene(user, 0));
		}
	}

	@Test
	void scenesFinishInAnyOrderAndRetryOnlyReplacesFailures() throws Exception {
		List<Runnable> jobs = new ArrayList<>();
		String png = picture(40, 40);
		String second = picture(60, 60);
		List<Integer> calls = new ArrayList<>();
		try (var avatar = studioModel((reference, index) -> {
			calls.add(index);
			if (index == 1 && calls.size() == 1) {
				throw new IllegalArgumentException("unavailable");
			}
			return index == 1 ? second : png;
		})) {
			WorkTwinStudio.save(user, png, png, "calm", jobs::add);
			String revision = (String) WorkTwinStudio.get(user, null, null).get("revision");
			jobs.get(1).run();
			jobs.get(2).run();
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "pending,failed,ready"));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.retry(user, "stale", jobs::add));
			WorkTwinStudio.retry(user, revision, jobs::add);
			WorkTwinStudio.retry(user, revision, jobs::add);
			assertEquals(4, jobs.size());
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "pending,pending,ready"));
			jobs.get(3).run();
			jobs.get(0).run();
			assertEquals(List.of(1, 2, 1, 0), calls);
			assertEquals(List.of(Map.of("status", "ready", "image", png), Map.of("status", "ready", "image", second),
					Map.of("status", "ready", "image", png)),
					WorkTwinStudio.get(user, revision, "pending,pending,ready").get("scenes"));
		}
	}

	@Test
	void aResetOrReplacementDuringGenerationDiscardsEvenAnInFlightScene() throws Exception {
		List<Runnable> jobs = new ArrayList<>();
		String png = picture(20, 20);
		List<Integer> calls = new ArrayList<>();
		try (var avatar = studioModel((reference, index) -> {
			calls.add(index);
			if (index == 0) {
				WorkTwinStudio.save(user, png, png, "playful", jobs::add);
			} else {
				WorkMainTwin.save(user, null, "");
			}
			return png;
		})) {
			WorkTwinStudio.save(user, png, png, "bold", jobs::add);
			jobs.get(0).run();
			jobs.get(1).run();
			assertEquals(List.of(0), calls);
			Map<String, Object> replacement = WorkTwinStudio.get(user, null, null);
			assertEquals("playful", replacement.get("mood"));
			assertEquals(List.of(Map.of("status", "pending"), Map.of("status", "pending"),
					Map.of("status", "pending")), replacement.get("scenes"));
			jobs.get(4).run();
			assertEquals(Map.of(), WorkTwinStudio.get(user, null, null));
			assertFalse(WorkMainTwin.get(user).containsKey("hasStudio"));
			WorkTwinStudio.save(user, png, png, "calm", jobs::add);
			WorkMainTwin.save(user, null, png);
			assertEquals(Map.of(), WorkTwinStudio.get(user, null, null));
		}
	}

	@Test
	void droppedAndOverdueJobsCanBeRetriedAndDisablingGenerationKeepsTheGallery() throws Exception {
		String png = picture(40, 40);
		List<Runnable> jobs = new ArrayList<>();
		String revision;
		try (var avatar = studioModel((reference, index) -> png)) {
			WorkTwinStudio.save(user, png, png, "warm", job -> {
				throw new RejectedExecutionException();
			});
			revision = (String) WorkTwinStudio.get(user, null, null).get("revision");
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "failed,failed,failed"));
			WorkTwinStudio.retry(user, revision, jobs::add);
			jobs.get(2).run();
			// Simulate the server stopping while the first two tasks were still pending.
			sql("UPDATE BRAIN_PERSONA SET TWIN_STUDIO_STATE = REGEXP_REPLACE(TWIN_STUDIO_STATE, '[0-9]{13}', '1')");
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "failed,failed,ready"));
			WorkTwinStudio.retry(user, revision, jobs::add);
			assertEquals(5, jobs.size());
			assertEquals(Map.of("unchanged", true), WorkTwinStudio.get(user, revision, "pending,pending,ready"));
		}
		try (var avatar = mockStatic(WorkTwinAvatar.class)) {
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.save(user, png, png, "warm", jobs::add));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.retry(user, revision, jobs::add));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.regenerate(user, revision, 2, jobs::add));
			assertEquals(revision, WorkTwinStudio.get(user, null, null).get("revision"));
		}
	}

	@Test
	void badStudioInputsLeaveTheCurrentPortraitAlone() throws Exception {
		String png = picture(40, 40);
		Map<String, Object> saved = WorkMainTwin.save(user, "Existing", png);
		try (var avatar = studioModel((reference, index) -> png)) {
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.save(user, png, png, "unknown"));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.save(user, png, null, "warm"));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.save(user, "garbage", png, "bold"));
			assertThrows(IllegalArgumentException.class, () -> WorkTwinStudio.save(user, png,
					"A".repeat(WorkTwinAvatar.MAX_BODY_CHARS + 1), "calm"));
			assertEquals(saved, WorkMainTwin.get(user));
			assertEquals(Map.of(), WorkTwinStudio.get(user, null, null));
		}
	}

	private static BufferedImage read(Object picture) throws Exception {
		byte[] png = Base64.getDecoder().decode((String) picture);
		assertEquals((byte) 0x89, png[0]);
		return ImageIO.read(new ByteArrayInputStream(png));
	}

	// Exercise the real validation, resizing and storage while keeping image model calls local and deterministic.
	private static MockedStatic<WorkTwinAvatar> studioModel(BiFunction<String, Integer, String> draw) {
		return mockStatic(WorkTwinAvatar.class, invocation -> switch (invocation.getMethod().getName()) {
			case "available" -> true;
			case "scene" -> draw.apply(invocation.getArgument(1), invocation.getArgument(3));
			default -> invocation.callRealMethod();
		});
	}

	private void assertRefused(String why, String name, String image) {
		assertEquals(why,
				assertThrows(IllegalArgumentException.class, () -> WorkMainTwin.save(user, name, image)).getMessage());
	}

	private static User user(String id, String name) {
		return user(id, name, AuthProvider.NATIVE);
	}

	private static User user(String id, String name, AuthProvider provider) {
		AccessToken token = new AccessToken();
		token.setId(id);
		token.setName(name);
		token.setProvider(provider);
		User user = new User();
		user.setAccessToken(token);
		return user;
	}

	// a picture of that size, as the web sends one
	private static String picture(int width, int height) throws Exception {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		ImageIO.write(new BufferedImage(width, height, BufferedImage.TYPE_INT_RGB), "png", bytes);
		return Base64.getEncoder().encodeToString(bytes.toByteArray());
	}

	private void sql(String sql, Object... params) throws Exception {
		try (PreparedStatement statement = connection.prepareStatement(sql)) {
			for (int i = 0; i < params.length; i++) {
				statement.setObject(i + 1, params[i]);
			}
			statement.executeUpdate();
		}
	}

	private int count(String table) throws Exception {
		try (Statement statement = connection.createStatement();
				ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + table)) {
			rs.next();
			return rs.getInt(1);
		}
	}

	private String storedName() throws Exception {
		try (Statement statement = connection.createStatement();
				ResultSet rs = statement.executeQuery("SELECT TWIN_NAME FROM BRAIN_PERSONA")) {
			rs.next();
			return rs.getString(1);
		}
	}
}
