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
package prerna.reactor.security;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.AbstractReactorPermissionUnitTestsSetup;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.ModelTypeEnum;

/**
 * Who SetModelId works for and which model ids it takes: the owner of a model
 * engine that calls a provider model, with an id it can write into the smss and
 * the python start script as it is. Every case here is refused before the smss
 * is read.
 */
class SetModelIdReactorUnitTests extends AbstractReactorPermissionUnitTestsSetup {

	private static final String MODEL = "model-1";
	private static final String ROUTER = "router-1";

	/**
	 * Changing the model id changes the smss, which only an owner can do.
	 */
	@Test
	void refusesAnEditor() {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(anEditorWhoIsNotAnAdmin(), ENGINE, "gpt-6"));

		assertTrue(refusal.getMessage().contains(NO_PERMISSION), refusal.getMessage());
	}

	/**
	 * Being an admin does not stand in for owning the engine.
	 */
	@Test
	void refusesAnAdminWhoHoldsNoPermissionOnTheEngine() {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(anAdminWhoHoldsNothing(), ENGINE, "gpt-6"));

		assertTrue(refusal.getMessage().contains(NO_PERMISSION), refusal.getMessage());
	}

	/**
	 * Only a model engine calls a provider model.
	 */
	@Test
	void refusesAnEngineThatIsNotAModel() {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(anOwnerWhoIsNotAnAdmin(), ENGINE, "gpt-6"));

		assertTrue(refusal.getMessage().contains("is not a model engine"), refusal.getMessage());
	}

	/**
	 * A model router calls the models of its routes.
	 */
	@Test
	void refusesAModelRouter() {
		User owner = anOwnerWhoIsNotAnAdmin();
		createModel(ROUTER, ModelTypeEnum.MODEL_ROUTER.toString(), owner);

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(owner, ROUTER, "gpt-6"));

		assertTrue(refusal.getMessage().contains("is a model router"), refusal.getMessage());
	}

	/**
	 * The id goes into a quoted string of the python start script, so a quote or
	 * a space would let it break out of that string.
	 */
	@Test
	void refusesAModelIdWithACharacterProviderModelIdsDoNotUse() {
		User owner = anOwnerWhoIsNotAnAdmin();
		createModel(MODEL, ModelTypeEnum.OPEN_AI.toString(), owner);

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(owner, MODEL, "gpt-6'); import os #"));

		assertTrue(refusal.getMessage().contains("can hold only"), refusal.getMessage());
	}

	/**
	 * No provider model id runs past 255 characters.
	 */
	@Test
	void refusesAModelIdLongerThan255Characters() {
		User owner = anOwnerWhoIsNotAnAdmin();
		createModel(MODEL, ModelTypeEnum.OPEN_AI.toString(), owner);

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(owner, MODEL, "m".repeat(256)));

		assertTrue(refusal.getMessage().contains("at most 255"), refusal.getMessage());
	}

	/**
	 * A blank id names no model.
	 */
	@Test
	void refusesABlankModelId() {
		User owner = anOwnerWhoIsNotAnAdmin();
		createModel(MODEL, ModelTypeEnum.OPEN_AI.toString(), owner);

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> setModelId(owner, MODEL, "   "));

		assertTrue(refusal.getMessage().contains("Must input a model id"), refusal.getMessage());
	}

	private void setModelId(User user, String engineId, String modelId) {
		run(new SetModelIdReactor(), user, Map.of("engine", engineId, "modelId", modelId));
	}

	private static void createModel(String engineId, String subtype, User owner) {
		SecurityEngineUtils.addEngine(engineId, engineId, IEngine.CATALOG_TYPE.MODEL, subtype, null, false, owner);
		SecurityEngineUtils.addEngineOwner(owner, engineId);
	}
}
