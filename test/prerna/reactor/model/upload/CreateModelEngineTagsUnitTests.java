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
package prerna.reactor.model.upload;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityModelMetadataUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.DesktopCliModelEngine;
import prerna.engine.impl.model.ModelRouterEngine;
import prerna.engine.impl.model.RerankEngine;
import prerna.engine.impl.model.TextEmbeddingsEngine;
import prerna.engine.impl.model.TextGenerationEngine;
import prerna.engine.impl.remotesemoss.RemoteModelEngine;
import prerna.om.Insight;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.StaticModelMetadataCatalog;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

/**
 * The tags a new model is saved with. Chats, agents and automations offer the
 * models tagged {@code text-generation}, and the forms that create a vector
 * database the ones tagged {@code embeddings}.
 */
class CreateModelEngineTagsUnitTests {

	@TempDir
	Path directory;

	@Test
	void anEmbeddingModelIsTaggedForTheVectorDatabaseForms() {
		assertEquals(Map.of(Constants.TAG, List.of("embeddings")),
				create(Map.of(Constants.MODEL_CAPABILITY, "EMBEDDING")));
	}

	@Test
	void aChatModelIsTaggedForTheModelPickers() {
		assertEquals(Map.of(Constants.TAG, List.of("text-generation")),
				create(Map.of(Constants.MODEL_CAPABILITY, "TEXT_GENERATION")));
	}

	@ParameterizedTest
	@CsvSource({ "TEXT_GENERATION, text-generation", "MODEL_ROUTER, text-generation", "TEXT_EMBEDDINGS, embeddings",
			"RERANK, reranking" })
	void aModelWithoutACapabilityIsTaggedByItsModelType(String modelType, String tag) {
		assertEquals(Map.of(Constants.TAG, List.of(tag)), create(Map.of(IModelEngine.MODEL_TYPE, modelType)));
	}

	@Test
	void aRerankingModelIsTaggedAsOne() {
		assertEquals(Map.of(Constants.TAG, List.of("reranking")),
				create(Map.of(Constants.MODEL_CAPABILITY, "RERANKING")));
	}

	@Test
	void theCapabilityGivenCountsBeforeTheModelType() {
		assertEquals(Map.of(Constants.TAG, List.of("embeddings")),
				create(Map.of(IModelEngine.MODEL_TYPE, "TEXT_GENERATION", Constants.MODEL_CAPABILITY, "EMBEDDING")));
	}

	@Test
	void aModelAnsweredOnThePersonsComputerIsNotOfferedToEveryChat() {
		assertEquals(Map.of(Constants.TAG, List.of("desktop-cli")),
				create(Map.of(IModelEngine.MODEL_TYPE, "DESKTOP_CLI", Constants.MODEL_CAPABILITY, "TEXT_GENERATION")));
	}

	@Test
	void theTagIsSavedWithTheDescription() {
		assertEquals(Map.of(Constants.DESCRIPTION, "Embeds text", Constants.TAG, List.of("embeddings")),
				create(Map.of(Constants.MODEL_CAPABILITY, "embeddings", Constants.DESCR, "Embeds text")));
	}

	@Test
	void theTagsGivenAreKeptAndNoneIsRepeated() {
		assertEquals(Map.of(Constants.TAG, List.of("finance", "embeddings", "search")), create(
				Map.of(Constants.MODEL_CAPABILITY, "EMBEDDING", "TAG", List.of("finance", "embeddings, search"))));
	}

	@Test
	void aTagGivenAsTextIsSavedForAnyModel() {
		assertEquals(Map.of(Constants.TAG, List.of("finance")),
				create(Map.of(Constants.MODEL_CAPABILITY, "IMAGE_GENERATION", "TAG", "finance")));
	}

	@Test
	void aModelForAnyOtherUseIsNotTagged() {
		assertEquals(Map.of(), create(Map.of(Constants.MODEL_CAPABILITY, "IMAGE_GENERATION")));
		assertEquals(Map.of(), create(Map.of()));
	}

	/**
	 * Creates a model and checks that its tags and description stay out of the
	 * smss.
	 *
	 * @param details the model details besides the model name; the model type is
	 *                REMOTE unless they give one
	 * @return the engine metadata saved for it, empty when none is
	 */
	private Map<String, Object> create(Map<String, Object> details) {
		User user = mock(User.class);
		when(user.getLogins()).thenReturn(List.of());
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);
		Map<String, Object> modelDetails = new HashMap<>(details);
		modelDetails.putIfAbsent(IModelEngine.MODEL_TYPE, "REMOTE");
		modelDetails.put(Constants.MODEL, "test-model");
		CreateModelEngineReactor reactor = new CreateModelEngineReactor();
		reactor.setInsight(insight);
		reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.CATALOG_NAME.getKey())
				.add(new NounMetadata("Test Model", PixelDataType.CONST_STRING));
		reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.MODEL_DETAILS.getKey())
				.add(new NounMetadata(modelDetails, PixelDataType.MAP));
		Map<String, Object> saved = new HashMap<>();

		try (MockedStatic<Utility> utility = mockStatic(Utility.class);
				MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
				MockedStatic<SecurityEngineUtils> engines = mockStatic(SecurityEngineUtils.class);
				MockedStatic<StaticModelMetadataCatalog> catalog = mockStatic(StaticModelMetadataCatalog.class);
				MockedStatic<SecurityModelMetadataUtils> metadata = mockStatic(SecurityModelMetadataUtils.class);
				MockedStatic<UploadUtilities> uploads = mockStatic(UploadUtilities.class);
				MockedStatic<ClusterUtil> cluster = mockStatic(ClusterUtil.class);
				MockedConstruction<RemoteModelEngine> remoteModels = mockConstruction(RemoteModelEngine.class);
				MockedConstruction<TextGenerationEngine> chatModels = mockConstruction(TextGenerationEngine.class);
				MockedConstruction<TextEmbeddingsEngine> embedders = mockConstruction(TextEmbeddingsEngine.class);
				MockedConstruction<RerankEngine> rerankers = mockConstruction(RerankEngine.class);
				MockedConstruction<DesktopCliModelEngine> desktopModels = mockConstruction(DesktopCliModelEngine.class);
				MockedConstruction<ModelRouterEngine> routers = mockConstruction(ModelRouterEngine.class)) {
			utility.when(() -> Utility.validateName("Test Model")).thenReturn(true);
			metadata.when(() -> SecurityModelMetadataUtils.normalizeModelDetails(anyMap())).thenCallRealMethod();
			metadata.when(() -> SecurityModelMetadataUtils.getModelEngineProperties(anyMap())).thenCallRealMethod();
			uploads.when(() -> UploadUtilities.generateSpecificEngineFolder(any(), anyString(), anyString()))
					.thenReturn(this.directory.toFile());
			uploads.when(
					() -> UploadUtilities.createTemporaryModelSmss(anyString(), anyString(), anyString(), anyMap()))
					.thenAnswer(invocation -> {
						Map<String, Object> properties = invocation.getArgument(3);
						assertFalse(properties.containsKey("TAG"));
						assertFalse(properties.containsKey(Constants.DESCR));
						return Files
								.createFile(this.directory.resolve(invocation.getArgument(0, String.class) + ".temp"))
								.toFile();
					});
			uploads.when(() -> UploadUtilities.getEngineReturnData(eq(user), anyString())).thenReturn(Map.of());
			engines.when(() -> SecurityEngineUtils.updateEngineMetadata(eq(user), anyString(), anyMap()))
					.thenAnswer(invocation -> {
						saved.putAll(invocation.getArgument(2));
						return null;
					});

			reactor.execute();

			if (saved.isEmpty()) {
				engines.verify(() -> SecurityEngineUtils.updateEngineMetadata(any(), anyString(), anyMap()), never());
			}
		}
		return saved;
	}
}
