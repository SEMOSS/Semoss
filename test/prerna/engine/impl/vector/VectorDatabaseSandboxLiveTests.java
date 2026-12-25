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
package prerna.engine.impl.vector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.pgvector.PGvector;

import prerna.engine.api.IModelEngine;
import prerna.engine.impl.AbstractEngineSandboxLiveTests;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.sablecc2.PixelRunner;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.H2QueryUtil;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * Vector databases with a real python process in a real jail. A Faiss one chunks an uploaded document,
 * asks the server for its embeddings, keeps its index, and finds the document again after a restart.
 */
class VectorDatabaseSandboxLiveTests extends AbstractEngineSandboxLiveTests {

	private static final String EMBEDDER = "embedder-id";

	/** An insight that answers the embeddings a process asks for: how often some words are there. */
	private static final class EmbeddingInsight extends Insight {
		private static final Pattern TEXT = Pattern.compile("<encode>(.*?)</encode>", Pattern.DOTALL);
		private static final List<String> WORDS = List.of("harbor", "garden", "the", "a");

		@Override
		public PixelRunner runPixel(String pixel) {
			List<List<Double>> vectors = new ArrayList<>();
			for (Matcher text = TEXT.matcher(pixel); text.find();) {
				String words = text.group(1).toLowerCase();
				vectors.add(WORDS.stream().map(word -> words.split(word, -1).length - 1 + 0.1).toList());
			}
			PixelRunner runner = new PixelRunner();
			runner.setInsight(this);
			runner.addResult(pixel, new NounMetadata(new HashMap<>(Map.of("response", vectors)), PixelDataType.MAP),
					false);
			return runner;
		}
	}

	/** A database whose process asks an {@link EmbeddingInsight} for embeddings. */
	private static final class Database extends FaissDatabaseEngine {
		@Override
		protected void startServer(int port) {
			super.startServer(port);
			// a process calls the server through the insight it was started with
			Insight embeddings = new EmbeddingInsight();
			embeddings.setInsightId(this.pyTranslator.getGlobalStoreInsight().getInsightId());
			InsightStore.getInstance().put(embeddings);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aDatabaseKeepsAndSearchesItsDocuments(String mode) throws Exception {
		use(mode);
		needsHuggingFace();
		IModelEngine embedder = embedder();
		Insight insight = new Insight();
		InsightStore.getInstance().put(insight);
		Path folder = Path.of(insight.getInsightFolder());
		Path harbor = Files.writeString(folder.resolve("harbor.txt"), "The harbor opens at six. The harbor is deep.");
		Path garden = Files.writeString(folder.resolve("garden.txt"), "A garden needs water. A garden needs sun.");
		Properties smss = new Properties();
		smss.setProperty(Constants.EMBEDDER_ENGINE_ID, EMBEDDER);

		try (MockedStatic<Utility> utility = mockStatic(Utility.class, Mockito.CALLS_REAL_METHODS)) {
			utility.when(() -> Utility.getModel(EMBEDDER)).thenReturn(embedder);
			FaissDatabaseEngine engine = openEngine(new Database(), "faiss-id", smss);

			engine.addDocument(List.of(harbor.toString(), garden.toString()),
					new HashMap<>(Map.of(Constants.INSIGHT, insight)));

			assertEquals("harbor.txt", bestMatch(engine, insight, "When does the harbor open?"));
			Path assets = home.resolve("vector/Probe__faiss-id/app_root/version/assets");
			assertTrue(Files.exists(assets.resolve("schema/default/documents/harbor.txt")));
			assertTrue(Files.isDirectory(home.resolve("engine-cache/faiss-id/huggingface")));
			assertJailed(expression -> engine.pyTranslator.runDirectPyNoCancelTrace(expression));

			// a new process reads the index the last one wrote
			engine.close();
			assertEquals(0, jails().length);
			assertEquals("garden.txt", bestMatch(engine, insight, "What does a garden need?"));

			engine.removeDocument(List.of("garden.txt"), new HashMap<>(Map.of(Constants.INSIGHT, insight)));
			assertFalse(Files.exists(assets.resolve("schema/default/documents/garden.txt")));
			assertEquals("harbor.txt", bestMatch(engine, insight, "What does a garden need?"));
		}
	}

	/** The database itself is not real: this is about the process that splits the documents. */
	@ParameterizedTest
	@ValueSource(strings = { "NONO", "FAKECHROOT" })
	void aPgVectorDatabaseSplitsItsDocuments(String mode) throws Exception {
		use(mode);
		needsHuggingFace();
		IModelEngine embedder = embedder();
		Insight insight = new Insight();
		Path document = Files.writeString(Path.of(insight.getInsightFolder()).resolve("harbor.txt"),
				"The harbor opens at six. ".repeat(60));
		Properties smss = new Properties();
		smss.setProperty(Constants.EMBEDDER_ENGINE_ID, EMBEDDER);
		smss.setProperty(Constants.USE_CONNECTION_POOLING, "false");
		smss.setProperty(Constants.RDBMS_TYPE, "POSTGRES");
		smss.setProperty("PGVECTOR_TABLE_NAME", "PROBE");
		smss.setProperty(Constants.CONTENT_LENGTH, "100");
		H2QueryUtil queries = mock(H2QueryUtil.class);
		when(queries.getConnectionUserKey()).thenReturn(AbstractSqlQueryUtil.USERNAME);
		when(queries.getConnectionPasswordKey()).thenReturn(AbstractSqlQueryUtil.PASSWORD);
		Connection connection = mock(Connection.class);
		when(connection.createStatement()).thenReturn(mock(Statement.class));
		List<String> split = new ArrayList<>();
		PGVectorDatabaseEngine engine = new PGVectorDatabaseEngine() {
			@Override
			public List<FileEmbeddingStatus> addEmbeddingFiles(List<File> files, Insight insight,
					Map<String, Object> parameters) throws Exception {
				for (File file : files) {
					split.addAll(Files.readAllLines(file.toPath()));
				}
				return List.of();
			}
		};

		try (MockedStatic<Utility> utility = mockStatic(Utility.class, Mockito.CALLS_REAL_METHODS);
				MockedStatic<SqlQueryUtilFactory> factory = mockStatic(SqlQueryUtilFactory.class);
				MockedStatic<AbstractSqlQueryUtil> connections = mockStatic(AbstractSqlQueryUtil.class);
				MockedStatic<PGvector> vectors = mockStatic(PGvector.class)) {
			utility.when(() -> Utility.getModel(EMBEDDER)).thenReturn(embedder);
			factory.when(() -> SqlQueryUtilFactory.initialize(any())).thenReturn(queries);
			connections.when(() -> AbstractSqlQueryUtil.makeConnection(any(AbstractSqlQueryUtil.class), any(),
					any(CaseInsensitiveProperties.class))).thenReturn(connection);
			openEngine(engine, "pg-id", smss);

			engine.addDocument(List.of(document.toString()), new HashMap<>(Map.of(Constants.INSIGHT, insight)));

			// the header, and more than one chunk
			assertTrue(split.size() > 2, split.toString());
			assertEquals(1, jails().length);
			engine.close();
			assertEquals(0, jails().length);
		}
	}

	private static IModelEngine embedder() {
		IModelEngine embedder = mock(IModelEngine.class);
		Properties model = new Properties();
		model.setProperty(Constants.MODEL, "sentence-transformers/all-MiniLM-L6-v2");
		model.setProperty(IModelEngine.MODEL_TYPE, "EMBEDDED");
		model.setProperty(Constants.MAX_TOKENS, "256");
		EmbedderStubs.answerFrom(embedder, model);
		return embedder;
	}

	private static String bestMatch(FaissDatabaseEngine engine, Insight insight, String question) {
		List<Map<String, Object>> found = engine.nearestNeighborCall(insight, question, 1, new HashMap<>());
		assertEquals(1, found.size());
		return String.valueOf(found.get(0).get("Source"));
	}
}
