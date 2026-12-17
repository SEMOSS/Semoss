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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.hc.core5.http.ContentType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import prerna.SemossUnitTest;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.responses.EmbeddingsModelEngineResponse;
import prerna.om.Insight;
import prerna.security.HttpHelperUtility;
import prerna.security.HttpStatusException;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * Adding, reading and removing the records of an S3 vector index. S3 lists a
 * page of them at a time, and limits how many one request adds or deletes.
 */
class AwsS3VectorDatabaseEngineUnitTests extends SemossUnitTest {

	private static final String URL = "https://s3vectors.example.com";
	private static final String FIRST_PAGE = """
			{"vectors": [{"key": "a", "metadata": {"Source": "one.pdf", "Tokens": 12}}, {"key": "b"}],
				"nextToken": "page-2"}""";
	private static final String LAST_PAGE = """
			{"vectors": [{"key": "c", "metadata": {"Source": "two.pdf"}}]}""";

	@TempDir
	Path folder;

	private final Properties smss = new Properties();
	private final AwsS3VectorDatabaseEngine engine = new AwsS3VectorDatabaseEngine();

	@BeforeEach
	void openTheEngine() throws Exception {
		this.smss.setProperty(Constants.ENGINE, "id");
		this.smss.setProperty(Constants.ENGINE_ALIAS, "name");
		this.smss.setProperty(Constants.CONTENT_LENGTH, "10");
		this.smss.setProperty(Constants.CONTENT_OVERLAP, "0");
		this.smss.setProperty(Constants.HOSTNAME, URL);
		this.smss.setProperty("API_KEY", "a-key");
		this.smss.setProperty("SECRET_KEY", "a-secret");
		this.smss.setProperty("INDEX_NAME", "documents");
		this.smss.setProperty("DIMENSION", "2");
		this.smss.setProperty("DISTANCE_METRIC", "cosine");
		this.smss.setProperty("VECTOR_BUCKET_NAME", "bucket");
		try (var folders = mockStatic(EngineUtility.class, call -> this.folder.toString());
				var http = mockStatic(HttpHelperUtility.class)) {
			this.engine.open(this.smss);
		}
	}

	@Test
	void aNewIndexDoesNotFilterOnTheTextOfAChunk() throws Exception {
		assertEquals(List.of("Content"), nonFilterableKeysOfANewIndex());
	}

	@Test
	void aNewIndexDoesNotFilterOnTheConfiguredKeys() throws Exception {
		this.smss.setProperty("NON_FILTERABLE_KEYS", " Divider, Content ,,Part");

		assertEquals(List.of("Content", "Divider", "Part"), nonFilterableKeysOfANewIndex());
	}

	@Test
	void anExistingIndexIsUsedAsItIs() throws Exception {
		for (String index : List.of("{}", "{\"index\": {\"indexName\": \"documents\"}}", """
				{"index": {"metadataConfiguration": {"nonFilterableMetadataKeys": ["string"]}}}""", """
				{"index": {"metadataConfiguration": {"nonFilterableMetadataKeys": ["Content"]}}}""")) {
			List<String> requests = new ArrayList<>();

			openAnotherEngine(requests, index);

			assertEquals(1, requests.size(), index);
		}
	}

	@Test
	void everyPageIsRead() throws Exception {
		List<String> requests = new ArrayList<>();
		List<Map<String, Object>> records = listAllRecords(requests, FIRST_PAGE, LAST_PAGE);

		assertEquals(List.of("a", "b", "c"), records.stream().map(record -> record.get("AWS_S3_Key")).toList());
		assertEquals("one.pdf", records.get(0).get(VectorDatabaseCSVTable.SOURCE));
		assertEquals(12, records.get(0).get(VectorDatabaseCSVTable.TOKENS));
		assertEquals(2, requests.size());
		assertFalse(json(requests.get(0)).has("nextToken"));
		assertEquals("page-2", json(requests.get(1)).get("nextToken").getAsString());
	}

	@Test
	void aPageThatFailsStopsTheListing() {
		var failure = new HttpStatusException("the second page", 503);
		List<String> requests = new ArrayList<>();

		assertSame(failure,
				assertThrows(HttpStatusException.class, () -> listAllRecords(requests, FIRST_PAGE, failure)));
		assertEquals(2, requests.size());
	}

	@Test
	void aFirstPageThatFailsIsNotAnEmptyIndex() {
		var failure = new HttpStatusException("the first page", 403);

		assertSame(failure, assertThrows(HttpStatusException.class, () -> listAllRecords(new ArrayList<>(), failure)));
	}

	@Test
	void removingADocumentReadsEveryPage() throws Exception {
		List<String> requests = new ArrayList<>();
		answering(requests, () -> {
			this.engine.removeDocument(List.of("one.pdf", "TWO.pdf"), Map.of());
			return null;
		}, FIRST_PAGE, LAST_PAGE, "");

		assertEquals(3, requests.size());
		assertEquals("page-2", json(requests.get(1)).get("nextToken").getAsString());
		assertEquals(List.of("a", "c"), keys(requests.get(2)));
	}

	@Test
	void aLargeDocumentIsRemovedInSeveralRequests() throws Exception {
		String vectors = IntStream.range(0, 501)
				.mapToObj(key -> "{\"key\": \"%d\", \"metadata\": {\"Source\": \"one.pdf\"}}".formatted(key))
				.collect(Collectors.joining(","));
		List<String> requests = new ArrayList<>();
		answering(requests, () -> {
			this.engine.removeDocument(List.of("one.pdf"), Map.of());
			return null;
		}, "{\"vectors\": [" + vectors + "]}", "", "{}");

		assertEquals(3, requests.size());
		assertEquals(500, keys(requests.get(1)).size());
		assertEquals(List.of("500"), keys(requests.get(2)));
	}

	@Test
	void aPageThatFailsRemovesNothing() throws Exception {
		Path documents = Files.createDirectories(Path.of(this.engine.schemaFolder.getPath(), "default", "documents"));
		Path document = Files.writeString(documents.resolve("one.pdf"), "text");
		var failure = new HttpStatusException("the second page", 503);
		List<String> requests = new ArrayList<>();

		assertSame(failure, assertThrows(HttpStatusException.class, () -> answering(requests, () -> {
			this.engine.removeDocument(List.of("one.pdf"), Map.of());
			return null;
		}, FIRST_PAGE, failure)));
		assertEquals(2, requests.size());
		assertTrue(Files.exists(document));
	}

	@Test
	void aLargeDocumentIsAddedInSeveralRequests() throws Exception {
		List<String> requests = new ArrayList<>();
		List<FileEmbeddingStatus> statuses = addEmbeddings(requests, Map.of("one.pdf", 700, "two.pdf", 301), "{}", "{}",
				"{}");

		assertEquals(List.of(500, 500, 1),
				requests.stream().map(request -> json(request).getAsJsonArray("vectors").size()).toList());
		assertEquals(Set.of(new FileEmbeddingStatus("one.pdf", "SUCCESS", 700, 0, 700),
				new FileEmbeddingStatus("two.pdf", "SUCCESS", 301, 0, 301)), Set.copyOf(statuses));
	}

	@Test
	void aRequestStaysUnderTheSizeS3Takes() throws Exception {
		String text = "a".repeat(8 * 1024 * 1024);
		List<String> requests = new ArrayList<>();
		List<FileEmbeddingStatus> statuses = addChunks(requests, Map.of("one.pdf", 5), text, "{}", "{}", "{}");

		assertEquals(List.of(2, 2, 1),
				requests.stream().map(request -> json(request).getAsJsonArray("vectors").size()).toList());
		assertEquals(List.of(new FileEmbeddingStatus("one.pdf", "SUCCESS", 5, 0, 5)), statuses);
	}

	@Test
	void aVectorOverTheSizeIsSentOnItsOwn() throws Exception {
		String text = "\u00e9".repeat(10 * 1024 * 1024);
		List<String> requests = new ArrayList<>();
		addChunks(requests, Map.of("one.pdf", 2), text, "{}", "{}");

		assertEquals(List.of(1, 1),
				requests.stream().map(request -> json(request).getAsJsonArray("vectors").size()).toList());
	}

	@Test
	void aFailurePartWayReportsWhatWasAdded() throws Exception {
		List<String> requests = new ArrayList<>();
		List<FileEmbeddingStatus> statuses = addEmbeddings(requests, Map.of("one.pdf", 700), "{}",
				new HttpStatusException("the second request", 503));

		assertEquals(2, requests.size());
		FileEmbeddingStatus status = statuses.get(0);
		assertEquals("PARTIAL", status.status());
		assertEquals(500, status.insertedRecords());
		assertEquals(200, status.failedRecords());
		assertEquals("Inserted 500 of 700 records of one.pdf: the second request",
				status.error().get(Constants.ERROR_MESSAGE));
	}

	@Test
	void aFailureWithNothingAddedIsThrown() {
		var failure = new HttpStatusException("the first request", 503);

		assertSame(failure, assertThrows(HttpStatusException.class,
				() -> addEmbeddings(new ArrayList<>(), Map.of("one.pdf", 700), failure)));
	}

	@Test
	void aRequestIsSignedForS3Vectors() throws Exception {
		List<String> requests = new ArrayList<>();
		Map<String, String> headers = headersOfOpening(requests);

		String authorization = headers.get("Authorization");
		assertTrue(authorization.startsWith("AWS4-HMAC-SHA256 Credential=a-key/"), authorization);
		assertTrue(authorization.contains("/us-east-1/s3vectors/aws4_request"), authorization);
		assertTrue(authorization.contains("SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date"),
				authorization);
		assertEquals("s3vectors.example.com", headers.get("Host"));
		assertEquals(sha256(requests.get(0)), headers.get("x-amz-content-sha256"));
	}

	@Test
	void theSignedHostHasThePortOfTheUrl() throws Exception {
		this.smss.setProperty(Constants.HOSTNAME, "https://s3vectors.example.com:8443");

		assertEquals("s3vectors.example.com:8443", headersOfOpening(new ArrayList<>()).get("Host"));
	}

	@ParameterizedTest
	@CsvSource({ "https://s3vectors.us-west-2.api.aws, us-west-2",
			"https://s3vectors-fips.us-gov-west-1.api.aws, us-gov-west-1",
			"https://s3vectors.ap-southeast-2.api.aws:443, ap-southeast-2",
			"https://vpce-1a2b-us-east-1a.s3vectors.eu-central-1.vpce.amazonaws.com, eu-central-1",
			"https://s3vectors.example.com, us-east-1", "http://localhost:4566, us-east-1" })
	void aRequestIsSignedForTheRegionOfTheUrl(String url, String region) throws Exception {
		this.smss.setProperty(Constants.HOSTNAME, url);

		assertEquals(region, signedRegion());
	}

	@Test
	void theRegionSettingComesBeforeTheUrl() throws Exception {
		this.smss.setProperty(Constants.HOSTNAME, "https://s3vectors.us-west-2.api.aws");
		this.smss.setProperty("REGION", " eu-west-1 ");
		assertEquals("eu-west-1", signedRegion());

		this.smss.setProperty("REGION", " ");
		assertEquals("us-west-2", signedRegion());
	}

	/**
	 * Adds the chunks of files to the engine, with S3 giving one answer per
	 * request.
	 *
	 * @param requests filled with the body of each request the engine sends
	 * @param chunks   how many chunks each file has
	 * @param answers  for each request in order, the response to return or the
	 *                 exception to throw
	 * @return the status of each file
	 */
	private List<FileEmbeddingStatus> addEmbeddings(List<String> requests, Map<String, Integer> chunks,
			Object... answers) throws Exception {
		return addChunks(requests, chunks, "some text", answers);
	}

	private List<FileEmbeddingStatus> addChunks(List<String> requests, Map<String, Integer> chunks, String text,
			Object... answers) throws Exception {
		VectorDatabaseCSVTable table = new VectorDatabaseCSVTable();
		chunks.forEach((file, count) -> {
			for (int part = 0; part < count; part++) {
				table.addRow(file, "text", "page", String.valueOf(part), 5, text);
			}
		});
		var embeddings = mock(EmbeddingsModelEngineResponse.class);
		when(embeddings.getResponse()).thenReturn(Collections.nCopies(table.getRows().size(), List.of(0.1, 0.2)));
		IModelEngine embedder = mock(IModelEngine.class);
		when(embedder.embeddings(any(), any(), any())).thenReturn(embeddings);

		this.engine.modelPropsLoaded = true;
		try (var models = mockStatic(Utility.class, CALLS_REAL_METHODS)) {
			models.when(() -> Utility.getModel(any())).thenReturn(embedder);
			return answering(requests, () -> this.engine.addEmbeddings(table, mock(Insight.class), Map.of()), answers);
		}
	}

	/**
	 * Opens an engine whose index S3 does not have, so it creates one.
	 *
	 * @return the keys the new index does not filter on
	 */
	private List<String> nonFilterableKeysOfANewIndex() throws Exception {
		List<String> requests = new ArrayList<>();
		openAnotherEngine(requests, new HttpStatusException("no such index", 404), "{}");

		return json(requests.get(1)).getAsJsonObject("metadataConfiguration")
				.getAsJsonArray("nonFilterableMetadataKeys").asList().stream().map(JsonElement::getAsString).toList();
	}

	private void openAnotherEngine(List<String> requests, Object... answers) throws Exception {
		try (var folders = mockStatic(EngineUtility.class, call -> this.folder.toString())) {
			answering(requests, () -> {
				new AwsS3VectorDatabaseEngine().open(this.smss);
				return null;
			}, answers);
		}
	}

	/**
	 * Opens an engine and reads the region its request is signed for, the third
	 * part of {@code Credential=key/date/region/s3vectors/aws4_request}.
	 */
	private String signedRegion() throws Exception {
		return headersOfOpening(new ArrayList<>()).get("Authorization").split("/")[2];
	}

	/**
	 * Opens an engine whose index S3 already has, which takes one request.
	 *
	 * @param requests filled with the body of that request
	 * @return the headers of that request, found by name in any case
	 */
	private Map<String, String> headersOfOpening(List<String> requests) throws Exception {
		Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
		try (var folders = mockStatic(EngineUtility.class, call -> this.folder.toString());
				var http = mockStatic(HttpHelperUtility.class)) {
			http.when(() -> HttpHelperUtility.postRequestStringBody(any(), any(), any(), any(ContentType.class), any(),
					any(), any())).thenAnswer(call -> {
						headers.putAll(call.getArgument(1));
						requests.add(call.getArgument(2));
						return "{}";
					});
			new AwsS3VectorDatabaseEngine().open(this.smss);
		}
		return headers;
	}

	private List<Map<String, Object>> listAllRecords(List<String> requests, Object... answers) throws Exception {
		return answering(requests, () -> this.engine.listAllRecords(Map.of()), answers);
	}

	/**
	 * Runs a call to the engine, with S3 giving one answer per request.
	 *
	 * @param requests filled with the body of each request the engine sends
	 * @param action   the call to the engine
	 * @param answers  for each request in order, the response to return or the
	 *                 exception to throw; a request beyond the last one fails the
	 *                 test
	 * @return what the call returns
	 */
	private static <T> T answering(List<String> requests, Callable<T> action, Object... answers) throws Exception {
		try (var http = mockStatic(HttpHelperUtility.class)) {
			http.when(() -> HttpHelperUtility.postRequestStringBody(any(), any(), any(), any(ContentType.class), any(),
					any(), any())).thenAnswer(call -> {
						requests.add(call.getArgument(2));
						if (requests.size() > answers.length) {
							throw new AssertionError("Sent a request after the last answer");
						}
						Object answer = answers[requests.size() - 1];
						if (answer instanceof Exception failure) {
							throw failure;
						}
						return answer;
					});
			return action.call();
		}
	}

	private static String sha256(String text) throws Exception {
		return HexFormat.of()
				.formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
	}

	private static JsonObject json(String request) {
		return JsonParser.parseString(request).getAsJsonObject();
	}

	private static List<String> keys(String deleteRequest) {
		return json(deleteRequest).getAsJsonArray("keys").asList().stream().map(JsonElement::getAsString).toList();
	}
}
