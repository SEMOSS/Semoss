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

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;
import org.apache.hc.core5.http.ContentType;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import prerna.cluster.util.ClusterUtil;
import prerna.cluster.util.DeleteFilesFromEngineRunner;
import prerna.engine.api.EmbeddingPurposeEnum;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.VectorDatabaseTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.model.responses.EmbeddingsModelEngineResponse;
import prerna.om.Insight;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.security.HttpHelperUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.auth.aws.signer.AwsV4HttpSigner;
import software.amazon.awssdk.http.auth.spi.signer.SignedRequest;
import software.amazon.awssdk.regions.Region;

public class AwsS3VectorDatabaseEngine extends AbstractVectorDatabaseEngine {

	private static final Logger classLogger = LogManager.getLogger(AwsS3VectorDatabaseEngine.class);

	private static final String INDEX_NAME = "INDEX_NAME";
	private static final String DATA_TYPE = "DATA_TYPE";
	private static final String DIMENSION = "DIMENSION";
	private static final String DISTANCE_METRIC = "DISTANCE_METRIC";
	private static final String INDEX_NAME_PATTERN = "^[a-z0-9](?:[a-z0-9-]{0,126}[a-z0-9])?$";

	private static final String API_KEY = "API_KEY";
	private static final String SECRET_KEY = "SECRET_KEY";
	private static final String REGION = "REGION";
	private static final String VECTOR_BUCKET_NAME = "VECTOR_BUCKET_NAME";
	private static final String NON_FILTERABLE_KEYS = "NON_FILTERABLE_KEYS";

	/**
	 * The region in an S3 Vectors host name, such as
	 * {@code s3vectors.us-west-2.api.aws} or, for a VPC endpoint,
	 * {@code vpce-1a2b.s3vectors.us-west-2.vpce.amazonaws.com}
	 */
	private static final Pattern REGION_IN_URL = Pattern
			.compile("[/.]s3vectors(?:-fips)?\\.([a-z]+(?:-[a-z]+)+-\\d+)\\.");

	private static final String CREATE_INDEX_ENDPOINT = "/CreateIndex";
	private static final String GET_INDEX_ENDPOINT = "/GetIndex";
	private static final String PUT_VECTORS_ENDPOINT = "/PutVectors";
	private static final String LIST_VECTORS_ENDPOINT = "/ListVectors";
	private static final String DELETE_VECTORS_ENDPOINT = "/DeleteVectors";
	private static final String QUERY_VECTORS_ENDPOINT = "/QueryVectors";

	// the most vectors S3 adds or deletes in one request
	private static final int MAX_VECTORS_PER_REQUEST = 500;
	// S3 takes requests of up to 20 MiB; the rest is for the fields around the
	// vectors
	private static final int MAX_VECTOR_BYTES_PER_REQUEST = 19 * 1024 * 1024;

	private String apiKey = null;
	private String secretKey = null;
	private String indexName = null;
	private String distanceMetric = null;
	private String vectorBucketName = null;
	private String dataType = "float32";
	private int dimension = 1024;
	private String awsS3VectorUrl = null;
	/** The region requests are signed for, which is the one the bucket is in */
	private String region = null;
	/** The metadata a new index stores and returns but does not filter on */
	private Set<String> nonFilterableKeys = Set.of();

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);
		this.awsS3VectorUrl = this.smssProp.getProperty(Constants.HOSTNAME);
		this.region = ValueUtils.trimToNull(smssProp.getProperty(REGION));
		if (this.region == null) {
			this.region = regionOf(this.awsS3VectorUrl);
		}

		this.apiKey = smssProp.getProperty(API_KEY);
		if (this.apiKey == null || (this.apiKey = this.apiKey.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define the api key");
		}
		this.secretKey = smssProp.getProperty(SECRET_KEY);
		if (this.secretKey == null || (this.secretKey = this.secretKey.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define the secret key");
		}

		this.indexName = this.smssProp.getProperty(INDEX_NAME);
		if (!this.indexName.matches(INDEX_NAME_PATTERN)) {
			throw new IllegalArgumentException(
					"Index name must only contain lowercase letters, digits or dashes, cannot start or end with dashes and is limited to 128 characters");
		}

		String dimensionStr = smssProp.getProperty(DIMENSION);
		if (dimensionStr == null || dimensionStr.trim().isEmpty()) {
			throw new IllegalArgumentException("Dimension is required");
		}
		try {
			this.dimension = Integer.parseInt(dimensionStr.trim());
			if (this.dimension < 1 || this.dimension > 4096) {
				throw new IllegalArgumentException("Dimension must be between 1 and 4096");
			}
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException("Dimension must be an integer", e);
		}

		String dataTypeInput = smssProp.getProperty(DATA_TYPE);
		if (dataTypeInput != null && !(dataTypeInput = dataTypeInput.trim()).isEmpty()) {
			this.dataType = dataTypeInput;
		}

		this.distanceMetric = smssProp.getProperty(DISTANCE_METRIC);
		if (this.distanceMetric == null
				|| !(this.distanceMetric = this.distanceMetric.trim()).matches("(?i)(cosine|euclidean)")) {
			throw new IllegalArgumentException("distanceMetric must be either 'cosine' or 'euclidean'");
		}

		this.vectorBucketName = smssProp.getProperty(VECTOR_BUCKET_NAME);
		if (this.vectorBucketName == null || (this.vectorBucketName = this.vectorBucketName.trim()).isEmpty()) {
			classLogger.error("S3 Vector Bucket name is required");
			throw new IllegalArgumentException("S3 Vector Bucket name is required");
		}

		// a filterable value is at most 2 KB, and the text of a chunk can be longer
		this.nonFilterableKeys = new LinkedHashSet<>();
		this.nonFilterableKeys.add(VectorDatabaseCSVTable.CONTENT);
		this.nonFilterableKeys.addAll(ValueUtils.splitValues(smssProp.getProperty(NON_FILTERABLE_KEYS), true));
		// If index doesn't exist, we create it
		getOrCreateIndexIfNotExists();
	}

	@Override
	public List<FileEmbeddingStatus> addEmbeddings(VectorDatabaseCSVTable vectorCsvTable, Insight insight,
			Map<String, Object> parameters) throws Exception {
		if (!modelPropsLoaded) {
			verifyModelProps();
		}

		if (insight == null) {
			throw new IllegalArgumentException("Insight must be provided to run Model Engine Encoder");
		}

		IModelEngine embeddingsEngine = Utility.getModel(this.embedderEngineId);

		// Generate embeddings for all rows
		vectorCsvTable.generateAndAssignEmbeddings(embeddingsEngine, insight);
		Map<String, Integer> fileRecordCountMap = new HashMap<>();
		List<JsonObject> vectorList = new ArrayList<>();
		Map<String, Integer> sourceId = new HashMap<>();

		for (VectorDatabaseCSVRow row : vectorCsvTable.getRows()) {
			String source = row.getSource();
			fileRecordCountMap.put(source, fileRecordCountMap.getOrDefault(source, 0) + 1);
			int index = sourceId.getOrDefault(source, 0);
			sourceId.put(source, index + 1);
			JsonObject vectorObject = new JsonObject();
			// Unique vector key
			String vectorKey = sanitizeKey(source) + "_" + index;
			vectorObject.addProperty("key", vectorKey);

			// Add vector data (float32)
			JsonArray embeddingArray = convertListNumToJsonArray(row.getEmbeddings());
			JsonObject data = new JsonObject();
			data.add("float32", embeddingArray);
			vectorObject.add("data", data);

			// Metadata
			JsonObject metadata = new JsonObject();
			metadata.addProperty(VectorDatabaseCSVTable.SOURCE, row.getSource());
			metadata.addProperty(VectorDatabaseCSVTable.MODALITY, row.getModality());
			metadata.addProperty(VectorDatabaseCSVTable.DIVIDER, row.getDivider());
			metadata.addProperty(VectorDatabaseCSVTable.PART, row.getPart());
			metadata.addProperty(VectorDatabaseCSVTable.TOKENS, row.getTokens());
			metadata.addProperty(VectorDatabaseCSVTable.CONTENT, row.getContent());
			vectorObject.add("metadata", metadata);

			vectorList.add(vectorObject);
		}

		// Add the vectors, as many at a time as one request takes, and count the ones
		// stored for each file
		List<VectorDatabaseCSVRow> rows = vectorCsvTable.getRows();
		Map<String, Integer> insertedCountMap = new HashMap<>();
		int insertedCount = 0;
		Exception failure = null;
		int end = 0;
		for (int start = 0; start < vectorList.size() && failure == null; start = end) {
			end = endOfRequest(vectorList, start);
			try {
				if (putVectors(vectorList.subList(start, end))) {
					for (VectorDatabaseCSVRow row : rows.subList(start, end)) {
						insertedCountMap.merge(row.getSource(), 1, Integer::sum);
					}
					insertedCount += end - start;
				}
			} catch (Exception e) {
				// with nothing stored, the whole call fails
				if (insertedCount == 0) {
					throw e;
				}
				classLogger.error("Stopped after inserting {} of {} vectors into vector database {}", insertedCount,
						vectorList.size(), this.engineId, e);
				failure = e;
			}
		}

		List<FileEmbeddingStatus> fileStatusList = new ArrayList<>();
		for (Map.Entry<String, Integer> entry : fileRecordCountMap.entrySet()) {
			String file = entry.getKey();
			int totalRecords = entry.getValue();
			int inserted = insertedCountMap.getOrDefault(file, 0);
			long failed = totalRecords - inserted;
			String status;
			if (inserted == totalRecords) {
				status = "SUCCESS";
			} else if (inserted > 0 && inserted < totalRecords) {
				status = "PARTIAL";
			} else {
				status = "FAILED";
			}

			FileEmbeddingStatus fileStatus = new FileEmbeddingStatus(file, status, inserted, failed, totalRecords);
			if (failure != null && failed > 0) {
				fileStatus = fileStatus.withError(buildEmbeddingError("Inserted " + inserted + " of " + totalRecords
						+ " records of " + file + ": " + failure.getMessage(), failure));
			}
			fileStatusList.add(fileStatus);
		}
		classLogger.info("Inserted {} of {} vectors into AWS S3 vector index {}", insertedCount, vectorList.size(),
				this.indexName);
		return fileStatusList;
	}

	/**
	 * Where the request that starts at a vector ends, so that it holds as many
	 * vectors as S3 takes at a time, by their number and by their size.
	 *
	 * @param vectors the vectors to store
	 * @param start   the index of the first vector of the request
	 * @return the index after its last vector; a request has at least one
	 */
	private static int endOfRequest(List<JsonObject> vectors, int start) {
		int last = Math.min(start + MAX_VECTORS_PER_REQUEST, vectors.size());
		long bytes = 0;
		for (int end = start; end < last; end++) {
			// one more for the comma between vectors
			bytes += vectors.get(end).toString().getBytes(StandardCharsets.UTF_8).length + 1;
			if (bytes > MAX_VECTOR_BYTES_PER_REQUEST && end > start) {
				return end;
			}
		}
		return last;
	}

	/**
	 * Stores vectors in the index with one request.
	 *
	 * @param vectors the vectors, at most {@link #MAX_VECTORS_PER_REQUEST}
	 * @return whether S3 stored them
	 */
	private boolean putVectors(List<JsonObject> vectors) {
		JsonArray vectorArray = new JsonArray();
		for (JsonObject vector : vectors) {
			vectorArray.add(vector);
		}
		JsonObject putRequest = new JsonObject();
		putRequest.addProperty("indexName", this.indexName);
		putRequest.addProperty("vectorBucketName", this.vectorBucketName);
		putRequest.add("vectors", vectorArray);

		String body = putRequest.toString();
		String response = ValueUtils.trimToNull(HttpHelperUtility.postRequestStringBody(
				this.awsS3VectorUrl + PUT_VECTORS_ENDPOINT, generateHeaders(body, PUT_VECTORS_ENDPOINT), body,
				ContentType.APPLICATION_JSON, null, null, null));
		if (response == null) {
			throw new IllegalArgumentException("No response received from AWS S3 Vectors endpoint");
		}

		// AWS S3 returns "{}" for success
		boolean stored = response.equals("{}");
		if (!stored) {
			classLogger.warn("Unexpected response while adding vectors: {}", response);
		}
		return stored;
	}

	@Override
	public void removeDocument(List<String> fileNames, Map<String, Object> parameters) throws Exception {
		// checked before anything is deleted, remotely or locally
		final String DOCUMENT_FOLDER = ownDocumentsFolder(parameters);

		// 1. Find the vectors of these files in S3 Vector DB
		List<String> keysToDelete = getVectorKeys(fileNames);

		// 2. Delete them, as many at a time as one request takes
		String deleteUrl = this.awsS3VectorUrl + DELETE_VECTORS_ENDPOINT;
		for (int start = 0; start < keysToDelete.size(); start += MAX_VECTORS_PER_REQUEST) {
			int end = Math.min(start + MAX_VECTORS_PER_REQUEST, keysToDelete.size());
			JsonArray keysArray = new JsonArray();
			for (String key : keysToDelete.subList(start, end)) {
				keysArray.add(key);
			}

			JsonObject deleteRequest = new JsonObject();
			deleteRequest.addProperty("indexName", this.indexName);
			deleteRequest.addProperty("vectorBucketName", this.vectorBucketName);
			deleteRequest.add("keys", keysArray);

			String deleteResponse = HttpHelperUtility.postRequestStringBody(deleteUrl,
					generateHeaders(deleteRequest.toString(), DELETE_VECTORS_ENDPOINT), deleteRequest.toString(),
					ContentType.APPLICATION_JSON, null, null, null);

			// an empty body or an empty JSON object is a success
			deleteResponse = ValueUtils.trimToEmpty(deleteResponse);
			if (!deleteResponse.isEmpty() && !deleteResponse.equals("{}")) {
				classLogger.warn("Unexpected response while deleting vectors: {}", deleteResponse);
			}
		}
		if (keysToDelete.isEmpty()) {
			classLogger.warn("No matching keys found for files: {}", fileNames);
		} else {
			classLogger.info("Deleted {} vectors from vector database {}", keysToDelete.size(), this.engineId);
		}

		// 3. Delete files from local storage
		List<String> filesToRemoveFromCloud = new ArrayList<>();
		for (String name : fileNames) {
			Path namePath = Paths.get(name).getFileName();
			if (namePath == null) {
				continue;
			}
			String documentName = namePath.toString();
			File documentFile = storedDocumentToRemove(new File(DOCUMENT_FOLDER), documentName);

			if (documentFile != null) {
				try {
					FileUtils.forceDelete(documentFile);
				} catch (IOException e) {
					classLogger.error("Failed to delete document {}", documentFile, e);
				}
				filesToRemoveFromCloud.add(documentFile.getAbsolutePath());
			}
		}

		// 4. Delete from cloud if in cluster
		if (ClusterUtil.IS_CLUSTER) {
			Thread deleteFilesFromCloudThread = new Thread(new DeleteFilesFromEngineRunner(engineId,
					this.getCatalogType(), filesToRemoveFromCloud.toArray(new String[0])));
			deleteFilesFromCloudThread.start();
		}
	}

	/**
	 * The keys of every vector made from the given files, read from all the pages
	 * of the index.
	 *
	 * @param fileNames the files, by the source name their vectors carry
	 * @return the keys, empty when no vector comes from these files
	 */
	private List<String> getVectorKeys(List<String> fileNames) {
		JsonObject listRequest = new JsonObject();
		listRequest.addProperty("indexName", this.indexName);
		listRequest.addProperty("vectorBucketName", this.vectorBucketName);
		listRequest.addProperty("maxResults", 500);
		listRequest.addProperty("returnMetadata", true);
		listRequest.addProperty("returnData", false);

		List<String> keys = new ArrayList<>();
		String listUrl = this.awsS3VectorUrl + LIST_VECTORS_ENDPOINT;
		String nextToken = null;
		do {
			if (nextToken != null) {
				listRequest.addProperty("nextToken", nextToken);
			}
			String listResponse = HttpHelperUtility.postRequestStringBody(listUrl,
					generateHeaders(listRequest.toString(), LIST_VECTORS_ENDPOINT), listRequest.toString(),
					ContentType.APPLICATION_JSON, null, null, null);
			if (ValueUtils.isBlank(listResponse)) {
				break;
			}

			JsonObject responseJson = JsonParser.parseString(listResponse).getAsJsonObject();
			JsonArray vectors = responseJson.getAsJsonArray("vectors");
			if (vectors != null) {
				for (JsonElement vectorElement : vectors) {
					JsonObject vectorObj = vectorElement.getAsJsonObject();
					JsonObject metadata = vectorObj.getAsJsonObject("metadata");
					if (metadata != null && metadata.has(VectorDatabaseCSVTable.SOURCE)) {
						String source = metadata.get(VectorDatabaseCSVTable.SOURCE).getAsString();
						if (fileNames.stream().anyMatch(source::equalsIgnoreCase)) {
							keys.add(vectorObj.get("key").getAsString());
						}
					}
				}
			}

			JsonElement next = responseJson.get("nextToken");
			nextToken = next == null || next.isJsonNull() ? null : ValueUtils.trimToNull(next.getAsString());
		} while (nextToken != null);

		return keys;
	}

	// the documents folder of one of this engine's own index classes, so it never
	// leaves this engine's schema folder
	private String ownDocumentsFolder(Map<String, Object> parameters) {
		String indexClass = this.defaultIndexClass;
		if (parameters != null && parameters.containsKey("indexClass")) {
			indexClass = (String) parameters.get("indexClass");
		}
		boolean known = indexClass != null
				&& (indexClass.equals(this.defaultIndexClass) || this.indexClasses.contains(indexClass));
		if (!known || !Utility.isSafePathSegment(indexClass)) {
			classLogger.warn("Refused an index class this engine does not have: {}",
					Utility.cleanLogString(indexClass));
			throw new IllegalArgumentException("Unknown index class: " + indexClass);
		}
		return this.schemaFolder.getAbsolutePath() + FILE_SEPARATOR + indexClass + FILE_SEPARATOR
				+ DOCUMENTS_FOLDER_NAME;
	}

	@Override
	protected List<Map<String, Object>> nearestNeighborCall(Insight insight, String searchStatement, Number limit,
			Map<String, Object> parameters) {

		if (insight == null) {
			throw new IllegalArgumentException("Insight must be provided to run Model Engine Encoder");
		}

		if (!this.modelPropsLoaded) {
			verifyModelProps();
		}

		// Generate query vector using your embedder engine
		IModelEngine engine = Utility.getModel(this.embedderEngineId);
		EmbeddingsModelEngineResponse embeddingsResponse = engine.embeddings(Arrays.asList(searchStatement), insight,
				EmbeddingPurposeEnum.QUERY.toParameters());
		List<Double> vector = embeddingsResponse.getResponse().get(0);

		// Build request body for /QueryVectors
		JsonObject requestBody = new JsonObject();
		requestBody.addProperty("indexName", this.indexName);
		requestBody.addProperty("vectorBucketName", this.vectorBucketName);

		requestBody.addProperty("topK", limit.intValue());
		requestBody.addProperty("returnMetadata", true);
		requestBody.addProperty("returnDistance", true);

		// Query vector array
		JsonArray queryVectorArray = new JsonArray();
		for (Number val : vector) {
			queryVectorArray.add(val.floatValue());
		}

		JsonObject queryVectorObj = new JsonObject();
		queryVectorObj.add("float32", queryVectorArray);
		requestBody.add("queryVector", queryVectorObj);

		AwsVectorQueryFilterTranslationHelper filterBuilder = new AwsVectorQueryFilterTranslationHelper();
		if (parameters.containsKey(AbstractVectorDatabaseEngine.FILTERS_KEY)) {
			List<IQueryFilter> filters = (List<IQueryFilter>) parameters.get(AbstractVectorDatabaseEngine.FILTERS_KEY);

			// Combine multiple filters with AND
			IQueryFilter combinedFilter = filters.size() == 1 ? filters.get(0) : new AndQueryFilter(filters);

			StringBuilder filter = filterBuilder.processAwsFilter(combinedFilter);

			// Parse the filter string into a JsonObject
			JsonObject filterObject = JsonParser.parseString(filter.toString()).getAsJsonObject();

			// Add filter as a JSON object
			requestBody.add("filter", filterObject);
		}

		if (parameters.containsKey(AbstractVectorDatabaseEngine.METADATA_FILTERS_KEY)) {
			List<IQueryFilter> metaFilters = (List<IQueryFilter>) parameters
					.get(AbstractVectorDatabaseEngine.METADATA_FILTERS_KEY);

			IQueryFilter combinedMetaFilter = metaFilters.size() == 1 ? metaFilters.get(0)
					: new AndQueryFilter(metaFilters);

			StringBuilder filter = filterBuilder.processAwsFilter(combinedMetaFilter);
			// Parse the filter string into a JsonObject
			JsonObject filterObject = JsonParser.parseString(filter.toString()).getAsJsonObject();

			// Add filter as a JSON object
			requestBody.add("filter", filterObject);
		}

		// Call AWS S3 Vector endpoint
		String url = this.awsS3VectorUrl + QUERY_VECTORS_ENDPOINT;
		String response = null;
		try {
			response = HttpHelperUtility.postRequestStringBody(url,
					generateHeaders(requestBody.toString(), QUERY_VECTORS_ENDPOINT), requestBody.toString(),
					ContentType.APPLICATION_JSON, null, null, null);
		} catch (Exception e) {
			classLogger.error("Failed to query the vectors of vector database {}", this.engineId, e);
		}

		JsonObject responseJson = JsonParser.parseString(response).getAsJsonObject();
		JsonArray vectors = responseJson.getAsJsonArray("vectors");

		List<Map<String, Object>> vectorSearchResults = new ArrayList<>();
		for (JsonElement resultEl : vectors) {
			JsonObject vectorObj = resultEl.getAsJsonObject();
			JsonObject metadata = vectorObj.getAsJsonObject("metadata");

			Map<String, Object> resultMap = new HashMap<>();
			resultMap.put(VectorDatabaseCSVTable.SOURCE, getJsonValue(metadata.get("Source")));
			resultMap.put(VectorDatabaseCSVTable.MODALITY, getJsonValue(metadata.get("Modality")));
			resultMap.put(VectorDatabaseCSVTable.DIVIDER, getJsonValue(metadata.get("Divider")));
			resultMap.put(VectorDatabaseCSVTable.PART, getJsonValue(metadata.get("Part")));
			resultMap.put(VectorDatabaseCSVTable.TOKENS, getJsonValue(metadata.get("Tokens")));
			resultMap.put(VectorDatabaseCSVTable.CONTENT, getJsonValue(metadata.get("Content")));
			resultMap.put("Score", vectorObj.get("distance"));

			vectorSearchResults.add(resultMap);
		}

		return vectorSearchResults;
	}

	@Override
	public List<Map<String, Object>> listDocuments(Map<String, Object> parameters) {
		File documentsDir = new File(ownDocumentsFolder(parameters));

		List<Map<String, Object>> filesInS3Vector = new ArrayList<>();
		Set<String> uniqueSources = new HashSet<>();

		JsonObject requestBody = new JsonObject();
		requestBody.addProperty("vectorBucketName", this.vectorBucketName);
		requestBody.addProperty("indexName", this.indexName);
		requestBody.addProperty("returnMetadata", true);
		String url = this.awsS3VectorUrl + LIST_VECTORS_ENDPOINT;
		String response;
		try {
			response = HttpHelperUtility.postRequestStringBody(url,
					generateHeaders(requestBody.toString(), LIST_VECTORS_ENDPOINT), requestBody.toString(),
					ContentType.APPLICATION_JSON, null, null, null);

			JsonObject jsonObject = JsonParser.parseString(response).getAsJsonObject();
			JsonArray vectors = jsonObject.getAsJsonArray("vectors");

			for (JsonElement vectorEle : vectors) {
				JsonObject vec = vectorEle.getAsJsonObject();
				JsonObject metadata = vec.getAsJsonObject("metadata");
				if (metadata != null && metadata.has(VectorDatabaseCSVTable.SOURCE)) {
					String source = metadata.get(VectorDatabaseCSVTable.SOURCE).getAsString();

					if (uniqueSources.contains(source))
						continue;
					uniqueSources.add(source);

					Map<String, Object> fileInfo = new HashMap<>();
					fileInfo.put("fileName", source);
					File thisF = storedDocument(documentsDir, source);
					if (thisF != null && thisF.isFile()) {
						long fileSizeInBytes = thisF.length();
						double fileSizeInMB = (double) fileSizeInBytes / (1024);
						SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
						String lastModified = dateFormat.format(new Date(thisF.lastModified()));

						// add file size and last modified into the map
						fileInfo.put("fileSize", fileSizeInMB);
						fileInfo.put("lastModified", lastModified);
					}
					filesInS3Vector.add(fileInfo);
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to list the documents of vector database {}", this.engineId, e);
		}

		return filesInS3Vector;
	}

	@Override
	public List<Map<String, Object>> listAllRecords(Map<String, Object> parameters) {
		List<Map<String, Object>> documentsList = new ArrayList<>();
		String nextToken = null;
		JsonObject requestBody = new JsonObject();
		requestBody.addProperty("vectorBucketName", this.vectorBucketName);
		requestBody.addProperty("indexName", this.indexName);
		requestBody.addProperty("maxResults", 500);
		requestBody.addProperty("returnMetadata", true);
		requestBody.addProperty("returnData", true);
		String url = this.awsS3VectorUrl + LIST_VECTORS_ENDPOINT;
		do {
			if (nextToken != null && !nextToken.isEmpty()) {
				requestBody.addProperty("nextToken", nextToken);
			}

			String response = HttpHelperUtility.postRequestStringBody(url,
					generateHeaders(requestBody.toString(), LIST_VECTORS_ENDPOINT), requestBody.toString(),
					ContentType.APPLICATION_JSON, null, null, null);

			JsonObject responseJson = JsonParser.parseString(response).getAsJsonObject();
			JsonArray vectors = responseJson.getAsJsonArray("vectors");

			if (vectors != null) {
				for (JsonElement ele : vectors) {
					JsonObject vectorObj = ele.getAsJsonObject();
					Map<String, Object> document = new HashMap<>();

					String key = vectorObj.has("key") ? vectorObj.get("key").getAsString() : null;
					document.put("AWS_S3_Key", key);

					JsonObject metadata = vectorObj.has("metadata") && vectorObj.get("metadata").isJsonObject()
							? vectorObj.getAsJsonObject("metadata")
							: null;

					if (metadata != null) {
						document.put(VectorDatabaseCSVTable.SOURCE,
								getJsonValue(metadata.get(VectorDatabaseCSVTable.SOURCE)));
						document.put(VectorDatabaseCSVTable.MODALITY,
								getJsonValue(metadata.get(VectorDatabaseCSVTable.MODALITY)));
						document.put(VectorDatabaseCSVTable.DIVIDER,
								getJsonValue(metadata.get(VectorDatabaseCSVTable.DIVIDER)));
						document.put(VectorDatabaseCSVTable.PART,
								getJsonValue(metadata.get(VectorDatabaseCSVTable.PART)));
						document.put(VectorDatabaseCSVTable.TOKENS,
								getJsonValue(metadata.get(VectorDatabaseCSVTable.TOKENS)));
						document.put(VectorDatabaseCSVTable.CONTENT,
								getJsonValue(metadata.get(VectorDatabaseCSVTable.CONTENT)));
					}

					documentsList.add(document);
				}
			}

			nextToken = responseJson.has("nextToken") && !responseJson.get("nextToken").isJsonNull()
					? responseJson.get("nextToken").getAsString()
					: null;
		} while (nextToken != null && !nextToken.isEmpty());

		return documentsList;
	}

	/**
	 * Creates the index. The text of a chunk and the keys in the
	 * {@code NON_FILTERABLE_KEYS} setting are kept out of what it filters on, which
	 * S3 fixes for the life of an index.
	 *
	 * @throws Exception if S3 does not create it
	 */
	private void createIndexInAwsS3() throws Exception {
		JsonObject request = new JsonObject();
		request.addProperty("dataType", this.dataType);
		request.addProperty("distanceMetric", this.distanceMetric);
		request.addProperty("indexName", this.indexName);
		request.addProperty("vectorBucketName", this.vectorBucketName);
		request.addProperty("dimension", this.dimension);

		JsonObject metadataConfig = new JsonObject();
		JsonArray nonFilterableMetadataKeys = new JsonArray();
		this.nonFilterableKeys.forEach(nonFilterableMetadataKeys::add);
		metadataConfig.add("nonFilterableMetadataKeys", nonFilterableMetadataKeys);

		request.add("metadataConfiguration", metadataConfig);

		String url = this.awsS3VectorUrl + CREATE_INDEX_ENDPOINT;

		HttpHelperUtility.postRequestStringBody(url, generateHeaders(request.toString(), CREATE_INDEX_ENDPOINT),
				request.toString(), ContentType.APPLICATION_JSON, null, null, null);

		classLogger.info("Created index {} in AWS S3 Vectors", this.indexName);
	}

	/**
	 * Creates the index unless S3 already has it.
	 *
	 * @throws Exception if the index cannot be read or created
	 */
	private void getOrCreateIndexIfNotExists() throws Exception {
		String url = this.awsS3VectorUrl + GET_INDEX_ENDPOINT;

		JsonObject getRequest = new JsonObject();
		getRequest.addProperty("indexName", this.indexName);
		getRequest.addProperty("vectorBucketName", this.vectorBucketName);

		String existingIndex;
		try {
			existingIndex = HttpHelperUtility.postRequestStringBody(url,
					generateHeaders(getRequest.toString(), GET_INDEX_ENDPOINT), getRequest.toString(),
					ContentType.APPLICATION_JSON, null, null, null);
			classLogger.info("Index {} already exists", this.indexName);
		} catch (Exception e) {
			// If index doesn't exist, we create it
			classLogger.warn("Could not get index {}, creating it", this.indexName, e);
			createIndexInAwsS3();
			return;
		}
		if (filtersOnChunkText(existingIndex)) {
			classLogger.warn(
					"Index {} of vector database {} filters on {}, so S3 refuses a chunk with more than 2 KB of text. "
							+ "To store longer chunks, set INDEX_NAME to a new index and add the documents again",
					this.indexName, this.engineId, VectorDatabaseCSVTable.CONTENT);
		}
	}

	/**
	 * Whether an index filters on the text of a chunk, which it does unless the
	 * text was made non-filterable when the index was created.
	 *
	 * @param getIndexResponse what S3 answered when asked for the index
	 * @return true when the answer describes an index that filters on the text
	 */
	private static boolean filtersOnChunkText(String getIndexResponse) {
		if (ValueUtils.isBlank(getIndexResponse)) {
			return false;
		}
		if (!(JsonParser.parseString(getIndexResponse).getAsJsonObject().get("index") instanceof JsonObject index)) {
			return false;
		}
		return !(index.get("metadataConfiguration") instanceof JsonObject metadataConfig
				&& metadataConfig.get("nonFilterableMetadataKeys") instanceof JsonArray keys
				&& keys.contains(new JsonPrimitive(VectorDatabaseCSVTable.CONTENT)));
	}

	/**
	 * The region S3 expects in the signature of a request, read from the host name
	 * the request goes to.
	 *
	 * @param url the URL of the S3 Vectors endpoint
	 * @return the region in the host name, or {@code us-east-1} for a host name
	 *         without one, such as a proxy's
	 */
	private static String regionOf(String url) {
		Matcher host = REGION_IN_URL.matcher(ValueUtils.trimToEmpty(url));
		return host.find() ? host.group(1) : Region.US_EAST_1.id();
	}

	/**
	 * Signs a request to S3 Vectors with AWS Signature Version 4.
	 *
	 * @param body            the JSON the request sends
	 * @param AWS_S3_ENDPOINT the path of the operation, such as {@code /PutVectors}
	 * @return the headers to send with the request, including its signature
	 */
	private Map<String, String> generateHeaders(String body, String AWS_S3_ENDPOINT) {
		AwsBasicCredentials awsCreds = AwsBasicCredentials.create(this.apiKey, this.secretKey);

		// the signer adds the Host header, with the port when the URL names one
		SdkHttpRequest unsignedRequest = SdkHttpRequest.builder().method(SdkHttpMethod.POST)
				.uri(URI.create(this.awsS3VectorUrl + AWS_S3_ENDPOINT)).encodedPath(AWS_S3_ENDPOINT)
				.putHeader("Content-Type", "application/json").build();

		SignedRequest signedRequest = AwsV4HttpSigner.create()
				.sign(request -> request.identity(awsCreds).request(unsignedRequest)
						.payload(ContentStreamProvider.fromUtf8String(body))
						.putProperty(AwsV4HttpSigner.SERVICE_SIGNING_NAME, "s3vectors")
						.putProperty(AwsV4HttpSigner.REGION_NAME, this.region));

		Map<String, String> headers = new HashMap<>();
		signedRequest.request().headers().forEach((key, value) -> headers.put(key, String.join(",", value)));
		return headers;
	}

	/**
	 * 
	 * @param list
	 * @return
	 */
	private JsonArray convertListNumToJsonArray(List<? extends Number> list) {
		JsonArray array = new JsonArray();
		for (Number num : list) {
			array.add(num.floatValue()); // Enforce float32
		}
		return array;
	}

	/**
	 * 
	 * @param key
	 * @return
	 */
	public String sanitizeKey(String key) {
		// Regular expression to match allowed characters
		String regex = "[^a-zA-Z0-9_\\-=]";
		// Replace all characters not matching the regex with an underscore
		return key.replaceAll(regex, "_");
	}

	/**
	 * Helper method to extract the correct type from JsonElement.
	 * 
	 * @param element
	 * @return
	 */
	private Object getJsonValue(JsonElement element) {
		if (element == null || element.isJsonNull()) {
			return null;
		} else if (element.isJsonPrimitive()) {
			JsonPrimitive primitive = element.getAsJsonPrimitive();
			if (primitive.isNumber()) {
				return primitive.getAsInt();
			} else if (primitive.isBoolean()) {
				return primitive.getAsBoolean();
			} else {
				return primitive.getAsString();
			}
		} else {
			return element.toString();
		}
	}

	@Override
	public VectorDatabaseTypeEnum getVectorDatabaseType() {
		return VectorDatabaseTypeEnum.AWS_S3;
	}

	@Override
	protected String getDefaultDistanceMethod() {
		// TODO Auto-generated method stub
		return null;
	}

}
