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
package prerna.engine.impl.function;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.api.IStorageEngine;
import prerna.engine.api.StorageTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.textract.TextractClient;
import software.amazon.awssdk.services.textract.model.AnalyzeDocumentRequest;
import software.amazon.awssdk.services.textract.model.AnalyzeDocumentResponse;
import software.amazon.awssdk.services.textract.model.Block;
import software.amazon.awssdk.services.textract.model.BlockType;
import software.amazon.awssdk.services.textract.model.Document;
import software.amazon.awssdk.services.textract.model.DocumentLocation;
import software.amazon.awssdk.services.textract.model.FeatureType;
import software.amazon.awssdk.services.textract.model.GetDocumentTextDetectionRequest;
import software.amazon.awssdk.services.textract.model.GetDocumentTextDetectionResponse;
import software.amazon.awssdk.services.textract.model.JobStatus;
import software.amazon.awssdk.services.textract.model.S3Object;
import software.amazon.awssdk.services.textract.model.StartDocumentTextDetectionRequest;
import software.amazon.awssdk.services.textract.model.StartDocumentTextDetectionResponse;

/**
 * Reads the text of a PDF in the insight folder with AWS Textract. The PDF is
 * sent in the request, which is limited to {@code PAGE_LENGTH} pages, or, when
 * the call asks for it, copied to the S3 bucket of a storage engine for
 * Textract to read from there. Using the storage takes edit access to its
 * engine.
 */
public class AWSTextractFunctionEngine extends AbstractFunctionEngine {

	private static final Logger classLogger = LogManager.getLogger(AWSTextractFunctionEngine.class);

	protected static final String DIR_SEPARATOR = "/";

	protected static final String ACCESS_KEY = "ACCESS_KEY";
	protected static final String SECRET_KEY = "SECRET_KEY";
	protected static final String REGION = "REGION";
	/** The smss key of the storage engine this function reads its bucket from */
	public static final String BUCKETENGINEID = "S3BUCKETENGINEID";
	protected static final String PAGE_LENGTH = "PAGE_LENGTH";
	protected static final String OBJECT_PATH = "OBJECT_PATH";
	protected static final String STORAGE_TYPE = "STORAGE_TYPE";
	/** How long to wait for Textract to finish a job */
	private static final Duration MAX_JOB_WAIT = Duration.ofHours(1);

	protected String accessKey;
	protected String secretKey;
	protected String region;
	protected String storageEngineId;
	protected String bucketName;
	protected String objectPath;
	protected int pageLength = 1;

	protected TextractClient textractClient = null;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		// preset these - don't need user to define
		smssProp.putIfAbsent(IFunctionEngine.NAME_KEY, "AWS Textract Engines");
		smssProp.putIfAbsent(IFunctionEngine.DESCRIPTION_KEY, "Execute AWS Textract");

		super.openEngine(smssProp);

		this.accessKey = smssProp.getProperty(ACCESS_KEY);
		this.secretKey = smssProp.getProperty(SECRET_KEY);
		this.region = smssProp.getProperty(REGION);
		this.storageEngineId = smssProp.getProperty(BUCKETENGINEID);
		this.objectPath = smssProp.getProperty(OBJECT_PATH);
		Integer definedPageLength = ValueUtils.parseWholeNumber(smssProp.getProperty(PAGE_LENGTH));
		if (definedPageLength != null) {
			this.pageLength = definedPageLength;
		}

		if (this.accessKey == null || this.accessKey.isEmpty()) {
			throw new RuntimeException("Must pass in an access key");
		}
		if (this.secretKey == null || this.secretKey.isEmpty()) {
			throw new RuntimeException("Must pass in a secret key");
		}
		if (this.region == null || this.region.isEmpty()) {
			throw new RuntimeException("Must define the region");
		}
		if (this.storageEngineId == null || this.storageEngineId.isEmpty()) {
			throw new RuntimeException("Must pass in a Storage Engine Id for an S3 Bucket");
		}
		if (this.requiredParameters == null || (this.requiredParameters.isEmpty())) {
			throw new RuntimeException("Must define the requiredParameters");
		}
		if (this.objectPath == null || this.objectPath.isEmpty()) {
			throw new RuntimeException("Must pass in a object Path");
		}

		try {
			IStorageEngine storageEngine = Utility.getStorage(this.storageEngineId);
			if (storageEngine.getStorageType() == StorageTypeEnum.S3
					|| storageEngine.getStorageType() == StorageTypeEnum.AMAZON_S3
					|| storageEngine.getStorageType() == StorageTypeEnum.AMAZON_S3_NATIVE) {
				this.bucketName = storageEngine.getBucketName();
			} else {
				throw new IllegalArgumentException("Storage engine is not an Amazon S3 implementation.");
			}

			AwsBasicCredentials awsCreds = AwsBasicCredentials.create(accessKey, secretKey);
			this.textractClient = TextractClient.builder().region(Region.of(this.region))
					.credentialsProvider(StaticCredentialsProvider.create(awsCreds)).build();
		} catch (Exception e) {
			classLogger.error("Failed to connect function engine {} to Textract", this.engineId, e);
			throw e;
		}
	}

	@Override
	public Object execute(Map<String, Object> parameterValues) {
		File filePath = null;
		Boolean saveFileToStorage = false;
		String fileDir = null;
		Object extractedTextFromDoc = null;
		String documentKeyName = null;
		String folderPath = null;

		validateRequiredParameters(parameterValues);
		try {
			for (String k : parameterValues.keySet()) {
				if (k.equalsIgnoreCase("FILE_PATH") && parameterValues.get(k) != null) {
					filePath = new File(parameterValues.get(k).toString());
				} else if (k.equalsIgnoreCase(Constants.CUSTOM_DOCUMENT_PROCESSOR_USE_STORAGE)) {
					saveFileToStorage = Boolean.parseBoolean(parameterValues.get(k).toString());
				}
			}

			if (filePath == null) {
				throw new IllegalArgumentException("Must provide the file to read using \"FILE_PATH\"");
			}

			documentKeyName = filePath.getName();
			folderPath = this.objectPath + DIR_SEPARATOR + documentKeyName;
			IStorageEngine storageeng = Utility.getStorage(this.storageEngineId);
			boolean pdf = documentKeyName.toLowerCase().endsWith(".pdf");

			if (pdf) {
				Insight insight = (Insight) parameterValues.get(Constants.INSIGHT);
				String insightId = insight.getInsightId();
				Insight in = InsightStore.getInstance().get(insightId);
				// the path is relative to the insight folder, with or without a leading slash,
				// and a link to another file of the server is refused
				String relativePath = filePath.getPath().replace('\\', '/').replaceFirst("^/+", "");
				File pdfFilePath = Utility.resolveContainedFile(in.getInsightFolder(), relativePath).toFile();
				fileDir = pdfFilePath.getPath();
				if (saveFileToStorage) {
					if (!SecurityEngineUtils.userCanEditEngine(insight.getUser(), this.storageEngineId)) {
						throw new IllegalArgumentException("Storage " + this.storageEngineId
								+ " does not exist or user does not have access to this engine");
					}
					// Textract reads a long document from the storage, so it is put there for as
					// long as that takes
					Map<String, Object> metadata = new HashMap<>();
					metadata.put("utility", documentKeyName + "- Textract_functionality");
					storageeng.copyToStorage(fileDir,
							this.bucketName + DIR_SEPARATOR + this.objectPath + documentKeyName, metadata);
					extractedTextFromDoc = getAsyncTextExtraction(folderPath, this.bucketName);
					String storedPath = this.bucketName + DIR_SEPARATOR + this.objectPath + documentKeyName;
					try {
						storageeng.deleteFromStorage(storedPath);
					} catch (Exception e) {
						// the text is already extracted, so it is still returned
						classLogger.warn("Failed to delete {} from the storage", Utility.cleanLogString(storedPath), e);
					}
				} else {
					// without a storage the document is sent in the request, which only works for a
					// few pages
					if (hasMoreThanPageLimits(pdfFilePath, this.pageLength)) {
						throw new IllegalArgumentException(
								"Unable to process the file because the total number of pages exceeds "
										+ this.pageLength
										+ ". The file is expected to be saved in storage before processing. "
										+ filePath);
					} else {
						extractedTextFromDoc = getSyncTextExtraction(pdfFilePath);
					}
				}
			} else {
				throw new IllegalArgumentException(
						"Please provide valid input files using \"FILE_PATH\". File types supported include: pdf");
			}

		} catch (IllegalArgumentException e) {
			// its message is already written for the caller
			throw e;
		} catch (NoSuchFileException e) {
			throw new IllegalArgumentException("No file exists in the insight folder at: " + filePath, e);
		} catch (Exception e) {
			classLogger.error("Failed to extract the text of {} with Textract", Utility.cleanLogString(documentKeyName),
					e);
			throw new IllegalArgumentException("Failed to extract the text of " + filePath + " with Textract", e);
		}
		return extractedTextFromDoc;
	}

	/**
	 * Sends a document to Textract in the request and collects the lines of text it
	 * finds.
	 * 
	 * @param fileToProcess the document
	 * @return the text of each page that has any, with a line break after every
	 *         line
	 * @throws Exception when the file cannot be read or Textract refuses it
	 */
	protected List<String> getSyncTextExtraction(File fileToProcess) throws Exception {
		List<String> extractedTextFromDoc = new ArrayList<String>();
		try {
			byte[] fileBytes = Files.readAllBytes(fileToProcess.toPath());
			SdkBytes imageBytes = SdkBytes.fromByteArray(fileBytes);

			Document document = Document.builder().bytes(imageBytes).build();
			AnalyzeDocumentRequest request = AnalyzeDocumentRequest.builder().document(document)
					.featureTypes(FeatureType.TABLES, FeatureType.FORMS).build();

			AnalyzeDocumentResponse result = this.textractClient.analyzeDocument(request);

			// A page block comes before the lines of its page, so each one ends the text of
			// the page before it
			List<String> pageTexts = new ArrayList<>();
			StringBuilder currentPage = new StringBuilder();

			for (Block block : result.blocks()) {
				if (BlockType.PAGE.equals(block.blockType())) {
					if (currentPage.length() > 0) {
						pageTexts.add(currentPage.toString());
						currentPage.setLength(0);
					}
				}
				if (BlockType.LINE.equals(block.blockType())) {
					currentPage.append(block.text()).append("\n");
				}
			}
			if (currentPage.length() > 0) {
				pageTexts.add(currentPage.toString());
			}

			extractedTextFromDoc.addAll(pageTexts);
		} catch (Exception e) {
			classLogger.error("Failed to extract the text of {}", Utility.cleanLogString(fileToProcess.getName()), e);
			throw (e);
		}
		return extractedTextFromDoc;
	}

	/**
	 * Starts a Textract job for a document in an S3 bucket and waits for it, asking
	 * for the result once a second. Blocks for as long as the job runs, up to an
	 * hour. A job that could read only some of the pages gives the text of those.
	 * 
	 * @param documentPath the key of the document in the bucket
	 * @param bucketName   the bucket
	 * @return the text of each page, with a line break after every line
	 * @throws IllegalArgumentException when the job cannot be started or read, with
	 *                                  the cause, or when it fails or takes longer
	 *                                  than an hour
	 */
	protected List<String> getAsyncTextExtraction(String documentPath, String bucketName) {
		List<String> extractedTextFromDoc = new ArrayList<>();
		String documentName = new File(documentPath).getName();
		try {
			// Create the StartDocumentTextDetection request
			StartDocumentTextDetectionRequest request = StartDocumentTextDetectionRequest.builder()
					.documentLocation(DocumentLocation.builder()
							.s3Object(S3Object.builder().bucket(bucketName).name(documentPath).build()).build())
					.build();

			// Start text detection
			StartDocumentTextDetectionResponse result = this.textractClient.startDocumentTextDetection(request);

			// Get results
			GetDocumentTextDetectionRequest getRequest = GetDocumentTextDetectionRequest.builder().jobId(result.jobId())
					.build();

			GetDocumentTextDetectionResponse getResult;
			String nextToken = null;
			long waitStart = System.nanoTime();

			do {
				// Update request with next token if available
				getRequest = getRequest.toBuilder().nextToken(nextToken).build();

				getResult = this.textractClient.getDocumentTextDetection(getRequest);
				while (JobStatus.IN_PROGRESS.equals(getResult.jobStatus())) {
					if (System.nanoTime() - waitStart > MAX_JOB_WAIT.toNanos()) {
						throw new IllegalArgumentException("Textract did not finish reading " + documentName
								+ " within " + MAX_JOB_WAIT.toMinutes() + " minutes");
					}

					// Add a small delay to avoid excessive polling
					try {
						Thread.sleep(1000);
					} catch (InterruptedException ie) {
						Thread.currentThread().interrupt();
						throw new RuntimeException("Thread interrupted getting document status", ie);
					}
					getResult = this.textractClient.getDocumentTextDetection(getRequest);
				}
				if (JobStatus.FAILED.equals(getResult.jobStatus())) {
					throw new IllegalArgumentException("Textract failed to read " + documentName
							+ (getResult.statusMessage() == null ? "" : ": " + getResult.statusMessage()));
				}

				nextToken = getResult.nextToken();

				// The lines name the page they are on, so they
				// are matched to the page blocks of this batch
				for (Block block : getResult.blocks()) {
					if (BlockType.PAGE.equals(block.blockType())) {
						Integer pageNumber = block.page();
						StringBuilder pageText = new StringBuilder();

						for (Block item : getResult.blocks()) {
							if (pageNumber.equals(item.page()) && BlockType.LINE.equals(item.blockType())) {
								pageText.append(item.text()).append("\n");
							}
						}
						extractedTextFromDoc.add(pageText.toString());
					}
				}
			} while (nextToken != null && !nextToken.isEmpty());

		} catch (Exception e) {
			classLogger.error("Failed to extract the text of {} in bucket {}", Utility.cleanLogString(documentPath),
					bucketName, e);
			if (e instanceof IllegalArgumentException alreadyExplained) {
				throw alreadyExplained;
			}
			throw new IllegalArgumentException("Failed to extract the text of " + documentName + " with Textract", e);
		}
		return extractedTextFromDoc;
	}

	/**
	 * Checks whether a PDF has more pages than can be sent in one request.
	 * 
	 * @param pdfPath     the PDF
	 * @param page_length the most pages to allow
	 * @return whether the PDF has more pages than that
	 * @throws IOException when the PDF cannot be read or is encrypted
	 */
	protected boolean hasMoreThanPageLimits(File pdfPath, int page_length) throws IOException {
		try (PDDocument doc = Loader.loadPDF(pdfPath)) {
			if (doc.isEncrypted()) {
				throw new IOException("PDF is encrypted; cannot read page count without password.");
			}
			return doc.getNumberOfPages() > page_length;
		}
	}

	@Override
	public void close() throws IOException {
		if (this.textractClient != null) {
			this.textractClient.close();
		}
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		return FunctionTypeEnum.AWS_TEXTRACT.name();
	}
}
