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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.FunctionTypeEnum;
import prerna.engine.api.ICustomEmbeddingsFunctionEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.api.IStorageEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.vector.VectorDatabaseCSVWriter;
import prerna.om.Insight;
import prerna.reactor.export.pdf.PDFUtility;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Reads the text of a PDF that contains images with AWS Textract, for a vector
 * database. The text is written to the CSV file the database embeds, with one
 * row per page. It runs only as the document processor of a vector database, so
 * calling {@link #execute(Map)} is refused.
 */
public class AWSTextractCustomEmbeddingsFunctionEngine extends AWSTextractFunctionEngine
		implements ICustomEmbeddingsFunctionEngine {

	private static final Logger classLogger = LogManager.getLogger(AWSTextractCustomEmbeddingsFunctionEngine.class);

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		// preset these - don't need user to define
		smssProp.putIfAbsent(IFunctionEngine.NAME_KEY,
				"AWS Textract Custom Embeddings - For Use With Vector Database Engines");
		smssProp.putIfAbsent(IFunctionEngine.DESCRIPTION_KEY, "Execute AWS Textract");

		super.openEngine(smssProp);
	}

	@Override
	public Object execute(Map<String, Object> parameterValues) {
		throw new IllegalArgumentException(
				"This function engine is only intended to be executed for custom vector db embeddings");
	}

	@Override
	public boolean canProcessDocument(File fileToProcess) {
		boolean pdf = fileToProcess.getName().toLowerCase().endsWith(".pdf");
		if (pdf) {
			try {
				return PDFUtility.pdfContainsImages(fileToProcess.getAbsolutePath());
			} catch (IOException e) {
				classLogger.error("Failed to check whether {} contains images",
						Utility.cleanLogString(fileToProcess.getName()), e);
			}
		}
		return false;
	}

	@Override
	public int processDocument(String outputCsvFilePath, File fileToProcess, Map<String, Object> parameters) {
		List<String> extractedTextFromDoc = new ArrayList<String>();
		String documentKeyName = fileToProcess.getName();
		String folderPath = null;
		String fileDir = null;
		Boolean saveFileToStorage = false;
		try (VectorDatabaseCSVWriter writer = new VectorDatabaseCSVWriter(outputCsvFilePath)) {
			documentKeyName = fileToProcess.getName();
			folderPath = this.objectPath + DIR_SEPARATOR + documentKeyName;
			IStorageEngine storageeng = Utility.getStorage(this.storageEngineId);
			boolean pdf = documentKeyName.toLowerCase().endsWith(".pdf");
			saveFileToStorage = Boolean
					.parseBoolean(parameters.get(Constants.CUSTOM_DOCUMENT_PROCESSOR_USE_STORAGE).toString());
			if (pdf) {

				Insight insight = (Insight) parameters.get(Constants.INSIGHT);
				// the vector database hands over its own copy of the document, so that copy is
				// the one to read
				fileDir = fileToProcess.getPath();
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
					if (hasMoreThanPageLimits(fileToProcess, this.pageLength)) {
						throw new IllegalArgumentException(
								"Unable to process the file because the total number of pages exceeds "
										+ this.pageLength
										+ ". The file is expected to be saved in storage before processing. "
										+ documentKeyName);
					} else {
						extractedTextFromDoc = getSyncTextExtraction(fileToProcess);
					}
				}

			} else {
				throw new IllegalArgumentException(
						"Please provide valid input files using \"FILE_PATH\". File types supported include: pdf");
			}

			// every page is a row of its own, so a match can name the page
			for (int i = 0; i < extractedTextFromDoc.size(); i++) {
				writer.writeRow(documentKeyName, String.valueOf(i + 1), extractedTextFromDoc.get(i));
			}

			return writer.getRowsInCsv();
		} catch (IllegalArgumentException e) {
			// its message is already written for the caller
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to extract the text of {} with Textract", Utility.cleanLogString(documentKeyName),
					e);
			throw new IllegalArgumentException("Failed to extract the text of " + documentKeyName + " with Textract",
					e);
		}
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		return FunctionTypeEnum.AWS_TEXTRACT_CUSTOM_EMBEDDINGS.name();
	}
}