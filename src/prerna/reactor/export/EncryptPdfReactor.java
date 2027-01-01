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
package prerna.reactor.export;

import java.io.File;
import java.io.IOException;
import java.util.UUID;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.pdfbox.Loader;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.encryption.AccessPermission;
import org.apache.pdfbox.pdmodel.encryption.StandardProtectionPolicy;

import prerna.om.InsightFile;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

/**
 * Saves a password protected copy of a PDF file in the insight, and returns the
 * key the copy is downloaded with. Printing, copying, changing and assembling
 * the copy are each blocked unless the matching input allows it.
 */
public class EncryptPdfReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(EncryptPdfReactor.class);

	private static final String ALLOW_PRINT = "allowPrint";
	private static final String ALLOW_COPY = "allowCopy";
	private static final String ALLOW_MODIFY = "allowModify";
	private static final String ALLOW_ASSEMBLE = "allowAssemble";
	private static final String READ_ONLY = "readOnly";

	public EncryptPdfReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.PASSWORD.getKey(), ALLOW_PRINT, ALLOW_COPY, ALLOW_MODIFY, ALLOW_ASSEMBLE, READ_ONLY };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String password = this.keyValue.get(ReactorKeysEnum.PASSWORD.getKey());
		if (password == null || (password = password.trim()).isEmpty()) {
			throw new IllegalArgumentException("Must define a password for the file");
		}
		boolean noPrint = !Boolean.parseBoolean(this.keyValue.get(ALLOW_PRINT) + "");
		boolean noCopy = !Boolean.parseBoolean(this.keyValue.get(ALLOW_COPY) + "");
		boolean noModify = !Boolean.parseBoolean(this.keyValue.get(ALLOW_MODIFY) + "");
		boolean noAssemble = !Boolean.parseBoolean(this.keyValue.get(ALLOW_ASSEMBLE) + "");
		boolean readOnly = Boolean.parseBoolean(this.keyValue.get(READ_ONLY) + "");

		String filePath = UploadInputUtility.getFilePath(this.store, this.insight);
		File f = new File(filePath);
		// the path the caller sent, which the errors name
		String inputPath = this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());
		if (!f.isFile()) {
			throw new IllegalArgumentException("No PDF file exists at: " + inputPath);
		}

		// the PDF can be in a space the user may only read, so the encrypted one is
		// saved in the insight like any other export
		String encryptedName = FilenameUtils.getBaseName(filePath) + "-encrypted.pdf";
		File encryptedFile = getExportFile(
				Utility.baseName(Utility.getUniqueFilePath(this.insight.getInsightFolder(), encryptedName)));

		try (PDDocument doc = Loader.loadPDF(f)) {
			// Define the length of the encryption key.
			// Possible values are 40, 128 or 256.
			int keyLength = 256;

			AccessPermission ap = new AccessPermission();
			if (noPrint) {
				// printing
				ap.setCanPrint(false);
				ap.setCanPrintFaithful(false);
			}
			if (noCopy) {
				// copying
				ap.setCanExtractContent(false);
			}
			if (noModify) {
				// modify
				ap.setCanModify(false);
				// modify annotations
				ap.setCanModifyAnnotations(false);
			}
			if (noAssemble) {
				// can assemble
				ap.setCanAssembleDocument(false);
			}
			if (readOnly) {
				// set the pdf as read only
				ap.setReadOnly();
			}

			String randomOwner = UUID.randomUUID().toString();
			StandardProtectionPolicy spp = new StandardProtectionPolicy(randomOwner, password, ap);
			spp.setEncryptionKeyLength(keyLength);

			// Apply protection
			doc.protect(spp);

			doc.save(encryptedFile);
		} catch (IOException e) {
			classLogger.error("Failed to encrypt the pdf {}", Utility.cleanLogString(filePath), e);
			throw new IllegalArgumentException("Unable to encrypt " + inputPath
					+ ". Check that it is a valid PDF file that opens without a password", e);
		}

		String downloadKey = UUID.randomUUID().toString();
		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setDeleteOnInsightClose(true);
		insightFile.setFilePath(encryptedFile.getAbsolutePath());

		// store the insight file
		// in the insight so the FE can download it
		// only from the given insight
		this.insight.addExportFile(downloadKey, insightFile);

		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		retNoun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Successfully generated the pdf file"));
		return retNoun;
	}

}
