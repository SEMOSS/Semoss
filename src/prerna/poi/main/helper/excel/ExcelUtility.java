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
package prerna.poi.main.helper.excel;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.GeneralSecurityException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.poifs.crypt.EncryptionInfo;
import org.apache.poi.poifs.crypt.EncryptionMode;
import org.apache.poi.poifs.crypt.Encryptor;
import org.apache.poi.poifs.filesystem.OfficeXmlFileException;
import org.apache.poi.poifs.filesystem.POIFSFileSystem;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.xssf.streaming.SXSSFWorkbook;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

import prerna.util.Utility;

/**
 * Utility methods for common Excel file operations such as encryption and file
 * writes.
 */
public class ExcelUtility {

	private static final Logger classLogger = LogManager.getLogger(ExcelUtility.class);

	/**
	 * Checks whether the supplied workbook file is encrypted.
	 *
	 * @param fileLocation absolute or relative workbook path
	 * @return {@code true} when the workbook is encrypted, {@code false} when it is
	 *         a regular OOXML workbook
	 */
	public static boolean isExcelEncrypted(String fileLocation) {
		String normalizedPath = Utility.normalizePath(fileLocation);
		try (POIFSFileSystem x = new POIFSFileSystem(new FileInputStream(normalizedPath))) {
			return true;
		} catch (OfficeXmlFileException e) {
			// This is a regular ooxml .xlsx file
			return false;
		} catch (IOException e) {
			classLogger.error("Failed to determine whether Excel file is encrypted: {}", normalizedPath, e);
			throw new IllegalArgumentException("Could not handle file location. See logs for details.", e);
		}
	}

	/**
	 * Encrypt a workbook with a password and write it to a file. The workbook is
	 * closed, so it cannot be changed after this.
	 *
	 * @param workbook     workbook to encrypt and write
	 * @param fileLocation path of the file, in a folder that exists
	 * @param password     password that opens the file
	 * @throws IllegalStateException when the workbook cannot be encrypted or the
	 *                               file cannot be written
	 */
	public static void encrypt(Workbook workbook, String fileLocation, String password) {
		String normalizedPath = Utility.normalizePath(fileLocation);
		try (workbook; POIFSFileSystem fs = new POIFSFileSystem()) {
			EncryptionInfo info = new EncryptionInfo(EncryptionMode.agile);
			Encryptor enc = info.getEncryptor();
			enc.confirmPassword(password);

			// the encrypted content is complete only once its stream is closed, so that
			// happens before the file is written
			try (OutputStream encryptedStream = enc.getDataStream(fs)) {
				workbook.write(encryptedStream);
			}
			try (OutputStream fileOut = new FileOutputStream(normalizedPath)) {
				fs.writeFilesystem(fileOut);
			}
		} catch (GeneralSecurityException | IOException e) {
			classLogger.error("Failed to write the encrypted workbook to {}", normalizedPath, e);
			throw new IllegalStateException("Could not write the encrypted Excel file", e);
		}
	}

	/**
	 * Write a streaming workbook to a file, and make the file's folder when it does
	 * not exist. The workbook is closed, which also deletes its temporary files, so
	 * it cannot be changed after this.
	 *
	 * @param workbook     streaming workbook to write
	 * @param fileLocation path of the file
	 * @throws IllegalStateException when the file cannot be written
	 */
	public static void writeToFile(SXSSFWorkbook workbook, String fileLocation) {
		write(workbook, fileLocation);
	}

	/**
	 * Write a workbook to a file, and make the file's folder when it does not
	 * exist. The workbook is closed, so it cannot be changed after this.
	 *
	 * @param workbook     workbook to write
	 * @param fileLocation path of the file
	 * @throws IllegalStateException when the file cannot be written
	 */
	public static void writeToFile(XSSFWorkbook workbook, String fileLocation) {
		write(workbook, fileLocation);
	}

	/**
	 * Write a workbook of either kind to a file and close it.
	 *
	 * @param workbook     workbook to write
	 * @param fileLocation path of the file
	 * @throws IllegalStateException when the file cannot be written
	 */
	private static void write(Workbook workbook, String fileLocation) {
		File file = new File(Utility.normalizePath(fileLocation));
		// make sure the directory exists
		if (!file.getParentFile().isDirectory()) {
			file.getParentFile().mkdirs();
		}

		try (workbook; OutputStream fileOut = new FileOutputStream(file)) {
			workbook.write(fileOut);
		} catch (IOException e) {
			classLogger.error("Failed to write the workbook to {}", file, e);
			throw new IllegalStateException("Could not write the Excel file", e);
		}
	}

}
