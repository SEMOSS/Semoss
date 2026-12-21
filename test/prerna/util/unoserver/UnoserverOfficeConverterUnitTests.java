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
package prerna.util.unoserver;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import prerna.util.Utility;

class UnoserverOfficeConverterUnitTests {

	private static final byte[] CONVERTED = "converted".getBytes(StandardCharsets.UTF_8);

	@TempDir
	Path roomFolder;

	private static MockedStatic<UnoserverOfficeConverter> unoserverSetUp() {
		MockedStatic<UnoserverOfficeConverter> converter = mockStatic(UnoserverOfficeConverter.class,
				CALLS_REAL_METHODS);
		converter.when(UnoserverOfficeConverter::isSetUp).thenReturn(true);
		converter.when(() -> UnoserverOfficeConverter.convert(any(byte[].class), anyString())).thenReturn(CONVERTED);
		return converter;
	}

	@Test
	void anAttachedDocGetsADocxBesideItWithTheSameName() throws IOException {
		Path original = Files.writeString(roomFolder.resolve("report.doc"), "doc bytes");
		try (MockedStatic<UnoserverOfficeConverter> converter = unoserverSetUp()) {
			assertEquals("report.docx", UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "report.doc"));
		}
		assertArrayEquals(CONVERTED, Files.readAllBytes(roomFolder.resolve("report.docx")));
		assertTrue(Files.exists(original));
	}

	@Test
	void eachBinaryFormatGetsItsOwnTargetInSubfolders() throws IOException {
		Files.createDirectories(roomFolder.resolve("files"));
		Files.writeString(roomFolder.resolve("files/deck.ppt"), "ppt bytes");
		Files.writeString(roomFolder.resolve("files/book.xls"), "xls bytes");
		Files.writeString(roomFolder.resolve("notes.rtf"), "{\\rtf1 notes}");
		try (MockedStatic<UnoserverOfficeConverter> converter = unoserverSetUp()) {
			assertEquals("files/deck.pptx",
					UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "files/deck.ppt"));
			assertEquals("files/book.xlsx",
					UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "files/book.xls"));
			assertEquals("notes.docx", UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "notes.rtf"));
		}
	}

	@Test
	void aTakenNameGetsTheNextCopyNumber() throws IOException {
		Files.writeString(roomFolder.resolve("report.doc"), "doc bytes");
		Path existing = Files.writeString(roomFolder.resolve("report.docx"), "the user's own docx");
		try (MockedStatic<UnoserverOfficeConverter> converter = unoserverSetUp()) {
			assertEquals("report (2).docx",
					UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "report.doc"));
		}
		assertEquals("the user's own docx", Files.readString(existing));
	}

	@Test
	void otherFilesAndFailuresKeepTheOriginalPath() throws IOException {
		Files.writeString(roomFolder.resolve("report.pdf"), "pdf bytes");
		Files.writeString(roomFolder.resolve("report.doc"), "doc bytes");
		try (MockedStatic<UnoserverOfficeConverter> converter = unoserverSetUp()) {
			assertEquals("report.pdf", UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "report.pdf"));
			converter.when(() -> UnoserverOfficeConverter.convert(any(byte[].class), anyString()))
					.thenThrow(new IllegalStateException("UnoServer could not convert the .doc file to .docx."));
			assertEquals("report.doc", UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "report.doc"));
			converter.when(UnoserverOfficeConverter::isSetUp).thenReturn(false);
			assertEquals("report.doc", UnoserverOfficeConverter.convertRoomFile(roomFolder.toString(), "report.doc"));
		}
		assertFalse(Files.exists(roomFolder.resolve("report.docx")));
	}

	private static byte[] uniqueFile() {
		// The cache is shared, so each test converts bytes no other test uses
		return UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8);
	}

	@Test
	void sourceFormatComesFromTheMimeTypeOrElseTheFileName() {
		assertEquals("doc", UnoserverOfficeConverter.findSourceFormat("application/msword", "report.bin"));
		assertEquals("rtf", UnoserverOfficeConverter.findSourceFormat("text/rtf; charset=us-ascii", null));
		assertEquals("xls", UnoserverOfficeConverter.findSourceFormat("application/x-tika-msoffice", "BOOK.XLS"));
		assertEquals("ppt", UnoserverOfficeConverter.findSourceFormat(null, "deck.ppt"));
		assertNull(UnoserverOfficeConverter.findSourceFormat("application/pdf", "report.doc"));
		assertNull(UnoserverOfficeConverter.findSourceFormat(null, "report.docx"));
	}

	@Test
	void eachFormatHasItsOfficeOpenXmlTarget() {
		assertEquals("docx", UnoserverOfficeConverter.getTargetFormat("doc"));
		assertEquals("pptx", UnoserverOfficeConverter.getTargetFormat("ppt"));
		assertEquals("xlsx", UnoserverOfficeConverter.getTargetFormat("xls"));
		assertEquals("docx", UnoserverOfficeConverter.getTargetFormat("rtf"));
		assertNull(UnoserverOfficeConverter.getTargetFormat("docx"));
		assertEquals("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
				UnoserverOfficeConverter.getTargetMimeType("xlsx"));
		assertThrows(IllegalArgumentException.class, () -> UnoserverOfficeConverter.convert(uniqueFile(), "docx"));
	}

	@Test
	void conversionsAreCachedByTheFileBytes() {
		byte[] source = uniqueFile();
		byte[] converted = "converted".getBytes(StandardCharsets.UTF_8);
		try (MockedConstruction<Unoserver> unoserver = mockConstruction(Unoserver.class,
				(mock, context) -> when(mock.convert(any(byte[].class), eq("attachment.ppt"), eq("pptx")))
						.thenReturn(converted))) {
			assertArrayEquals(converted, UnoserverOfficeConverter.convert(source, "ppt"));
			assertArrayEquals(converted, UnoserverOfficeConverter.convert(source.clone(), "ppt"));
			assertEquals(1, unoserver.constructed().size());
		}
	}

	@Test
	void aFailedConversionDoesNotNameTheUnoserverAddress() {
		IllegalStateException unreachable = new IllegalStateException(
				"unoserver health check failed at http://unoserver.internal/health");
		try (MockedConstruction<Unoserver> unoserver = mockConstruction(Unoserver.class, (mock,
				context) -> when(mock.convert(any(byte[].class), anyString(), anyString())).thenThrow(unreachable))) {
			IllegalStateException e = assertThrows(IllegalStateException.class,
					() -> UnoserverOfficeConverter.convert(uniqueFile(), "doc"));
			assertEquals("UnoServer could not convert the .doc file to .docx.", e.getMessage());
		}
	}

	@Test
	void setUpFollowsTheUnoserverSetting() {
		assumeTrue(System.getenv(Unoserver.UNOSERVER) == null);
		try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
			utility.when(() -> Utility.getDIHelperProperty(anyString())).thenReturn(null);
			assertFalse(UnoserverOfficeConverter.isSetUp());
			utility.when(() -> Utility.getDIHelperProperty(Unoserver.UNOSERVER)).thenReturn(" http://unoserver:8080/ ");
			assertTrue(UnoserverOfficeConverter.isSetUp());
			assertEquals("http://unoserver:8080", Unoserver.findConfiguredUrl());
		}
	}
}
