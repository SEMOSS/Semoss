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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.OutputStream;
import java.io.Reader;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.objectweb.asm.Handle;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import jakarta.activation.FileDataSource;
import jakarta.mail.internet.MimeBodyPart;
import prerna.auth.User;
import prerna.engine.impl.storage.LocalFileSystemStorageEngine;
import prerna.io.connector.ms.outlook.MicrosoftOutlookMailHelper;
import prerna.om.ThreadStore;

/**
 * One test per rule that keeps the files a project's custom reactors open
 * inside the user's folder when chroot is on. Each test has a file outside the
 * folder holding "outside" and a file at the same path inside the folder
 * holding "inside", and checks which one the project code reaches. The sandbox
 * page in the docs lists each rule with the test here that guards it.
 */
class SandboxFilesUnitTests {

	private static final String SANDBOXED_PATH = "prerna/util/SandboxedJavaExecution.sandboxedPath";
	private static final String SHARED_PATH = "prerna/util/SandboxedJavaExecution.sandboxedSharedPath";
	private static final String JDBC_URL = "prerna/util/SandboxedJavaExecution.sandboxedJdbcUrl";
	private static final String PATH = "java/nio/file/Path";

	@TempDir
	Path folder;

	private Path root;
	private Path outside;
	private Path inside;
	private Properties savedCoreProp;

	@BeforeEach
	void makeFiles() throws Exception {
		this.savedCoreProp = DIHelper.getInstance().getCoreProp();
		DIHelper.getInstance().setCoreProp(new Properties());
		Path base = this.folder.toRealPath();
		this.root = Files.createDirectories(base.resolve("user-root"));
		this.outside = Files.writeString(base.resolve("outside.txt"), "outside");
		this.inside = insideCopyOf(this.outside);
		Files.writeString(this.inside, "inside");
	}

	@AfterEach
	void clear() {
		SandboxedJavaExecution.clearSandboxRootForCurrentThread();
		DIHelper.getInstance().setCoreProp(this.savedCoreProp);
	}

	@ParameterizedTest
	@CsvSource({ "java/io/FileReader, (Ljava/lang/String;)V",
			"java/io/FileReader, (Ljava/lang/String;Ljava/nio/charset/Charset;)V",
			"java/io/FileWriter, (Ljava/lang/String;)V", "java/io/FileWriter, (Ljava/lang/String;Z)V",
			"java/io/FileWriter, (Ljava/lang/String;Ljava/nio/charset/Charset;)V",
			"java/io/FileWriter, (Ljava/lang/String;Ljava/nio/charset/Charset;Z)V",
			"java/io/RandomAccessFile, (Ljava/lang/String;Ljava/lang/String;)V",
			"java/io/PrintWriter, (Ljava/lang/String;)V",
			"java/io/PrintWriter, (Ljava/lang/String;Ljava/lang/String;)V",
			"java/io/PrintWriter, (Ljava/lang/String;Ljava/nio/charset/Charset;)V",
			"java/io/PrintStream, (Ljava/lang/String;)V",
			"java/io/PrintStream, (Ljava/lang/String;Ljava/lang/String;)V",
			"java/io/PrintStream, (Ljava/lang/String;Ljava/nio/charset/Charset;)V",
			"java/util/Formatter, (Ljava/lang/String;)V",
			"java/util/Formatter, (Ljava/lang/String;Ljava/lang/String;)V",
			"java/util/Formatter, (Ljava/lang/String;Ljava/lang/String;Ljava/util/Locale;)V",
			"java/util/Formatter, (Ljava/lang/String;Ljava/nio/charset/Charset;Ljava/util/Locale;)V",
			"java/util/zip/ZipFile, (Ljava/lang/String;)V",
			"java/util/zip/ZipFile, (Ljava/lang/String;Ljava/nio/charset/Charset;)V",
			"java/util/jar/JarFile, (Ljava/lang/String;)V", "java/util/jar/JarFile, (Ljava/lang/String;Z)V" })
	void aFileOpenedByNameIsTheOneInsideTheUsersFolder(String owner, String descriptor) throws Throwable {
		boolean zip = owner.endsWith("ZipFile") || owner.endsWith("JarFile");
		if (zip) {
			writeZip(this.outside);
			writeZip(this.inside);
		}
		byte[] outsideBefore = Files.readAllBytes(this.outside);
		byte[] original = new SandboxProbe().method("run", openByName(owner, descriptor, this.outside.toString()))
				.bytes();
		Class<?> probe = SandboxProbe.load(this.folder, original);
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		Object opened = SandboxProbe.run(probe, "run");

		assertTrue(
				SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original)).contains(SANDBOXED_PATH));
		if (opened instanceof Reader reader) {
			assertEquals('i', (char) reader.read());
		}
		if (opened instanceof ZipFile zipFile) {
			assertTrue(Path.of(zipFile.getName()).startsWith(this.root), zipFile.getName());
		}
		((AutoCloseable) opened).close();
		assertArrayEquals(outsideBefore, Files.readAllBytes(this.outside));
	}

	@Test
	void withNoUsersFolderAFileOpenedByNameIsTheOneNamed() throws Throwable {
		Class<?> probe = SandboxProbe.load(this.folder,
				new SandboxProbe()
						.method("run",
								openByName("java/io/FileReader", "(Ljava/lang/String;)V", this.outside.toString()))
						.bytes());

		try (Reader reader = (Reader) SandboxProbe.run(probe, "run")) {
			assertEquals('o', (char) reader.read());
		}
	}

	@Test
	void aPathWorkedOutByNavigationIsCheckedWhereItIsUsed() throws Throwable {
		Path doomedOutside = Files.writeString(this.outside.resolveSibling("doomed.txt"), "outside");
		Path doomedInside = Files.writeString(insideCopyOf(doomedOutside), "inside");
		Path movedOutside = this.outside.resolveSibling("moved.txt");
		Path source = Files.writeString(this.root.resolve("source.txt"), "moved");
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("readString", mv -> {
			escapingPath("../outside.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/nio/file/Files", "readString",
					"(Ljava/nio/file/Path;)Ljava/lang/String;", false);
		}).method("reader", mv -> {
			mv.visitTypeInsn(Opcodes.NEW, "java/io/FileReader");
			mv.visitInsn(Opcodes.DUP);
			escapingFile("../outside.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/io/FileReader", "<init>", "(Ljava/io/File;)V", false);
		}).method("delete", mv -> {
			escapingFile("../doomed.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/io/File", "delete", "()Z", false);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/lang/Boolean", "valueOf", "(Z)Ljava/lang/Boolean;", false);
		}).method("rename", mv -> {
			mv.visitTypeInsn(Opcodes.NEW, "java/io/File");
			mv.visitInsn(Opcodes.DUP);
			mv.visitLdcInsn(source.toString());
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/io/File", "<init>", "(Ljava/lang/String;)V", false);
			escapingFile("../moved.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/io/File", "renameTo", "(Ljava/io/File;)Z", false);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/lang/Boolean", "valueOf", "(Z)Ljava/lang/Boolean;", false);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertEquals("inside", SandboxProbe.run(probe, "readString"));
		try (Reader reader = (Reader) SandboxProbe.run(probe, "reader")) {
			assertEquals('i', (char) reader.read());
		}
		assertEquals(Boolean.TRUE, SandboxProbe.run(probe, "delete"));
		assertTrue(Files.exists(doomedOutside));
		assertFalse(Files.exists(doomedInside));
		assertEquals(Boolean.TRUE, SandboxProbe.run(probe, "rename"));
		assertFalse(Files.exists(movedOutside));
		assertEquals("moved", Files.readString(insideCopyOf(movedOutside)));
	}

	@Test
	void aMethodReferenceToAFileCallFollowsTheSameRule() throws Throwable {
		Path doomedOutside = Files.writeString(this.outside.resolveSibling("doomed.txt"), "outside");
		Path doomedInside = Files.writeString(insideCopyOf(doomedOutside), "inside");
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("readString", mv -> {
			reference(mv, "apply", "()Ljava/util/function/Function;", "(Ljava/lang/Object;)Ljava/lang/Object;",
					new Handle(Opcodes.H_INVOKESTATIC, "java/nio/file/Files", "readString",
							"(Ljava/nio/file/Path;)Ljava/lang/String;", false),
					"(Ljava/nio/file/Path;)Ljava/lang/String;");
			escapingPath("../outside.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/util/function/Function", "apply",
					"(Ljava/lang/Object;)Ljava/lang/Object;", true);
		}).method("delete", mv -> {
			reference(mv, "test", "()Ljava/util/function/Predicate;", "(Ljava/lang/Object;)Z",
					new Handle(Opcodes.H_INVOKEVIRTUAL, "java/io/File", "delete", "()Z", false), "(Ljava/io/File;)Z");
			escapingFile("../doomed.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/util/function/Predicate", "test", "(Ljava/lang/Object;)Z",
					true);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/lang/Boolean", "valueOf", "(Z)Ljava/lang/Boolean;", false);
		}).method("reader", mv -> {
			reference(mv, "apply", "()Ljava/util/function/Function;", "(Ljava/lang/Object;)Ljava/lang/Object;",
					new Handle(Opcodes.H_NEWINVOKESPECIAL, "java/io/FileReader", "<init>", "(Ljava/lang/String;)V",
							false),
					"(Ljava/lang/String;)Ljava/io/FileReader;");
			mv.visitLdcInsn(this.outside.toString());
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/util/function/Function", "apply",
					"(Ljava/lang/Object;)Ljava/lang/Object;", true);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertEquals("inside", SandboxProbe.run(probe, "readString"));
		assertEquals(Boolean.TRUE, SandboxProbe.run(probe, "delete"));
		assertTrue(Files.exists(doomedOutside));
		assertFalse(Files.exists(doomedInside));
		try (Reader reader = (Reader) SandboxProbe.run(probe, "reader")) {
			assertEquals('i', (char) reader.read());
		}
	}

	@Test
	void workingOutAPathIsLeftAlone() throws Throwable {
		String directory = this.root.resolve("dir").toString();
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("run", mv -> {
			path(directory).accept(mv);
			path(directory + File.separator + "file.txt").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, PATH, "getFileName", "()Ljava/nio/file/Path;", true);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, PATH, "resolve", "(Ljava/nio/file/Path;)Ljava/nio/file/Path;",
					true);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertEquals(this.root.resolve("dir").resolve("file.txt"), SandboxProbe.run(probe, "run"));
	}

	@Test
	void aFileHandedToASharedLibraryIsTheOneInsideTheUsersFolder() throws Throwable {
		Path outsideJson = Files.writeString(this.outside.resolveSibling("data.json"), "{\"where\":\"outside\"}");
		Files.writeString(insideCopyOf(outsideJson), "{\"where\":\"inside\"}");
		String mapper = "com/fasterxml/jackson/databind/ObjectMapper";
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("readTree", mv -> {
			mv.visitTypeInsn(Opcodes.NEW, mapper);
			mv.visitInsn(Opcodes.DUP);
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, mapper, "<init>", "()V", false);
			escapingFile("../data.json").accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, mapper, "readTree",
					"(Ljava/io/File;)Lcom/fasterxml/jackson/databind/JsonNode;", false);
			mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "com/fasterxml/jackson/databind/JsonNode", "toString",
					"()Ljava/lang/String;", false);
		}).method("dataSource", mv -> {
			mv.visitTypeInsn(Opcodes.NEW, "jakarta/activation/FileDataSource");
			mv.visitInsn(Opcodes.DUP);
			mv.visitLdcInsn(this.outside.toString());
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, "jakarta/activation/FileDataSource", "<init>",
					"(Ljava/lang/String;)V", false);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertEquals("{\"where\":\"inside\"}", SandboxProbe.run(probe, "readTree"));
		FileDataSource source = assertInstanceOf(FileDataSource.class, SandboxProbe.run(probe, "dataSource"));
		assertTrue(source.getFile().toPath().startsWith(this.root));
	}

	@Test
	void aPlatformHelperThatTakesAPathChecksTheUsersFolder() throws Throwable {
		Consumer<MethodVisitor> folderIsNotEmpty = mv -> {
			mv.visitLdcInsn(this.outside.getParent().toString());
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "prerna/util/Utility", "folderIsNotEmpty", "(Ljava/lang/String;)Z",
					false);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/lang/Boolean", "valueOf", "(Z)Ljava/lang/Boolean;", false);
		};
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("run", folderIsNotEmpty).bytes());

		assertEquals(Boolean.TRUE, SandboxProbe.run(probe, "run"));
		Files.delete(this.inside);
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());
		assertEquals(Boolean.FALSE, SandboxProbe.run(probe, "run"));
	}

	@ParameterizedTest
	@CsvSource({
			"prerna/util/Utility, writeResultToFile, (Ljava/lang/String;Ljava/util/Iterator;Ljava/lang/String;)Ljava/io/File;, true",
			"prerna/util/Utility, writeResultToJson, (Ljava/lang/String;Ljava/util/Iterator;)Ljava/io/File;, true",
			"prerna/util/Utility, writeWorkbook, (Lorg/apache/poi/ss/usermodel/Workbook;Ljava/lang/String;)V, true",
			"prerna/util/Utility, folderHasAnyFiles, (Ljava/lang/String;)Z, true",
			"prerna/util/Utility, getUniqueFilePath, (Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;, true",
			"prerna/util/unoserver/Unoserver, convertToFile, (Ljava/io/File;Ljava/lang/String;Ljava/lang/String;)Ljava/io/File;, false",
			"org/apache/poi/openxml4j/opc/OPCPackage, open, (Ljava/lang/String;)Lorg/apache/poi/openxml4j/opc/OPCPackage;, true",
			"org/apache/poi/openxml4j/opc/OPCPackage, create, (Ljava/lang/String;)Lorg/apache/poi/openxml4j/opc/OPCPackage;, true",
			"org/apache/poi/ooxml/POIXMLDocument, openPackage, (Ljava/lang/String;)Lorg/apache/poi/openxml4j/opc/OPCPackage;, true",
			"jakarta/mail/internet/MimeBodyPart, attachFile, (Ljava/lang/String;)V, false",
			"jakarta/mail/internet/MimeBodyPart, saveFile, (Ljava/lang/String;)V, false",
			"prerna/om/InsightFile, setFilePath, (Ljava/lang/String;)V, false",
			"prerna/engine/impl/model/message/MessageInputMedia, encodeFileToBase64, (Ljava/lang/String;)Ljava/lang/String;, true",
			"prerna/engine/impl/json/FlatXML, getData, (Ljava/lang/String;)V, false",
			"prerna/util/FileSystemUtil, getAssetAsString, (Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;, true",
			"prerna/util/FileSystemUtil, browseFileSystem, (Lprerna/auth/User;Ljava/lang/String;Ljava/lang/String;)Ljava/util/List;, true",
			"prerna/util/FileSystemUtil, search, (Lprerna/auth/User;Ljava/lang/String;Ljava/lang/String;Ljava/util/regex/Pattern;)Ljava/util/List;, true",
			"prerna/util/FileSystemUtil, search, (Lprerna/auth/User;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/util/List;)Ljava/util/List;, true",
			"prerna/util/FileSystemUtil, prepareAssetForDownload, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;, true",
			"prerna/util/TCPChromeDriverUtility, captureImage, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)V, true",
			"prerna/util/git/GitRepoUtils, getFile, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;, true",
			"prerna/util/git/GitRepoUtils, commitAddedFiles, (Ljava/lang/String;Ljava/lang/String;)V, true",
			"prerna/util/git/GitPushUtils, clone, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Lprerna/auth/AuthProvider;)Lprerna/sablecc2/om/nounmeta/NounMetadata;, true",
			"prerna/util/git/GitAssetUtils, listAssetMetadata, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/util/List;Ljava/util/List;)Ljava/util/List;, true",
			"prerna/util/git/gitlab/GitlabUtility, pullJobArtifact, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;ZLjava/lang/String;Ljava/lang/String;)Ljava/io/File;, true",
			"prerna/reactor/export/pdf/PDFUtility, pdfContainsImages, (Ljava/lang/String;)Z, true",
			"prerna/reactor/agent/mcp/MCPUtility, readMcpJson, (Ljava/lang/String;)Lorg/json/JSONObject;, true",
			"prerna/io/connector/ms/onedrive/MicrosoftOneDriveHelper, uploadFile, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Ljava/util/Map;, true",
			"prerna/io/connector/ms/teams/MicrosoftTeamsHelper, downloadFile, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Ljava/util/Map;, true",
			"prerna/io/connector/jira/JiraHelper, addAttachment, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Ljava/util/Map;, true",
			"prerna/util/ZipUtils, zipFolder, (Ljava/lang/String;Ljava/lang/String;)Ljava/util/zip/ZipOutputStream;, true" })
	void aCallThatTakesAPathAsTextGetsThePathRule(String owner, String name, String descriptor, boolean isStatic) {
		int opcode = isStatic ? Opcodes.INVOKESTATIC : Opcodes.INVOKEVIRTUAL;
		byte[] original = new SandboxProbe().method("run", SandboxProbe.call(opcode, owner, name, descriptor)).bytes();

		List<String> calls = SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original));

		assertTrue(calls.contains(SANDBOXED_PATH), calls.toString());
		assertTrue(calls.indexOf(SANDBOXED_PATH) < calls.indexOf(owner + "." + name), calls.toString());
	}

	@ParameterizedTest
	@CsvSource({
			"prerna/engine/api/IStorageEngine, copyToStorage, (Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;)Ljava/lang/String;, sandboxedSharedPath",
			"prerna/engine/api/IStorageEngine, syncLocalToStorage, (Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;)Lprerna/engine/api/StorageSyncStatus;, sandboxedSharedPath",
			"prerna/engine/api/IStorageEngine, syncStorageToLocal, (Ljava/lang/String;Ljava/lang/String;)V, sandboxedSharedPath",
			"prerna/engine/api/IStorageEngine, copyToLocal, (Ljava/lang/String;Ljava/lang/String;)V, sandboxedSharedPath",
			"prerna/engine/api/IStorageEngine, copyToLocal, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)V, sandboxedSharedPath",
			"prerna/engine/api/IVectorDatabaseEngine, addDocument, (Ljava/util/List;Ljava/util/Map;)Ljava/util/List;, sandboxedSharedPaths" })
	void aFileHandedToAnEngineByNameGetsThePathRule(String owner, String name, String descriptor, String rule) {
		byte[] original = new SandboxProbe()
				.method("run", SandboxProbe.call(Opcodes.INVOKEINTERFACE, owner, name, descriptor)).bytes();

		List<String> calls = SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original));

		assertEquals(List.of("prerna/util/SandboxedJavaExecution." + rule, owner + "." + name), calls);
	}

	@ParameterizedTest
	@CsvSource({
			"prerna/util/sql/AbstractSqlQueryUtil, makeConnection, (Lprerna/util/sql/RdbmsTypeEnum;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Ljava/sql/Connection;, true",
			"prerna/util/sql/AbstractSqlQueryUtil, makeConnection, (Lprerna/util/sql/AbstractSqlQueryUtil;Ljava/lang/String;Ljava/util/Map;)Ljava/sql/Connection;, true",
			"prerna/engine/impl/rdbms/RdbmsConnectionHelper, getDataSourceFromPool, (Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)Lcom/zaxxer/hikari/HikariDataSource;, true",
			"com/zaxxer/hikari/HikariConfig, setJdbcUrl, (Ljava/lang/String;)V, false",
			"com/zaxxer/hikari/HikariDataSource, setJdbcUrl, (Ljava/lang/String;)V, false" })
	void aJdbcUrlThePlatformConnectsToGetsTheJdbcRule(String owner, String name, String descriptor, boolean isStatic) {
		int opcode = isStatic ? Opcodes.INVOKESTATIC : Opcodes.INVOKEVIRTUAL;
		byte[] original = new SandboxProbe().method("run", SandboxProbe.call(opcode, owner, name, descriptor)).bytes();

		List<String> calls = SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original));

		assertTrue(calls.contains(JDBC_URL), calls.toString());
		assertTrue(calls.indexOf(JDBC_URL) < calls.indexOf(owner + "." + name), calls.toString());
	}

	@Test
	void aJdbcUrlOpensTheDatabaseInsideTheUsersFolder() {
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertEquals("jdbc:h2:nio:" + this.inside + ";MODE=MySQL",
				SandboxedJavaExecution.sandboxedJdbcUrl("jdbc:h2:nio:" + this.outside + ";MODE=MySQL"));
		assertEquals("jdbc:sqlite:" + this.inside,
				SandboxedJavaExecution.sandboxedJdbcUrl("jdbc:sqlite:" + this.outside));
		assertEquals("jdbc:postgresql://db.example.com/sales",
				SandboxedJavaExecution.sandboxedJdbcUrl("jdbc:postgresql://db.example.com/sales"));
		assertEquals("jdbc:mariadb://db.example.com/sales?allowLocalInfile=false",
				SandboxedJavaExecution.sandboxedJdbcUrl("jdbc:mariadb://db.example.com/sales"));
		assertNull(SandboxedJavaExecution.sandboxedJdbcUrl(null));
	}

	@ParameterizedTest
	@ValueSource(strings = { "jdbc:h2:mem:sales;INIT=SELECT 1", "jdbc:sqlite:/data/sales.db?enable_load_extension=true",
			"jdbc:sqlite::resource:http://example.com/sales.db",
			"jdbc:mariadb://db.example.com/sales?allowLocalInfile=true" })
	void aJdbcUrlThatRunsCodeOrDownloadsAFileIsRefused(String url) {
		assertThrows(SecurityException.class, () -> SandboxedJavaExecution.sandboxedJdbcUrl(url));
	}

	@Test
	void theFileOfAQueryStructureGetsThePathRule() {
		byte[] original = new SandboxProbe().method("run", SandboxProbe.call(Opcodes.INVOKEVIRTUAL,
				"prerna/query/querystruct/CsvQueryStruct", "setFilePath", "(Ljava/lang/String;)V")).bytes();

		assertTrue(SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original)).contains(SHARED_PATH));
	}

	@Test
	void anEngineGetsTheServerPathOfAFolderTheUserWorksIn() throws Exception {
		Path insight = Files.createDirectories(this.outside.resolveSibling("insight"));
		Files.createSymbolicLink(insideCopyOf(insight), insight);
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		// a file that exists, one the call creates, and one named through the user's
		// folder
		Files.writeString(insight.resolve("data.csv"), "a,b");
		assertEquals(insight.resolve("data.csv").toString(),
				SandboxedJavaExecution.sandboxedSharedPath(insight.resolve("data.csv").toString()));
		assertEquals(insight.resolve("new/export.csv").toString(),
				SandboxedJavaExecution.sandboxedSharedPath(insight.resolve("new/export.csv").toString()));
		assertEquals(insight.resolve("data.csv").toString(),
				SandboxedJavaExecution.sandboxedSharedPath(insideCopyOf(insight).resolve("data.csv").toString()));
	}

	@Test
	void anEngineGetsTheFileInsideTheUsersFolderForAnyOtherPath() {
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertEquals(this.inside.toString(), SandboxedJavaExecution.sandboxedSharedPath(this.outside.toString()));
		assertEquals(this.root.resolve("notes.txt").toString(),
				SandboxedJavaExecution.sandboxedSharedPath("notes.txt"));
		assertNull(SandboxedJavaExecution.sandboxedSharedPath(null));
		assertEquals(Arrays.asList(this.inside.toString(), this.inside.toFile(), this.inside, null),
				SandboxedJavaExecution.sandboxedSharedPaths(
						Arrays.asList(this.outside.toString(), this.outside.toFile(), this.outside, null)));
		assertNull(SandboxedJavaExecution.sandboxedSharedPaths(null));
	}

	@Test
	void aStorageEngineCopiesTheFileInsideTheUsersFolder() throws Throwable {
		LocalFileSystemStorageEngine storage = new LocalFileSystemStorageEngine();
		Path stored = Files.createDirectories(this.outside.resolveSibling("stored"));
		Properties smss = new Properties();
		smss.setProperty(LocalFileSystemStorageEngine.PATH_PREFIX, stored.toString());
		storage.setBasic(true);
		storage.open(smss);
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("run", mv -> {
			mv.visitFieldInsn(Opcodes.GETSTATIC, "prerna/util/SandboxProbe", "heldObject", "Ljava/lang/Object;");
			mv.visitTypeInsn(Opcodes.CHECKCAST, "prerna/engine/api/IStorageEngine");
			mv.visitLdcInsn(this.outside.toString());
			mv.visitLdcInsn("/");
			mv.visitInsn(Opcodes.ACONST_NULL);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "prerna/engine/api/IStorageEngine", "copyToStorage",
					"(Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;)Ljava/lang/String;", true);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());
		SandboxProbe.heldObject = storage;
		try {
			SandboxProbe.run(probe, "run");
		} finally {
			SandboxProbe.heldObject = null;
		}

		assertEquals("inside", Files.readString(stored.resolve("outside.txt")));
	}

	@ParameterizedTest
	@CsvSource({
			"prerna/engine/impl/storage/S3StorageEngine, copyToStorage, (Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;)Ljava/lang/String;",
			"prerna/engine/impl/function/mail/engine/ExchangeSMTPFunctionEngine, sendEmail, ",
			"jakarta/mail/internet/MimeBodyPart, attachFile, (Ljava/lang/String;)V",
			"jakarta/mail/internet/MimeBodyPart, attachFile, (Ljava/io/File;)V" })
	void aFileMethodAProjectClassInheritsGetsThePathRule(String superName, String name, String descriptor)
			throws Exception {
		byte[] original = new SandboxProbe("custom/sandbox/Inherits", superName).bytes();

		byte[] sandboxed = SemossClassLoader.applyBytecodeTransformations(original);

		List<String> calls = SandboxProbe.calls(sandboxed, name, descriptor);
		assertFalse(calls.isEmpty(), "The class has no " + name + " of its own");
		assertTrue(calls.get(0).startsWith("prerna/util/SandboxedJavaExecution.sandboxed"), calls.toString());
		assertEquals(superName + "." + name, calls.get(calls.size() - 1));
	}

	@Test
	void aFileMethodAProjectClassWritesItselfIsLeftAsItIs() {
		String descriptor = "(Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;)Ljava/lang/String;";
		byte[] original = new SandboxProbe("custom/sandbox/OwnStorage", "prerna/engine/impl/storage/S3StorageEngine")
				.instanceMethod("copyToStorage", descriptor, mv -> mv.visitLdcInsn("own")).bytes();

		byte[] sandboxed = SemossClassLoader.applyBytecodeTransformations(original);

		assertEquals(Collections.emptyList(), SandboxProbe.calls(sandboxed, "copyToStorage", descriptor));
	}

	@Test
	void anInheritedFileMethodOpensTheFileInsideTheUsersFolder() throws Throwable {
		String part = "jakarta/mail/internet/MimeBodyPart";
		String ownPart = "custom/sandbox/OwnPart";
		SandboxProbe.write(this.folder, ownPart, new SandboxProbe(ownPart, part).constructor("()V", mv -> {
			mv.visitVarInsn(Opcodes.ALOAD, 0);
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, part, "<init>", "()V", false);
		}).bytes());
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("run", mv -> {
			mv.visitTypeInsn(Opcodes.NEW, ownPart);
			mv.visitInsn(Opcodes.DUP);
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, ownPart, "<init>", "()V", false);
			mv.visitInsn(Opcodes.DUP);
			mv.visitLdcInsn(this.outside.toString());
			mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, ownPart, "attachFile", "(Ljava/lang/String;)V", false);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		MimeBodyPart attached = assertInstanceOf(MimeBodyPart.class, SandboxProbe.run(probe, "run"));

		assertEquals("inside", new String(attached.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
	}

	@Test
	void theFilesAttachedToAnEmailGetThePathRule() throws Exception {
		Method sendEmail = Arrays
				.stream(EmailUtility.class.getDeclaredMethods()).filter(method -> "sendEmail".equals(method.getName())
						&& method.getParameterCount() > 8 && method.getParameterTypes()[8] == String[].class)
				.findFirst().orElseThrow();
		byte[] original = new SandboxProbe().method("run", SandboxProbe.call(Opcodes.INVOKESTATIC,
				"prerna/util/EmailUtility", "sendEmail", Type.getMethodDescriptor(sendEmail))).bytes();

		List<String> calls = SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original));

		assertTrue(calls.contains(SANDBOXED_PATH + "s"), calls.toString());
	}

	@ParameterizedTest
	@ValueSource(strings = { "fileAttachments", "buildMessage" })
	void theFilesAttachedToAnOutlookMessageGetThePathRule(String name) {
		Method attaches = Arrays.stream(MicrosoftOutlookMailHelper.class.getDeclaredMethods())
				.filter(method -> name.equals(method.getName())).findFirst().orElseThrow();
		byte[] original = new SandboxProbe().method("run", SandboxProbe.call(Opcodes.INVOKESTATIC,
				Type.getInternalName(MicrosoftOutlookMailHelper.class), name, Type.getMethodDescriptor(attaches)))
				.bytes();

		List<String> calls = SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(original));

		assertEquals(1, Collections.frequency(calls, SANDBOXED_PATH + "s"), calls.toString());
	}

	@Test
	void aPathThatClimbsOutOnceItIsTidiedIsRefused() {
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		// folders named with two full-width dots, which tidying turns into plain ones
		assertThrows(SecurityException.class,
				() -> SandboxedJavaExecution.sandboxedPath("/data/\uFF0E\uFF0E/\uFF0E\uFF0E/outside.txt"));
		assertEquals(this.root.resolve("data/a\uFF0Eb.txt").toString(),
				SandboxedJavaExecution.sandboxedPath("/data/a\uFF0Eb.txt"));
	}

	@Test
	void everyPathOfAListIsTheOneInsideTheUsersFolder() {
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());

		assertArrayEquals(new String[] { this.inside.toString(), null },
				SandboxedJavaExecution.sandboxedPaths(new String[] { this.outside.toString(), null }));
		assertNull(SandboxedJavaExecution.sandboxedPaths(null));
	}

	@Test
	void aZipFileSystemOpenedByItsAddressIsTheOneInsideTheUsersFolder() throws Throwable {
		Path zipOutside = this.outside.resolveSibling("outside.zip");
		try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(zipOutside))) {
			zip.putNextEntry(new ZipEntry("entry.txt"));
			zip.write("outside".getBytes(StandardCharsets.UTF_8));
			zip.closeEntry();
		}
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("open", mv -> {
			mv.visitFieldInsn(Opcodes.GETSTATIC, "prerna/util/SandboxProbe", "heldObject", "Ljava/lang/Object;");
			mv.visitTypeInsn(Opcodes.CHECKCAST, "java/net/URI");
			mv.visitTypeInsn(Opcodes.NEW, "java/util/HashMap");
			mv.visitInsn(Opcodes.DUP);
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/util/HashMap", "<init>", "()V", false);
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/nio/file/FileSystems", "newFileSystem",
					"(Ljava/net/URI;Ljava/util/Map;)Ljava/nio/file/FileSystem;", false);
		}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());
		try {
			SandboxProbe.heldObject = java.net.URI.create("jar:" + zipOutside.toUri());
			assertThrows(java.io.IOException.class, () -> SandboxProbe.run(probe, "open"));
			SandboxProbe.heldObject = java.net.URI.create("http://example.com/archive.zip");
			assertThrows(SecurityException.class, () -> SandboxProbe.run(probe, "open"));
		} finally {
			SandboxProbe.heldObject = null;
		}
	}

	@ParameterizedTest
	@CsvSource({ "org/apache/poi/xssf/usermodel/XSSFWorkbook", "jakarta/activation/MimetypesFileTypeMap",
			"jakarta/activation/MailcapCommandMap", "java/io/FileInputStream", "java/io/FileOutputStream" })
	void aSubclassThatOpensAFileByNameGetsThePathRule(String superName) {
		byte[] subclass = new SandboxProbe("custom/sandbox/Opener", superName)
				.constructor("(Ljava/lang/String;)V", mv -> {
					mv.visitVarInsn(Opcodes.ALOAD, 0);
					mv.visitVarInsn(Opcodes.ALOAD, 1);
					mv.visitMethodInsn(Opcodes.INVOKESPECIAL, superName, "<init>", "(Ljava/lang/String;)V", false);
				}).bytes();

		assertTrue(
				SandboxProbe.calls(SemossClassLoader.applyBytecodeTransformations(subclass)).contains(SANDBOXED_PATH));
	}

	@Test
	void aProjectClassCannotExtendFile() {
		byte[] subclass = new SandboxProbe("custom/sandbox/OwnFile", "java/io/File").bytes();

		assertThrows(SecurityException.class, () -> SemossClassLoader.applyBytecodeTransformations(subclass));
	}

	@Test
	void withChrootOnAThreadWithoutTheUsersFolderCannotOpenFiles() throws Throwable {
		DIHelper.getInstance().getCoreProp().setProperty(Constants.CHROOT_ENABLE, "true");
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("run", newFile("notes.txt")).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());
		AtomicReference<Throwable> onAnotherThread = new AtomicReference<>();

		Thread other = new Thread(() -> {
			try {
				SandboxProbe.run(probe, "run");
			} catch (Throwable failure) {
				onAnotherThread.set(failure);
			}
		});
		other.start();
		other.join();

		assertEquals(this.root.resolve("notes.txt"), ((File) SandboxProbe.run(probe, "run")).toPath());
		assertInstanceOf(SecurityException.class, onAnotherThread.get());
	}

	@ParameterizedTest
	@ValueSource(strings = { "newExecutor", "newVirtualThreadExecutor" })
	void withChrootOnATaskSubmittedToASignedInExecutorOpensFilesInTheUsersFolder(String newExecutor) throws Throwable {
		DIHelper.getInstance().getCoreProp().setProperty(Constants.CHROOT_ENABLE, "true");
		Class<?> probe = SandboxProbe.load(this.folder,
				new SandboxProbe().method("inFolder", newFile("notes.txt")).method("run", mv -> {
					mv.visitMethodInsn(Opcodes.INVOKESTATIC, "prerna/util/SignedInTasks", newExecutor,
							"()Ljava/util/concurrent/ExecutorService;", false);
					mv.visitInsn(Opcodes.DUP);
					mv.visitInvokeDynamicInsn("call", "()Ljava/util/concurrent/Callable;",
							new Handle(Opcodes.H_INVOKESTATIC, "java/lang/invoke/LambdaMetafactory", "metafactory",
									"(Ljava/lang/invoke/MethodHandles$Lookup;Ljava/lang/String;"
											+ "Ljava/lang/invoke/MethodType;Ljava/lang/invoke/MethodType;"
											+ "Ljava/lang/invoke/MethodHandle;Ljava/lang/invoke/MethodType;)"
											+ "Ljava/lang/invoke/CallSite;",
									false),
							Type.getType("()Ljava/lang/Object;"), new Handle(Opcodes.H_INVOKESTATIC,
									SandboxProbe.INTERNAL_NAME, "inFolder", "()Ljava/lang/Object;", false),
							Type.getType("()Ljava/lang/Object;"));
					mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/util/concurrent/ExecutorService", "submit",
							"(Ljava/util/concurrent/Callable;)Ljava/util/concurrent/Future;", true);
					mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/util/concurrent/Future", "get",
							"()Ljava/lang/Object;", true);
					mv.visitInsn(Opcodes.SWAP);
					mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, "java/util/concurrent/ExecutorService", "close", "()V",
							true);
				}).bytes());
		SandboxedJavaExecution.setSandboxRootForCurrentThread(this.root.toString());
		ThreadStore.setUser(new User());
		try {
			assertEquals(this.root.resolve("notes.txt"), ((File) SandboxProbe.run(probe, "run")).toPath());
		} finally {
			ThreadStore.remove();
		}
	}

	@Test
	void withChrootOffAThreadWithoutAFolderOpensFilesAsNamed() throws Throwable {
		Class<?> probe = SandboxProbe.load(this.folder, new SandboxProbe().method("run", newFile("notes.txt")).bytes());

		assertEquals(new File("notes.txt"), SandboxProbe.run(probe, "run"));
	}

	@Test
	void withChrootOffAReactorStillRunsAndThePlatformWarns() throws Throwable {
		Class<?> probe = SandboxProbe.load(this.folder,
				new SandboxProbe()
						.method("run",
								openByName("java/io/FileReader", "(Ljava/lang/String;)V", this.outside.toString()))
						.bytes());
		org.apache.logging.log4j.core.Logger logger = (org.apache.logging.log4j.core.Logger) LogManager
				.getLogger(SandboxedJavaExecution.class);
		Level levelBefore = logger.getLevel();
		List<String> logged = new ArrayList<>();
		AbstractAppender capture = new AbstractAppender("chroot-warning", null, null, true, Property.EMPTY_ARRAY) {
			@Override
			public void append(LogEvent event) {
				logged.add(event.getMessage().getFormattedMessage());
			}
		};
		capture.start();
		logger.addAppender(capture);
		logger.setLevel(Level.WARN);
		SandboxedJavaExecution.CHROOT_OFF_LAST_WARNED.set(0);
		try {
			try (Reader reader = (Reader) SandboxProbe.run(probe, "run")) {
				assertEquals('o', (char) reader.read());
			}
			try (Reader reader = (Reader) SandboxProbe.run(probe, "run")) {
				assertEquals('o', (char) reader.read());
			}
		} finally {
			logger.removeAppender(capture);
			logger.setLevel(levelBefore);
		}

		assertEquals(1, logged.size(), logged.toString());
		assertTrue(logged.get(0).contains("This would typically require CHROOT_ENABLE to be enabled for security"),
				logged.get(0));
	}

	/**
	 * Where a file outside the user's folder is found inside it: the same path,
	 * taken from the folder instead of from the root of the disk.
	 */
	private Path insideCopyOf(Path outsideFile) throws Exception {
		Path copy = this.root.resolve(outsideFile.getRoot().relativize(outsideFile).toString());
		Files.createDirectories(copy.getParent());
		return copy;
	}

	/**
	 * Writes the instruction that makes a method reference into a functional
	 * interface.
	 */
	private static void reference(MethodVisitor mv, String method, String interfaceDescriptor, String erased,
			Handle target, String instantiated) {
		Handle metafactory = new Handle(Opcodes.H_INVOKESTATIC, "java/lang/invoke/LambdaMetafactory", "metafactory",
				"(Ljava/lang/invoke/MethodHandles$Lookup;Ljava/lang/String;Ljava/lang/invoke/MethodType;"
						+ "Ljava/lang/invoke/MethodType;Ljava/lang/invoke/MethodHandle;Ljava/lang/invoke/MethodType;)"
						+ "Ljava/lang/invoke/CallSite;",
				false);
		mv.visitInvokeDynamicInsn(method, interfaceDescriptor, metafactory, Type.getType(erased), target,
				Type.getType(instantiated));
	}

	private static void writeZip(Path file) throws Exception {
		try (OutputStream out = Files.newOutputStream(file); ZipOutputStream zip = new ZipOutputStream(out)) {
			zip.putNextEntry(new ZipEntry("entry.txt"));
			zip.write("zipped".getBytes(StandardCharsets.UTF_8));
			zip.closeEntry();
		}
	}

	/**
	 * A method body that opens a file by name with one of a class's constructors,
	 * giving the other arguments a usable value.
	 */
	private static Consumer<MethodVisitor> openByName(String owner, String descriptor, String path) {
		return mv -> {
			mv.visitTypeInsn(Opcodes.NEW, owner);
			mv.visitInsn(Opcodes.DUP);
			mv.visitLdcInsn(path);
			Type[] arguments = Type.getArgumentTypes(descriptor);
			for (int i = 1; i < arguments.length; i++) {
				switch (arguments[i].getDescriptor()) {
				case "Ljava/lang/String;" -> mv.visitLdcInsn(owner.endsWith("RandomAccessFile") ? "r" : "UTF-8");
				case "Ljava/nio/charset/Charset;" -> mv.visitFieldInsn(Opcodes.GETSTATIC,
						"java/nio/charset/StandardCharsets", "UTF_8", "Ljava/nio/charset/Charset;");
				case "Z" -> mv.visitInsn(Opcodes.ICONST_1);
				default -> mv.visitInsn(Opcodes.ACONST_NULL);
				}
			}
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, owner, "<init>", descriptor, false);
		};
	}

	private static Consumer<MethodVisitor> newFile(String path) {
		return mv -> {
			mv.visitTypeInsn(Opcodes.NEW, "java/io/File");
			mv.visitInsn(Opcodes.DUP);
			mv.visitLdcInsn(path);
			mv.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/io/File", "<init>", "(Ljava/lang/String;)V", false);
		};
	}

	private static Consumer<MethodVisitor> path(String location) {
		return mv -> {
			mv.visitLdcInsn(location);
			mv.visitInsn(Opcodes.ICONST_0);
			mv.visitTypeInsn(Opcodes.ANEWARRAY, "java/lang/String");
			mv.visitMethodInsn(Opcodes.INVOKESTATIC, "java/nio/file/Paths", "get",
					"(Ljava/lang/String;[Ljava/lang/String;)Ljava/nio/file/Path;", false);
		};
	}

	/**
	 * A method body that starts from the user's folder and walks out of it with
	 * {@code resolve}, leaving the path on the stack.
	 */
	private Consumer<MethodVisitor> escapingPath(String relative) {
		return mv -> {
			path(this.root.toString()).accept(mv);
			mv.visitLdcInsn(relative);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, PATH, "resolve", "(Ljava/lang/String;)Ljava/nio/file/Path;",
					true);
		};
	}

	private Consumer<MethodVisitor> escapingFile(String relative) {
		return mv -> {
			escapingPath(relative).accept(mv);
			mv.visitMethodInsn(Opcodes.INVOKEINTERFACE, PATH, "toFile", "()Ljava/io/File;", true);
		};
	}
}
