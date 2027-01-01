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
package prerna.reactor.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.SemossUnitTest;
import prerna.algorithm.api.SemossDataType;
import prerna.ds.TinkerFrame;
import prerna.ds.rdbms.h2.H2Frame;
import prerna.om.Insight;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Tests how {@link AbstractBaseRClass} moves frames between SEMOSS and R, with
 * a stand-in for the R connection.
 */
public class AbstractBaseRClassUnitTests extends SemossUnitTest {

	private static final Pattern CSV_PATH = Pattern.compile("[\"']([^\"']+\\.csv)[\"']");

	private AbstractRJavaTranslator translator;
	private Logger userLogger;
	private Insight insight;
	private Path insightFolder;
	private AbstractBaseRClass rClass;

	@BeforeEach
	void setup() throws IOException {
		translator = mock(AbstractRJavaTranslator.class);
		userLogger = mock(Logger.class);
		insightFolder = Files.createDirectories(tempDir.resolve("insight"));

		insight = mock(Insight.class);
		when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
		when(insight.getVarStore()).thenReturn(new VarStore());

		rClass = new AbstractBaseRClass() {
			@Override
			public NounMetadata execute() {
				return null;
			}
		};
		rClass.setInsight(insight);
		rClass.setLogger(userLogger);
		rClass.setRJavaTranslator(translator);
	}

	@Test
	void theOutputOfAScriptIsShownToTheUser() {
		when(translator.runRAndReturnOutput("1 + 1")).thenReturn("[1] 2");

		rClass.runR("1 + 1");

		verify(userLogger).info(contains("R output"), (Object) contains("[1] 2"));
	}

	@Test
	void aGraphCannotBeMovedBackFromR() {
		rClass.setDataFrame(mock(TinkerFrame.class));

		UnsupportedOperationException error = assertThrows(UnsupportedOperationException.class,
				() -> rClass.synchronizeFromR());

		assertTrue(error.getMessage().contains("not supported"), error.getMessage());
	}

	@Test
	void aGraphThatRCannotLoadIsAnErrorAndLeavesNoFiles() throws IOException {
		rClass.setDataFrame(new TinkerFrame());
		when(translator.getString("getwd()")).thenReturn("/before");
		// R answers null when the igraph package is missing
		when(translator.executeR(anyString())).thenReturn(null);
		List<Path> before = list(semossDir);

		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> rClass.synchronizeGraphToR("graph"));

		assertTrue(error.getMessage().contains("igraph is not installed"), error.getMessage());
		assertEquals(before, list(semossDir));
		verify(translator).executeEmptyR("setwd(\"/before\")");
	}

	@Test
	void aGridFromRKeepsItsColumnTypes() throws IOException {
		when(translator.getColumns("df")).thenReturn(new String[] { "Name", "Age" });
		when(translator.getColumnTypes("df")).thenReturn(new String[] { "character", "numeric" });
		// stand in for R writing the table to the file it is given
		doAnswer(call -> {
			Matcher path = CSV_PATH.matcher(call.getArgument(0, String.class));
			assertTrue(path.find(), "R should be asked to write a csv file");
			Files.writeString(Path.of(path.group(1)), "Name,Age\nAnn,30\nBob,41\n");
			return null;
		}).when(translator).executeEmptyR(contains(".csv"));

		rClass.synchronizeGridFromR("df", false);

		H2Frame frame = (H2Frame) rClass.getNounMetaOutput().get(0).getValue();
		assertNotNull(frame);
		assertEquals(SemossDataType.STRING, frame.getMetaData().getHeaderTypeAsEnum(frame.getName() + "__Name"));
		assertEquals(SemossDataType.DOUBLE, frame.getMetaData().getHeaderTypeAsEnum(frame.getName() + "__Age"));
		assertEquals(List.of(), list(insightFolder));
	}

	private static List<Path> list(Path folder) throws IOException {
		try (Stream<Path> files = Files.list(folder)) {
			return files.sorted().toList();
		}
	}
}
