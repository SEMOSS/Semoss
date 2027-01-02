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
package prerna.util.insight;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.py.PyTranslator;
import prerna.om.Insight;
import prerna.om.InsightPanel;
import prerna.om.Variable;
import prerna.om.Variable.LANGUAGE;
import prerna.reactor.AbstractReactor;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.panel.RefreshPanelViewReactor;
import prerna.reactor.task.RefreshAllPanelTasksReactor;
import prerna.reactor.task.RefreshPanelTaskReactor;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Dynamic variables, panels and image files of an insight. Python and R are
 * mocks, which show the expressions that are sent to them.
 */
class InsightUtilityUnitTests {

	private final Insight insight = mock(Insight.class);
	private final VarStore varStore = mock(VarStore.class);
	private final PyTranslator python = mock(PyTranslator.class);
	private final AbstractRJavaTranslator r = mock(AbstractRJavaTranslator.class);

	@BeforeEach
	void connectTheInsight() {
		when(this.insight.getVarStore()).thenReturn(this.varStore);
		when(this.insight.getPyTranslator()).thenReturn(this.python);
		when(this.insight.getRJavaTranslator(anyString())).thenReturn(this.r);
	}

	///
	/// calculateDynamicVars
	///

	@Test
	void calculateDynamicVars_readsTheCopyOnlyWhereTheWholeNameOfTheFrameIsUsed() {
		addFrame("sales", "copy1", DataFrameTypeEnum.PYTHON);
		addVariable("total", LANGUAGE.PYTHON, "sales['amount'].sum() + sales_tax + net_sales", "sales");
		when(this.python.runScript("copy1['amount'].sum() + sales_tax + net_sales")).thenReturn(12345L);

		assertEquals(Map.of("total", 12345L), InsightUtility.calculateDynamicVars(this.insight, List.of("total")));
	}

	@Test
	void calculateDynamicVars_sharesOneCopyOfAFrameAndRemovesItOnce() {
		ITableDataFrame sales = addFrame("sales", "copy1", DataFrameTypeEnum.PYTHON);
		addVariable("total", LANGUAGE.PYTHON, "sales.sum()", "sales");
		addVariable("average", LANGUAGE.PYTHON, "sales.mean()", "sales");

		InsightUtility.calculateDynamicVars(this.insight, List.of("total", "average"));

		verify(sales).createVarFrame();
		verify(this.python).runEmptyPy("del(copy1)");
	}

	@Test
	void calculateDynamicVars_removesTheCopiesFromPythonAndFromR() {
		addFrame("sales", "copy1", DataFrameTypeEnum.PYTHON);
		addFrame("costs", "aLongerCopyName1", DataFrameTypeEnum.R);
		addFrame("staff", "aLongerCopyName2", DataFrameTypeEnum.R);
		addVariable("total", LANGUAGE.PYTHON, "sales.sum()", "sales");
		addVariable("spent", LANGUAGE.R, "sum(costs$amount, staff$amount)", "costs", "staff");

		InsightUtility.calculateDynamicVars(this.insight, List.of("total", "spent"));

		verify(this.python).runEmptyPy("del(copy1)");
		verify(this.r).executeEmptyR("rm(aLongerCopyName1, aLongerCopyName2)");
	}

	@Test
	void calculateDynamicVars_removesTheCopiesWhenACalculationFails() {
		addFrame("sales", "copy1", DataFrameTypeEnum.PYTHON);
		addVariable("total", LANGUAGE.PYTHON, "sales.sum()", "sales");
		when(this.python.runScript("copy1.sum()")).thenThrow(new IllegalStateException("No such column"));

		assertThrows(IllegalStateException.class,
				() -> InsightUtility.calculateDynamicVars(this.insight, List.of("total")));

		verify(this.python).runEmptyPy("del(copy1)");
	}

	@Test
	void calculateDynamicVars_namesTheFrameThatCannotBeCopied() {
		addFrame("sales", "copy1", DataFrameTypeEnum.PYTHON);
		addVariable("total", LANGUAGE.PYTHON, "sales.sum() + gone.sum()", "sales", "gone");

		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> InsightUtility.calculateDynamicVars(this.insight, List.of("total")));

		assertEquals("Could not copy frame gone to calculate variable total", refusal.getMessage());
		verify(this.python, never()).runScript(any(String[].class));
		verify(this.python).runEmptyPy("del(copy1)");
	}

	@Test
	void calculateDynamicVars_refusesANameThatIsNotAVariable() {
		IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
				() -> InsightUtility.calculateDynamicVars(this.insight, List.of("unknown")));

		assertEquals("Input unknown is not a valid variable", refusal.getMessage());
	}

	///
	/// recalculateHtmlViews
	///

	@Test
	void recalculateHtmlViews_fillsInTheWholeValueFromPythonAndTheValueRPrints() {
		addVariable("total", LANGUAGE.PYTHON, "12345");
		addVariable("n", LANGUAGE.R, "67");
		when(this.python.runScript("12345")).thenReturn(12345L);
		when(this.r.runRAndReturnOutput("67")).thenReturn("[1] 67");
		InsightPanel panel = textPanel("<p>{{total}} of {{n}}, {{other}}</p>");

		assertEquals("<p>12345 of 67, {{other}}</p>", InsightUtility.recalculateHtmlViews(this.insight, panel));
	}

	@Test
	void recalculateHtmlViews_isNullForAViewWithoutOptions() {
		addVariable("total", LANGUAGE.PYTHON, "12345");

		assertNull(InsightUtility.recalculateHtmlViews(this.insight, textPanel(null)));
	}

	///
	/// panels that were never given a view
	///

	@Test
	void aPanelWithoutAViewIsSkippedWhenAFilterChanges() {
		when(this.insight.getInsightPanels()).thenReturn(Map.of("0", mock(InsightPanel.class)));
		ITableDataFrame frame = addFrame("sales", "copy1", DataFrameTypeEnum.PYTHON);
		NounMetadata result = new NounMetadata(true, PixelDataType.BOOLEAN);

		InsightUtility.addInsightPanelRefreshFromFrameFilter(this.insight, frame, result,
				LogManager.getLogger(InsightUtilityUnitTests.class));

		assertTrue(InsightUtility.getInsightPanelsUsingFrame(this.insight, frame).isEmpty());
	}

	@Test
	void aPanelWithoutAViewIsSkippedWhenPanelsAreRefreshed() {
		when(this.insight.getInsightPanels()).thenReturn(Map.of("0", mock(InsightPanel.class)));

		for (AbstractReactor reactor : List.of(new RefreshPanelViewReactor(), new RefreshPanelTaskReactor(),
				new RefreshAllPanelTasksReactor())) {
			reactor.In();
			reactor.setInsight(this.insight);
			reactor.setNounStore(new NounStore("all"));

			assertEquals(List.of(), reactor.execute().getValue(), reactor.getClass().getSimpleName());
		}
	}

	///
	/// findImageFile
	///

	@Test
	void findImageFile_findsImagesByTheirNameAndExtension(@TempDir Path folder) throws Exception {
		for (String name : List.of("image.png", "image.SVG", "image.txt", "other.png", "image2.png")) {
			Files.createFile(folder.resolve(name));
		}

		assertEquals(Set.of("image.png", "image.SVG"), namesOf(InsightUtility.findImageFile(folder.toFile())));
		assertEquals(Set.of("image.png", "image.SVG"), namesOf(InsightUtility.findImageFile(folder.toString())));
		assertEquals(Set.of("other.png"), namesOf(InsightUtility.findImageFile(folder.toString(), "other")));
	}

	private static Set<String> namesOf(File[] files) {
		return Arrays.stream(files).map(File::getName).collect(Collectors.toSet());
	}

	private static InsightPanel textPanel(String html) {
		InsightPanel panel = mock(InsightPanel.class);
		when(panel.getPanelActiveViewOptions()).thenReturn(html);
		return panel;
	}

	private ITableDataFrame addFrame(String name, String copyName, DataFrameTypeEnum type) {
		ITableDataFrame frame = mock(ITableDataFrame.class);
		when(frame.getName()).thenReturn(name);
		when(frame.getFrameType()).thenReturn(type);
		when(frame.createVarFrame()).thenReturn(copyName);
		when(this.insight.getFrame(name)).thenReturn(frame);
		return frame;
	}

	private void addVariable(String name, LANGUAGE language, String expression, String... frames) {
		Variable variable = new Variable();
		variable.setName(name);
		variable.setLanguage(language);
		variable.setExpression(expression);
		variable.setFrames(List.of(frames));
		List<String> names = new ArrayList<>(this.varStore.getDynamicVarKeys());
		names.add(name);
		when(this.varStore.getDynamicVarKeys()).thenReturn(names);
		NounMetadata noun = new NounMetadata(variable, PixelDataType.CUSTOM_DATA_STRUCTURE);
		when(this.varStore.get(name)).thenReturn(noun);
		when(this.insight.getVariable(name)).thenReturn(variable);
	}

}
