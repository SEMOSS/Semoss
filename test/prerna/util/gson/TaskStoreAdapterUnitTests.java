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
package prerna.util.gson;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.reactor.task.constant.ConstantTaskCreationHelper;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.sablecc2.om.task.ITask;
import prerna.sablecc2.om.task.TaskStore;

/**
 * The insight cache writes an insight's task store into its "tasks" section
 * through {@link TaskStoreAdapter} and reads it back the next time the insight
 * is opened. {@code OpenInsightReactor} treats a failed read as a corrupt cache:
 * it deletes the cache and reruns the insight. So a constant task that cannot be
 * read back, as happened when the class allow-list left out the
 * {@code Hashtable} the formatter produces, costs a full rerun on every open.
 * These tests push the tasks the analytics reactors really create (through
 * {@link ConstantTaskCreationHelper}) around that same write and read.
 */
class TaskStoreAdapterUnitTests {

	private final TaskStoreAdapter adapter = new TaskStoreAdapter();

	private static List<Object[]> rows() {
		List<Object[]> rows = new ArrayList<>();
		rows.add(new Object[] { "a", 1 });
		rows.add(new Object[] { "b", 2 });
		return rows;
	}

	@Test
	void everyKindOfConstantTaskSurvivesTheCacheRoundTrip() throws Exception {
		// Histogram, ColumnCount and DescriptiveStats build this
		ConstantDataTask barChart = ConstantTaskCreationHelper.getBarChartInfo("0", "col", "Frequency", rows());
		barChart.setId("barChart");
		// the correlation reactors build this
		ConstantDataTask heatMap = ConstantTaskCreationHelper.getHeatMapData("0", "x", "y", "heat", rows());
		heatMap.setId("heatMap");
		// the random forest and summary reactors build these
		ConstantDataTask grid = ConstantTaskCreationHelper.getGridData("0", new String[] { "c1", "c2" }, rows());
		grid.setId("grid");
		ConstantDataTask scatter = ConstantTaskCreationHelper.getScatterPlotData("0", "label", "x", "y", rows());
		scatter.setId("scatter");

		TaskStore store = new TaskStore();
		store.addTask(barChart.getId(), barChart);
		store.addTask(heatMap.getId(), heatMap);
		store.addTask(grid.getId(), grid);
		store.addTask(scatter.getId(), scatter);

		TaskStore read = adapter.fromJson(adapter.toJson(store));

		assertEquals(store.getTaskIds(), read.getTaskIds());
		for (String id : store.getTaskIds()) {
			ITask task = read.getTask(id);
			assertNotNull(task, id);
			assertInstanceOf(ConstantDataTask.class, task, id);
			assertEquals(id, task.getId());
		}
		assertEquals(store.getCount().intValue(), read.getCount().intValue());
	}

	@Test
	void theWrittenCacheNamesTheClassThatTheAllowListHasToAdmit() throws Exception {
		ConstantDataTask barChart = ConstantTaskCreationHelper.getBarChartInfo("0", "col", "Frequency", rows());
		barChart.setId("barChart");
		TaskStore store = new TaskStore();
		store.addTask(barChart.getId(), barChart);

		String json = adapter.toJson(store);

		// if the formatter ever changes the type it hands back, this names the new class
		// and the allow-list has to follow, rather than every cached insight failing to open
		assertTrue(json.contains("outputDataClass"), json);
		assertTrue(json.contains("java.util.Hashtable"), json);
	}

	@Test
	void aTamperedCacheNamingAClassThatIsNotOursFailsTheRead() throws Exception {
		ConstantDataTask barChart = ConstantTaskCreationHelper.getBarChartInfo("0", "col", "Frequency", rows());
		barChart.setId("barChart");
		TaskStore store = new TaskStore();
		store.addTask(barChart.getId(), barChart);
		String tampered = adapter.toJson(store).replace("java.util.Hashtable", "java.lang.ProcessBuilder");

		// a read that throws is what makes OpenInsightReactor discard the cache
		// instead of instantiating whatever class a cache file names
		IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> adapter.fromJson(tampered));
		assertTrue(e.getMessage().contains("java.lang.ProcessBuilder"), e.getMessage());
	}
}
