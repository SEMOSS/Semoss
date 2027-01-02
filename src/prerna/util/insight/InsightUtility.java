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

import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonIOException;
import com.google.gson.stream.JsonWriter;

import prerna.algorithm.api.DataFrameTypeEnum;
import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.nativeframe.NativeFrame;
import prerna.ds.py.PyUtils;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.om.InsightPanel;
import prerna.om.InsightSheet;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.om.Variable;
import prerna.query.parsers.ParamStruct;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.IQuerySort;
import prerna.reactor.CalcVarReactor;
import prerna.reactor.PixelPlanner;
import prerna.reactor.export.CollectPivotReactor;
import prerna.reactor.export.FormattingUtility;
import prerna.reactor.export.IFormatter;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.insights.SetInsightConfigReactor;
import prerna.reactor.task.AutoTaskOptionsHelper;
import prerna.sablecc2.PixelRunner;
import prerna.sablecc2.PixelUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.InMemStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.sablecc2.om.task.ITask;
import prerna.sablecc2.om.task.TaskStore;
import prerna.sablecc2.om.task.options.TaskOptions;
import prerna.security.SessionIds;
import prerna.util.Utility;
import prerna.util.gson.FrameCacheHelper;
import prerna.util.gson.InsightPanelAdapter;
import prerna.util.gson.InsightSheetAdapter;
import prerna.util.gson.NumberAdapter;

/**
 * Shared work on insights and their parts: setting up, clearing and closing an
 * insight, its variables and frames, the state of its sheets and panels, tasks,
 * dynamic variables, and refreshing panels after a filter changes.
 */
public class InsightUtility {

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.registerTypeAdapter(Double.class, new NumberAdapter()).create();

	protected static final Logger classLogger = LogManager.getLogger(InsightUtility.class);
	public static final String PANEL_VIEW_VISUALIZATION = "visualization";

	public static final String OUTPUT_TYPE = "output";
	public static final String MAP_OUTPUT = "map";
	public static final String STRING_OUTPUT = "string";

	private InsightUtility() {

	}

	/**
	 * Gives an insight that is made inside another one the user, the base URL, the
	 * scheduler mode and the R connection of the other one.
	 *
	 * @param origInsight the insight to read from, or null to change nothing
	 * @param newInsight  the insight to set up
	 */
	public static void transferDefaultVars(Insight origInsight, Insight newInsight) {
		if (origInsight == null) {
			return;
		}
		newInsight.setUser(origInsight.getUser());
		newInsight.setBaseURL(origInsight.getBaseURL());
		newInsight.setSchedulerMode(origInsight.isSchedulerMode());
		// r
		if (origInsight.rInstantiated()) {
			newInsight.setRJavaTranslator(origInsight.getRJavaTranslator(classLogger));
		}
	}

	/**
	 * Gives an insight the ids and names of another one: its insight id, its
	 * project and its saved insight.
	 *
	 * @param origInsight the insight to read from
	 * @param newInsight  the insight to set up
	 */
	public static void transferInsightIdentifiers(Insight origInsight, Insight newInsight) {
		newInsight.setInsightId(origInsight.getInsightId());
		newInsight.setProjectId(origInsight.getProjectId());
		newInsight.setProjectName(origInsight.getProjectName());
		newInsight.setRdbmsId(origInsight.getRdbmsId());
		newInsight.setInsightName(origInsight.getInsightName());
	}

	/**
	 * Finds the helper that stands for a frame.
	 *
	 * @param frames the helpers to look in
	 * @param frame  the frame
	 * @return the first helper of the same frame, or null when there is none
	 */
	public static FrameCacheHelper findSameFrame(List<FrameCacheHelper> frames, ITableDataFrame frame) {
		int size = frames.size();
		for (int i = 0; i < size; i++) {
			if (frames.get(i).sameFrame(frame)) {
				return frames.get(i);
			}
		}

		return null;
	}

	/**
	 * The folder name that stands for a session in file locations: the session's
	 * hash ({@link SessionIds#hash(String)}), the same value the logs and audit
	 * tables hold. The same session always gets the same name, and the name does
	 * not tell anyone the session id, which is all a browser needs to act as the
	 * user.
	 *
	 * @param sessionId the session id, or null
	 * @return the folder name for the session
	 */
	public static String getFolderDirSessionId(String sessionId) {
		String hash = SessionIds.hash(sessionId);
		if (hash == null) {
			classLogger.warn("SESSION ID is null");
			return "UNKNOWN_SESSION_ID";
		}
		return hash;
	}

	/**
	 * Sets the view of a panel to visualization. Does nothing when the insight has
	 * no such panel.
	 *
	 * @param insight the insight the panel is in
	 * @param panelId the id of the panel
	 */
	public static void setPanelForVisualization(Insight insight, String panelId) {
		InsightPanel insightPanel = insight.getInsightPanel(panelId);
		if (insightPanel != null) {
			if (!PANEL_VIEW_VISUALIZATION.equals(insightPanel.getPanelView())) {
				insightPanel.setPanelView(PANEL_VIEW_VISUALIZATION);
			}
		}
	}

	/**
	 * Returns the parameters that are defined in an insight.
	 *
	 * @param insight the insight
	 * @return the parameters, or an empty list when there are none
	 */
	public static List<ParamStruct> getInsightParams(Insight insight) {
		List<ParamStruct> params = new Vector<>();
		VarStore varStore = insight.getVarStore();
		List<String> paramKeys = varStore.getInsightParameterKeys();
		for (String paramKey : paramKeys) {
			NounMetadata noun = varStore.get(paramKey);
			params.add((ParamStruct) noun.getValue());
		}

		return params;
	}

	/**
	 * Removes a variable from the variables of a planner. See
	 * {@link #removeVaraible(InMemStore, String)}.
	 *
	 * @param planner the planner that holds the variables
	 * @param key     the name of the variable
	 * @return a noun holding true, or false when there is no such variable
	 */
	public static NounMetadata removeVaraible(PixelPlanner planner, String key) {
		InMemStore<String, NounMetadata> varStore = planner.getVarStore();
		return removeVaraible(varStore, key);
	}

	/**
	 * Removes a variable. A frame is closed, and every other variable that holds
	 * the same frame is removed too. A task is closed.
	 *
	 * @param varStore the variables to remove it from
	 * @param key      the name of the variable
	 * @return a noun holding true, or false when there is no such variable
	 */
	public static NounMetadata removeVaraible(InMemStore<String, NounMetadata> varStore, String key) {
		NounMetadata noun = varStore.remove(key);
		if (noun == null) {
			return new NounMetadata(false, PixelDataType.BOOLEAN, PixelOperationType.REMOVE_VARIABLE);
		}

		PixelDataType nType = noun.getNounType();
		if (nType == PixelDataType.FRAME) {
			ITableDataFrame dm = (ITableDataFrame) noun.getValue();
			dm.close();

			// find all other names pointing to this frame and remove it
			// this is because caching might load this frame
			List<String> keysToRemove = new ArrayList<String>();
			Iterator<String> curKeys = varStore.getKeys().iterator();
			while (curKeys.hasNext()) {
				String k = curKeys.next();
				// can use == since i am trying to see if same reference
				if (varStore.get(k).getValue() == dm) {
					keysToRemove.add(k);
				}
			}
			for (String k : keysToRemove) {
				varStore.remove(k);
			}
		} else if (nType == PixelDataType.TASK) {
			// get the task object
			ITask task = (ITask) noun.getValue();
			// close it
			try {
				task.close();
			} catch (IOException e) {
				classLogger.error("Failed to close the task while removing variable {}", key, e);
			}
		}

		return new NounMetadata(true, PixelDataType.BOOLEAN, PixelOperationType.REMOVE_VARIABLE);
	}

	/**
	 * Points every variable that holds a given object to a new noun.
	 *
	 * @param varStore the variables to change
	 * @param oldValue the object to look for, compared by reference
	 * @param newNoun  the noun that takes its place
	 */
	public static void replaceNounValue(InMemStore<String, NounMetadata> varStore, Object oldValue,
			NounMetadata newNoun) {
		List<String> keysToSub = new ArrayList<String>();
		Iterator<String> curKeys = varStore.getKeys().iterator();
		while (curKeys.hasNext()) {
			String k = curKeys.next();
			// can use == since i am trying to see if same reference
			if (varStore.get(k).getValue() == oldValue) {
				keysToSub.add(k);
			}
		}
		for (String k : keysToSub) {
			varStore.put(k, newNoun);
		}
	}

	/**
	 * Removes a variable only when it holds a frame, as
	 * {@link #removeVaraible(InMemStore, String)} does.
	 *
	 * @param varStore the variables to remove it from
	 * @param key      the name of the variable
	 * @return a noun holding the name of the variable when it was removed, or false
	 *         when it is missing or holds something else
	 */
	public static NounMetadata removeFrameVaraible(InMemStore<String, NounMetadata> varStore, String key) {
		// only remove if the frame variable is in fact a frame
		NounMetadata noun = varStore.get(key);
		if (noun == null) {
			return new NounMetadata(false, PixelDataType.BOOLEAN, PixelOperationType.REMOVE_VARIABLE);
		}

		PixelDataType nType = noun.getNounType();
		if (nType == PixelDataType.FRAME) {
			removeVaraible(varStore, key);
			return new NounMetadata(key, PixelDataType.CONST_STRING, PixelOperationType.REMOVE_FRAME,
					PixelOperationType.REMOVE_VARIABLE);
		}

		return new NounMetadata(false, PixelDataType.BOOLEAN, PixelOperationType.REMOVE_VARIABLE);
	}

	/**
	 * Removes a task from the task store of an insight, which closes the task.
	 *
	 * @param insight the insight
	 * @param taskId  the id of the task
	 * @return the removed task, or null when there is no such task
	 */
	public static ITask removeTask(Insight insight, String taskId) {
		// get the task object
		ITask task = insight.getTaskStore().getTask(taskId);
		// remove the task id
		insight.getTaskStore().removeTask(taskId);
		// return the task object so we know what was removed
		return task;
	}

	/**
	 * Clears an insight, which stays open. Its tasks, frames and variables are
	 * dropped, together with its exported files and its variables in R and Python.
	 * The exported files of a scheduled run are kept.
	 *
	 * @param insight  the insight
	 * @param noOpType whether the front end is told to do nothing about it, such as
	 *                 when the insight is dropped next
	 * @return the result for the front end
	 */
	public static NounMetadata clearInsight(final Insight insight, boolean noOpType) {
		synchronized (insight) {
			classLogger.info("Start clearing insight {}", Utility.cleanLogString(insight.getInsightId()));

			// drop all the tasks that are currently running
			TaskStore taskStore = insight.getTaskStore();
			taskStore.clearAllTasks();
			classLogger.debug("Successfully cleared all stored tasks for the insight");

			Map<String, ITableDataFrame> filterCaches = insight.getCachedFilterModelFrame();
			for (String key : filterCaches.keySet()) {
				try {
					filterCaches.get(key).close();
				} catch (Exception e) {
					classLogger.error("Failed to close the cached filter model frame {}", key, e);
				}
			}
			// a closed frame is not used again, the next filter model makes its own
			filterCaches.clear();

			// drop all the frame connections
			VarStore varStore = insight.getVarStore();
			List<String> keys = varStore.getFrameKeysCopy();
			Set<ITableDataFrame> allCreatedFrames = varStore.getAllCreatedFrames();

			// find all the vars which are frames
			// and drop them
			for (String key : keys) {
				NounMetadata noun = varStore.get(key);
				try {
					ITableDataFrame dm = (ITableDataFrame) noun.getValue();
					dm.close();
				} catch (Exception e) {
					classLogger.error("Failed to close the frame for variable {} while clearing the insight", key, e);
				}
			}
			for (ITableDataFrame dm : allCreatedFrames) {
				if (!dm.isClosed()) {
					try {
						classLogger.info("There are untracked frames in this insight. Frame with name = {}",
								Utility.cleanLogString(dm.getOriginalName()));
						dm.close();
					} catch (Exception e) {
						classLogger.error("Failed to close an untracked frame while clearing the insight", e);
					}
				}
			}

			classLogger.debug("Successfully removed all frames from insight");

			// clear insight
			insight.getVarStore().clear();
			classLogger.debug("Successfully removed all variables from varstore");

			// if you are a scheduler mode
			// we will not delete the files
			if (!insight.isSchedulerMode()) {
				Map<String, InsightFile> fileExports = insight.getExportInsightFiles();
				if (fileExports != null && !fileExports.isEmpty()) {
					for (String fileKey : fileExports.keySet()) {
						InsightFile insightFile = fileExports.get(fileKey);
						if (insightFile.isDeleteOnInsightClose()) {
							try {
								File f = new File(insight.getInsightFileLocation(insightFile));
								f.delete();
								classLogger.debug("Successfully deleted export file used in insight {}", f.getName());
							} catch (Exception e) {
								classLogger.error("Failed to delete the export file {} used in the insight", fileKey,
										e);
							}
						}
					}
				}
			}

			// if R is instantiated
			// remove all the variables
			// this will happen in your environment
			if (insight.rInstantiated() && insight.isDeleteREnvOnDropInsight()) {
				try {
					AbstractRJavaTranslator rJava = insight.getRJavaTranslator(classLogger);
					rJava.runR("rm(list=ls())");
				} catch (Exception e) {
					classLogger.error("Failed to clear the R environment variables while clearing the insight", e);
				}
			}
			// if Python is instantiated
			// clear all vars that are not modules from the globals() dict for the insight
			if (PyUtils.pyEnabled() && insight.isDeletePythonGlobalsOnDropInsight()) {
				insight.getPyTranslator().clearInsightGlobals();
			}

			classLogger.info("Successfully cleared insight {}", Utility.cleanLogString(insight.getInsightId()));
			Map<String, Object> retMap = new HashMap<>();
			retMap.put("suppress", noOpType);
			return new NounMetadata(retMap, PixelDataType.MAP, PixelOperationType.CLEAR_INSIGHT);
		}
	}

	/**
	 * Sets up an insight that runs inside another one, with the same ids and
	 * defaults, and adds it to the insight store and to the insights of the
	 * session.
	 *
	 * @param parentInsight the insight to take the ids and defaults from
	 * @param childInsight  the insight to set up and add
	 * @param sessionId     the session the insight belongs to
	 */
	public static void registerNestedInsight(Insight parentInsight, Insight childInsight, String sessionId) {
		transferDefaultVars(parentInsight, childInsight);
		transferInsightIdentifiers(parentInsight, childInsight);
		InsightStore.getInstance().put(childInsight);
		InsightStore.getInstance().addToSessionHash(sessionId, childInsight.getInsightId());
	}

	/**
	 * Closes an insight. It is cleared, taken out of the store, and its environment
	 * in R and Python is removed. The files that were loaded into it are deleted
	 * when the insight was never saved.
	 *
	 * @param insight the insight
	 * @return true
	 */
	public static NounMetadata dropInsight(final Insight insight) {
		synchronized (insight) {
			classLogger.info("Dropping insight {}", insight.getInsightId());

			// delete the files that were loaded into the insight, unless it is a saved
			// insight or a copy made for a preview
			if (insight.isDeleteFilesOnDropInsight() && !insight.isSavedInsight()) {
				List<InsightFile> fileData = insight.getLoadInsightFiles();
				if (fileData != null && !fileData.isEmpty()) {
					for (int fileIdx = 0; fileIdx < fileData.size(); fileIdx++) {
						InsightFile file = fileData.get(fileIdx);
						try {
							File f = new File(insight.getInsightFileLocation(file));
							f.delete();
							classLogger.debug("Successfully deleted File used in insight {}", file.getFilePath());
						} catch (IllegalArgumentException e) {
							classLogger.warn("Kept a file used in the insight, since a link leads to it", e);
						}
					}
				}
			}

			classLogger.info("Clear insight for drop");
			clearInsight(insight, true);

			classLogger.debug("Removing from insight store");
			String insightId = insight.getInsightId();
			InsightStore.getInstance().remove(insightId);

			String sessionId = ThreadStore.getSessionId();
			if (sessionId != null) {
				Set<String> insightIdsForSesh = InsightStore.getInstance().getInsightIDsForSession(sessionId);
				if (insightIdsForSesh != null) {
					insightIdsForSesh.remove(insightId);
				}
			}

			// if R is instantiated
			// remove the environment
			if (insight.rInstantiated() && insight.isDeleteREnvOnDropInsight()) {
				try {
					AbstractRJavaTranslator rJava = insight.getRJavaTranslator(classLogger);
					rJava.removeEnv();
				} catch (Exception e) {
					classLogger.error("Failed to remove the R environment while dropping the insight", e);
				}
			}
			// if Python is instantiated
			// remove the globals() dict for the insight
			if (PyUtils.pyEnabled() && insight.isDeletePythonGlobalsOnDropInsight()) {
				insight.getPyTranslator().removeInsightGlobals();
			}

			classLogger.info("Successfully dropped insight {}", insight.getInsightId());
			// also remove from the user object as an open insight
			if (insight.isSavedInsight() && insight.getUser() != null) {
				insight.getUser().removeOpenInsight(insight.getProjectId(), insight.getRdbmsId(), insightId);
			}
			return new NounMetadata(true, PixelDataType.BOOLEAN, PixelOperationType.DROP_INSIGHT);
		}
	}

	////////////////////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////////////////////
	////////////////////////////////////////////////////////////////////////////////////////

	// Insight State Methods

	/**
	 * Gives the front end all it needs to show an existing insight in its present
	 * state. The cached recipe runs in a copy of the insight that has copies of its
	 * sheets and panels and uses the same variables.
	 *
	 * @param in the insight
	 * @return the results of the run, which start with the headers of each frame
	 *         and end with the insight configuration when there is one
	 */
	public static PixelRunner recreateInsightState(Insight in) {
		List<String> recipe = PixelUtility.getCachedInsightRecipe(in);

		Insight rerunInsight = new Insight();
		rerunInsight.setVarStore(in.getVarStore());
		rerunInsight.setUser(in.getUser());
		InsightUtility.transferDefaultVars(in, rerunInsight);
		InsightUtility.transferInsightIdentifiers(in, rerunInsight);

		try {
			// add a copy of all the insight sheets
			Map<String, InsightSheet> sheets = in.getInsightSheets();
			for (String sheetId : sheets.keySet()) {
				InsightSheetAdapter adapter = new InsightSheetAdapter();
				StringWriter writer = new StringWriter();
				JsonWriter jWriter = new JsonWriter(writer);
				adapter.write(jWriter, sheets.get(sheetId));
				String sheetStr = writer.toString();
				InsightSheet sheetClone = adapter.fromJson(sheetStr);
				rerunInsight.addNewInsightSheet(sheetClone);
			}

			// add a copy of all the insight panels
			Map<String, InsightPanel> panels = in.getInsightPanels();
			for (String panelId : panels.keySet()) {
				InsightPanelAdapter adapter = new InsightPanelAdapter();
				StringWriter writer = new StringWriter();
				JsonWriter jWriter = new JsonWriter(writer);
				adapter.write(jWriter, panels.get(panelId));
				String panelStr = writer.toString();
				InsightPanel panelClone = adapter.fromJson(panelStr);
				rerunInsight.addNewInsightPanel(panelClone);
			}
		} catch (IOException e) {
			classLogger.error("Failed to clone the insight sheets and panels while recreating the insight state", e);
		}

		PixelRunner pixelRunner = new PixelRunner();
		// add all the frame headers to the payload first
		try {
			VarStore vStore = in.getVarStore();
			List<String> keys = vStore.getFrameKeysCopy();
			for (String k : keys) {
				NounMetadata noun = vStore.get(k);
				PixelDataType type = noun.getNounType();
				if (type == PixelDataType.FRAME) {
					try {
						ITableDataFrame frame = (ITableDataFrame) noun.getValue();
						pixelRunner.addResult("CACHED_FRAME_HEADERS", new NounMetadata(frame.getFrameHeadersObject(),
								PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.FRAME_HEADERS), true);
					} catch (Exception e) {
						classLogger.error(
								"Failed to add the cached frame headers for variable {} while recreating the insight state",
								k, e);
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Failed to add the cached frame headers while recreating the insight state", e);
		}
		// rerun the recipe and append to the runner
		pixelRunner = rerunInsight.runPixel(pixelRunner, recipe);
		NounMetadata insightConfig = in.getVarStore().get(SetInsightConfigReactor.INSIGHT_CONFIG);
		if (insightConfig != null) {
			pixelRunner.addResult("META | GetInsightConfig()", insightConfig, true);
		}
		return pixelRunner;
	}

	/**
	 * Returns the pixels that build the sheets and panels of an insight in the
	 * state they are in.
	 *
	 * @param insight    the insight
	 * @param outputType {@code map} to write each state as a map, or anything else
	 *                   for JSON text
	 * @return the pixels, sheets first
	 */
	public static List<String> getInsightUIStateSteps(Insight insight, String outputType) {
		outputType = outputType.toLowerCase();
		List<String> pixelSteps = new Vector<String>();

		// we will be doing this for every sheet and every panel
		for (String sheetId : insight.getInsightSheets().keySet()) {
			pixelSteps.add("AddSheet(" + sheetId + ");");
		}
		for (String sheetId : insight.getInsightSheets().keySet()) {
			// we will just serialize the insight sheet
			InsightSheet sheet = insight.getInsightSheet(sheetId);
			NounMetadata noun = getSheetState(sheet, outputType);

			// turn the serialization into a Map object
			Object serialization = noun.getValue();
			if (MAP_OUTPUT.equals(outputType)) {
				pixelSteps.add("SetSheetState(" + GSON.toJson(serialization) + ");");
			} else {
				pixelSteps.add("SetSheetState(\"" + serialization + "\");");
			}
		}

		// repeat for each panel
		for (String panelId : insight.getInsightPanels().keySet()) {
			pixelSteps.add("AddPanel(" + panelId + ");");
		}
		for (String panelId : insight.getInsightPanels().keySet()) {
			InsightPanel panel = insight.getInsightPanel(panelId);
			NounMetadata noun = getPanelState(panel, outputType);

			// turn the serialization into a Map object
			Object serialization = noun.getValue();
			if (MAP_OUTPUT.equals(outputType)) {
				pixelSteps.add("SetPanelState(" + GSON.toJson(serialization) + ");");
			} else {
				pixelSteps.add("SetPanelState(\"" + serialization + "\");");
			}
		}

		return pixelSteps;
	}

	/**
	 * Returns the state of a sheet.
	 *
	 * @param sheet      the sheet
	 * @param outputType {@code map} for a map, or anything else for JSON text
	 * @return the state
	 * @throws IllegalArgumentException when the state cannot be turned into JSON
	 */
	public static NounMetadata getSheetState(InsightSheet sheet, String outputType) {
		// we will just serialize the insight sheet
		InsightSheetAdapter adapter = new InsightSheetAdapter();
		String serialization = null;
		try {
			serialization = adapter.toJson(sheet);
		} catch (JsonIOException e) {
			classLogger.error("Failed to serialize the insight sheet state", e);
			throw new IllegalArgumentException(
					"Exception occurred generating the sheet state with error: " + e.getMessage(), e);
		}

		// turn the serialization into a Map object
		if (MAP_OUTPUT.equals(outputType.toLowerCase())) {
			Map<String, Object> json = GSON.fromJson(serialization, HashMap.class);
			return new NounMetadata(json, PixelDataType.MAP);
		}
		return new NounMetadata(serialization, PixelDataType.CONST_STRING);
	}

	/**
	 * Returns the state of a panel.
	 *
	 * @param panel      the panel
	 * @param outputType {@code map} for a map, or anything else for JSON text
	 * @return the state
	 * @throws IllegalArgumentException when the state cannot be turned into JSON
	 */
	public static NounMetadata getPanelState(InsightPanel panel, String outputType) {
		// we will just serialize the insight panel
		InsightPanelAdapter adapter = new InsightPanelAdapter();
		String serialization = null;
		try {
			serialization = adapter.toJson(panel);
		} catch (JsonIOException e) {
			classLogger.error("Failed to serialize the insight panel state", e);
			throw new IllegalArgumentException(
					"Exception occurred generating the panel state with error: " + e.getMessage(), e);
		}

		// turn the serialization into a Map object
		if (MAP_OUTPUT.equals(outputType)) {
			Map<String, Object> json = GSON.fromJson(serialization, HashMap.class);
			return new NounMetadata(json, PixelDataType.MAP);
		}
		return new NounMetadata(serialization, PixelDataType.CONST_STRING);
	}

	/**
	 * Returns the headers of every frame.
	 *
	 * @param varStore the variables that hold the frames
	 * @return the headers by the original name of the frame
	 */
	public static Map<String, Map<String, Object>> getAllFrameHeaders(VarStore varStore) {
		Map<String, Map<String, Object>> retMap = new HashMap<>();
		Iterator<String> frameKeys = varStore.getFrameKeysCopy().iterator();
		while (frameKeys.hasNext()) {
			String frameName = frameKeys.next();
			NounMetadata noun = varStore.get(frameName);
			if (noun != null && noun.getValue() instanceof ITableDataFrame) {
				ITableDataFrame frame = (ITableDataFrame) noun.getValue();
				if (!retMap.containsKey(frame.getOriginalName())) {
					Map<String, Object> headers = frame.getFrameHeadersObject();
					retMap.put(frame.getOriginalName(), headers);
				}
			} else {
				classLogger.info("Skipped the headers of variable {}, which does not hold a frame",
						Utility.cleanLogString(frameName));
			}
		}

		return retMap;
	}

	/**
	 * Creates a task for a query and adds it to the task store of the insight.
	 *
	 * @param insight the insight the task belongs to
	 * @param qs      the query, which is filled in by
	 *                {@link #fillQsReferencesAndMergeOptions}
	 * @return the task
	 * @throws IllegalArgumentException when the query has nothing to select
	 */
	public static BasicIteratorTask constructTaskFromQs(Insight insight, SelectQueryStruct qs) {
		fillQsReferencesAndMergeOptions(insight, qs);

		BasicIteratorTask task = new BasicIteratorTask(qs);
		// add the task to the store
		insight.getTaskStore().addTask(task);
		return task;
	}

	/**
	 * Fills in a query from the insight: its frame and panels, the filters of the
	 * frame, and the pragmas.
	 *
	 * @param insight the insight to read from
	 * @param qs      the query to fill in
	 * @throws IllegalArgumentException when the query is not written by hand or
	 *                                  read from a file, and has nothing to select
	 */
	public static void fillQsReferencesAndMergeOptions(Insight insight, SelectQueryStruct qs) {
		// handle some defaults
		AbstractQueryStruct.QUERY_STRUCT_TYPE qsType = qs.getQsType();
		// first, do a basic check
		if (qsType != AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY
				&& qsType != AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_FRAME_QUERY
				&& qsType != AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_JDBC_ENGINE_QUERY
				&& qsType != AbstractQueryStruct.QUERY_STRUCT_TYPE.CSV_FILE
				&& qsType != AbstractQueryStruct.QUERY_STRUCT_TYPE.EXCEL_FILE) {
			// it is not a hard query
			// we need to make sure there is at least a selector
			if (qs.getSelectors().isEmpty()) {
				throw new IllegalArgumentException("There are no selectors in the query to return.  "
						+ "There must be at least one selector for the query to execute.");
			}
		}

		// fill in the references in the QS
		fillQueryStructReferences(insight, qs);
		// just need to set some default behavior based on the pixel generation
		if (qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.FRAME
				|| qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_FRAME_QUERY) {
			ITableDataFrame frame = qs.getFrame();
			// if we are not overriding implicit filters - add them
			if (!qs.isOverrideImplicit()) {
				qs.setFrameImplicitFilters(frame.getFrameFilters());
			}

			// if the frame is native and there are other
			// things to blend - we need to do that
			if (frame instanceof NativeFrame) {
				qs.setBigDataEngine(((NativeFrame) frame).getQueryStruct().getBigDataEngine());
			}
		}

		// set the pragmap before I can build the task
		// the idea is this needs to be passed into querystruct and later iterator
		// unless we start keeping a reference of querystruct in the iterator
		// adds it to the qs
		if (qs.getPragmap() != null && insight.getPragmap() != null) {
			qs.getPragmap().putAll(insight.getPragmap());
		} else if (insight.getPragmap() != null) {
			qs.setPragmap(insight.getPragmap());
		}
	}

	/**
	 * Sets the frame and the panels of a query that names them but does not hold
	 * them yet. A query with no frame gets the current frame of the insight. The
	 * panels are set only when the insight has all of them.
	 *
	 * @param insight the insight to read from
	 * @param qs      the query to fill in
	 */
	public static void fillQueryStructReferences(Insight insight, AbstractQueryStruct qs) {
		// set the frame reference based on the insight state
		ITableDataFrame frame = qs.getFrame();
		if (frame == null) {
			// see if the frame name exists
			if (qs.getFrameName() != null) {
				frame = (ITableDataFrame) insight.getVar(qs.getFrameName());
			}
			// default to base frame
			if (frame == null) {
				frame = insight.getCurrentFrame();
			}
			qs.setFrame(frame);
		}

		// set the panel state
		List<String> pIds = qs.getPanelIdList();
		if (pIds != null && !pIds.isEmpty()) {
			List<InsightPanel> panels = qs.getPanelList();
			if (panels == null) {
				panels = new Vector<>(pIds.size());
			}
			if (pIds.size() != panels.size()) {
				boolean insightPanelsExist = true;
				for (String pId : pIds) {
					// the insight may not have this panel
					InsightPanel panel = insight.getInsightPanel(pId);
					if (panel == null) {
						insightPanelsExist = false;
						break;
					}
					panels.add(insight.getInsightPanel(pId));
				}
				if (insightPanelsExist) {
					qs.setPanelList(panels);
				}
			}
		}
	}

	/**
	 * Finds the files named image, with an image extension, in a folder.
	 *
	 * @param baseDir the path of the folder
	 * @return the files, or null when the folder does not exist
	 */
	public static File[] findImageFile(String baseDir) {
		return findImageFile(new File(Utility.normalizePath(baseDir)));
	}

	/**
	 * Finds the files with a given name and an image extension in a folder.
	 *
	 * @param baseDir  the path of the folder
	 * @param baseName the name to look for, without its extension
	 * @return the files, or null when the folder does not exist
	 */
	public static File[] findImageFile(String baseDir, String baseName) {
		return findImageFile(new File(baseDir), baseName);
	}

	/**
	 * Finds the files named image, with an image extension, in a folder.
	 *
	 * @param baseFolder the folder
	 * @return the files, or null when the folder does not exist
	 */
	public static File[] findImageFile(File baseFolder) {
		return findImageFile(baseFolder, "image");
	}

	/**
	 * Finds the files with a given name and an image extension in a folder.
	 *
	 * @param baseFolder the folder
	 * @param baseName   the name to look for, without its extension
	 * @return the files, or null when the folder does not exist
	 */
	private static File[] findImageFile(File baseFolder, String baseName) {
		return baseFolder.listFiles(file -> {
			if (!FilenameUtils.getBaseName(file.getName()).equals(baseName)) {
				return false;
			}
			String ext = FilenameUtils.getExtension(file.getName());
			return ext.equalsIgnoreCase("png") || ext.equalsIgnoreCase("jpeg") || ext.equalsIgnoreCase("jpg")
					|| ext.equalsIgnoreCase("gif") || ext.equalsIgnoreCase("svg");
		});
	}

	/**
	 * Clears the temporary filters of every panel that filters a given frame.
	 *
	 * @param insight the insight the panels are in
	 * @param frame   the frame
	 */
	public static void clearPanelTempFilterModel(Insight insight, ITableDataFrame frame) {
		Map<String, InsightPanel> insightPanels = insight.getInsightPanels();
		for (String key : insightPanels.keySet()) {
			InsightPanel panel = insightPanels.get(key);
			if (panel.getTempFilterModelFrame() == frame) {
				panel.getTempFilterModelGrf().clear();
			}
		}
	}

	/**
	 * Calculates the values of dynamic variables. Each variable's expression runs
	 * in Python or R on temporary copies of the frames it names, which are removed
	 * at the end.
	 *
	 * @param insight         the insight the variables are in
	 * @param dynamicVarNames the variables, each as its name or as a
	 *                        {@link Variable}
	 * @return the values by the name of the variable. A value from R is the text R
	 *         prints for it
	 * @throws IllegalArgumentException when an entry is neither a name nor a
	 *                                  variable, or a frame cannot be copied
	 */
	public static Map<String, Object> calculateDynamicVars(Insight insight, List<Object> dynamicVarNames) {
		List<Variable> variables = new ArrayList<>();
		for (Object input : dynamicVarNames) {
			Variable variable = null;
			if (input instanceof Variable) {
				variable = (Variable) input;
			} else if (input instanceof String) {
				variable = insight.getVariable((String) input);
			}
			if (variable == null) {
				throw new IllegalArgumentException("Input " + input + " is not a valid variable");
			}
			variables.add(variable);
		}

		Map<String, Object> varValue = new HashMap<>();
		// the name of the temporary copy of each frame, which the expressions read
		Map<String, String> copyNames = new HashMap<>();
		List<String> pyCopies = new ArrayList<>();
		List<String> rCopies = new ArrayList<>();
		try {
			// TODO compare the language of the frame with the one of the variable, and
			// move the frame when they differ, like the pivot does
			for (Variable variable : variables) {
				for (String frameName : variable.getFrames()) {
					// variables that use the same frame share its copy
					if (copyNames.containsKey(frameName)) {
						continue;
					}
					try {
						ITableDataFrame frame = insight.getFrame(frameName);
						String copyName = frame.createVarFrame();
						copyNames.put(frameName, copyName);
						if (frame.getFrameType() == DataFrameTypeEnum.PYTHON) {
							pyCopies.add(copyName);
						} else if (frame.getFrameType() == DataFrameTypeEnum.R) {
							rCopies.add(copyName);
						}
					} catch (Exception e) {
						classLogger.error("Failed to create the temporary var frame for frame {}", frameName, e);
						throw new IllegalArgumentException(
								"Could not copy frame " + frameName + " to calculate variable " + variable.getName(),
								e);
					}
				}
			}

			for (Variable variable : variables) {
				String expression = variable.getExpression();
				// put the name of the copy in place of the name of the frame, where it is a
				// whole name and not a part of a longer one
				for (String frameName : variable.getFrames()) {
					expression = expression.replaceAll("(?<!\\w)" + Pattern.quote(frameName) + "(?!\\w)",
							Matcher.quoteReplacement(copyNames.get(frameName)));
				}

				if (variable.getLanguage() == Variable.LANGUAGE.PYTHON) {
					varValue.put(variable.getName(), insight.getPyTranslator().runScript(expression));
				} else if (variable.getLanguage() == Variable.LANGUAGE.R) {
					varValue.put(variable.getName(),
							insight.getRJavaTranslator(CalcVarReactor.class.getName()).runRAndReturnOutput(expression));
				}
			}
		} finally {
			// the copies are removed when a calculation fails too
			if (!pyCopies.isEmpty()) {
				insight.getPyTranslator().runEmptyPy("del(" + String.join(", ", pyCopies) + ")");
			}
			if (!rCopies.isEmpty()) {
				insight.getRJavaTranslator(CalcVarReactor.class.getName())
						.executeEmptyR("rm(" + String.join(", ", rCopies) + ")");
			}
		}

		return varValue;
	}

	/**
	 * Fills the dynamic variables into the HTML of a panel, and sets the result as
	 * the rendered view of the panel. Each {{name}} that is a dynamic variable of
	 * the insight is replaced with its value, in the format of the variable.
	 *
	 * @param insight the insight the panel is in
	 * @param panel   the panel
	 * @return the filled in HTML, or the HTML as it is when the insight has no
	 *         dynamic variables, or null when the view has no HTML
	 */
	public static String recalculateHtmlViews(Insight insight, InsightPanel panel) {
		String html = panel.getPanelActiveViewOptions();

		List<String> allDynamicVars = insight.getVarStore().getDynamicVarKeys();
		// a view that was set without options has no HTML
		if (html == null || allDynamicVars.isEmpty()) {
			panel.setRenderedViewOptions(html, new ArrayList<>());
			return html;
		}

		List<Object> dynamicVarNames = new ArrayList<>();

		String regex = "\\{\\{([A-Z|a-z])\\w*\\}\\}";
		Pattern pattern = Pattern.compile(regex, Pattern.CASE_INSENSITIVE);
		Matcher matcher = pattern.matcher(html);
		while (matcher.find()) {
			String varName = matcher.group();
			String cleanedVarName = varName.substring(2, varName.length() - 2);
			// make sure the var exists
			if (allDynamicVars.contains(cleanedVarName)) {
				dynamicVarNames.add(cleanedVarName);
			}
		}

		if (!dynamicVarNames.isEmpty()) {
			Map<String, Object> dynamicVarValues = InsightUtility.calculateDynamicVars(insight, dynamicVarNames);
			for (String dynamicVarName : dynamicVarValues.keySet()) {
				Object dynamicValue = dynamicVarValues.get(dynamicVarName);
				if (dynamicValue == null) {
					continue;
				}
				String printedValue = dynamicValue.toString();
				// R prints the position in front of a value, Python gives the value itself
				dynamicValue = printedValue.startsWith("[1] ") ? printedValue.substring(4) : printedValue;
				Variable variable = (Variable) insight.getVarStore().get(dynamicVarName).getValue();
				if (variable.getFormat() != null) {
					// Checking for Formats
					Object formattedData = FormattingUtility.formatDataValues(dynamicValue, "DOUBLE",
							variable.getFormat().toString(), null);
					html = html.replace("{{" + dynamicVarName + "}}", formattedData.toString());
				} else {
					html = html.replace("{{" + dynamicVarName + "}}", dynamicValue + "");
				}
			}
		}

		panel.setRenderedViewOptions(html, dynamicVarNames);
		return html;
	}

	/**
	 * Refreshes a panel after its filters changed, and adds the results to the noun
	 * the filter reactor returns.
	 *
	 * @param insight    the insight the panel is in
	 * @param panel      the panel
	 * @param filterNoun the noun to add the new data, the messages and the view to
	 * @param logger     the log that shows the progress to the user
	 */
	public static void addInsightPanelRefreshFromPanelFilter(Insight insight, InsightPanel panel,
			NounMetadata filterNoun, Logger logger) {
		List<NounMetadata> taskOutput = new ArrayList<>();
		List<NounMetadata> additionalMessages = new ArrayList<>();
		InsightUtility.refreshPanelTasks(insight, panel, panel.getNumCollect(), taskOutput, additionalMessages, logger);
		filterNoun.addAllAdditionalReturn(taskOutput);
		filterNoun.addAllAdditionalReturn(additionalMessages);
		InsightUtility.refreshViewFromPanelFilter(insight, panel, filterNoun, logger);
	}

	/**
	 * Refreshes the panels that use a frame after the filters of the frame changed,
	 * and adds the results to the noun the filter reactor returns.
	 *
	 * @param insight    the insight the panels are in
	 * @param frame      the frame
	 * @param filterNoun the noun to add the new data, the messages and the views to
	 * @param logger     the log that shows the progress to the user
	 */
	public static void addInsightPanelRefreshFromFrameFilter(Insight insight, ITableDataFrame frame,
			NounMetadata filterNoun, Logger logger) {
		List<NounMetadata> taskOutput = new ArrayList<>();
		List<NounMetadata> additionalMessages = new ArrayList<>();
		InsightUtility.refreshInsightPanelTasksFromFrameFilter(insight, frame, taskOutput, additionalMessages, logger);
		filterNoun.addAllAdditionalReturn(taskOutput);
		filterNoun.addAllAdditionalReturn(additionalMessages);
		InsightUtility.refreshViewFromFrameFilter(insight, frame, filterNoun, logger);
	}

	/**
	 * Creates new tasks for the visualization panels that use a frame, after the
	 * filters of the frame changed.
	 *
	 * @param insight            the insight the panels are in
	 * @param frame              the frame
	 * @param taskOutput         the list the new tasks are added to
	 * @param additionalMessages the list the warnings and errors are added to
	 * @param logger             the log that shows the progress to the user
	 */
	public static void refreshInsightPanelTasksFromFrameFilter(Insight insight, ITableDataFrame frame,
			List<NounMetadata> taskOutput, List<NounMetadata> additionalMessages, Logger logger) {
		List<InsightPanel> affectedPanels = getInsightPanelsUsingFrame(insight, frame);
		for (InsightPanel panel : affectedPanels) {
			InsightUtility.refreshPanelTasks(insight, panel, panel.getNumCollect(), taskOutput, additionalMessages,
					logger);
		}
	}

	/**
	 * Finds the visualization panels with a layer that queries a frame.
	 *
	 * @param insight the insight to look in
	 * @param frame   the frame, compared by reference
	 * @return the panels, or an empty list when there are none
	 */
	public static List<InsightPanel> getInsightPanelsUsingFrame(Insight insight, ITableDataFrame frame) {
		List<InsightPanel> affectedPanels = new ArrayList<>();

		Map<String, InsightPanel> insightPanelsMap = insight.getInsightPanels();
		for (String panelId : insightPanelsMap.keySet()) {
			InsightPanel panel = insightPanelsMap.get(panelId);
			// a panel that was never given a view or a task has neither of them
			if (!PANEL_VIEW_VISUALIZATION.equalsIgnoreCase(panel.getPanelView())) {
				continue;
			}
			Map<String, SelectQueryStruct> allQsOnPanel = panel.getLayerQueryStruct();
			if (allQsOnPanel == null) {
				continue;
			}

			LAYER_LOOP: for (String layerId : allQsOnPanel.keySet()) {
				SelectQueryStruct qs = allQsOnPanel.get(layerId);
				AbstractQueryStruct.QUERY_STRUCT_TYPE qsType = qs.getQsType();
				if (qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.FRAME
						|| qsType == AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_FRAME_QUERY) {
					if (qs.getFrame() == frame) {
						affectedPanels.add(panel);
						break LAYER_LOOP;
					}
				}
			}
		}

		return affectedPanels;
	}

	/**
	 * Creates a new task for each layer of a panel, with the present filters of the
	 * panel and the frame. A layer whose query fails gets a grid of all the data of
	 * its frame and a warning. An error is added when that fails too, or when the
	 * frame is closed.
	 *
	 * @param insight            the insight the panel is in
	 * @param panel              the panel
	 * @param panelCollect       how many rows to collect
	 * @param taskOutput         the list the new tasks are added to
	 * @param additionalMessages the list the warnings and errors are added to
	 * @param logger             the log that shows the progress to the user
	 */
	public static void refreshPanelTasks(Insight insight, InsightPanel panel, int panelCollect,
			List<NounMetadata> taskOutput, List<NounMetadata> additionalMessages, Logger logger) {
		String panelId = panel.getPanelId();
		Map<String, SelectQueryStruct> lQs = panel.getLayerQueryStruct();
		Map<String, TaskOptions> lTaskOption = panel.getLayerTaskOption();
		Map<String, IFormatter> lFormatter = panel.getLayerFormatter();

		if (lQs != null && lTaskOption != null) {
			Set<String> layers = lQs.keySet();
			LAYER_LOOP: for (String layerId : layers) {
				SelectQueryStruct qs = lQs.get(layerId);
				// reset the panel specific objects so we can pick up the latest state
				qs.setPanelList(new ArrayList<InsightPanel>());
				qs.setPanelIdList(new ArrayList<String>());
				qs.setPanelOrderBy(new ArrayList<IQuerySort>());
				// add the panel
				qs.addPanel(panel);
				qs.resetPanelState();
				TaskOptions taskOptions = lTaskOption.get(layerId);
				IFormatter formatter = lFormatter.get(layerId);

				if (taskOptions != null) {
					logger.info("Found task for panel = {}", Utility.cleanLogString(panelId));
					// this will ensure we are using the latest panel and frame filters on refresh
					BasicIteratorTask task = InsightUtility.constructTaskFromQs(insight, qs);
					task.setFormat(formatter);
					try {
						task.setLogger(logger);
						task.toOptimize(true);
						task.setTaskOptions(taskOptions);
						task.setNumCollect(panelCollect);
						task.optimizeQuery(panelCollect);
					} catch (Exception e) {
						logger.info("Previous query on panel {} does not work", Utility.cleanLogString(panelId));
						InsightUtility.classLogger.error("Failed to optimize the query for panel {}", panelId, e);
						// see if the frame at least exists
						ITableDataFrame queryFrame = qs.getFrame();
						if (queryFrame == null || queryFrame.isClosed()) {
							additionalMessages.add(NounMetadata.getErrorNounMessage("Attempting to refresh panel id "
									+ panelId + " but the frame creating the visualization no longer exists"));
							continue LAYER_LOOP;
						}

						NounMetadata warning = NounMetadata.getWarningNounMessage("Attempting to refresh panel id "
								+ panelId + " but the underlying data creating the visualization no longer exists "
								+ "or is now incompatible with the view. Displaying a grid of the data.");

						SelectQueryStruct allQs = queryFrame.getMetaData().getFlatTableQs(true);
						allQs.setFrame(queryFrame);
						allQs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.FRAME);
						allQs.setQueryAll(true);
						task = new BasicIteratorTask(allQs);
						taskOptions = new TaskOptions(AutoTaskOptionsHelper.generateGridTaskOptions(allQs, panelId));
						try {
							task.setLogger(logger);
							task.toOptimize(true);
							task.setTaskOptions(taskOptions);
							task.setNumCollect(panelCollect);
							task.optimizeQuery(panelCollect);
							additionalMessages.add(warning);
						} catch (Exception e1) {
							// the grid does not work either, so the user gets an error for this layer
							InsightUtility.classLogger.error("Failed to build the fallback grid task for panel {}",
									panelId, e1);
							additionalMessages.add(NounMetadata.getErrorNounMessage("Attempting to refresh panel id "
									+ panelId + " but the underlying data creating the visualization no longer exists "
									+ " or is now incompatible with the view. Displaying a grid of the data "
									+ " errors with the following message: " + e1.getMessage()));
							continue LAYER_LOOP;
						}
					}

					// is this a pivot?
					Set<String> taskPanelIds = taskOptions.getPanelIds();
					String layout = taskOptions.getLayout(taskPanelIds.iterator().next());
					if (layout.equals("PivotTable")) {
						CollectPivotReactor pivot = new CollectPivotReactor();
						pivot.In();
						pivot.setInsight(insight);
						pivot.setNounStore(taskOptions.getCollectStore());
						GenRowStruct grs = taskOptions.getCollectStore().makeGenRowStruct(PixelDataType.TASK.getKey());
						grs.clear();
						grs.add(new NounMetadata(task, PixelDataType.TASK));
						taskOutput.add(pivot.execute());
					} else {
						taskOutput.add(
								new NounMetadata(task, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA));
					}
				}
			}
		}
	}

	/**
	 * Renders a text editor panel again after its filters changed, and adds the
	 * view to the noun the filter reactor returns. Does nothing for any other view,
	 * or when the panel uses no dynamic variables.
	 *
	 * @param insight    the insight the panel is in
	 * @param panel      the panel
	 * @param filterNoun the noun to add the view to
	 * @param logger     not used
	 */
	public static void refreshViewFromPanelFilter(Insight insight, InsightPanel panel, NounMetadata filterNoun,
			Logger logger) {
		List<String> dynamicVars = panel.getDynamicVars();
		if (!"text-editor".equalsIgnoreCase(panel.getPanelView()) || dynamicVars == null || dynamicVars.isEmpty()) {
			return;
		}

		Map<String, String> returnMap = new HashMap<String, String>();
		returnMap.put("panelId", panel.getPanelId());
		returnMap.put("view", panel.getPanelView());
		// grab the options for this view
		returnMap.put("options", panel.getPanelActiveViewOptions());
		String renderedViewOptions = InsightUtility.recalculateHtmlViews(insight, panel);
		returnMap.put("renderedOptions", renderedViewOptions);
		NounMetadata noun = new NounMetadata(returnMap, PixelDataType.CUSTOM_DATA_STRUCTURE,
				PixelOperationType.PANEL_VIEW);
		filterNoun.addAdditionalReturn(noun);
	}

	/**
	 * Renders the text editor panels again whose dynamic variables use a frame,
	 * after the filters of the frame changed, and adds the views to the noun the
	 * filter reactor returns.
	 *
	 * @param insight    the insight the panels are in
	 * @param frame      the frame
	 * @param filterNoun the noun to add the views to
	 * @param logger     the log that shows the progress to the user
	 */
	public static void refreshViewFromFrameFilter(Insight insight, ITableDataFrame frame, NounMetadata filterNoun,
			Logger logger) {
		List<String> affectedVars = InsightUtility.getDynamicVarsUsingFrame(insight, frame);

		Map<String, InsightPanel> insightPanelsMap = insight.getInsightPanels();
		for (String panelId : insightPanelsMap.keySet()) {
			InsightPanel panel = insightPanelsMap.get(panelId);
			List<String> dynamicVars = panel.getDynamicVars();
			if (!"text-editor".equalsIgnoreCase(panel.getPanelView()) || dynamicVars == null) {
				continue;
			}

			if (!Collections.disjoint(dynamicVars, affectedVars)) {
				InsightUtility.refreshViewFromPanelFilter(insight, panel, filterNoun, logger);
			}
		}
	}

	/**
	 * Finds the dynamic variables that use a frame.
	 *
	 * @param insight the insight to look in
	 * @param frame   the frame, matched by its name
	 * @return the names of the variables, or an empty list when there are none
	 */
	public static List<String> getDynamicVarsUsingFrame(Insight insight, ITableDataFrame frame) {
		List<String> affectedVars = new ArrayList<>();

		List<String> dynamicVarKeys = insight.getVarStore().getDynamicVarKeys();
		for (String dynamicVarKey : dynamicVarKeys) {
			Variable variable = insight.getVariable(dynamicVarKey);
			if (variable.getFrames().contains(frame.getName())) {
				affectedVars.add(dynamicVarKey);
			}
		}

		return affectedVars;
	}

	/**
	 * Creates a query for all the data of a frame with the filters of the frame,
	 * and those of a panel, applied.
	 *
	 * @param frame the frame
	 * @param panel the panel whose filters are added, or null for none
	 * @return the query
	 */
	public static SelectQueryStruct getFilteredQsForFrame(ITableDataFrame frame, InsightPanel panel) {
		SelectQueryStruct allDataQs = frame.getMetaData().getFlatTableQs(true);
		// if panel is passed - add in those filters
		if (panel != null) {
			allDataQs.addExplicitFilter(panel.getPanelFilters(), true);
		}
		// always add in frame filters
		allDataQs.addExplicitFilter(frame.getFrameFilters(), true);
		return allDataQs;
	}

}
