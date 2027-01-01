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
package prerna.reactor.frame.r.analytics;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.logging.log4j.Logger;

import prerna.ds.OwlTemporalEngineMeta;
import prerna.ds.r.RDataTable;
import prerna.ds.r.RSyntaxHelper;
import prerna.query.interpreters.RInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.reactor.frame.r.AbstractRFrameReactor;
import prerna.reactor.task.constant.ConstantTaskCreationHelper;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.sablecc2.om.task.ITask;
import prerna.sablecc2.om.task.options.TaskOptions;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Builds a random forest model in R from a frame, predicts with a saved model,
 * or shows another tree of it. The {@code mode} says which:
 * <ul>
 * <li>{@code build} trains a model that predicts the {@code classify} column
 * from the {@code attributes}, saves it under {@code filename} in the space,
 * and returns a bar chart of the importance of each variable, a dendrogram of
 * the first tree, and the details of the model. The {@code settings} are the
 * sample size, the number of sample blocks and the tree depth, where 0 is
 * unlimited.</li>
 * <li>{@code predict} adds the prediction of a saved model to the rows of the
 * frame and returns them as a grid.</li>
 * <li>{@code updateTree} returns a dendrogram of one tree of a saved model. The
 * second and third of the {@code tree_settings} are the number of the model and
 * of the tree.</li>
 * </ul>
 *
 * <pre>
 * FRAME | RunRandomForest ( classify = [ Nominated ] , attributes = [ "Director" , "Genre" , "Studio" ] ,
 *     space = [ "insight" ] , panel = [ 1 ] , settings = [ 1000 , 100 , 0 ] , mode = [ "build" ] ,
 *     filename = [ "my_model" ] , null_handler = [ "as_is" ] ) ;
 * FRAME | RunRandomForest ( space = [ "insight" ] , panel = [ 1 ] , mode = [ "predict" ] ,
 *     filename = [ "my_model" ] , null_handler = [ "as_is" ] ) ;
 * </pre>
 */
public class RunRandomForestReactor extends AbstractRFrameReactor {

	private static final String CLASS_NAME = RunRandomForestReactor.class.getName();
	private static final String RF_VARIABLE = "RF_VARIABLE_999988888877777";
	private static final String COLS = "RF_COLS_999988888877777";
	private static final String TREE = "RF_TREE_999988888877777";
	private static final String CLASSIFICATION_COLUMN = "classify";
	private static final String SETTINGS = "settings";
	private static final String TREE_SETTINGS = "tree_settings";
	private static final String MODE = "mode";
	private static final String FILENAME = "filename";
	private static final String NULL_HANDLING = "null_handler";

	public RunRandomForestReactor() {
		this.keysToGet = new String[] { CLASSIFICATION_COLUMN, ReactorKeysEnum.ATTRIBUTES.getKey(),
				ReactorKeysEnum.SPACE.getKey(), ReactorKeysEnum.PANEL.getKey(), SETTINGS, MODE, FILENAME, TREE_SETTINGS,
				NULL_HANDLING };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		init();
		organizeKeys();

		// check for packages
		String[] packages = new String[] { "data.table", "ranger", "plyr", "missRanger" };
		this.rJavaTranslator.checkPackages(packages);

		// retrieve mode of the reactor call
		String mode = this.keyValue.get(this.keysToGet[5]);

		// get file to save model to or predict from or get tree from
		String fileName = this.keyValue.get(this.keysToGet[6]);
		if (ValueUtils.isBlank(fileName)) {
			throw new IllegalArgumentException("Must define the " + FILENAME + " of the model");
		}
		// get asset path
		String space = this.keyValue.get(this.keysToGet[2]);
		String modelFile = getSpaceFile(fileName, space, true).getPath().replace("\\", "/");

		String dtNameIF = "dtFiltered" + Utility.getRandomString(6);
		try {
			return runMode(mode, fileName, modelFile, dtNameIF, logger);
		} finally {
			// clean up r temp variables
			this.rJavaTranslator.runR("rm(" + dtNameIF + "," + RF_VARIABLE + "," + COLS + "," + TREE + ");gc();");
		}
	}

	/**
	 * Builds a model, predicts with a saved one, or reads another tree of it.
	 *
	 * @param mode      {@code build}, {@code predict} or {@code updateTree}
	 * @param fileName  the name of the model, as the caller sent it
	 * @param modelFile the path of the model, with forward slashes
	 * @param dtNameIF  the name of the R variable to hold the rows of the frame
	 *                  that pass its filters
	 * @param logger    the logger of the call
	 * @return what the mode shows: the three results of a build, or one task
	 * @throws IllegalArgumentException when the mode is missing or unknown, or one
	 *                                  of its inputs is missing
	 * @throws SemossPixelException     when R gives no result back
	 */
	private NounMetadata runMode(String mode, String fileName, String modelFile, String dtNameIF, Logger logger) {
		// initialize vars
		String targetDt = null;
		String nullHandlerType = null;
		StringBuilder sb = new StringBuilder();
		// initialize task
		List<NounMetadata> tasks = null;
		ITask barAndGridTask = null;
		ITask dendrogramTask = null;
		List<String> treeSettings = null;
		NounMetadata noun = new NounMetadata(barAndGridTask, PixelDataType.FORMATTED_DATA_SET,
				PixelOperationType.TASK_DATA);

		// every mode calls functions of this script
		String scriptFilePath = getBaseFolder() + "\\R\\AnalyticsRoutineScripts\\random_forest.R";
		scriptFilePath = scriptFilePath.replace("\\", "/");
		sb.append("source(\"" + scriptFilePath + "\"); ");

		if ("build".equals(mode)) { // check if the model needs to be built
			// get build inputs
			String depVar = getClassificationColumn();
			List<String> attributes = getInputList(1);
			attributes.remove(depVar);
			String indVars = RSyntaxHelper.createStringRColVec(attributes);
			List<String> advancedSettings = getInputList(4);
			nullHandlerType = getNullHandleType();
			int sampleSize = getWholeNumber(advancedSettings, 0, "sample size");
			int sampleBlocks = getWholeNumber(advancedSettings, 1, "number of sample blocks");
			int treeDepth = getWholeNumber(advancedSettings, 2, "tree depth");
			// the dendrogram goes in the panel after the one of the bar chart
			String barChartPanelId = ValueUtils.requireNonBlank(getPanelId(), "Must define the panel");
			String dendrogramChartPanelId = String
					.valueOf(ValueUtils.parseNonNegativeWholeNumber(barChartPanelId, "panel") + 1);

			// get frame
			RDataTable frame = (RDataTable) getFrame();
			String dtName = frame.getName();
			OwlTemporalEngineMeta meta = this.getFrame().getMetaData();
			boolean implicitFilter = false;
			// check if there are filters on the frame. if so then need to run algorithm on
			// subsetted data
			if (!frame.getFrameFilters().isEmpty()) {
				// create a new qs to retrieve filtered frame
				SelectQueryStruct qs = new SelectQueryStruct();
				List<String> selectedCols = new ArrayList<String>(attributes);
				selectedCols.add(depVar);
				for (String s : selectedCols) {
					qs.addSelector(new QueryColumnSelector(s));
				}
				qs.setImplicitFilters(frame.getFrameFilters());
				qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, meta);
				RInterpreter interp = new RInterpreter();
				interp.setQueryStruct(qs);
				interp.setDataTableName(dtName);
				interp.setColDataTypes(meta.getHeaderToTypeMap());
				String query = interp.composeQuery();
				this.rJavaTranslator.runR(dtNameIF + "<- {" + query + "}");
				implicitFilter = true;
				// cleanup the temp r variable in the query var
				this.rJavaTranslator.runR("rm(" + query.split(" <-")[0] + ");gc();");
			}
			targetDt = implicitFilter ? dtNameIF : dtName;

			// source r scripts
			String imputeFilePath = getBaseFolder() + "\\R\\AnalyticsRoutineScripts\\ImputeData.R";
			imputeFilePath = imputeFilePath.replace("\\", "/");
			sb.append("source(\"" + imputeFilePath + "\"); ");
			logger.info("All inputs loaded.");

			// build model
			logger.info("Building random forest model...");
			// set call to R function
			sb.append(RF_VARIABLE + " <- rfmodel_mgr( ind_vars=" + indVars + ", dep_var=" + RSyntaxHelper.quote(depVar)
					+ ", trainFrame=" + targetDt + ", model_fn=" + RSyntaxHelper.quote(modelFile) + ", mis_data="
					+ RSyntaxHelper.quote(nullHandlerType) + ", sample_size=" + sampleSize + ", sample_blocks="
					+ sampleBlocks + ", depth=" + treeDepth + ");");
			sb.append(COLS + " <- colnames(" + RF_VARIABLE + "[[2]]);");
			sb.append(TREE + " <- get_tree(" + RSyntaxHelper.quote(modelFile) + ", 1, 1);");
			// execute R
			this.rJavaTranslator.runR(sb.toString());

			// construct map of model summary data to return to front end
			Map<String, Object> retMap = new HashMap<>();
			double[] predError = this.rJavaTranslator.getDoubleArray(RF_VARIABLE + "[[1]]");
			if (predError != null) {
				predError[0] = round(predError[0] * 100, 2);
				retMap.put("predictionError", predError);
				double[][] confMatx = this.rJavaTranslator.getDoubleMatrix(RF_VARIABLE + "[[2]]");
				List<Object[]> mtx = new ArrayList<>();
				if (confMatx == null) {
					String[] mtxOrdering = { "Attributes", "Prediction_Error" };
					mtx = this.rJavaTranslator.getBulkDataRow(RF_VARIABLE + "[[2]]", mtxOrdering);
					retMap.put("matrix", mtx);
				} else {
					retMap.put("matrix", confMatx);
					String[] confMatxHeaders = this.rJavaTranslator.getStringArray(COLS);
					retMap.put("headers", confMatxHeaders);
				}
				double[] treeOptions = new double[2];
				treeOptions[0] = this.rJavaTranslator.getDouble(RF_VARIABLE + "[[4]]");
				treeOptions[1] = this.rJavaTranslator.getDouble(RF_VARIABLE + "[[5]]");
				retMap.put("tree_options", treeOptions);
				retMap.put("filename", fileName);
				String[] headerOrdering = { "Variables", "Importance" };
				List<Object[]> retBarPlotOutput = this.rJavaTranslator.getBulkDataRow(RF_VARIABLE + "[[3]]",
						headerOrdering);

				String[] dendrogramHeaders = this.rJavaTranslator.getStringArray("colnames(" + TREE + ");");
				List<Object[]> retDendrogramOutput = getTreePaths(dendrogramHeaders.length);

				// create and return a task
				barAndGridTask = ConstantTaskCreationHelper.getBarChartInfo(barChartPanelId, "Variables",
						"Importance Values", retBarPlotOutput);
				this.insight.getTaskStore().addTask(barAndGridTask);

				dendrogramTask = getDendrogramInfo(dendrogramChartPanelId, dendrogramHeaders, retDendrogramOutput);
				this.insight.getTaskStore().addTask(dendrogramTask);

				// construct noun to create visualization and return model summary data
				noun = new NounMetadata(barAndGridTask, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA);
				noun.addAdditionalReturn(
						NounMetadata.getSuccessNounMessage("Random Forest model was built and saved to APP assets"));
				NounMetadata noun2 = new NounMetadata(dendrogramTask, PixelDataType.FORMATTED_DATA_SET,
						PixelOperationType.TASK_DATA);
				NounMetadata noun3 = new NounMetadata(retMap, PixelDataType.CUSTOM_DATA_STRUCTURE);
				tasks = new Vector<>();
				tasks.add(noun);
				tasks.add(noun2);
				tasks.add(noun3);
			} else {
				logger.info("Model build unsuccessful.");
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage("Model build was unsuccessful"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
		} else if ("predict".equals(mode)) { // check if values need to be predicted from an existing model
			// get predict inputs
			nullHandlerType = getNullHandleType();

			// get frame
			RDataTable frame = (RDataTable) getFrame();
			targetDt = frame.getName();

			// source r scripts
			String imputeFilePath = getBaseFolder() + "\\R\\AnalyticsRoutineScripts\\ImputeData.R";
			imputeFilePath = imputeFilePath.replace("\\", "/");
			sb.append("source(\"" + imputeFilePath + "\"); ");
			logger.info("All inputs loaded.");

			logger.info("Predicting from random forest model...");
			// set call to R function
			sb.append(RF_VARIABLE + " <- predict_rfmodel( newFrame=" + targetDt + ", model_fn="
					+ RSyntaxHelper.quote(modelFile) + ", mis_data=" + RSyntaxHelper.quote(nullHandlerType) + ");");
			// execute R
			this.rJavaTranslator.runR(sb.toString());

			// create and return grid task if predict was successful
			double[] runResult = this.rJavaTranslator.getDoubleArray(RF_VARIABLE + "[[1]]");
			if (runResult == null || runResult.length == 0) {
				logger.info("Prediction unsuccessful.");
				SemossPixelException exception = new SemossPixelException(
						NounMetadata.getErrorNounMessage("Prediction was unsuccessful"));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
			if (runResult[0] == 0) {
				logger.info("Updating grid...");
				String panelId = getPanelId();
				String[] headerOrdering = getColumns(RF_VARIABLE + "[[3]]");
				List<Object[]> retOutput = this.rJavaTranslator.getBulkDataRow(RF_VARIABLE + "[[3]]", headerOrdering);
				barAndGridTask = ConstantTaskCreationHelper.getGridData(panelId, headerOrdering, retOutput);
				this.insight.getTaskStore().addTask(barAndGridTask);
				// construct noun to update grid
				noun = new NounMetadata(barAndGridTask, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA);
				noun.addAdditionalReturn(
						NounMetadata.getSuccessNounMessage("Prediction from Random Forest model successful"));
			} else {
				logger.info("Prediction unsuccessful.");
				String[] columnsRequired = this.rJavaTranslator.getStringArray(RF_VARIABLE + "[[2]]");
				String[] columnsProvided = getColumns(RF_VARIABLE + "[[3]]");
				List<String> columnsNeeded = new ArrayList<>();
				for (int i = 0; i < columnsRequired.length; i++) {
					if (!Arrays.asList(columnsProvided).contains(columnsRequired[i])) {
						columnsNeeded.add(columnsRequired[i]);
					}
				}
				SemossPixelException exception = new SemossPixelException(NounMetadata.getErrorNounMessage(
						"Missing data or columns are missing: " + Arrays.toString(columnsNeeded.toArray())));
				exception.setContinueThreadOfExecution(false);
				throw exception;
			}
		} else if ("updateTree".equals(mode)) { // check if tree needs to be updated
			// get update tree inputs
			treeSettings = getInputList(7);

			logger.info("All inputs loaded.");

			// update tree
			logger.info("Updating tree...");
			String dendrogramChartPanelId = getPanelId();

			if (treeSettings == null || treeSettings.isEmpty()) {
				throw new IllegalArgumentException("Unable to generate tree to view");
			} else {
				sb.append(TREE + " <- get_tree(model_fn=" + RSyntaxHelper.quote(modelFile) + ", model_nbr="
						+ getWholeNumber(treeSettings, 1, "model number") + ", tree_nbr="
						+ getWholeNumber(treeSettings, 2, "tree number") + ");");
				// execute R
				this.rJavaTranslator.runR(sb.toString());
			}
			String[] dendrogramHeaders = this.rJavaTranslator.getStringArray("colnames(" + TREE + ");");
			List<Object[]> retDendrogramOutput = getTreePaths(dendrogramHeaders.length);
			dendrogramTask = getDendrogramInfo(dendrogramChartPanelId, dendrogramHeaders, retDendrogramOutput);
			this.insight.getTaskStore().addTask(dendrogramTask);

			noun = new NounMetadata(dendrogramTask, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA);
			noun.addAdditionalReturn(NounMetadata.getSuccessNounMessage("Dendrogram updated"));
		} else {
			throw new IllegalArgumentException("The " + MODE + " must be build, predict or updateTree");
		}

		if ("build".equals(mode)) {
			return new NounMetadata(tasks, PixelDataType.VECTOR, PixelOperationType.VECTOR);
		} else {
			return noun;
		}
	}

	/**
	 * Reads the tree that the R session holds, where a row is the path from the
	 * root to one leaf and a column is a level.
	 *
	 * @param levels how many levels the tree has
	 * @return the paths, each with one value for each level
	 */
	private List<Object[]> getTreePaths(int levels) {
		// R keeps a matrix by column, so it is turned to read it path by path
		String[] values = this.rJavaTranslator.getStringArray("as.vector(t(" + TREE + "))");
		List<Object[]> paths = new ArrayList<>();
		for (int start = 0; start < values.length; start += levels) {
			paths.add(Arrays.copyOfRange(values, start, start + levels));
		}
		return paths;
	}

	/**
	 * Reads how missing values are handled: {@code impute}, {@code drop} or
	 * {@code as_is}.
	 *
	 * @return the value the caller sent in lower case, or {@code as_is} when there
	 *         is none
	 */
	private String getNullHandleType() {
		GenRowStruct alphaGrs = this.store.getGenRowStruct(NULL_HANDLING);
		if (alphaGrs != null && alphaGrs.size() > 0) {
			return alphaGrs.get(0).toString().toLowerCase();
		}
		// missing values stay as they are
		return "as_is";
	}

	/**
	 * Rounds a number to some decimal places, with a half rounded up.
	 *
	 * @param value  the number
	 * @param places how many decimal places to keep
	 * @return the rounded number
	 * @throws IllegalArgumentException when the number of places is negative
	 */
	private double round(double value, int places) {
		if (places < 0) {
			throw new IllegalArgumentException();
		}
		long factor = (long) Math.pow(10, places);
		value = value * factor;
		long tmp = Math.round(value);
		return (double) tmp / factor;
	}

	/**
	 * Reads the panel to show the result in.
	 *
	 * @return the panel's id, or null when the caller sent none
	 */
	private String getPanelId() {
		return getString(keysToGet[3]);
	}

	/**
	 * Reads the column the model predicts, by its key or as the first value of the
	 * call.
	 *
	 * @return the name of the column
	 * @throws IllegalArgumentException when there is none
	 */
	private String getClassificationColumn() {
		String classificationColumn = getStringFromKeyOrCurRow(CLASSIFICATION_COLUMN, 0);
		if (classificationColumn == null || classificationColumn.isEmpty()) {
			String errorString = "Could not find the column predict";
			throw new IllegalArgumentException(errorString);
		}
		return classificationColumn;
	}

	/**
	 * Reads all values of a key as text.
	 *
	 * @param index where the key is in {@code keysToGet}
	 * @return the values, or an empty list when the key is missing
	 * @throws IllegalArgumentException when the attributes are missing, which a
	 *                                  model cannot be built without
	 */
	private List<String> getInputList(int index) {
		GenRowStruct columnGrs = this.store.getGenRowStruct(keysToGet[index]);
		if (columnGrs == null) {
			if (index == 1) {
				throw new IllegalArgumentException("Please specify attributes.");
			}
			return new ArrayList<>();
		}
		return convertAllValuesToString(columnGrs);
	}

	/**
	 * Reads one of the settings the caller sent as a list.
	 *
	 * @param settings the settings
	 * @param index    where the setting is in the list
	 * @param name     what the setting is, in words
	 * @return the number
	 * @throws IllegalArgumentException when the setting is missing or is not a
	 *                                  whole number
	 */
	private int getWholeNumber(List<String> settings, int index, String name) {
		Integer number = index < settings.size() ? ValueUtils.parseNonNegativeWholeNumber(settings.get(index), name)
				: null;
		if (number == null) {
			throw new IllegalArgumentException("Must define the " + name);
		}
		return number;
	}

	/**
	 * Makes the task that has the user interface draw a tree as a dendrogram.
	 *
	 * @param panelId    the panel to draw it in
	 * @param headers    the name of each level of the tree
	 * @param dataValues the paths through the tree, with one value for each level
	 * @return the task, with its data and its options set
	 */
	private ITask getDendrogramInfo(String panelId, String[] headers, List<Object[]> dataValues) {
		ConstantDataTask task = new ConstantDataTask();
		task.setId("TEMP_ID");
		Map<String, Object> returnData = new Hashtable<>();
		returnData.put("values", dataValues);
		returnData.put("headers", headers);
		task.setOutputData(returnData);

		// create maps to set the task options
		// main map that will be passed into the setTaskOptions method
		Map<String, Object> mapOptions = new HashMap<>();

		// this map (keyMap) comprises the mapping of both layout and alignment
		Map<String, Object> keyMap = new HashMap<>();
		keyMap.put("layout", "Dendrogram");

		// within keyMap, we need a map to store the maps that comprise alignment
		Map<String, Object> alignmentMap = new HashMap<>();
		alignmentMap.put("dimension", headers);
		alignmentMap.put("facet", "[]");

		keyMap.put("alignment", alignmentMap);

		mapOptions.put(panelId, keyMap);
		// the options for panel 0 look like this:
		// {0={layout=Dendrogram, alignment={dimension=[level 0, level 1], facet=[]}}}

		// set task options
		task.setTaskOptions(new TaskOptions(mapOptions));

		List<Map<String, Object>> vizHeaders = new Vector<>();
		for (int i = 0; i < headers.length; i++) {
			Map<String, Object> labelMap = new Hashtable<>();
			labelMap.put("alias", headers[i]);
			labelMap.put("derived", false);
			labelMap.put("header", headers[i]);
			labelMap.put("type", "STRING");
			vizHeaders.add(labelMap);
		}
		task.setHeaderInfo(vizHeaders);

		Map<String, Object> formatMap = new Hashtable<>();
		formatMap.put("type", "TABLE");
		task.setFormatMap(formatMap);

		return task;
	}

}
