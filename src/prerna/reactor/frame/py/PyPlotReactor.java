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
package prerna.reactor.frame.py;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import prerna.algorithm.api.ICodeExecution;
import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.om.Insight;
import prerna.om.InsightPanel;
import prerna.om.Variable.LANGUAGE;
import prerna.query.interpreters.PandasInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.sablecc2.om.task.options.TaskOptions;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.insight.InsightUtility;
import prerna.util.sandbox.SandboxPaths;

/**
 * Runs a plot command of python, such as one of seaborn or pyplot, on the
 * insight's current frame and shows the image in a new panel.
 */
public class PyPlotReactor extends AbstractPyFrameReactor implements ICodeExecution {

	private static final String CLASS_NAME = PyPlotReactor.class.getName();
	// the code that was executed
	private String code = null;

	@Override
	public NounMetadata execute() {
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_TERMINAL))) {
			throw new IllegalArgumentException("Terminal and user code execution has been disabled.");
		}

		if (!PyUtils.pyEnabled()) {
			throw new IllegalArgumentException("Python is not enabled to use the following command");
		}

		// check if py terminal is disabled
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_PY_TERMINAL))) {
			throw new IllegalArgumentException("Python terminal has been disabled.");
		}

		this.code = this.curRow.get(0).toString();
		return handlePyPlot(code);
	}

	/**
	 * Runs a plot command of Python, such as one of seaborn or pyplot, on the
	 * current frame with its filters applied, and shows the image in a new panel.
	 *
	 * @param command the command, which names a frame of the insight or a variable
	 *                of Python
	 * @return the new panel with its plot, or the name of the image file when there
	 *         is no image to show
	 * @throws IllegalArgumentException when the insight has no frame and the
	 *                                  command does not start with the data to plot
	 */
	public NounMetadata handlePyPlot(String command) {
		String panelId = "new_seaborn_panel";

		PyTranslator pyt = this.insight.getPyTranslator();
		String format = "png";

		ITableDataFrame thisFrame = insight.getCurrentFrame();

		NounMetadata newFrameVar = null;
		if (thisFrame == null) {
			// user is coming in for the first time
			// create the variable here
			// the frame is the first argument: sns.barplot(data=framename, ... )
			String frameName = "";
			int argumentsStart = command.indexOf('(') + 1;
			if (argumentsStart > 0) {
				frameName = command.substring(argumentsStart).split("[,)]", 2)[0].trim();
				frameName = frameName.replaceFirst("^data\\s*=\\s*", "");
			}
			if (frameName.isEmpty()) {
				throw new IllegalArgumentException(
						"The plot command must start with the data to plot, such as sns.barplot(data=sales, x=\"year\")");
			}
			GenRowStruct grs = new GenRowStruct();
			grs.add(frameName, PixelDataType.CONST_STRING);
			this.store.addNoun(ReactorKeysEnum.VARIABLE.getKey(), grs);

			GenerateFrameFromPyVariableReactor gfrv = new GenerateFrameFromPyVariableReactor();
			gfrv.setInsight(insight);
			gfrv.setNounStore(this.store);
			gfrv.In();
			newFrameVar = gfrv.execute();

			thisFrame = insight.getCurrentFrame();
		}

		SelectQueryStruct qs = InsightUtility.getFilteredQsForFrame(thisFrame, null);
		qs.getRelations().clear();
		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, thisFrame.getMetaData());

		PandasInterpreter interp = new PandasInterpreter();
		interp.setDataTableName(thisFrame.getName(), thisFrame.getName() + "w" + ".cache['data']");
		interp.setDataTypeMap(thisFrame.getMetaData().getHeaderToTypeMap());
		interp.setQueryStruct(qs);

		String assigner = "";
		String selectorQuery = interp.composeQuery();
		// remove the splitter
		selectorQuery = selectorQuery.replace(".to_dict('split')", "");

		String subDataTable = "pd.DataFrame(" + selectorQuery + ")";

		command = command.trim();
		assigner = "plotterframe = " + subDataTable;
		// the plot reads the filtered data; a longer name that starts like the frame's
		// stays as it is
		command = command.replaceAll("\\bdata\\s*=\\s*" + Pattern.quote(thisFrame.getName()) + "\\b",
				"data=plotterframe");

		String ROOT = insight.getInsightFolder();
		ROOT = ROOT.replace("\\", "/");

		// this reactor saves the figure itself and returns it as the task output,
		// so turn off the automatic inline rendering that would otherwise also
		// push a copy of the image onto the console stream
		String disableInlineDisplay = "smss_inline_display(False)";
		String importPyPlot = "import matplotlib.pyplot as plt";
		String importSeaborn = "import seaborn as sns";
		String clearPlot = "plt.clf()";

		String runPlot = command;
		String plotFile = Utility.getRandomString(6) + "." + format;
		String printFile = "print(saveFile)";
		String workerRoot = SandboxPaths.toWorkerPath(insight.getUser(), ROOT, true);
		String saveFileName = "saveFile = '" + workerRoot + "/" + plotFile + "'";
		String savePlot = "plt.savefig(saveFile)";
		String removeSeaborn = "del(sns)";
		String removeSaveFile = "del(saveFile)";

		pyt.runDirectPy(disableInlineDisplay, assigner, importPyPlot, importSeaborn, clearPlot, saveFileName, runPlot,
				savePlot, removeSeaborn, printFile, removeSaveFile);

		String bin = takePlotImage(plotFile);
		String[] headers = thisFrame.getColumnHeaders();

		ConstantDataTask cdt = new ConstantDataTask();

		Map<String, Object> outputMap = new HashMap<String, Object>();

		// need to do all the sets
		cdt.setFormat("TABLE");

		// compose a headers info List of Map with 2 keys name, alias
		List<Map<String, Object>> headerInfo = new ArrayList<Map<String, Object>>();
		for (int headIndex = 0; headIndex < headers.length; headIndex++) {
			String thisHeader = headers[headIndex];
			Map<String, Object> thisMap = new HashMap<>();
			thisMap.put("header", thisHeader);
			thisMap.put("alias", thisHeader);
			headerInfo.add(thisMap);
		}
		cdt.setHeaderInfo(headerInfo);

		Map<String, Object> optionMap = new HashMap<String, Object>();
		optionMap.put("layout", "Seaborn");

		// the task options for one panel, such as
		// {0={layout=Seaborn, alignment={seaborn=[], selectors=[MovieBudget,
		// RevenueDomestic]}}}
		Map<String, Object> alignmentMap = new Hashtable<String, Object>();
		alignmentMap.put("seaborn", new String[] {});
		alignmentMap.put("selectors", headers);
		optionMap.put("alignment", alignmentMap);
		Map<String, Object> panelMap = new HashMap<String, Object>();

		int panelNum = 0;
		if (insight.getVarStore().containsKey(panelId)) {
			panelNum = (Integer) insight.getVarStore().get(panelId).getValue();
		}
		panelNum++;
		insight.getVarStore().put(panelId, new NounMetadata(panelNum, PixelDataType.CONST_INT));

		panelMap.put(panelId + panelNum, optionMap);

		TaskOptions options = new TaskOptions(panelMap);

		cdt.setTaskOptions(options);
		Map<String, Object> formatMap = new Hashtable<String, Object>();
		formatMap.put("type", "TABLE");
		cdt.setFormatMap(formatMap);

		outputMap.put("headers", headers);
		outputMap.put("rawHeaders", headers);
		outputMap.put("values", new String[] { bin });
		outputMap.put("splot", command);
		outputMap.put("format", format);

		// set the output so it can give it
		cdt.setOutputData(outputMap);

		// without an image only the name of the file is returned
		if (bin.length() > 0) {
			List<NounMetadata> retList = new ArrayList<>();
			// every plot gets a panel of its own, numbered within the insight
			InsightPanel newPanel = new InsightPanel(panelId + panelNum, Insight.DEFAULT_SHEET_ID);
			this.insight.addNewInsightPanel(newPanel);
			NounMetadata noun = new NounMetadata(newPanel, PixelDataType.PANEL, PixelOperationType.PANEL_OPEN);
			retList.add(noun);
			retList.add(new NounMetadata(cdt, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA,
					PixelOperationType.FILE));

			if (newFrameVar != null) {
				retList.add(newFrameVar);
			}

			return new NounMetadata(retList, PixelDataType.VECTOR, PixelOperationType.VECTOR);
		} else {
			List<NounMetadata> outputs = new ArrayList<NounMetadata>(1);
			outputs.add(new NounMetadata(plotFile, PixelDataType.CONST_STRING));
			return new NounMetadata(outputs, PixelDataType.CODE, PixelOperationType.CODE_EXECUTION);
		}
	}

	@Override
	public String getExecutedCode() {
		return this.code;
	}

	@Override
	public LANGUAGE getLanguage() {
		return LANGUAGE.PYTHON;
	}

	@Override
	public boolean isUserScript() {
		return true;
	}
}
