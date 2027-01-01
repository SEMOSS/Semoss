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
package prerna.reactor.codeexec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.om.Insight;
import prerna.om.InsightPanel;
import prerna.reactor.frame.r.AbstractRFrameReactor;
import prerna.reactor.frame.r.GenerateFrameFromRVariableReactor;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.sablecc2.om.task.options.TaskOptions;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Runs R code in the user's R session and returns what it prints. Code that
 * starts with ggplot is shown as a plot in a new panel. Changes the code makes
 * to the insight's frame are picked up afterwards.
 */
public final class RReactor extends AbstractRFrameReactor {

	private static final String CLASS_NAME = RReactor.class.getName();

	@Override
	public NounMetadata execute() {
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_TERMINAL))) {
			throw new IllegalArgumentException("Terminal and user code execution has been disabled.");
		}

		// check if r is disabled
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_R_TERMINAL))) {
			throw new IllegalArgumentException("R terminal has been disabled.");
		}

		// if it first time..
		// get the meta synchronized
		Logger logger = getLogger(CLASS_NAME);
		this.rJavaTranslator = this.insight.getRJavaTranslator(logger);
		rJavaTranslator.startR();
		NounMetadata smartSyncVar = insight.getVarStore().get("SMART_SYNC");
		boolean smartSync = Boolean.parseBoolean(
				smartSyncVar != null ? smartSyncVar.getValue().toString() : Utility.getDIHelperProperty("SMART_SYNC"));
		// forcing smartSync to be true all the time
		smartSync = true;
		if (smartSync) {
			// see if the var has been set for first time
			if (insight.getVarStore().get("FIRST_SYNC") == null) {
				smartSync(rJavaTranslator);
				insight.getVarStore().put("FIRST_SYNC", new NounMetadata("True", PixelDataType.CONST_STRING));
			}
		}

		// set the code variable for the ICodeExecution interface
		String code = this.curRow.get(0).toString();
		logger.info("Running the R script: {}", Utility.cleanLogString(code));
		this.addExecutedCode(code);

		// bifurcation for ggplot
		if (code.startsWith("ggplot")) {
			return handleGGPlot(code);
		}

		String output = rJavaTranslator.runRAndReturnOutput(code);
		List<NounMetadata> outputs = new ArrayList<>(1);
		outputs.add(new NounMetadata(output, PixelDataType.CONST_STRING));

		if (smartSync) {
			if (smartSync(rJavaTranslator)) {
				outputs.add(new NounMetadata(this.insight.getCurrentFrame(), PixelDataType.FRAME,
						PixelOperationType.FRAME_HEADERS_CHANGE));
			}
		}
		return new NounMetadata(outputs, PixelDataType.CODE, PixelOperationType.CODE_EXECUTION);
	}

	/**
	 * Runs a ggplot command and shows the plot in a new panel. The plot is an
	 * animation when the command animates it, and an image otherwise.
	 *
	 * @param ggplotCommand the command, which names a frame of the insight or a
	 *                      variable of R
	 * @return the new panel with its plot
	 * @throws SemossPixelException when R makes no image, with what R printed
	 */
	public NounMetadata handleGGPlot(String ggplotCommand) {
		String panelId = "new_ggplot_panel";

		ITableDataFrame frame = insight.getCurrentFrame();
		NounMetadata newFrameVar = null;
		if (frame == null) {
			// user is coming in for the first time
			// create the variable here
			// ggplot(framename, ... )
			String frameName = ggplotCommand.replace("ggplot(", "");
			frameName = frameName.split(",")[0].trim();
			GenRowStruct grs = new GenRowStruct();
			grs.add(frameName, PixelDataType.CONST_STRING);
			this.store.addNoun(ReactorKeysEnum.VARIABLE.getKey(), grs);

			GenerateFrameFromRVariableReactor gfrv = new GenerateFrameFromRVariableReactor();
			gfrv.setInsight(insight);
			gfrv.setNounStore(this.store);
			gfrv.In();
			newFrameVar = gfrv.execute();

			frame = insight.getCurrentFrame();
		}
		String[] headers = frame.getColumnHeaders();

		StringBuilder ggplotter = new StringBuilder("{library(\"ggplot2\");");

		String frameName = frame.getName();
		// Only the whole name of the frame is replaced: not a longer name that holds
		// it, and not an argument with that name, such as data in data=sales
		ggplotCommand = ggplotCommand.replaceAll("(?<![\\w.])" + Pattern.quote(frameName) + "(?![\\w.])(?!\\s*=[^=])",
				"plotterframe");
		ggplotter.append("plotterframe <- " + frameName + ";");

		// now it is just running the ggplotter
		String plotString = Utility.getRandomString(6);
		ggplotter.append(plotString + " <- " + ggplotCommand + ";");
		boolean animate = ggplotCommand.contains("animate");

		String format = "jpeg";
		if (animate) {
			format = "gif";
		}
		// now save it
		// file name
		String ggsaveFile = Utility.getRandomString(6);

		String ROOT = insight.getInsightFolder();

		ROOT = ROOT.replace("\\", "/");

		ggplotter.append("ROOT <- \"" + ROOT + "\";");

		ggplotter.append(
				ggsaveFile + " <- " + "paste(\"" + ROOT + "\",\"/" + ggsaveFile + "." + format + "\", sep=\"\"); ");

		if (!animate) {
			ggplotter.append("ggsave(" + ggsaveFile + ");");
		} else {
			ggplotter.append("anim_save(" + ggsaveFile + ", " + plotString + ");");
		}

		ggplotter.append("print(" + ggsaveFile + ")");

		ggplotter.append("}");

		Logger logger = getLogger(CLASS_NAME);
		AbstractRJavaTranslator rJavaTranslator = this.insight.getRJavaTranslator(logger);
		// run the ggplotter command
		logger.debug("Running ggplotter string.. {}", ggplotter);
		String plotOutput = rJavaTranslator.runRAndReturnOutput(ggplotter.toString());

		String ggremove = "rm(" + ggsaveFile + ");detach(\"package:ggplot2\", unload=FALSE);";
		if (animate) {
			ggremove = ggremove + "detach(\"package:gganimate\", unload=FALSE);";
		}

		// prints the path of the saved plot, which is not read here
		rJavaTranslator.runRAndReturnOutput(ggsaveFile);
		ConstantDataTask cdt = new ConstantDataTask();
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
		Map<String, Object> formatMap = new Hashtable<String, Object>();
		formatMap.put("type", "TABLE");
		cdt.setFormatMap(formatMap);

		// the task options for one panel, such as
		// {0={layout=GGPlot, alignment={ggplot=[], selectors=[MovieBudget,
		// RevenueDomestic]}}}
		Map<String, Object> alignmentMap = new Hashtable<String, Object>();
		alignmentMap.put("ggplot", new String[] {});
		alignmentMap.put("selectors", headers);

		Map<String, Object> optionMap = new HashMap<String, Object>();
		optionMap.put("layout", "GGPlot");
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

		Map<String, Object> outputMap = new HashMap<String, Object>();

		String bin = takePlotImage(ggsaveFile + "." + format);

		if (animate) {
			ggplotCommand = ggplotCommand + " + animate";
		}

		ggplotCommand = ggplotCommand.replace("\"", "\\\\\"");
		// remove the variables and unload the plot packages
		rJavaTranslator.runRAndReturnOutput(ggremove);

		// without an image there is nothing to show, and R printed why
		if (bin.isEmpty()) {
			throw new SemossPixelException("R could not create the plot. Output from R: " + plotOutput);
		}

		outputMap.put("headers", headers);
		outputMap.put("rawHeaders", headers);
		outputMap.put("values", new String[] { bin });
		outputMap.put("ggplot", ggplotCommand);
		outputMap.put("format", format);

		// set the output so it can give it
		cdt.setOutputData(outputMap);

		List<NounMetadata> retList = new ArrayList<>();
		// every plot gets a panel of its own, numbered within the insight
		InsightPanel daPanel = new InsightPanel(panelId + panelNum, Insight.DEFAULT_SHEET_ID);
		this.insight.addNewInsightPanel(daPanel);

		NounMetadata noun = new NounMetadata(daPanel, PixelDataType.PANEL, PixelOperationType.PANEL_OPEN);
		retList.add(noun);
		retList.add(new NounMetadata(cdt, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA,
				PixelOperationType.FILE));
		if (newFrameVar != null) {
			retList.add(newFrameVar);
		}
		return new NounMetadata(retList, PixelDataType.VECTOR, PixelOperationType.VECTOR);
	}

	@Override
	public boolean isUserScript() {
		return true;
	}

}
