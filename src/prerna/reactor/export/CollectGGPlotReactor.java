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
package prerna.reactor.export;

import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Vector;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.query.interpreters.RInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.frame.convert.ConvertReactor;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.task.TaskBuilderReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.util.Utility;

/**
 * Draws a ggplot2 chart in R from the data of a task and returns it as an
 * embedded image. A frame that is not in R is converted to an R frame first.
 * The data is {@code plotterframe} in the plot expression, and an
 * {@code animate} step gives an animated GIF.
 */
public class CollectGGPlotReactor extends TaskBuilderReactor {

	// an animate step with the plus before it, and its arguments, which can hold
	// calls of their own such as animate(renderer = gifski_renderer())
	private static final Pattern ANIMATE_STEP = Pattern
			.compile("\\+\\s*animate\\b(?:\\s*\\((?:[^()]++|\\([^()]*+\\))*+\\))?");

	private int limit = 0;

	public CollectGGPlotReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.GGPLOT.getKey(), ReactorKeysEnum.FORMAT.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		Logger logger = this.getLogger(this.getClass().getName());
		AbstractRJavaTranslator rJavaTranslator = this.insight.getRJavaTranslator(logger);
		rJavaTranslator.startR();

		// the animate step says how to save the plot, so it is taken out of the
		// expression and the other steps stay as they are
		Matcher animateStep = ANIMATE_STEP.matcher(keyValue.get(keysToGet[0]));
		boolean animate = animateStep.find();
		String ggplotCommand = animateStep.replaceAll("");

		String format = "jpeg";
		if (animate) {
			format = "gif";
		}

		if (keyValue.containsKey(keysToGet[1])) {
			format = keyValue.get(keysToGet[1]);
		}
		this.task = getTask();
		if (!(task instanceof BasicIteratorTask)) {
			throw new IllegalArgumentException("A ggplot needs a task that reads its data from a frame");
		}

		// I neeed to get the basic iterator and then get types from there
		// need to do a check to see if the frame is in R if not convert to R
		SelectQueryStruct qs = ((BasicIteratorTask) task).getQueryStruct();
		ITableDataFrame thisFrame = qs.getFrame();
		String type = thisFrame.getFrameType().getTypeAsString();

		// need to also check if it is already there
		// obviously the issue of synchronization comes but for now

		if (!type.equalsIgnoreCase("R")) {
			// move this to R
			ConvertReactor cr = new ConvertReactor();
			GenRowStruct grs = new GenRowStruct();
			grs.add(new NounMetadata(thisFrame, PixelDataType.FRAME));
			this.getNounStore().addNoun(ReactorKeysEnum.FRAME.getKey(), grs);
			grs = new GenRowStruct();
			grs.add(new NounMetadata("R", PixelDataType.CONST_STRING));
			this.getNounStore().addNoun(ReactorKeysEnum.FRAME_TYPE.getKey(), grs);
			grs = new GenRowStruct();
			grs.add(new NounMetadata(thisFrame.getName(), PixelDataType.CONST_STRING));
			this.getNounStore().addNoun(ReactorKeysEnum.ALIAS.getKey(), grs);
			cr.setNounStore(getNounStore());
			cr.setInsight(this.insight);
			cr.execute();
		}

		// I can avoid all this to make a selector
		// use the task to make the selector
		qs.getRelations().clear();
		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, thisFrame.getMetaData());
		RInterpreter interp = new RInterpreter();
		interp.setQueryStruct(qs);
		interp.setDataTableName(thisFrame.getName());
		interp.setColDataTypes(thisFrame.getMetaData().getHeaderToTypeMap());
		interp.setLogger(getLogger(this.getClass().getName()));

		String subDataTable = interp.composeQuery();

		// run the ggplot with this frame as the data
		// we will refer to it as the plotterframe
		StringBuilder ggplotter = new StringBuilder("plotterframe <- " + subDataTable + ";");

		ggplotter = ggplotter.append("{library(\"ggplot2\");");
		if (animate) {
			ggplotter.append("library(\"gganimate\");");
		}

		// now it is just running the ggplotter
		String plotString = Utility.getRandomString(6);
		ggplotter.append(plotString + " <- " + ggplotCommand + ";");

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
		ggplotter.append("}");

		String ggremove = "rm(plotterframe, " + plotString + ", " + ggsaveFile
				+ ");detach(\"package:ggplot2\", unload=FALSE);";
		if (animate) {
			ggremove = ggremove + "detach(\"package:gganimate\", unload=FALSE);";
		}

		// run the ggplotter command
		String plotOutput;
		String plotImage;
		try {
			plotOutput = rJavaTranslator.runRAndReturnOutput(ggplotter.toString());
			plotImage = takePlotImage(ggsaveFile + "." + format);
		} finally {
			// remove the variables and detach the libraries, also when the plot fails
			try {
				rJavaTranslator.runRAndReturnOutput(ggremove);
			} catch (RuntimeException e) {
				logger.warn("Could not clean up the variables of the ggplot in R", e);
			}
		}
		if (plotImage.isEmpty()) {
			throw new IllegalArgumentException("R did not save the plot. Output of R: " + plotOutput);
		}

		ConstantDataTask cdt = new ConstantDataTask();
		// need to do all the sets
		cdt.setFormat("TABLE");
		cdt.setTaskOptions(task.getTaskOptions());
		cdt.setHeaderInfo(task.getHeaderInfo());
		cdt.setSortInfo(task.getSortInfo());
		cdt.setId(task.getId());
		Map<String, Object> formatMap = new Hashtable<String, Object>();
		formatMap.put("type", "TABLE");
		cdt.setFormatMap(formatMap);

		Map<String, Object> outputMap = new HashMap<String, Object>();

		if (animate) {
			ggplotCommand = ggplotCommand + " + animate";
		}

		ggplotCommand = ggplotCommand.replace("\"", "\\\"");

		outputMap.put("headers", new String[] {});
		outputMap.put("rawHeaders", new String[] {});
		outputMap.put("values", new String[] { plotImage });
		outputMap.put("ggplot", ggplotCommand);
		outputMap.put("format", format);

		// set the output so it can give it
		cdt.setOutputData(outputMap);

		return new NounMetadata(cdt, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA,
				PixelOperationType.FILE);
	}

	// keeping these methods for now.. I am not sure I require them

	@Override
	protected void buildTask() throws Exception {
		// if the task was already passed in
		// we do not need to optimize/recreate the iterator
		if (this.task.isOptimized()) {
			this.task.optimizeQuery(this.limit);
		}
	}

	@Override
	public List<NounMetadata> getOutputs() {
		List<NounMetadata> outputs = super.getOutputs();
		if (outputs != null && !outputs.isEmpty()) {
			return outputs;
		}

		outputs = new Vector<NounMetadata>();
		NounMetadata output = new NounMetadata(this.signature, PixelDataType.FORMATTED_DATA_SET,
				PixelOperationType.TASK_DATA);
		outputs.add(output);
		return outputs;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Draws a ggplot2 chart in R from the data of the incoming task and returns it as an embedded image. The ggplot expression refers to the data as plotterframe, and a + animate step makes an animated GIF with gganimate.");
	}
}
