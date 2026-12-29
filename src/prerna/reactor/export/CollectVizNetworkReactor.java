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

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.ReactorDefinition;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.reactor.task.TaskBuilderReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.util.Utility;

public class CollectVizNetworkReactor extends TaskBuilderReactor {

	private static final Logger classLogger = LogManager.getLogger(CollectVizNetworkReactor.class);

	/**
	 * This class is responsible for collecting data from a task and returning it
	 */

	private int limit = 0;
	private static final String VIZ_NETWORK = "vizNetwork";

	public CollectVizNetworkReactor() {
		this.keysToGet = new String[] { VIZ_NETWORK };
	}

	public NounMetadata execute() {
		organizeKeys();

		AbstractRJavaTranslator rJavaTranslator = this.insight
				.getRJavaTranslator(this.getLogger(this.getClass().getName()));
		rJavaTranslator.startR();
		rJavaTranslator.checkPackages(new String[] { "igraph", "visNetwork", "htmlwidgets" });

		// TODO: come back to how we handle custom selectors....

		this.task = getTask();
//		if(task instanceof BasicIteratorTask) {
//			SelectQueryStruct qs = ((BasicIteratorTask) task).getQueryStruct();
//			ITableDataFrame thisFrame = qs.getFrame();
//		}

		// we gotta generate the script
		// that wraps around the input being provided
		// which assumes that it will fit into the visNetwork method for generating the
		// file
		String visNetworkCommand = this.keyValue.get(this.keysToGet[0]);

		String filePath = this.insight.getInsightFolder().replace("\\", "/");
		if (!filePath.endsWith("/")) {
			filePath += "/";
		}
		// if the folder doesn't exist yet - make it
		File filePathF = new File(filePath);
		if (!filePathF.exists() || !filePathF.isDirectory()) {
			filePathF.mkdirs();
		}
		String randomHtmlFile = "visNetwork_" + Utility.getRandomString(6) + ".html";
		// escape any quotes in the path - in case someone names things badly
		filePath = filePath.replace("\"", "\\\"");

		StringBuilder builder = new StringBuilder();
		builder.append("library('igraph');library('visNetwork');library('htmlwidgets');library('withr');");
		String randomGraphVar = "myGraph_" + Utility.getRandomString(6);
		builder.append(randomGraphVar).append(" <- visIgraph(").append(visNetworkCommand).append(");");
		builder.append("with_dir(\"").append(filePath).append("\", saveWidget(").append(randomGraphVar)
				.append(", file=\"").append(randomHtmlFile).append("\"));");
		rJavaTranslator.executeEmptyR(builder.toString());

		filePath += randomHtmlFile;
		// update the File object to full file path
		filePathF = new File(filePath);
		// make sure this worked - html file should exist
		if (!filePathF.exists() || !filePathF.isFile()) {
			throw new IllegalArgumentException("Error occurred generating the network visualization. "
					+ "Please check your variable input for the igraph being used");
		}

		ConstantDataTask cdt = new ConstantDataTask();
		// TaskOptions options = new TaskOptions(optionMap);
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
		outputMap.put("headers", new String[] {});
		outputMap.put("rawHeaders", new String[] {});
		try {
			outputMap.put("values", new String[] { FileUtils.readFileToString(filePathF, StandardCharsets.UTF_8) });
		} catch (IOException e) {
			classLogger.error("Failed to read the network visualization from {}", filePathF, e);
			throw new IllegalArgumentException(
					"Error occurred reading the html file with full message: " + e.getMessage(), e);
		}
		outputMap.put("visNetwork", visNetworkCommand);
		outputMap.put("format", "html");
		// set the output so it can give it
		cdt.setOutputData(outputMap);

		// delete the pivot later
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
		if (outputs != null && !outputs.isEmpty())
			return outputs;

		outputs = new Vector<NounMetadata>();
		NounMetadata output = new NounMetadata(this.signature, PixelDataType.FORMATTED_DATA_SET,
				PixelOperationType.TASK_DATA);
		outputs.add(output);
		return outputs;
	}

	///////////////////////// KEYS /////////////////////////////////////

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Builds an interactive network visualization in R by passing the vizNetwork expression, which must give an igraph graph, to visIgraph, and returns the page as HTML.")
				.key(VIZ_NETWORK, "The syntax to execute the vis network and store the visualization as a html");
	}

}
