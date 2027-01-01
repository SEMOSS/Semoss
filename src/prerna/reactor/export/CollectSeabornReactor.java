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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.Insight;
import prerna.query.interpreters.PandasInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.transform.QSAliasToPhysicalConverter;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.frame.convert.ConvertReactor;
import prerna.reactor.task.TaskBuilderReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.sablecc2.om.task.ConstantDataTask;
import prerna.util.Utility;
import prerna.util.sandbox.SandboxPaths;

/**
 * Draws a seaborn chart in Python from the data of a task and returns it as an
 * embedded image. A frame that is not in Python is converted to a Python frame
 * first. The data is {@code plotterframe} in the plot expression.
 */
public class CollectSeabornReactor extends TaskBuilderReactor {

	// an example of a plot expression
	// sns.relplot(data=plotterframe, x='height', y='weight', kind='scatter')

	private int limit = 0;

	public CollectSeabornReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.SPLOT.getKey(), ReactorKeysEnum.FORMAT.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		PyTranslator pyt = this.insight.getPyTranslator();

		// a space before the first word would be an indent in Python
		String command = keyValue.get(keysToGet[0]).strip();
		String format = "png";
		if (keyValue.containsKey(keysToGet[1])) {
			format = keyValue.get(keysToGet[1]);
		}

		this.task = getTask();
		if (!(task instanceof BasicIteratorTask)) {
			throw new IllegalArgumentException("A seaborn plot needs a task that reads its data from a frame");
		}

		// I need to get the basic iterator and then get types from there
		// this is typically what we do on seaborn

		// import seaborn as sns
		// daplot = <Whatever the user enters>
		// daplot.savefig(location)
		// del daplot
		// del plotterframe
		// return output

		SelectQueryStruct qs = ((BasicIteratorTask) task).getQueryStruct();
		ITableDataFrame thisFrame = qs.getFrame();
		String type = thisFrame.getFrameType().getTypeAsString();

		// need to also check if it is already there
		// obviously the issue of synchronization comes but for now

		if (!type.equalsIgnoreCase("py")) {
			ConvertReactor cr = new ConvertReactor();
			GenRowStruct grs = new GenRowStruct();
			grs.add(new NounMetadata(thisFrame, PixelDataType.FRAME));
			this.getNounStore().addNoun(ReactorKeysEnum.FRAME.getKey(), grs);
			grs = new GenRowStruct();
			grs.add(new NounMetadata("PY", PixelDataType.CONST_STRING));
			this.getNounStore().addNoun(ReactorKeysEnum.FRAME_TYPE.getKey(), grs);
			grs = new GenRowStruct();
			grs.add(new NounMetadata(thisFrame.getName(), PixelDataType.CONST_STRING));
			this.getNounStore().addNoun(ReactorKeysEnum.ALIAS.getKey(), grs);
			cr.setNounStore(getNounStore());
			cr.setInsight(this.insight);
			cr.execute();

			// need replace to the frame back
			insight.getVarStore().put(Insight.CUR_FRAME_KEY, new NounMetadata(thisFrame, PixelDataType.FRAME));
		}

		qs.getRelations().clear();
		qs = QSAliasToPhysicalConverter.getPhysicalQs(qs, thisFrame.getMetaData());
		PandasInterpreter interp = new PandasInterpreter();
		interp.setDataTableName(thisFrame.getName(), thisFrame.getName() + "w" + ".cache['data']");
		interp.setDataTypeMap(thisFrame.getMetaData().getHeaderToTypeMap());
		interp.setQueryStruct(qs);

		StringBuffer columns = new StringBuffer("columns=[");
		// compose the columns string
		try {
			IRawSelectWrapper taskItearator = (((BasicIteratorTask) (task)).getIterator());
			String[] headers = taskItearator.getHeaders();
			for (int headerIndex = 0; headerIndex < headers.length; headerIndex++) {
				if (headerIndex != 0) {
					columns.append(",");
				}
				columns.append(PyUtils.pyQuote(headers[headerIndex]));
			}
			columns.append("]");
		} catch (SemossPixelException | IllegalArgumentException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalArgumentException("Could not read the data of the seaborn plot", e);
		}
		// the query is an expression such as
		// pd.DataFrame.from_dict(mv.loc[(mv['Genre'].isin(['Family-Animation']))
		// ].iloc[0:][['MovieBudget', 'Genre', 'Nominated',
		// 'RevenueDomestic']].to_dict('split'), orient='index')
		// get the composed string and turn it into a data frame
		String subDataTable = "pd.DataFrame(" + interp.composeQuery() + "['data'], " + columns + ")";

		String assigner = "plotterframe = " + subDataTable;
		// the frame can be named in the expression, with or without spaces around the =
		command = command.replaceAll("\\bdata\\s*=\\s*" + Pattern.quote(thisFrame.getName()) + "\\b",
				"data=plotterframe");

		String ROOT = insight.getInsightFolder();
		ROOT = ROOT.replace("\\", "/");

		// this reactor saves the figure itself and returns it as the task output,
		// so turn off the automatic inline rendering that would otherwise also
		// push a copy of the image onto the console stream
		String disableInlineDisplay = "smss_inline_display(False)";
		String importSeaborn = "import seaborn as sns";
		String importMatPlot = "import matplotlib.pyplot as plt";
		String clearPlot = "plt.clf()";
		String runPlot = command;
		String plotFile = Utility.getRandomString(6) + "." + format;
		String printFile = "print(saveFile)";
		String workerRoot = SandboxPaths.toWorkerPath(insight.getUser(), ROOT, true);
		String saveFileName = "saveFile = '" + workerRoot + "/" + plotFile + "'";
		String savePlot = "plt.savefig(saveFile)";
		// a figure stays in the memory of the Python process until it is closed
		String closePlots = "plt.close('all')";
		String removeFrame = "del(plotterframe)";
		String removeSeaborn = "del(sns)";
		String removeMatPlot = "del(plt)";
		String removeSaveFile = "del(saveFile)";

		pyt.runDirectPy(disableInlineDisplay, importSeaborn, importMatPlot, clearPlot, assigner, saveFileName, runPlot,
				savePlot, closePlots, removeFrame, removeSeaborn, removeMatPlot, printFile, removeSaveFile);

		String plotImage = takePlotImage(plotFile);
		if (plotImage.isEmpty()) {
			throw new IllegalArgumentException("Python did not save the seaborn plot. Check the plot expression");
		}

		ConstantDataTask cdt = new ConstantDataTask();

		Map<String, Object> outputMap = new HashMap<String, Object>();

		cdt.setFormat("TABLE");
		cdt.setTaskOptions(task.getTaskOptions());
		cdt.setHeaderInfo(task.getHeaderInfo());
		cdt.setSortInfo(task.getSortInfo());
		cdt.setId(task.getId());
		Map<String, Object> formatMap = new Hashtable<String, Object>();
		formatMap.put("type", "TABLE");
		cdt.setFormatMap(formatMap);

		outputMap.put("headers", new String[] {});
		outputMap.put("rawHeaders", new String[] {});
		outputMap.put("values", new String[] { plotImage });
		outputMap.put("splot", command);
		outputMap.put("format", format);

		cdt.setOutputData(outputMap);

		return new NounMetadata(cdt, PixelDataType.FORMATTED_DATA_SET, PixelOperationType.TASK_DATA,
				PixelOperationType.FILE);
	}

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

		outputs = new ArrayList<NounMetadata>();
		NounMetadata output = new NounMetadata(this.signature, PixelDataType.FORMATTED_DATA_SET,
				PixelOperationType.TASK_DATA);
		outputs.add(output);
		return outputs;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Draws a seaborn chart in Python from the data of the incoming task and returns it as an embedded image, PNG by default. The plot expression refers to the data as plotterframe, and data=<frame name> is rewritten to it.");
	}
}
