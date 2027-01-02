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
package prerna.reactor.task;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Vector;

import org.apache.logging.log4j.Logger;

import prerna.om.InsightPanel;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.insight.InsightUtility;

public class RefreshPanelTaskReactor extends AbstractReactor {

	private static final String CLASS_NAME = RefreshPanelTaskReactor.class.getName();

	public RefreshPanelTaskReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PANEL.getKey(), ReactorKeysEnum.LIMIT.getKey() };
	}

	@Override
	public NounMetadata execute() {
		Logger logger = getLogger(CLASS_NAME);
		// store the tasks to reset
		List<NounMetadata> taskOutput = new ArrayList<>();
		// get the filters if any
		List<String> panelIds = getIds();
		// get the limit for the new tasks
		Integer limit = getTotalToCollect();
		// store additional messages to send to the user
		List<NounMetadata> additionalMessages = new ArrayList<>();

		Map<String, InsightPanel> insightPanelsMap = this.insight.getInsightPanels();
		for (String panelId : insightPanelsMap.keySet()) {
			if (panelIds == null || panelIds.contains(panelId)) {
				InsightPanel panel = insightPanelsMap.get(panelId);
				// a panel that was never given a view has none
				if (!"visualization".equalsIgnoreCase(panel.getPanelView())) {
					continue;
				}
				Integer panelCollect = limit;
				if (panelCollect == null) {
					panelCollect = panel.getNumCollect();
				}
				// need to account for layers
				// so will loop through the layer maps
				// that we are storing
				InsightUtility.refreshPanelTasks(this.insight, panel, panelCollect, taskOutput, additionalMessages,
						logger);
			}
		}

		NounMetadata noun = new NounMetadata(taskOutput, PixelDataType.TASK_LIST, PixelOperationType.RESET_PANEL_TASKS);
		if (!additionalMessages.isEmpty()) {
			noun.addAllAdditionalReturn(additionalMessages);
		}
		return noun;
	}

	/**
	 * Reads which panels to refresh, from the panel key when it is set and
	 * otherwise from every input in the current row. A panel can be given as the
	 * panel itself or as its id.
	 *
	 * @return the ids of the panels, or null for all of them when none is given
	 */
	private List<String> getIds() {
		List<String> panelIds = null;
		// try the key
		GenRowStruct panelGrs = store.getGenRowStruct(keysToGet[0]);
		if (panelGrs != null && !panelGrs.isEmpty()) {
			int size = panelGrs.size();
			panelIds = new Vector<String>(size);
			for (int i = 0; i < size; i++) {
				NounMetadata noun = panelGrs.getNoun(i);
				if (noun.getNounType() == PixelDataType.PANEL) {
					panelIds.add(((InsightPanel) noun.getValue()).getPanelId());
				} else {
					panelIds.add(noun.getValue().toString());
				}
			}
			return panelIds;
		}

		// direct values
		if (!this.curRow.isEmpty()) {
			int size = curRow.size();
			panelIds = new Vector<String>(size);
			for (int i = 0; i < size; i++) {
				NounMetadata noun = curRow.getNoun(i);
				if (noun.getNounType() == PixelDataType.PANEL) {
					panelIds.add(((InsightPanel) noun.getValue()).getPanelId());
				} else {
					panelIds.add(noun.getValue().toString());
				}
			}
			return panelIds;
		}

		return null;
	}

	/**
	 * Reads how many rows to collect for each panel, from the limit key.
	 *
	 * @return the number of rows, or null when none is given, in which case each
	 *         panel collects its own number
	 */
	private Integer getTotalToCollect() {
		// try the key
		GenRowStruct numGrs = store.getGenRowStruct(keysToGet[1]);
		if (numGrs != null && !numGrs.isEmpty()) {
			return ((Number) numGrs.get(0)).intValue();
		}

		return null;
	}
}
