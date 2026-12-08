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
package prerna.reactor.apptest;

import java.io.IOException;
import java.util.Map;

import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class ListAppTestRecordingsReactor extends AbstractAppTestReactor {
	public ListAppTestRecordingsReactor() {
		this.keysToGet = new String[] { "project" };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String target = targetProject();
		try {
			Map<String,Object> result = new java.util.LinkedHashMap<>(AppTestRecordings.discover(AppTestRecordings.folder(target)));
            result.put("target", target);
            result.put("browserEngine", AppTestBrowserPolicy.usesTinyBrowser() ? "TINYBROWSER" : "CHROMIUM");
            result.put("testDatabaseEnabled", Boolean.TRUE.equals(AppTestEnvironment.configuration(target).get("enabled")));
			return new NounMetadata(result,
					PixelDataType.MAP, PixelOperationType.OPERATION);
		} catch (IOException e) {
			throw new IllegalArgumentException("Unable to read app test recordings: " + e.getMessage(), e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("List only saved regression recording ids, names and descriptions for an explicit app; use GetAppTestRecording to read one definition. Requires app edit access.")
				.key("project", "Required target app project id")
				.output(Map.class, "Explicit target app, configured browserEngine and recordings containing only id, name and description; no steps or values; invalid lists filenames and validation reasons without hiding valid tests");
	}
}
