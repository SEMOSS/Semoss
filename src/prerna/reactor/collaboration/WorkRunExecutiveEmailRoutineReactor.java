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
package prerna.reactor.collaboration;

import java.util.Map;

import prerna.collaboration.WorkExecutiveEmailRoutine;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class WorkRunExecutiveEmailRoutineReactor extends AbstractCollaborationReactor {
	private static final String NOW = "now";
	private static final String MANUAL = "manual";

	public WorkRunExecutiveEmailRoutineReactor() {
		this.keysToGet = new String[] { NOW, MANUAL };
		this.keyRequired = new int[] { 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		getUser();
		if (Boolean.TRUE.equals(getBoolean(NOW))) {
			WorkExecutiveEmailRoutine.runNow(this.insight.getUser());
			return mapResult(Map.of("status", "started"));
		}
		return mapResult(WorkExecutiveEmailRoutine.run(this.insight, Boolean.TRUE.equals(getBoolean(MANUAL))));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Runs the opted-in Executive Email Assistant for the signed-in user without sending mail")
				.key(NOW, key -> key.type(Boolean.class).description("Start a run now on the scheduler"))
				.key(MANUAL, key -> key.type(Boolean.class).description("Set by the scheduler for an off-schedule run"))
				.output(Map.class, "Run status");
	}
}
