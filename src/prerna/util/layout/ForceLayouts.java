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
package prerna.util.layout;

import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.graphstream.ui.layout.Layout;

/**
 * Runs the force layouts the platform's diagrams start from, such as the
 * metamodel page and the catalog dependency map, within a limit on steps and on
 * time, so a large or restless graph cannot keep a request waiting.
 */
public final class ForceLayouts {

	private static final Logger classLogger = LogManager.getLogger(ForceLayouts.class);

	/** How settled the force layout has to be before it stops */
	private static final double LAYOUT_STABILIZATION = 0.9;
	/** The most steps the force layout runs, however unsettled */
	private static final int MAX_LAYOUT_STEPS = 1_000;
	/** The longest the force layout runs, however unsettled */
	private static final long LAYOUT_TIME_LIMIT_MS = 5_000;

	private ForceLayouts() {
	}

	/**
	 * Runs a force layout until it settles, or until it has run
	 * {@value #MAX_LAYOUT_STEPS} steps or {@value #LAYOUT_TIME_LIMIT_MS}
	 * milliseconds. A layout stopped early is still usable, since the boxes it
	 * places are separated afterwards ({@link Rectangles}).
	 *
	 * @param layout the layout the graph sends its nodes and edges to
	 */
	public static void settle(Layout layout) {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LAYOUT_TIME_LIMIT_MS);
		int steps = 0;
		// Each step moves every node once; the run ends when the layout is settled
		// enough, at the step limit or at the time limit, whichever comes first
		while (steps < MAX_LAYOUT_STEPS && layout.getStabilization() < LAYOUT_STABILIZATION) {
			layout.compute();
			steps++;
			if (System.nanoTime() - deadline >= 0) {
				break;
			}
		}
		// A layout that did not settle is still used, and the log says how far it got
		if (layout.getStabilization() < LAYOUT_STABILIZATION) {
			classLogger.info("Stopped a force layout after {} steps, before it settled", steps);
		}
	}
}
