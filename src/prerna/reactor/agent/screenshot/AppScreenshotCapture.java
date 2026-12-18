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
package prerna.reactor.agent.screenshot;

import java.util.ArrayList;
import java.util.List;

/** Everything one capture found: the image bytes and the text diagnostics. */
public final class AppScreenshotCapture {

	/** The page's final address, without query or fragment. */
	public String url = "";
	public int httpStatus;
	public String title = "";
	public String viewportLabel = "desktop";
	public int viewportWidth;
	public int viewportHeight;

	/** The image as saved: format, size and bytes. */
	public byte[] imageBytes = new byte[0];
	public boolean png;
	public int imageWidth;
	public int imageHeight;

	public boolean blank;
	public boolean truncated;
	public int pageHeight;
	public boolean waitForTimedOut;
	public String visibleText = "";

	public int consoleErrors;
	public int consoleWarnings;
	/** The first console entries, already formatted. */
	public final List<String> console = new ArrayList<>();
	public int failedRequestTotal;
	public final List<String> failedRequests = new ArrayList<>();
	public int blockedTotal;
	public final List<String> blocked = new ArrayList<>();

	public long capturedAtMs;
	public long durationMs;
}
