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
package prerna.engine.impl.model.desktop;

import prerna.util.ValueUtils;

/**
 * One client that answers steps from a person's own computer: a program or a
 * page there that is signed in to SEMOSS, takes a step and has claude, codex or
 * Ollama answer it. A person can have several clients open in one session, and
 * each step is answered by one of them.
 *
 * @param session  the session the client is signed in with
 * @param clientId the id the client made up for itself when it opened
 */
public record DesktopClient(DesktopSession session, String clientId) {

	private static final int MAX_ID_LENGTH = 100;

	public DesktopClient {
		clientId = ValueUtils.requireNonBlank(clientId, "The clientId is required");
		if (clientId.length() > MAX_ID_LENGTH) {
			throw new IllegalArgumentException("The clientId is longer than " + MAX_ID_LENGTH + " characters");
		}
	}
}
