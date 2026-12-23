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

import org.javatuples.Pair;

import prerna.auth.User;
import prerna.util.ValueUtils;

/**
 * The signed in session a model call was started from. Only that session is
 * offered the call's step, so work a person starts in one place is not answered
 * by another place they are signed in.
 *
 * @param sessionId the HTTP session's id
 * @param userId    the id of the person signed in
 * @param userType  their login type
 */
public record DesktopSession(String sessionId, String userId, String userType) {

	/**
	 * Names the session of a signed in person.
	 *
	 * @param sessionId the HTTP session's id
	 * @param user      the person signed in to it
	 * @return the session
	 * @throws IllegalArgumentException when there is no session or nobody is signed
	 *                                  in
	 */
	public static DesktopSession of(String sessionId, User user) {
		String id = ValueUtils.requireNonBlank(sessionId, "A signed in session is required");
		Pair<String, String> person = User.getPrimaryUserIdAndTypePair(user);
		// With the person in it, a session that someone else signs in to is not equal
		// to the earlier one, and does not see its steps
		return new DesktopSession(id, person.getValue0(), person.getValue1());
	}
}
