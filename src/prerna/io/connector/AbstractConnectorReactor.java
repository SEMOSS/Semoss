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
package prerna.io.connector;

import prerna.auth.AuthProvider;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Checks the user's login to the reactor's provider before validating inputs or
 * calling the provider.
 */
public abstract class AbstractConnectorReactor extends AbstractReactor {

	/**
	 * @return the provider the user has to be signed in to
	 */
	protected abstract AuthProvider getAuthProvider();

	/**
	 * Runs the reactor after the provider login has been checked.
	 *
	 * @return what the reactor answers with
	 */
	protected abstract NounMetadata executeAuthenticated();

	/** Whether this read-only operation can use an explicitly configured local source. */
	protected boolean useLocalSource() {
		return false;
	}

	@Override
	public final NounMetadata execute() {
		if (useLocalSource()) {
			requireUser();
		} else {
			requireLogin(getAuthProvider());
		}
		return executeAuthenticated();
	}
}
