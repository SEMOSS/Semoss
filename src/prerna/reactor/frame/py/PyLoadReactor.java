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
package prerna.reactor.frame.py;

import java.io.File;

import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.sandbox.SandboxPaths;

/**
 * Loads a python file of a space into the user's python process and sets it as
 * a variable named like the file, without the extension py. That name must be
 * one python accepts for a variable.
 */
public class PyLoadReactor extends AbstractReactor {

	public PyLoadReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		this.organizeKeys();
		String space = this.keyValue.get(this.keysToGet[1]);
		File file = getSpaceFile(this.keyValue.get(this.keysToGet[0]), space, false);
		String path = file.getPath().replace("\\", "/");
		String name = file.getName();
		if (name.endsWith(".py")) {
			name = name.substring(0, name.length() - ".py".length());
		}
		if (!PyUtils.isValidPythonVariableName(name)) {
			throw new IllegalArgumentException("The file " + file.getName()
					+ " cannot be loaded, since its name without .py is not a valid python variable name");
		}

		PyTranslator pyt = this.insight.getPyTranslator();

		String workerPath = SandboxPaths.toWorkerPath(this.insight.getUser(), path, true);
		pyt.runScript(name + " = smssutil.loadScript('smss', " + PyUtils.pyQuote(workerPath) + ")");

		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

}
