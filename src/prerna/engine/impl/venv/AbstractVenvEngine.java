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
package prerna.engine.impl.venv;

import java.io.File;
import java.io.IOException;
import java.util.Properties;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IEngine;
import prerna.engine.api.IVenvEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.io.connector.secrets.SecretsUtility;
import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.UploadUtilities;
import prerna.util.Utility;

public abstract class AbstractVenvEngine implements IVenvEngine {

	private static final Logger classLogger = LogManager.getLogger(AbstractVenvEngine.class);

	protected String engineId = null;
	protected String engineName = null;

	protected CaseInsensitiveProperties smssProp = null;
	protected String smssFilePath = null;

	@Override
	public void open(String smssFilePath) throws Exception {
		setSmssFilePath(smssFilePath);
		this.open(new CaseInsensitiveProperties(Utility.loadProperties(smssFilePath)));
	}

	/**
	 * Opens this engine with the given settings. They are made case-insensitive and
	 * become the engine's own before {@link #openEngine} receives them.
	 *
	 * @param smssProp the settings
	 * @throws Exception if the engine cannot be opened
	 */
	@Override
	public void open(Properties smssProp) throws Exception {
		openEngine(wrapAndSet(smssProp));
	}

	/**
	 * Sets the engine's settings and returns them, so the argument of
	 * {@link #openEngine} and the engine's own settings are one object.
	 *
	 * @param smssProp the settings as they were passed in
	 * @return the engine's settings
	 */
	private CaseInsensitiveProperties wrapAndSet(Properties smssProp) {
		setSmssProp(smssProp);
		return this.smssProp;
	}

	/**
	 * Does the work of opening this engine. An engine with steps of its own
	 * overrides this, and calls it on its parent first.
	 *
	 * @param smssProp the engine's settings, the same object as the one it holds
	 * @throws Exception if the engine cannot be opened
	 */
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		this.engineId = smssProp.getProperty(Constants.ENGINE);
		this.engineName = smssProp.getProperty(Constants.ENGINE_ALIAS);
		this.smssProp.putAll(SecretsUtility.getEngineSettings(getCatalogType(), this.engineId, this.engineName));
		SecretRedactor.recordSecrets(this.engineId, this.smssProp);
	}

	@Override
	public void setEngineId(String engineId) {
		this.engineId = engineId;
	}

	@Override
	public String getEngineId() {
		return this.engineId;
	}

	@Override
	public void setEngineName(String engineName) {
		this.engineName = engineName;
	}

	@Override
	public String getEngineName() {
		return this.engineName;
	}

	@Override
	public void setSmssFilePath(String smssFilePath) {
		this.smssFilePath = smssFilePath;
	}

	@Override
	public String getSmssFilePath() {
		return this.smssFilePath;
	}

	@Override
	public void setSmssProp(Properties smssProp) {
		this.smssProp = CaseInsensitiveProperties.of(smssProp);
	}

	@Override
	public Properties getSmssProp() {
		return this.smssProp;
	}

	@Override
	public Properties getOrigSmssProp() {
		return this.smssProp;
	}

	@Override
	public IEngine.CATALOG_TYPE getCatalogType() {
		return IEngine.CATALOG_TYPE.VENV;
	}

	@Override
	public String getCatalogSubType(Properties smssProp) {
		return this.getVenvType().toString();
	}

	@Override
	public void delete() {
		classLogger.debug("Delete model engine " + SmssUtilities.getUniqueName(this.engineName, this.engineId));
		try {
			this.close();
		} catch (IOException e) {
			classLogger.error("Failed to close venv engine {} during delete",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
		}

		File engineFolder = new File(
				EngineUtility.getSpecificEngineBaseFolder(getCatalogType(), this.engineId, this.engineName));
		if (engineFolder.exists()) {
			classLogger.info("Delete model engine folder " + engineFolder);
			try {
				FileUtils.deleteDirectory(engineFolder);
			} catch (IOException e) {
				classLogger.error("Failed to delete venv engine folder {}", engineFolder, e);
			}
		} else {
			classLogger.info("Model engine folder " + engineFolder + " does not exist");
		}

		classLogger.info("Deleting model engine smss " + this.smssFilePath);
		File smssFile = new File(this.smssFilePath);
		try {
			FileUtils.forceDelete(smssFile);
		} catch (IOException e) {
			classLogger.error("Failed to delete venv engine smss {}", smssFile, e);
		}

		// remove from DIHelper
		UploadUtilities.removeEngineFromDIHelper(this.engineId);
	}

	@Override
	public boolean holdsFileLocks() {
		// TODO Auto-generated method stub
		return false;
	}

	@Override
	public void close() throws IOException {
		// TODO Auto-generated method stub

	}

	@Override
	public boolean isBasic() {
		return false;
	}

	@Override
	public void setBasic(boolean isBasic) {
		// always false
	}

	@Override
	public boolean isMCPEnabled() {
		return false;
	}

	@Override
	public boolean keepInputOutput() {
		return false;
	}

	@Override
	public Logger getEngineLogger(String loggerName) {
		return null;
	}

	@Override
	public void setDisplayName(String displayName) {
		// no display name for engine

	}

	@Override
	public String getDisplayName() {
		return getEngineName();
	}

}
