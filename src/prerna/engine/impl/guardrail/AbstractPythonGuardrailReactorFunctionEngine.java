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
package prerna.engine.impl.guardrail;

import java.io.File;
import java.io.IOException;
import java.time.Duration;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.ds.py.PyTranslator;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssUtilities;
import prerna.om.ClientProcessWrapper;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Settings;
import prerna.util.Utility;
import prerna.util.sandbox.EngineSandbox;

/**
 * Base class for guardrail engines that are backed by a local python process.
 * Handles the shared lifecycle of standing up (and reconnecting to) the python
 * server and running the model startup script. Concrete engines only need to
 * provide the python startup script via {@link #getStartupScript()}.
 */
public abstract class AbstractPythonGuardrailReactorFunctionEngine extends AbstractGuardrailReactorFunctionEngine {

	private static final Logger classLogger = LogManager.getLogger(AbstractPythonGuardrailReactorFunctionEngine.class);

	/** The settings file key for how many seconds a check waits for python. */
	public static final String TIMEOUT_SECONDS_KEY = "TIMEOUT_SECONDS";
	/**
	 * The settings file key for the reason a call gets when its check times out.
	 */
	public static final String TIMEOUT_MESSAGE_KEY = "TIMEOUT_MESSAGE";
	private static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(15);
	private static final String DEFAULT_TIMEOUT_MESSAGE = "The guardrail did not respond in time, so the request was blocked.";

	protected String engineDirectoryPath = null;
	protected File cacheFolder;
	protected final ClientProcessWrapper cpw = new ClientProcessWrapper();
	protected PyTranslator pyTranslator = null;
	/** The jail of the running python process, or null when it has none. */
	protected volatile EngineSandbox sandbox = null;
	/** How long a check waits for python before the guarded call is blocked. */
	protected Duration timeout = DEFAULT_TIMEOUT;
	/** The reason the guarded call gets when a check times out. */
	protected String timeoutMessage = DEFAULT_TIMEOUT_MESSAGE;

	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		super.openEngine(smssProp);

		this.engineDirectoryPath = EngineUtility.getSpecificEngineAssetsFolder(this.getCatalogType(),
				this.getEngineId(), this.getEngineName());
		this.engineDirectoryPath = this.engineDirectoryPath.replace("\\", "/");
		this.cacheFolder = new File(this.engineDirectoryPath + "/py");

		String timeoutSeconds = this.smssProp.getProperty(TIMEOUT_SECONDS_KEY);
		if (timeoutSeconds != null && !(timeoutSeconds = timeoutSeconds.trim()).isEmpty()) {
			long seconds = -1;
			try {
				seconds = Long.parseLong(timeoutSeconds);
			} catch (NumberFormatException e) {
				seconds = -1;
			}
			if (seconds > 0) {
				this.timeout = Duration.ofSeconds(seconds);
			} else {
				classLogger.warn("Ignoring invalid {} value '{}' for guardrail {}; waiting {} seconds",
						TIMEOUT_SECONDS_KEY, timeoutSeconds, getEngineId(), DEFAULT_TIMEOUT.toSeconds());
			}
		}
		String message = this.smssProp.getProperty(TIMEOUT_MESSAGE_KEY);
		if (message != null && !(message = message.trim()).isEmpty()) {
			this.timeoutMessage = message;
		}
	}

	/**
	 * The python startup script that imports and initializes the model backing this
	 * guardrail engine. This is run once against the python server when it is first
	 * stood up.
	 *
	 * @return the python command(s) to initialize the guardrail model
	 */
	protected abstract String getStartupScript();

	protected void checkSocketStatus() {
		this.cpw.getOrStartSocketClient(() -> startServer(-1));
	}

	/**
	 * Starts the python process for this guardrail and runs its startup script.
	 * Called through {@link ClientProcessWrapper#getOrStartSocketClient(Runnable)},
	 * which holds the wrapper's create lock, when the process is not running.
	 *
	 * @param port the port to connect on; negative to auto-allocate, or to attach
	 *             to the smss FORCE_PORT when it is set
	 */
	protected void startServer(int port) {
		// spin the server
		// start the client
		// get the startup command and parameters - at some point we need a better way
		// than the command

		// execute all the basic commands
		if (!this.cacheFolder.exists()) {
			this.cacheFolder.mkdirs();
		}

		String timeout = "30";
		if (this.smssProp.containsKey(Constants.IDLE_TIMEOUT)) {
			timeout = this.smssProp.getProperty(Constants.IDLE_TIMEOUT);
		}

		boolean debug = false;
		// pull the relevant values from the smss
		String forcePort = this.smssProp.getProperty(Settings.FORCE_PORT);
		String loggerLevel = this.smssProp.getProperty(Settings.LOGGER_LEVEL, "WARNING");
		String venvEngineId = this.smssProp.getProperty(Constants.VIRTUAL_ENV_ENGINE, null);
		String venvPath = venvEngineId != null ? Utility.getVenvEngine(venvEngineId).pathToExecutable() : null;

		if (port < 0) {
			// port has not been forced
			if (forcePort != null && !(forcePort = forcePort.trim()).isEmpty()) {
				try {
					port = Integer.parseInt(forcePort);
					debug = true;
				} catch (NumberFormatException e) {
					classLogger.warn("Function engine {} has an invalid FORCE_PORT value",
							SmssUtilities.getUniqueName(this.engineName, this.engineId));
				}
			}
		}

		String serverDirectory = this.cacheFolder.getAbsolutePath();
		boolean nativePyServer = true;
		try {
			this.cpw.setEngineOwned(true);
			closeSandbox();
			// a process that is attached to was started by someone else
			this.sandbox = debug ? null
					: EngineSandbox.create(this.getEngineId(), this.engineDirectoryPath, venvPath);
			this.cpw.createProcessAndClient(nativePyServer, this.sandbox == null ? null : this.sandbox.helper(), port,
					venvPath, serverDirectory, debug, timeout, loggerLevel);
		} catch (Exception e) {
			classLogger.error("Unable to connect to python server for guardrail engine: {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			throw new IllegalArgumentException("Unable to connect to server for local python function engine.");
		}

		// create the py translator
		Insight processInsight = new Insight();
		InsightStore.getInstance().put(processInsight);
		this.pyTranslator = new PyTranslator(this.cpw.getSocketClient(), processInsight);

		try {
			String execCommand = getStartupScript();

			this.pyTranslator.runScriptNoCancelTrace(execCommand);

			// for debugging...
			classLogger.info("Initializing '{}' python process with commands >>> {}",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), execCommand);
		} catch (Exception e) {
			classLogger.error("Started python process for guardrail engine '{}' but the start script failed",
					SmssUtilities.getUniqueName(this.engineName, this.engineId), e);
			this.cpw.shutdown(false);
			throw e;
		}
	}

	/** Deletes the jail of a python process that is gone. */
	private void closeSandbox() {
		EngineSandbox last = this.sandbox;
		this.sandbox = null;
		if (last != null) {
			last.close();
		}
	}

	/**
	 * Stops the python process this guardrail started, so an instance opened again
	 * starts its own and runs the current python files. The process's folder is
	 * kept: it is the engine's {@code py} folder, which the startup script puts on
	 * the python path for the guardrail's own modules.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		this.cpw.shutdown(false);
		closeSandbox();
	}

}
