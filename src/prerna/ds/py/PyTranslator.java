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
package prerna.ds.py;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.logging.log4j.ThreadContext;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.tcp.PayloadStruct;
import prerna.tcp.client.SocketClient;
import prerna.util.AssetUtility;
import prerna.util.EngineUtility;
import prerna.util.SymlinkHelper;
import prerna.util.sandbox.ISandbox;
import prerna.util.sandbox.SandboxSettings;
import prerna.util.sandbox.SandboxTransporter;

public class PyTranslator {

	static Map<String, SemossDataType> pyS = new HashMap<String, SemossDataType>();
	static {
		pyS.put("object", SemossDataType.STRING);
		// pandas 3 reports string columns as "str" ("string" is the opt-in pd.NA
		// variant)
		pyS.put("str", SemossDataType.STRING);
		pyS.put("string", SemossDataType.STRING);
		pyS.put("category", SemossDataType.STRING);
		pyS.put("int64", SemossDataType.INT);
		pyS.put("float64", SemossDataType.DOUBLE);
		pyS.put("bool", SemossDataType.BOOLEAN);
		pyS.put("datetime64", SemossDataType.DATE);
		pyS.put("datetime64[ns]", SemossDataType.TIMESTAMP);
		// pandas 3 keeps the parsed resolution instead of forcing ns ("us" for parsed
		// strings)
		pyS.put("datetime64[us]", SemossDataType.TIMESTAMP);
		pyS.put("datetime64[ms]", SemossDataType.TIMESTAMP);
		pyS.put("datetime64[s]", SemossDataType.TIMESTAMP);
	}

	public static String curEncoding = null;

	private SocketClient sc = null;
	private Insight globalStoreInsight = null;

	/**
	 * @param sc                 the socket client connected to the Python process
	 * @param globalStoreInsight the insight whose globals dict is used as the
	 *                           Python execution namespace
	 */
	public PyTranslator(SocketClient sc, Insight globalStoreInsight) {
		this.sc = sc;
		this.globalStoreInsight = globalStoreInsight;
	}

	public SocketClient getSocketClient() {
		return this.sc;
	}

	public Insight getGlobalStoreInsight() {
		return this.globalStoreInsight;
	}

	public void setSocketClient(SocketClient sc) {
		this.sc = sc;
	}

	public SemossDataType convertDataType(String pDataType) {
		return pyS.get(pDataType);
	}

	/**
	 * 
	 * @return
	 */
	public String getCurEncoding() {
		if (curEncoding == null) {
			curEncoding = (String) transportScript(null, "sys.stdout.encoding", false);
		}
		return curEncoding;
	}

	/**
	 * Get list of Objects from py script
	 * 
	 * @param script
	 * @return
	 */
	public List<Object> getList(String script) {
		return (List<Object>) transportScript(null, script, false);
	}

	/**
	 * Get String[] from py script
	 * 
	 * @param script
	 * @return
	 */
	public List<String> getStringList(String script) {
		List<String> val = (List<String>) transportScript(null, script, false);
		return val;
	}

	/**
	 * Get String[] from py script
	 * 
	 * @param script
	 * @return
	 */
	public String[] getStringArray(String script) {
		List<String> val = getStringList(script);
		String[] retString = new String[val.size()];
		val.toArray(retString);
		return retString;
	}

	/**
	 * Get boolean from py script
	 * 
	 * @param script
	 * @return
	 */
	public boolean getBoolean(String script) {
		Boolean x = (Boolean) transportScript(null, script, false);
		return x.booleanValue();
	}

	/**
	 * Get integer from py script
	 * 
	 * @param script
	 * @return
	 */
	public int getInt(String script) {
		Number x = (Number) transportScript(null, script, false);
		return x.intValue();
	}

	/**
	 * Get Long from py script
	 * 
	 * @param script
	 * @return
	 */
	public Long getLong(String script) {
		Number x = (Number) transportScript(null, script, false);
		return x.longValue();
	}

	/**
	 * Get double from py script
	 * 
	 * @param script
	 * @return
	 */
	public double getDouble(String script) {
		Number x = (Number) transportScript(null, script, false);
		return x.doubleValue();
	}

	/**
	 * Get String from py script
	 * 
	 * @param script
	 * @return
	 */
	public String getString(String script) {
		return (String) transportScript(null, script, false);
	}

	/*
	 * This method is used to get the column names of a frame
	 * 
	 * @param frameName
	 */
	public String[] getColumns(String frameName) {
		String script = "list(" + frameName + ".columns)";
		List<String> colNames = (List<String>) transportScript(null, script, false);
		String[] colNamesArray = new String[colNames.size()];
		colNamesArray = colNames.toArray(colNamesArray);
		return colNamesArray;
	}

	/**
	 * This does not append any variables (ROOT, APP_ROOT, USER_ROOT) with the
	 * execution
	 * 
	 * @param script
	 */
	public void runEmptyPy(String... script) {
		this.transportScript(null, convertArrayToString(script), false);
	}

	/**
	 * Same as {@link #runEmptyPy(String...)} but tells the python server to skip
	 * the per-execution cancel trace (sys.settrace), whose overhead on import-heavy
	 * setup scripts is large. Use this for engine-owned python processes. A
	 * cancelled job still stops at the next chunk it streams.
	 *
	 * @param script
	 */
	public void runEmptyPyNoCancelTrace(String... script) {
		this.transportScript(null, convertArrayToString(script), false, true, null, null);
	}

	/**
	 * This does not append any variables (ROOT, APP_ROOT, USER_ROOT) with the
	 * execution
	 * 
	 * @param script
	 */
	public Object runDirectPy(String... script) {
		return this.transportScript(null, convertArrayToString(script), false);
	}

	/**
	 * Same as {@link #runDirectPy(String...)} but tells the python server to skip
	 * the per-execution cancel trace (sys.settrace). Use this for engine-owned
	 * python processes. A cancelled job still stops at the next chunk it streams.
	 *
	 * @param script
	 * @return
	 */
	public Object runDirectPyNoCancelTrace(String... script) {
		// No execution insight, and the root folders go only as runtime variables.
		// The cancel trace is off, and the socket client's maximum wait applies
		return this.transportScript(null, convertArrayToString(script), false, true, null, null);
	}

	/**
	 * This does not append any variables (ROOT, APP_ROOT, USER_ROOT) with the
	 * execution
	 * 
	 * @param executionInsight If we have a User invoking an engine python process
	 *                         The engine python process has its own unique insight
	 *                         for variable encapsulation However, we need to know
	 *                         from what insight is the user invoking this request
	 *                         So that if the engine is making a call back/reactor
	 *                         request It knows which User invoked for security
	 *                         permissions
	 * @param script
	 * @return
	 */
	public Object runDirectPy(Insight executionInsight, String... script) {
		return this.transportScript(executionInsight, convertArrayToString(script), false);
	}

	/**
	 * Same as {@link #runDirectPy(Insight, String...)} but tells the python server
	 * to skip the per-execution cancel trace (sys.settrace). Use this for
	 * engine-owned python processes. A cancelled job still stops at the next chunk
	 * it streams.
	 *
	 * @param executionInsight the security-context insight; may be null
	 * @param script
	 * @return
	 */
	public Object runDirectPyNoCancelTrace(Insight executionInsight, String... script) {
		// The root folders go only as runtime variables. The cancel trace is off,
		// and the socket client's maximum wait applies
		return this.transportScript(executionInsight, convertArrayToString(script), false, true, null, null);
	}

	/**
	 * Same as {@link #runDirectPyNoCancelTrace(Insight, String...)} but stops
	 * waiting for python after {@code maxWait}, failing with {@code maxWaitMessage}
	 * while python keeps running. Use this where a caller must not wait for the
	 * socket client's maximum wait, such as a guardrail screening a request.
	 *
	 * @param executionInsight the security-context insight; may be null
	 * @param maxWait          how long to wait for python to answer
	 * @param maxWaitMessage   the error the caller gets when python does not answer
	 *                         in time
	 * @param script           the python to run
	 * @return what the script returned
	 */
	public Object runDirectPyNoCancelTrace(Insight executionInsight, Duration maxWait, String maxWaitMessage,
			String... script) {
		// The root folders go only as runtime variables. The cancel trace is off,
		// and a reply that takes longer than maxWait fails with maxWaitMessage
		return this.transportScript(executionInsight, convertArrayToString(script), false, true, maxWait,
				maxWaitMessage);
	}

	/**
	 * This will append ROOT, APP_ROOT, USER_ROOT variables to the execution
	 * 
	 * @param script
	 * @return
	 */
	public Object runScript(String... script) {
		return this.transportScript(null, convertArrayToString(script), true);
	}

	/**
	 * Same as {@link #runScript(String...)} but tells the python server to skip the
	 * per-execution cancel trace (sys.settrace). Use this for engine-owned python
	 * processes. A cancelled job still stops at the next chunk it streams.
	 *
	 * @param script
	 * @return
	 */
	public Object runScriptNoCancelTrace(String... script) {
		return this.transportScript(null, convertArrayToString(script), true, true, null, null);
	}

	/**
	 * This will append ROOT, APP_ROOT, USER_ROOT variables to the execution
	 * 
	 * @param executionInsight If we have a User invoking an engine python process
	 *                         The engine python process has its own unique insight
	 *                         for variable encapsulation However, we need to know
	 *                         from what insight is the user invoking this request
	 *                         So that if the engine is making a call back/reactor
	 *                         request It knows which User invoked for security
	 *                         permissions
	 * @param script
	 * @return
	 */
	public Object runScript(Insight executionInsight, String... script) {
		return this.transportScript(executionInsight, convertArrayToString(script), false);
	}

	/**
	 * Same as {@link #runScript(Insight, String...)} but tells the python server to
	 * skip the per-execution cancel trace (sys.settrace). Use this for engine-owned
	 * python processes. A cancelled job still stops at the next chunk it streams.
	 *
	 * @param executionInsight the security-context insight; may be null
	 * @param script
	 * @return
	 */
	public Object runScriptNoCancelTrace(Insight executionInsight, String... script) {
		return this.transportScript(executionInsight, convertArrayToString(script), false, true, null, null);
	}

	/**
	 * Executes a Python script with explicitly supplied asset paths, bypassing the
	 * shared Insight context fields ({@code contextProjectId} /
	 * {@code contextProjectName}).
	 * <p>
	 * Use this instead of {@link #runScript} whenever the calling code already
	 * knows the target engine's assets folder and must not race with other threads
	 * that may concurrently call {@code insight.setContext()}. The supplied
	 * {@code assetsDir} is used to set {@code APP_ROOT} for the execution; all
	 * paths are forwarded to the Python process via
	 * {@code PayloadStruct.asset_paths} so that the per-project module isolation in
	 * {@code _asset_aware_import} picks them up correctly.
	 *
	 * @param executionInsight     the insight whose security context governs this
	 *                             call; may differ from the translator's
	 *                             {@code globalStoreInsight} when an engine invokes
	 *                             Python on behalf of a user
	 * @param script               the Python code to execute
	 * @param assetsDir            the engine assets root folder (becomes
	 *                             {@code APP_ROOT})
	 * @param additionalAssetsDirs extra paths appended to {@code asset_paths} (e.g.
	 *                             the {@code /py} sub-folder); may be null
	 * @return the value of the last expression evaluated, or an empty string if the
	 *         script produces no evaluable expression
	 */
	public Object runScriptWithExplicitAssetPaths(Insight executionInsight, String script, String assetsDir,
			String[] additionalAssetsDirs) {
		final String ROOT = executionInsight.getInsightFolder().replace('\\', '/');
		final String APP_ROOT = assetsDir.replace('\\', '/');
		String userRootTmp = null;
		try {
			userRootTmp = AssetUtility.getRootFolderPath(executionInsight, AssetUtility.USER_SPACE_KEY, false)
					.replace('\\', '/');
		} catch (Exception e) {
			// best effort; keep null
		}
		final String USER_ROOT = userRootTmp;

		refreshSandboxFromHost(executionInsight);
		final String RESOLVED_ROOT = resolveForSandbox(executionInsight, ROOT, true);
		final String RESOLVED_APP_ROOT = resolveForSandbox(executionInsight, APP_ROOT, false);
		final String RESOLVED_USER_ROOT = resolveForSandbox(executionInsight, USER_ROOT, false);

		// get runtime vars
		Map<String, Object> runtimeVars = new HashMap<>();
		runtimeVars.put("ROOT", RESOLVED_ROOT);
		runtimeVars.put("APP_ROOT", RESOLVED_APP_ROOT);
		if (RESOLVED_USER_ROOT != null) {
			runtimeVars.put("USER_ROOT", RESOLVED_USER_ROOT);
		}

		// get paths
		int numAssetsDir = 1 + (additionalAssetsDirs == null ? 0 : additionalAssetsDirs.length);
		String[] finalAssetsDir = new String[numAssetsDir];
		finalAssetsDir[0] = RESOLVED_APP_ROOT;
		if (additionalAssetsDirs != null) {
			for (int i = 0; i < additionalAssetsDirs.length; i++) {
				finalAssetsDir[i + 1] = resolveForSandbox(executionInsight, additionalAssetsDirs[i].replace('\\', '/'),
						false);
			}
		}

		// execute
		Object output = transportScriptWithExplicitPaths(executionInsight, script, finalAssetsDir, runtimeVars, false);
		// try to perform some cleanup
		if (output instanceof String) {
			String strOutput = (String) output;
			strOutput = replacePathToken(strOutput, RESOLVED_ROOT, ROOT, "$IF");
			strOutput = replacePathToken(strOutput, RESOLVED_APP_ROOT, APP_ROOT, "$APP_IF");
			strOutput = replacePathToken(strOutput, RESOLVED_USER_ROOT, USER_ROOT, "$USER_IF");
			return strOutput;
		}
		return output;
	}

	/**
	 * Sends a Python script to the socket process and returns the result. Infers
	 * {@code asset_paths} from the global-store insight's current context project
	 * when one is set.
	 *
	 * @param executionInsight  the security-context insight; may be null
	 * @param script            the Python code to execute
	 * @param supportLegacyVars if we should support legacy usage to access ROOT,
	 *                          APP_ROOT, USER_ROOT varaibles instead of new
	 *                          <p>
	 *                          from smssutil import smss_get_runtime_var
	 *                          smss_get_runtime_var("ROOT")
	 *                          </p>
	 *                          ;
	 * @return the deserialized result from the Python process
	 */
	private Object transportScript(Insight executionInsight, String script, boolean supportLegacyVars) {
		// The cancel trace is on, and the socket client's maximum wait applies
		return transportScript(executionInsight, script, supportLegacyVars, false, null, null);
	}

	/**
	 * Sends a Python script to the socket process and returns the result, with the
	 * cancel trace setting and the wait limit of the call. The insight, app and
	 * user folders of the translator's insight go to Python as runtime variables,
	 * at the paths the user's sandbox sees, and are also written into the script
	 * when the call asks for that.
	 *
	 * @return the deserialized result from the Python process, with the folder
	 *         paths in a string result replaced by tokens
	 */
	private Object transportScript(Insight executionInsight, String script, boolean supportLegacyVars,
			boolean disableCancelTrace, Duration maxWait, String maxWaitMessage) {
		// The host folders, all from the translator's insight: its own folder, its
		// context project's assets folder, and its user's space folder
		final String ROOT = this.globalStoreInsight.getInsightFolder().replace('\\', '/');
		final String APP_ROOT = this.globalStoreInsight.getContextProjectId() != null ? EngineUtility
				.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
						this.globalStoreInsight.getContextProjectId(), this.globalStoreInsight.getContextProjectName())
				.replace('\\', '/') : null;
		String userRootTmp = null;
		try {
			if (this.globalStoreInsight.getUser() != null) {
				userRootTmp = AssetUtility
						.getRootFolderPath(this.globalStoreInsight, AssetUtility.USER_SPACE_KEY, false)
						.replace('\\', '/');
			}
		} catch (Exception e) {
			// best effort; keep null
		}
		final String USER_ROOT = userRootTmp;

		// A sandbox with its own file system first takes in the files that are
		// newer on the host
		refreshSandboxFromHost(executionInsight);
		// The same folders as the user's sandbox sees them. The insight folder is
		// given to the sandbox when it does not hold it yet
		final String RESOLVED_ROOT = resolveForSandbox(executionInsight, ROOT, true);
		final String RESOLVED_APP_ROOT = resolveForSandbox(executionInsight, APP_ROOT, false);
		final String RESOLVED_USER_ROOT = resolveForSandbox(executionInsight, USER_ROOT, false);

		// get runtime vars
		Map<String, Object> runtimeVars = new HashMap<>();
		runtimeVars.put("ROOT", RESOLVED_ROOT);
		runtimeVars.put("APP_ROOT", RESOLVED_APP_ROOT);
		if (RESOLVED_USER_ROOT != null) {
			runtimeVars.put("USER_ROOT", RESOLVED_USER_ROOT);
		}

		// With a context project, its assets folder and its py folder are put at
		// the top of Python's import path before the script runs
		String[] asset_paths = null;
		if (this.globalStoreInsight.getContextProjectId() != null) {
			String assetsDir = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.PROJECT,
					this.globalStoreInsight.getContextProjectId(), this.globalStoreInsight.getContextProjectName());
			String assetsPyDir = assetsDir + "/py";
			asset_paths = new String[] { resolveForSandbox(executionInsight, assetsDir.replace('\\', '/'), false),
					resolveForSandbox(executionInsight, assetsPyDir.replace('\\', '/'), false) };
		}

		// Send the script; this thread waits in executeCommand for the reply
		Object output = transportScriptWithExplicitPaths(executionInsight, script, asset_paths, runtimeVars,
				supportLegacyVars, disableCancelTrace, maxWait, maxWaitMessage);
		// try to perform some cleanup
		// The sandbox and host paths of the folders in a string result become
		// $IF, $APP_IF and $USER_IF
		if (output instanceof String) {
			String strOutput = (String) output;
			strOutput = replacePathToken(strOutput, RESOLVED_ROOT, ROOT, "$IF");
			strOutput = replacePathToken(strOutput, RESOLVED_APP_ROOT, APP_ROOT, "$APP_IF");
			strOutput = replacePathToken(strOutput, RESOLVED_USER_ROOT, USER_ROOT, "$USER_IF");
			return strOutput;
		}
		return output;
	}

	/**
	 * Returns the user a call runs for: the execution insight's user, or else the
	 * user of the translator's insight.
	 *
	 * @param executionInsight the security-context insight; may be null
	 * @return the user, or null when neither insight has one
	 */
	private User resolveUser(Insight executionInsight) {
		// The execution insight's user, when there is one
		User user = executionInsight != null ? executionInsight.getUser() : null;
		// Else the user of the insight whose globals the script runs in
		if (user == null && this.globalStoreInsight != null) {
			user = this.globalStoreInsight.getUser();
		}
		return user;
	}

	/**
	 * Copies the files that are newer on the host into the user's sandbox, for a
	 * sandbox that keeps its own copies of the host's files.
	 *
	 * @param executionInsight the security-context insight; may be null
	 */
	private void refreshSandboxFromHost(Insight executionInsight) {
		User user = resolveUser(executionInsight);
		// A user has a symlink helper only with chroot on; without a user or with
		// chroot off there is no sandbox to refresh
		SymlinkHelper helper = user != null && SandboxSettings.chrootEnabled() ? user.getUserSymlinkHelper() : null;
		if (helper == null) {
			return;
		}
		// The transporter that copies host files into the sandbox, or null when
		// none is wired
		SandboxTransporter transporter = helper.getTransporter();
		if (transporter != null) {
			transporter.refreshFromHost();
		}
	}

	/**
	 * Returns the path a host folder has inside the user's sandbox, or the host
	 * path itself when the sandbox has no file system of its own.
	 *
	 * @param executionInsight the security-context insight; may be null
	 * @param hostPath         the host folder, or null
	 * @param ensureDeposited  true to give the folder to the sandbox when it does
	 *                         not hold it yet
	 * @return the path the sandbox sees, or the host path
	 */
	private String resolveForSandbox(Insight executionInsight, String hostPath, boolean ensureDeposited) {
		// No folder, so nothing to map
		if (hostPath == null || hostPath.isBlank()) {
			return hostPath;
		}
		User user = resolveUser(executionInsight);
		// A user has a symlink helper only with chroot on; without a user or with
		// chroot off the host path is used as it is
		SymlinkHelper helper = user != null && SandboxSettings.chrootEnabled() ? user.getUserSymlinkHelper() : null;
		if (helper == null) {
			return hostPath;
		}
		ISandbox sandbox = user.getSandbox();
		// A sandbox without its own file system sees the host path
		if (sandbox == null || !sandbox.capabilities().needsSync()) {
			return hostPath;
		}
		// The folder's path inside the sandbox, or the host path when the folder
		// is not mapped there
		String resolved = sandbox.resolvePath(hostPath).replace('\\', '/');
		// An unmapped folder that must be there is given to the sandbox, and its
		// path is resolved again
		if (ensureDeposited && resolved.equals(hostPath)) {
			helper.symlinkFolder(hostPath);
			resolved = sandbox.resolvePath(hostPath).replace('\\', '/');
		}
		return resolved;
	}

	/**
	 * Replaces a folder's sandbox path and host path in a string result with the
	 * folder's token.
	 *
	 * @param strOutput    the string result
	 * @param resolvedPath the folder's path inside the sandbox, or null
	 * @param hostPath     the folder's host path, or null
	 * @param token        the token, such as $IF
	 * @return the result with both paths replaced
	 */
	private static String replacePathToken(String strOutput, String resolvedPath, String hostPath, String token) {
		String out = strOutput;
		// The path the sandbox sees, when there is one and the result has it
		if (resolvedPath != null && !resolvedPath.isEmpty() && out.contains(resolvedPath)) {
			out = out.replace(resolvedPath, token);
		}
		// Then the host path
		if (hostPath != null && !hostPath.isEmpty() && out.contains(hostPath)) {
			out = out.replace(hostPath, token);
		}
		return out;
	}

	/**
	 * Low-level transport that accepts an explicit {@code asset_paths} array
	 * instead of inferring it from the shared Insight context. Unlike
	 * {@link #transportScript}, this method never reads {@code contextProjectId} or
	 * {@code contextProjectName}, making it safe to call from concurrent threads
	 * targeting different engines on the same Insight.
	 *
	 * @param executionInsight   the security-context insight; may be null
	 * @param script             the Python code; the path variables go separately,
	 *                           in {@code runtimeVars}
	 * @param explicitAssetPaths paths forwarded to the Python process as
	 *                           {@code asset_paths}
	 * @return the deserialized result from the Python process
	 */
	private Object transportScriptWithExplicitPaths(Insight executionInsight, String script,
			String[] explicitAssetPaths, Map<String, Object> runtimeVars, boolean supportLegacyVars) {
		// The cancel trace is on, and the socket client's maximum wait applies
		return transportScriptWithExplicitPaths(executionInsight, script, explicitAssetPaths, runtimeVars,
				supportLegacyVars, false, null, null);
	}

	/**
	 * Sends a Python script with explicit asset paths and returns the result, with
	 * the cancel trace setting and the wait limit of the call. The calling thread
	 * waits in the socket client's executeCommand for the reply.
	 *
	 * @return the deserialized result from the Python process
	 */
	private Object transportScriptWithExplicitPaths(Insight executionInsight, String script,
			String[] explicitAssetPaths, Map<String, Object> runtimeVars, boolean supportLegacyVars,
			boolean disableCancelTrace, Duration maxWait, String maxWaitMessage) {
		// With disableCancelTrace, Python runs the script without its sys.settrace
		// cancel check; a cancelled job still stops at its next streamed chunk
		PayloadStruct ps = new PayloadStruct();
		ps.disableCancelTrace = disableCancelTrace;
		// The wait limit is transient: executeCommand reads it, and it is never
		// sent to Python
		ps.maxWait = maxWait;
		ps.maxWaitMessage = maxWaitMessage;
		// A PYTHON operation that runs the script. methodName, the name of this
		// method, shows in the socket client's logs
		ps.operation = PayloadStruct.OPERATION.PYTHON;
		ps.methodName = new Object() {
		}.getClass().getEnclosingMethod().getName();
		ps.payload = new Object[] { script };
		ps.payloadClasses = new Class[] { String.class };
		ps.longRunning = true;
		// Python runs the script in the globals of the translator's insight
		ps.insightId = this.globalStoreInsight.getInsightId();
		// Python puts the asset paths at the top of its import path, and the script
		// reads the runtime variables with smss_get_runtime_var
		if (explicitAssetPaths != null) {
			ps.asset_paths = explicitAssetPaths;
		}
		if (runtimeVars != null) {
			ps.runtime_vars = runtimeVars;
		}
		// Python also puts an assignment for each variable at the top of the script
		if (supportLegacyVars) {
			ps.append_vars = runtimeVars;
		}
		// The thread's job id (for an agent run, its run id) routes streamed chunks
		// to the job, and lets a cancel of the job find this call
		ps.jobId = ThreadStore.getJobId();
		ps.sessionId = ThreadStore.getSessionId();
		ps.mdc = ThreadContext.getImmutableContext();
		// The execution insight names the user for the pixel and engine calls
		// Python makes back to this server
		if (executionInsight != null) {
			ps.executionInsightId = executionInsight.getInsightId();
		}
		// executeCommand blocks this thread until the reply, the wait limit, a
		// cancel, an interrupt, or the end of the Python process
		if (sc.isConnected()) {
			ps = (PayloadStruct) sc.executeCommand(ps);
			if (ps == null) {
				throw new SemossPixelException("Received a null PayloadStruct response");
			}
			// An error the script raised in Python comes back in ex
			if (ps.ex != null) {
				throw new SemossPixelException(ps.ex);
			}
			// The result, which the reader thread parsed from JSON when it could
			return ps.payload[0];
		} else {
			// The client has no connection to the Python process
			throw new SemossPixelException(
					"Analytic engine is no longer available. This happened because you exceeded the memory limits provided or performed an illegal operation. Please relook at your recipe");
		}
	}

	/**
	 * Sends a {@code CLEAR_NON_MODULE_GLOBALS} command to the Python process,
	 * removing all user-defined variables from this insight's globals dict while
	 * preserving imported modules and framework entries.
	 */
	public void clearInsightGlobals() {
		PayloadStruct ps = new PayloadStruct();
		ps.operation = PayloadStruct.OPERATION.INSIGHT;
		ps.payload = new Object[] { "CLEAR_NON_MODULE_GLOBALS" };
		ps.insightId = this.globalStoreInsight.getInsightId();
		ps.jobId = ThreadStore.getJobId();
		ps.sessionId = ThreadStore.getSessionId();
		ps.mdc = ThreadContext.getImmutableContext();
		if (sc.isConnected()) {
			ps = (PayloadStruct) sc.executeCommand(ps);
			if (ps == null) {
				throw new SemossPixelException("Received a null PayloadStruct response");
			}
			if (ps.ex != null) {
				throw new SemossPixelException(ps.ex);
			}
		} else {
			throw new SemossPixelException(
					"Analytic engine is no longer available. This happened because you exceeded the memory limits provided or performed an illegal operation. Please relook at your recipe");
		}
	}

	/**
	 * Sends a {@code REMOVE_INSIGHT_GLOBALS} command to the Python process,
	 * completely dropping the globals dict for this insight and requesting garbage
	 * collection to free all Python objects held by it.
	 */
	public void removeInsightGlobals() {
		PayloadStruct ps = new PayloadStruct();
		ps.operation = PayloadStruct.OPERATION.INSIGHT;
		ps.payload = new Object[] { "REMOVE_INSIGHT_GLOBALS" };
		ps.insightId = this.globalStoreInsight.getInsightId();
		ps.jobId = ThreadStore.getJobId();
		ps.sessionId = ThreadStore.getSessionId();
		ps.mdc = ThreadContext.getImmutableContext();
		if (sc.isConnected()) {
			ps = (PayloadStruct) sc.executeCommand(ps);
			if (ps == null) {
				throw new SemossPixelException("Received a null PayloadStruct response");
			}
			if (ps.ex != null) {
				throw new SemossPixelException(ps.ex);
			}
		} else {
			throw new SemossPixelException(
					"Analytic engine is no longer available. This happened because you exceeded the memory limits provided or performed an illegal operation. Please relook at your recipe");
		}
	}

	/**
	 * 
	 * @param script
	 * @return
	 */
	private String convertArrayToString(String... script) {
		StringBuilder retString = new StringBuilder();
		for (int lineIndex = 0; lineIndex < script.length; lineIndex++) {
			if (script[lineIndex] != null) {
				retString.append(script[lineIndex]).append("\n");
			}
		}
		return retString.toString();
	}

	/**
	 * 
	 * @param executionInsight
	 * @param fileLocation
	 * @param projectId
	 * @return
	 */
	public String loadPythonModuleFromFile(Insight executionInsight, String fileLocation, String projectId) {
		return loadPythonModuleFromFile(executionInsight, fileLocation, projectId, null);
	}

	/**
	 * 
	 * @param executionInsight
	 * @param fileLocation
	 * @param space
	 * @param alias
	 * @return
	 */
	public String loadPythonModuleFromFile(Insight executionInsight, String fileLocation, String space, String alias) {
		String appFolder = null;
		if (space != null) {
			appFolder = AssetUtility.getProjectAssetsFolder(space) + "/py/";
			appFolder = appFolder.replace("\\", "/");
		}

		if (alias == null || alias.trim().isEmpty()) {
			alias = "pyModule_" + UUID.randomUUID().toString().replace("-", "");
		}

		String filePath = appFolder + fileLocation;
		try {
			if (appFolder != null) {
				String script = alias + " = smssutil.load_module_from_file(module_name='" + alias + "', file_path='"
						+ filePath + "', search='" + appFolder + "')";
				runScript(executionInsight, script);
			} else {
				String script = alias + " = smssutil.load_module_from_file(module_name='" + alias + "', file_path='"
						+ filePath + "', search=None)";
				runScript(executionInsight, script);
			}
		} catch (Exception e) {
			throw new SemossPixelException("Unable to load python file as module");
		}

		return alias;
	}

	/**
	 * 
	 * @param executionInsight
	 * @param moduleAlias
	 * @param functionName
	 * @param argsList
	 * @return
	 */
	public Object runFunctionFromLoadedModule(Insight executionInsight, String moduleAlias, String functionName,
			List<Object> argsList) {
		StringBuilder args = new StringBuilder();
		boolean add_comma = false;
		for (int i = 0; i < argsList.size(); i++) {
			if (add_comma) {
				args.append(", ");
			}

			args.append(PyUtils.determineStringType(argsList.get(i)));
			add_comma = true;
		}

		Object pyResponse = null;
		try {
			String commands = moduleAlias + "." + functionName + "(" + args.toString() + ")\n";
			pyResponse = runDirectPy(executionInsight, commands);
		} catch (Exception e) {
			throw new SemossPixelException("Unable to run function from module " + moduleAlias);
		}

		return pyResponse;
	}

	// DEPRECATED METHODS

	/**
	 * This does not append any variables (ROOT, APP_ROOT, USER_ROOT) with the
	 * execution
	 * 
	 * @deprecated This method is deprecated. Use {@link #runDirectPy(String...)}
	 *             instead.
	 * @param script
	 * @param this.globalStoreInsight
	 * @return
	 */
	@Deprecated
	public Object runSmssWrapperEval(String script) {
		return this.transportScript(null, script, false);
	}

	/**
	 * This will append ROOT, APP_ROOT, USER_ROOT variables to the execution
	 * 
	 * @deprecated This method is deprecated. Use {@link #runScript(String...)}
	 *             instead.
	 * @param script
	 * @return
	 */
	@Deprecated
	public String runPyAndReturnOutput(String... script) {
		return this.transportScript(null, convertArrayToString(script), true) + "";
	}

	/**
	 * This will append ROOT, APP_ROOT, USER_ROOT variables to the execution
	 * 
	 * @deprecated This method is deprecated. Use {@link #runScript(String...)}
	 *             instead.
	 * @param script
	 * @return
	 */
	@Deprecated
	public String runSingle(String... script) {
		return this.transportScript(null, convertArrayToString(script), true) + "";
	}

}
