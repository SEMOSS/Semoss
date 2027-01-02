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
package prerna.project.impl;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import java.util.zip.ZipOutputStream;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.RemoteMCP;
import prerna.engine.impl.SmssFile;
import prerna.project.api.IProject;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.ProjectSyncUtility;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.ZipUtils;

/**
 * Points a project's MCP at an external MCP server in place of the tools
 * generated inside the project. The endpoint and its optional credential live
 * on the project smss ({@link IProject#MCP_ENDPOINT},
 * {@link IProject#MCP_AUTH_SCHEME} and {@link IProject#MCP_AUTH_TOKEN}), so
 * they survive a restart and reach the cluster.
 * <p>
 * Reactors and endpoints call it after they check the user, and project reactor
 * code cannot use it (see {@link prerna.util.SemossClassLoader}).
 */
public final class ProjectRemoteMCP {

	private static final Logger classLogger = LogManager.getLogger(ProjectRemoteMCP.class);

	// the smss keys of a project's external MCP server; the project reads them only
	// when MCP_ENDPOINT has a value
	private static final List<String> EXTERNAL_MCP_KEYS = Stream.concat(PrivateKeyJwtProfile.SMSS_KEYS.stream(),
			Stream.of(IProject.MCP_AUTH_SCHEME, IProject.MCP_AUTH_TOKEN, IProject.MCP_CLIENT_REQUEST_TIMEOUT_SECONDS,
					IProject.MCP_CLIENT_INITIALIZATION_TIMEOUT_SECONDS, IProject.MCP_TRANSPORT_CONNECT_TIMEOUT_SECONDS,
					IProject.MCP_TRANSPORT_MAX_RESPONSE_SIZE_MB)).toList();

	/** How the smss keys end that hold a credential for an outside server. */
	private static final String AUTH_TOKEN_SUFFIX = "_AUTH_TOKEN";

	/**
	 * An external MCP server for a project: its http or https url, and the optional
	 * authentication scheme and credential sent to it. Each value is trimmed, a
	 * blank scheme or credential is null, and the endpoint is checked when the
	 * record is made, so a server always has a usable endpoint.
	 *
	 * @param endpoint   the http or https url of the server
	 * @param authScheme the authentication scheme, such as Bearer or Basic, or null
	 *                   for Bearer when there is a credential
	 * @param authToken  the credential, or null for none
	 */
	public record ExternalServer(String endpoint, String authScheme, String authToken) {

		/**
		 * Trims the values and checks the endpoint.
		 *
		 * @throws IllegalArgumentException when the endpoint is blank or not an
		 *                                  absolute http or https url with a host
		 */
		public ExternalServer {
			endpoint = ValueUtils.requireNonBlank(endpoint, "An external MCP server needs an endpoint");
			authScheme = ValueUtils.trimToNull(authScheme);
			if (usesPrivateKeyJwt(authScheme)) {
				managedMcpEndpoint(endpoint);
				authToken = null;
			} else {
				validateEndpoint(endpoint);
				authToken = ValueUtils.trimToNull(authToken);
			}
		}

		/**
		 * The external MCP server these values name, or null when all three are blank.
		 *
		 * @param endpoint   the http or https url of the server, or blank for none
		 * @param authScheme the authentication scheme, or blank for none
		 * @param authToken  the credential, or blank for none
		 * @return the server, or null for none
		 * @throws IllegalArgumentException when a scheme or credential comes without an
		 *                                  endpoint, or the endpoint is not an absolute
		 *                                  http or https url with a host
		 */
		public static ExternalServer of(String endpoint, String authScheme, String authToken) {
			if (!ValueUtils.isBlank(endpoint)) {
				return new ExternalServer(endpoint, authScheme, authToken);
			}
			if (!ValueUtils.isBlank(authScheme) || !ValueUtils.isBlank(authToken)) {
				throw new IllegalArgumentException(
						"An external MCP auth scheme or token needs the mcpEndpoint of the server it is for");
			}
			return null;
		}

		/**
		 * The smss keys and values that point a project at this server, a missing
		 * scheme or credential as an empty value.
		 *
		 * @return {@link IProject#MCP_ENDPOINT}, {@link IProject#MCP_AUTH_SCHEME} and
		 *         {@link IProject#MCP_AUTH_TOKEN} with their plain values, which the
		 *         smss writers escape
		 */
		public Map<String, String> smssValues() {
			Map<String, String> values = new LinkedHashMap<>();
			values.put(IProject.MCP_ENDPOINT, endpoint);
			values.put(IProject.MCP_AUTH_SCHEME, authScheme == null ? "" : authScheme);
			values.put(IProject.MCP_AUTH_TOKEN, authToken == null ? "" : authToken);
			return values;
		}

		/**
		 * The server as text for logs and error messages, with the credential masked.
		 *
		 * @return the endpoint, the scheme and a masked credential
		 */
		@Override
		public String toString() {
			return "ExternalServer[endpoint=" + endpoint + ", authScheme=" + authScheme + ", authToken="
					+ (authToken == null ? null : Constants.SENSITIVE_INFO_MASK) + "]";
		}
	}

	private ProjectRemoteMCP() {
	}

	/** Whether this scheme gets a bearer token with the project's administrator-approved signing key. */
	public static boolean usesPrivateKeyJwt(String authScheme) {
		return "private_key_jwt".equalsIgnoreCase(ValueUtils.trimToNull(authScheme));
	}

	static RemoteMCP connect(Project project, String endpoint, String authScheme, String authToken,
			RemoteMCP.RemoteMCPConfig config) {
		if (!usesPrivateKeyJwt(authScheme)) {
			return new RemoteMCP(project, endpoint, authScheme, authToken, config);
		}

		String projectId = project.getProjectId();
		if (!InternalUtility.isLoadedProject(projectId, project)) {
			throw new IllegalStateException("MCP private_key_jwt authentication requires the registered project.");
		}
		Properties settings = PrivateKeyJwtProfile.fromRdf(projectId, InternalUtility.getCoreProp());
		if (settings.isEmpty()) {
			settings = PrivateKeyJwtProfile.approvedSmss(projectId, project.getSmssProp(),
					InternalUtility.getRDFMapFileLocation());
		}
		String approvedEndpoint = requiredSetting(settings, IProject.MCP_ENDPOINT);
		if (!approvedEndpoint.equals(ValueUtils.trimToNull(endpoint))) {
			throw new IllegalArgumentException("The MCP endpoint does not match this project's private_key_jwt profile.");
		}
		managedMcpEndpoint(approvedEndpoint);
		URI tokenEndpoint = httpsEndpoint(requiredSetting(settings, IProject.MCP_TOKEN_ENDPOINT), "token");
		Path keyFile;
		try {
			keyFile = Path.of(requiredSetting(settings, IProject.MCP_PRIVATE_KEY_FILE));
		} catch (InvalidPathException e) {
			throw new IllegalArgumentException("The MCP private_key_jwt PRIVATE_KEY_FILE must be an absolute path.");
		}
		if (!keyFile.isAbsolute()) {
			throw new IllegalArgumentException("The MCP private_key_jwt PRIVATE_KEY_FILE must be an absolute path.");
		}
		PrivateKeyJwtTokenProvider provider = new PrivateKeyJwtTokenProvider(tokenEndpoint,
				requiredSetting(settings, IProject.MCP_CLIENT_ID), requiredSetting(settings, IProject.MCP_ASSERTION_AUDIENCE),
				ValueUtils.trimToNull(settings.getProperty(IProject.MCP_TOKEN_AUDIENCE)),
				ValueUtils.trimToNull(settings.getProperty(IProject.MCP_KEY_ID)), keyFile, Clock.systemUTC());
		return RemoteMCP.withBearerTokenProvider(project, approvedEndpoint, config, provider::getAccessToken);
	}

	private static String requiredSetting(Properties settings, String key) {
		return ValueUtils.requireNonBlank(settings.getProperty(key),
				"The project's MCP private_key_jwt profile requires " + key + ".");
	}

	private static void managedMcpEndpoint(String endpoint) {
		URI uri = httpsEndpoint(endpoint, "MCP");
		// A root URL would make the transport select its default /mcp path instead of the pinned URL.
		if (uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath())) {
			throw new IllegalArgumentException("The private_key_jwt MCP endpoint must include the explicit MCP path.");
		}
	}

	private static URI httpsEndpoint(String endpoint, String label) {
		try {
			URI uri = new URI(endpoint);
			if ("https".equalsIgnoreCase(uri.getScheme()) && uri.getHost() != null && uri.getRawUserInfo() == null
					&& uri.getRawFragment() == null) {
				return uri;
			}
		} catch (URISyntaxException e) {
			// Do not include the supplied URL in error messages.
		}
		throw new IllegalArgumentException("The private_key_jwt " + label
				+ " endpoint must be an HTTPS URL with a host and no user information or fragment.");
	}

	/**
	 * Refuses an external MCP endpoint the user cannot set. When only admins can
	 * point a project at an external MCP server
	 * ({@link CatalogAdminSettings#adminOnlyExternalMcp()}), a user who is not an
	 * admin can still clear the endpoint or keep the one the project has, but
	 * cannot set a new one.
	 *
	 * @param user            the signed in user
	 * @param endpoint        the endpoint asked for, or null for none
	 * @param currentEndpoint the endpoint the project has now, or null when it has
	 *                        none or is new
	 * @throws SemossPixelException when the user cannot set the endpoint
	 */
	public static void requireUserCanSet(User user, String endpoint, String currentEndpoint) {
		if (userCanSet(user, endpoint, currentEndpoint)) {
			return;
		}
		SemossPixelException exception = new SemossPixelException(
				NounMetadata.getErrorNounMessage("Only admins can point a project at an external MCP server"));
		exception.setContinueThreadOfExecution(false);
		throw exception;
	}

	/**
	 * Refuses new smss content that changes external MCP settings the user cannot
	 * change. When only admins can point a project at an external MCP server
	 * ({@link CatalogAdminSettings#adminOnlyExternalMcp()}), a user who is not an
	 * admin can keep or clear the {@link IProject#MCP_ENDPOINT} of a project that
	 * points at one, and change its other external MCP keys, such as the token, but
	 * cannot change the endpoint. On a project that does not, they can edit the
	 * other keys, but cannot give a value to an external MCP key that has none.
	 *
	 * @param user    the signed in user
	 * @param project the project, with its smss as it is now
	 * @param newSmss the smss properties to save, as the project reads them
	 * @throws IllegalAccessException when the new smss changes the endpoint or adds
	 *                                an external MCP key, and the user cannot
	 */
	public static void requireUserCanSaveSmss(User user, IProject project, Properties newSmss)
			throws IllegalAccessException {
		String currentEndpoint = project.getRemoteMCPEndpoint();
		// A project that points at an external MCP server keeps its endpoint, the
		// same rule SetRemoteMCP follows, while its auth keys may change
		if (currentEndpoint != null) {
			String newEndpoint = ValueUtils.trimToNull(newSmss.getProperty(IProject.MCP_ENDPOINT));
			if (!userCanSet(user, newEndpoint, currentEndpoint)) {
				throw new IllegalAccessException("Only admins can point a project at an external MCP server, so "
						+ "the smss cannot change " + IProject.MCP_ENDPOINT);
			}
			return;
		}
		Properties currentSmss = project.getSmssProp();
		// A key is added when the new smss gives it a value and the smss the project
		// has now gives it none
		List<String> addedKeys = EXTERNAL_MCP_KEYS.stream().filter(key -> !ValueUtils.isBlank(newSmss.getProperty(key))
				&& (currentSmss == null || ValueUtils.isBlank(currentSmss.getProperty(key)))).toList();
		if (addedKeys.isEmpty() || !CatalogAdminSettings.adminOnlyExternalMcp()
				|| SecurityAdminUtils.userIsAdmin(user)) {
			return;
		}
		throw new IllegalAccessException("Only admins can point a project at an external MCP server, so the smss "
				+ "cannot add " + String.join(", ", addedKeys));
	}

	/**
	 * Whether the user can give a project this external MCP endpoint. Anyone can
	 * clear it or keep the one the project has; setting a new one is for admins
	 * when only admins can point a project at an external MCP server.
	 *
	 * @param user            the signed in user
	 * @param endpoint        the endpoint asked for, or null for none
	 * @param currentEndpoint the endpoint the project has now, or null for none
	 * @return true when the user can set the endpoint
	 */
	private static boolean userCanSet(User user, String endpoint, String currentEndpoint) {
		return endpoint == null || endpoint.equals(currentEndpoint) || !CatalogAdminSettings.adminOnlyExternalMcp()
				|| SecurityAdminUtils.userIsAdmin(user);
	}

	/**
	 * Refuses anything that is not an absolute http or https url, so a bad value is
	 * never written into the smss to break every later MCP call.
	 *
	 * @param endpoint the endpoint
	 * @throws IllegalArgumentException when the endpoint is not an absolute http or
	 *                                  https url with a host
	 */
	public static void validateEndpoint(String endpoint) {
		URI uri = null;
		try {
			uri = new URI(endpoint);
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException("The remote MCP endpoint is not a valid url: " + endpoint);
		}
		String scheme = uri.getScheme();
		if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
			throw new IllegalArgumentException("The remote MCP endpoint must be an absolute http or https url");
		}
		if (uri.getHost() == null || uri.getHost().isBlank()) {
			throw new IllegalArgumentException("The remote MCP endpoint must include a host");
		}
	}

	/**
	 * Saves a project's external MCP endpoint and credential on its smss, or clears
	 * all three when the endpoint is null, so the project serves its own tools
	 * again. The values are trimmed and written escaped. The loaded project follows
	 * the smss, its cached MCP handler is dropped so the next MCP call uses the new
	 * endpoint, the credential is recorded for redaction, and the smss is pushed to
	 * the cluster. All of it runs under the project's lock.
	 *
	 * @param project    the project
	 * @param endpoint   the http or https url of the external MCP server, or null
	 *                   to clear it
	 * @param authScheme the authentication scheme, such as Bearer or Basic, or null
	 *                   for none
	 * @param authToken  the credential, or null for none
	 * @throws IllegalArgumentException when the endpoint is not an absolute http or
	 *                                  https url, or the smss cannot be written
	 */
	public static void save(IProject project, String endpoint, String authScheme, String authToken) {
		// Empty values clear the keys, and the project reads a blank endpoint as no
		// external MCP server
		Map<String, String> smssUpdates = endpoint == null
				? Map.of(IProject.MCP_ENDPOINT, "", IProject.MCP_AUTH_SCHEME, "", IProject.MCP_AUTH_TOKEN, "")
				: new ExternalServer(endpoint, authScheme, authToken).smssValues();

		String projectId = project.getProjectId();
		// Every save of this smss holds this lock, so two at once keep both changes
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			try {
				SmssFile.update(Path.of(project.getSmssFilePath()), smss -> smssUpdates.forEach(smss::set));
			} catch (IOException e) {
				classLogger.error("Could not write the remote MCP to the smss file of project {}: {}", projectId,
						e.getMessage(), e);
				throw new IllegalArgumentException(
						"Error occurred updating the project smss file for the remote MCP. Detailed error = "
								+ e.getMessage());
			}

			// the loaded project reads the new values, and the next MCP call builds a
			// new handler against them
			Properties smssProp = project.getSmssProp();
			if (smssProp != null) {
				smssUpdates.forEach(smssProp::setProperty);
			}
			// MCP_AUTH_TOKEN is a sensitive key, so error text that contains the new
			// token is redacted
			Properties updatedValues = new Properties();
			updatedValues.putAll(smssUpdates);
			SecretRedactor.recordSecrets(projectId, updatedValues);
			project.resetMCP();
			ClusterUtil.pushProjectSmss(projectId);
		} finally {
			lock.unlock();
		}
	}

	/**
	 * Adds a project's smss to an export's zip, at its top level, without the
	 * credentials of the outside servers it connects to: an export can go to
	 * anyone, and a credential is for this project. Whoever imports it enters their
	 * own. Every key that ends in {@value #AUTH_TOKEN_SUFFIX} holds one.
	 *
	 * @param smss the project's smss file
	 * @param zos  the open zip
	 * @throws IOException when the file cannot be read or added
	 */
	public static void addSmssToZip(File smss, ZipOutputStream zos) throws IOException {
		Properties values = Utility.loadProperties(smss.getAbsolutePath());
		List<String> tokens = values.stringPropertyNames().stream().filter(key -> key.endsWith(AUTH_TOKEN_SUFFIX))
				.filter(key -> !ValueUtils.isBlank(values.getProperty(key))).toList();
		if (tokens.isEmpty()) {
			ZipUtils.addToZipFile(smss, zos);
			return;
		}
		// a copy under the same name, so the zip entry keeps it, in a folder only this
		// server's user can read
		Path folder = Files.createTempDirectory("project-export");
		try {
			File copy = folder.resolve(smss.getName()).toFile();
			FileUtils.copyFile(smss, copy);
			SmssFile.update(copy.toPath(), text -> tokens.forEach(key -> text.set(key, "")));
			ZipUtils.addToZipFile(copy, zos);
		} finally {
			FileUtils.deleteDirectory(folder.toFile());
		}
	}

}
