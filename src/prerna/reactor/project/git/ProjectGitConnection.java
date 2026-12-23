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
package prerna.reactor.project.git;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.transport.UsernamePasswordCredentialsProvider;

import prerna.auth.User;
import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IEngine.CATALOG_TYPE;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.UrlAccessRules;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.git.GitRemoteSync;
import prerna.util.git.GitRemoteSync.Remote;
import prerna.util.git.ProjectSpace;

/**
 * Connects an app to any Git server over HTTPS with a token made for that app.
 * The token is kept in the secret store and is never returned.
 *
 * <p>
 * An admin lists the servers in {@link Constants#GIT_REMOTE_HOSTS}, separated by
 * commas, such as {@code git.example.com, git.example.com:8443}. Only those are
 * called, so this cannot be used to reach other addresses in the network. The
 * certificates and the proxy are the ones the JVM is set up with.
 */
public final class ProjectGitConnection {

	/** Keeps the token apart from the app's own secrets, and safe from a rename. */
	private static final String SECRET_NAME = "semoss-git-remote";
	private static final String TOKEN = "token";
	/** Servers that only look at the token accept any name, but not an empty one. */
	private static final String ANY_USERNAME = "git";

	private ProjectGitConnection() {

	}

	/** Whether an admin set up the servers and the secret store. */
	public static boolean isAvailable() {
		return !hosts().isEmpty() && SecretsFactory.getSecretConnector() != null;
	}

	/** What is connected, for the owner. The token is not in it. */
	public static Map<String, Object> describe(String projectId) {
		Map<String, Object> saved = SecurityExternalConnectorsUtils.getProjectGitRemote(projectId);
		return saved == null ? Map.of("available", isAvailable(), "linked", false, "hosts", hosts())
				: Map.of("available", isAvailable(), "linked", true, "url", saved.get("url"), "username",
						saved.get("username"));
	}

	/** Checks that the server accepts the token, then saves the connection. */
	public static void connect(User user, String projectId, String url, String username, String token) {
		requireOwner(user, projectId);
		ISecrets secrets = SecretsFactory.getSecretConnector();
		if (secrets == null) {
			throw new SemossPixelException("A secret store is needed to keep the token. Ask an admin to set one up.");
		}
		if (SecurityExternalConnectorsUtils.getGitHubProjectLink(projectId) != null) {
			throw new SemossPixelException("This app is linked to GitHub. Disconnect it first.");
		}
		String address = checkUrl(url);
		if (ValueUtils.isBlank(token)) {
			throw new SemossPixelException("A token is required");
		}
		String name = ValueUtils.isBlank(username) ? ANY_USERNAME : username.trim();
		try {
			GitRemoteSync.test(new ProjectSpace(projectId, null).mainFolder(),
					new Remote(address, new UsernamePasswordCredentialsProvider(name, token.trim())));
		} catch (IllegalStateException e) {
			throw new SemossPixelException(e.getMessage(), e);
		} catch (IOException | GitAPIException e) {
			throw new SemossPixelException("Could not reach the Git server: " + e.getMessage(), e);
		}
		// read back, because a store can refuse the write without an error
		if (!secrets.writeEngineSecrets(CATALOG_TYPE.PROJECT, projectId, SECRET_NAME, Map.of(TOKEN, token.trim()))
				|| !token.trim().equals(savedToken(projectId))) {
			throw new SemossPixelException(
					"The token could not be saved in the secret store. Ask an admin to check that SEMOSS can write to it.");
		}
		SecurityExternalConnectorsUtils.setProjectGitRemote(projectId, address, name);
		record(user, projectId, "connected", address);
	}

	/**
	 * Forgets the server and its token. The app and its branches stay.
	 *
	 * @return false when the token could not be deleted from the secret store
	 */
	public static boolean disconnect(User user, String projectId) {
		requireOwner(user, projectId);
		Map<String, Object> saved = SecurityExternalConnectorsUtils.getProjectGitRemote(projectId);
		if (saved == null) {
			return true;
		}
		SecurityExternalConnectorsUtils.setProjectGitRemote(projectId, null, null);
		boolean deleted = deleteToken(projectId);
		record(user, projectId, "disconnected", (String) saved.get("url"));
		return deleted;
	}

	/** Called when the app is deleted. */
	public static boolean deleteToken(String projectId) {
		ISecrets secrets = SecretsFactory.getSecretConnector();
		return secrets != null && secrets.deleteEngineSecrets(CATALOG_TYPE.PROJECT, projectId, SECRET_NAME);
	}

	/** @return the connection, or null. It is checked again on every use. */
	static ProjectGitRemote find(String projectId) {
		Map<String, Object> saved = SecurityExternalConnectorsUtils.getProjectGitRemote(projectId);
		if (saved == null) {
			return null;
		}
		String url = (String) saved.get("url");
		String username = (String) saved.get("username");
		String name = URI.create(url).getPath().replaceAll("^/+|(\\.git)?/*$", "");
		return new ProjectGitRemote(projectId, "GIT", name, url, null, null, () -> {
			checkUrl(url);
			return new UsernamePasswordCredentialsProvider(username, token(projectId));
		});
	}

	private static String savedToken(String projectId) {
		ISecrets secrets = SecretsFactory.getSecretConnector();
		Map<String, Object> saved = secrets == null ? null
				: secrets.getEngineSecrets(CATALOG_TYPE.PROJECT, projectId, SECRET_NAME);
		return saved != null && saved.get(TOKEN) instanceof String token ? token : null;
	}

	private static String token(String projectId) {
		String token = savedToken(projectId);
		if (ValueUtils.isBlank(token)) {
			throw new IllegalStateException(
					"The token of this app's Git server could not be read. An owner can connect the app again.");
		}
		return token;
	}

	/**
	 * @return the address as it is saved
	 * @throws SemossPixelException when it is not an HTTPS address on a listed server
	 */
	static String checkUrl(String url) {
		URI uri;
		try {
			uri = new URI(url == null ? "" : url.trim());
		} catch (URISyntaxException e) {
			throw new SemossPixelException("This is not a valid repository address");
		}
		if (uri.getHost() == null || uri.getScheme() == null || uri.getPath() == null || uri.getPath().length() < 2) {
			throw new SemossPixelException(
					"Enter the repository's HTTPS address, such as https://git.example.com/team/app.git");
		}
		if (uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null) {
			throw new SemossPixelException(
					"Enter the address without a user name, a token or anything after the repository's name");
		}
		if (hosts().stream().noneMatch(host -> server(host).equals(server(uri)))) {
			throw new SemossPixelException("'" + uri.getHost() + "' is not a Git server your admin allows");
		}
		UrlAccessRules.checkHost(uri.getHost());
		return uri.normalize().toString();
	}

	private static List<String> hosts() {
		String setting = Utility.getDIHelperProperty(Constants.GIT_REMOTE_HOSTS);
		return setting == null ? List.of() : List.of(setting.split(",")).stream().map(String::trim)
				.filter(host -> !host.isEmpty()).toList();
	}

	/** A listed server. Plain HTTP is only used when it is written out. */
	private static String server(String listed) {
		try {
			return server(new URI(listed.contains("://") ? listed : "https://" + listed));
		} catch (URISyntaxException e) {
			return "";
		}
	}

	private static String server(URI uri) {
		String scheme = String.valueOf(uri.getScheme()).toLowerCase(Locale.ROOT);
		if (uri.getHost() == null || !(scheme.equals("https") || scheme.equals("http"))) {
			return "not a server: " + uri.getScheme();
		}
		int port = uri.getPort() >= 0 ? uri.getPort() : scheme.equals("https") ? 443 : 80;
		return scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" + port;
	}

	private static void requireOwner(User user, String projectId) {
		if (!SecurityProjectUtils.userIsOwner(user, projectId)) {
			throw new SemossPixelException("Project does not exist or user is not an owner of the project");
		}
	}

	private static void record(User user, String projectId, String what, String url) {
		UserAuditTrailUtils.recordProjectLifecycle(user, AuditEventType.PROJECT_UPDATE, projectId,
				SecurityProjectUtils.getProjectAliasForId(projectId), Map.of("gitServer", what, "url", url));
	}
}
