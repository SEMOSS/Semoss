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
package prerna.io.connector.ms.agent;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.util.ValueUtils;

/**
 * One Microsoft Entra agent identity the Microsoft reactors can act as instead
 * of the signed in user's own Microsoft login.
 *
 * <p>
 * A profile is defined by an administrator in {@code social.properties}, under
 * {@code ms_agent_<name>_<setting>}, and names an agent identity blueprint, the
 * blueprint's credential, one agent identity under it and the way that agent
 * gets its Microsoft Graph token:
 * </p>
 * <ul>
 * <li>{@link Flow#AUTONOMOUS}: the agent identity itself, with application
 * permissions. There is no signed in user, so {@code /me} is
 * {@code /users/<target_user>}.</li>
 * <li>{@link Flow#AGENT_USER}: the agent's own user account (its own mailbox,
 * calendar, OneDrive and Teams), with delegated permissions.</li>
 * <li>{@link Flow#OBO}: the SEMOSS user, on whose behalf the agent acts, with
 * delegated permissions. The user still signs in to Microsoft.</li>
 * </ul>
 *
 * <p>
 * Who may use a profile is part of it: {@code allowed_users} and
 * {@code allowed_projects}, checked each time a reactor runs.
 * </p>
 */
public final class MicrosoftAgentProfile {

	/** How the agent gets its Graph token. */
	public enum Flow {
		AUTONOMOUS, AGENT_USER, OBO;

		static Flow parse(String value) {
			if (ValueUtils.isBlank(value)) {
				return AUTONOMOUS;
			}
			String normal = value.trim().toUpperCase(Locale.ROOT).replace('-', '_');
			for (Flow flow : values()) {
				if (flow.name().equals(normal)) {
					return flow;
				}
			}
			throw new IllegalArgumentException(
					"Unknown Microsoft agent flow '" + value + "'. Use autonomous, agent_user or obo.");
		}

		/** @return the name used in settings and results */
		public String label() {
			return name().toLowerCase(Locale.ROOT);
		}
	}

	/** Every profile setting starts with this. */
	public static final String PREFIX = "ms_agent_";

	/** Profile names: lower case, so that a name cannot run into a setting's. */
	static final Pattern NAME = Pattern.compile("[a-z0-9][a-z0-9-]{0,63}");

	static final String DEFAULT_AUTHORITY = "https://login.microsoftonline.com";
	static final String DEFAULT_GRAPH_SCOPE = "https://graph.microsoft.com/.default";

	private final String name;
	private final String displayName;
	private final String authority;
	private final String tenantId;
	private final String blueprintClientId;
	private final String blueprintSecret;
	private final String certificatePath;
	private final String certificateThumbprint;
	private final String managedIdentity;
	private final String agentIdentityId;
	private final Flow flow;
	private final String targetUser;
	private final String agentUser;
	private final String oboUserScope;
	private final String graphScope;
	private final Set<String> allowedUsers;
	private final Set<String> allowedProjects;
	private final Set<String> bindProjects;
	private final Set<String> allowedMailboxes;

	private MicrosoftAgentProfile(String name, Function<String, String> settings) {
		this.name = name;
		this.displayName = setting(settings, name, "display_name");
		String authority = setting(settings, name, "authority");
		this.authority = trimSlash(ValueUtils.isBlank(authority) ? DEFAULT_AUTHORITY : authority);
		String tenant = setting(settings, name, "tenant");
		this.tenantId = ValueUtils.isBlank(tenant) ? trimToNull(settings.apply("ms_tenant")) : tenant;
		this.blueprintClientId = setting(settings, name, "blueprint_client_id");
		this.blueprintSecret = setting(settings, name, "blueprint_secret");
		this.certificatePath = setting(settings, name, "blueprint_certificate_path");
		this.certificateThumbprint = setting(settings, name, "blueprint_certificate_thumbprint");
		this.managedIdentity = setting(settings, name, "blueprint_managed_identity");
		this.agentIdentityId = setting(settings, name, "agent_identity_id");
		this.flow = Flow.parse(setting(settings, name, "flow"));
		this.targetUser = setting(settings, name, "target_user");
		this.agentUser = setting(settings, name, "agent_user");
		String oboScope = setting(settings, name, "obo_user_scope");
		this.oboUserScope = !ValueUtils.isBlank(oboScope) || this.blueprintClientId == null ? oboScope
				: "api://" + this.blueprintClientId + "/access_as_user";
		String graphScope = setting(settings, name, "graph_scope");
		this.graphScope = ValueUtils.isBlank(graphScope) ? DEFAULT_GRAPH_SCOPE : graphScope;
		this.allowedUsers = list(setting(settings, name, "allowed_users"));
		this.allowedProjects = list(setting(settings, name, "allowed_projects"));
		this.bindProjects = list(setting(settings, name, "bind_projects"));
		this.allowedMailboxes = list(setting(settings, name, "allowed_mailboxes"));
	}

	/**
	 * Reads a profile's settings.
	 *
	 * @param name     the profile's name
	 * @param settings where settings are read from, by full key
	 * @return the profile, which may still be missing settings
	 *         ({@link #missingSettings()})
	 */
	public static MicrosoftAgentProfile read(String name, Function<String, String> settings) {
		if (name == null || !NAME.matcher(name).matches()) {
			throw new IllegalArgumentException("Not a valid Microsoft agent profile name: " + name
					+ ". Use lower case letters, digits and hyphens.");
		}
		return new MicrosoftAgentProfile(name, settings);
	}

	/**
	 * @return the settings a token request needs that the profile does not have,
	 *         by full key; empty when it is complete
	 */
	public List<String> missingSettings() {
		List<String> missing = new ArrayList<>();
		if (this.tenantId == null) {
			missing.add(key("tenant") + " (or ms_tenant)");
		}
		if (this.blueprintClientId == null) {
			missing.add(key("blueprint_client_id"));
		}
		if (this.agentIdentityId == null) {
			missing.add(key("agent_identity_id"));
		}
		boolean certificate = this.certificatePath != null || this.certificateThumbprint != null;
		if (certificate && (this.certificatePath == null || this.certificateThumbprint == null)) {
			missing.add(key("blueprint_certificate_path") + " and " + key("blueprint_certificate_thumbprint"));
		} else if (this.blueprintSecret == null && !certificate && this.managedIdentity == null) {
			missing.add(key("blueprint_secret") + " (or a certificate, or " + key("blueprint_managed_identity") + ")");
		}
		if (this.flow == Flow.AUTONOMOUS && this.targetUser == null) {
			missing.add(key("target_user"));
		}
		if (this.flow == Flow.AGENT_USER && this.agentUser == null) {
			missing.add(key("agent_user"));
		}
		if (this.allowedUsers.isEmpty()) {
			missing.add(key("allowed_users"));
		}
		return missing;
	}

	/**
	 * Whether a user may act through this profile, from a project.
	 *
	 * <p>
	 * A user is listed by the id or the email of their primary SEMOSS login, or
	 * every signed in user is let in by {@code *}. With no
	 * {@code allowed_projects}, any project may use the profile; a project it is
	 * bound to always may.
	 * </p>
	 *
	 * @param user      the SEMOSS user
	 * @param projectId the project the reactor runs in, or null
	 * @return true when both are allowed
	 */
	public boolean allows(User user, String projectId) {
		return allowsUser(user) && allowsProject(projectId);
	}

	boolean allowsUser(User user) {
		if (user == null || !user.isLoggedIn()) {
			return false;
		}
		if (this.allowedUsers.contains("*")) {
			return true;
		}
		AccessToken primary = user.getPrimaryLoginToken();
		if (primary == null) {
			return false;
		}
		return contains(this.allowedUsers, primary.getId()) || contains(this.allowedUsers, primary.getEmail());
	}

	boolean allowsProject(String projectId) {
		if (this.allowedProjects.isEmpty() || this.allowedProjects.contains("*")) {
			return true;
		}
		return projectId != null && (this.allowedProjects.contains(projectId) || this.bindProjects.contains(projectId));
	}

	/**
	 * @param projectId a project id
	 * @return true when reactors run from the project use this profile without
	 *         anyone selecting it
	 */
	public boolean isBoundTo(String projectId) {
		return projectId != null && this.bindProjects.contains(projectId);
	}

	/**
	 * Whether an app-only profile may reach a mailbox by name. Its own target
	 * user always may; any other has to be listed in {@code allowed_mailboxes}.
	 *
	 * @param mailbox a user principal name or object id
	 * @return true when the profile may reach it
	 */
	public boolean allowsMailbox(String mailbox) {
		return mailbox != null && (mailbox.trim().equalsIgnoreCase(this.targetUser)
				|| contains(this.allowedMailboxes, mailbox.trim()));
	}

	/**
	 * @return true when the token has no user in it, so Graph has no {@code /me}
	 */
	public boolean isAppOnly() {
		return this.flow == Flow.AUTONOMOUS;
	}

	/**
	 * @return the address Graph acts as, where the profile knows it: the target
	 *         user, or the agent user, when given as an address; null otherwise
	 */
	public String actsAsAddress() {
		String who = this.flow == Flow.AUTONOMOUS ? this.targetUser
				: this.flow == Flow.AGENT_USER ? this.agentUser : null;
		return who != null && who.contains("@") ? who : null;
	}

	/** @return the Entra token endpoint of the profile's tenant */
	public String tokenEndpoint() {
		return this.authority + "/" + this.tenantId + "/oauth2/v2.0/token";
	}

	/**
	 * @return what identifies the cached tokens of this profile, so a changed
	 *         setting is a different cache entry
	 */
	String cacheKey() {
		return String.join("|", this.name, this.authority, String.valueOf(this.tenantId),
				String.valueOf(this.blueprintClientId), String.valueOf(this.agentIdentityId), this.flow.name(),
				String.valueOf(this.agentUser), this.graphScope, String.valueOf(this.oboUserScope));
	}

	private String key(String setting) {
		return PREFIX + this.name + "_" + setting;
	}

	private static String setting(Function<String, String> settings, String name, String setting) {
		return trimToNull(settings.apply(PREFIX + name + "_" + setting));
	}

	private static String trimToNull(String value) {
		return ValueUtils.isBlank(value) ? null : value.trim();
	}

	private static String trimSlash(String value) {
		String out = value.trim();
		while (out.endsWith("/")) {
			out = out.substring(0, out.length() - 1);
		}
		return out;
	}

	static Set<String> list(String value) {
		if (ValueUtils.isBlank(value)) {
			return Collections.emptySet();
		}
		Set<String> out = new LinkedHashSet<>();
		Arrays.stream(value.split(",")).map(String::trim).filter(v -> !v.isEmpty()).forEach(out::add);
		return Collections.unmodifiableSet(out);
	}

	private static boolean contains(Set<String> values, String value) {
		if (value == null) {
			return false;
		}
		return values.stream().anyMatch(v -> v.equalsIgnoreCase(value.trim()));
	}

	public String getName() {
		return this.name;
	}

	public String getDisplayName() {
		return this.displayName == null ? this.name : this.displayName;
	}

	public String getTenantId() {
		return this.tenantId;
	}

	public String getBlueprintClientId() {
		return this.blueprintClientId;
	}

	String getBlueprintSecret() {
		return this.blueprintSecret;
	}

	String getCertificatePath() {
		return this.certificatePath;
	}

	String getCertificateThumbprint() {
		return this.certificateThumbprint;
	}

	String getManagedIdentity() {
		return this.managedIdentity;
	}

	public String getAgentIdentityId() {
		return this.agentIdentityId;
	}

	public Flow getFlow() {
		return this.flow;
	}

	public String getTargetUser() {
		return this.targetUser;
	}

	public String getAgentUser() {
		return this.agentUser;
	}

	public String getOboUserScope() {
		return this.oboUserScope;
	}

	public String getGraphScope() {
		return this.graphScope;
	}
}
