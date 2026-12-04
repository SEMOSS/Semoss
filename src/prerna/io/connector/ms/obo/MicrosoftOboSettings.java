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
package prerna.io.connector.ms.obo;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;

import prerna.util.SocialPropertiesUtil;
import prerna.util.ValueUtils;

/**
 * How this deployment's Microsoft reactors get their Graph token.
 *
 * <p>
 * {@code ms_agent_mode} is {@code user} (the default): each reactor uses the
 * signed in user's own Microsoft login, as it always has. Or it is {@code obo}:
 * the reactor acts on the user's behalf through a Microsoft Entra agent
 * identity. The user still signs in to Microsoft; their login is exchanged,
 * through the agent identity's blueprint, for a Graph token the agent identity
 * holds for that user. Graph sees the same user, with the delegated permissions
 * granted to the agent identity.
 * </p>
 *
 * <p>
 * The settings, all in {@code social.properties}:
 * </p>
 * <ul>
 * <li>{@code ms_agent_mode}: {@code user} or {@code obo}</li>
 * <li>{@code ms_agent_tenant}: blank uses {@code ms_tenant}</li>
 * <li>{@code ms_agent_authority}: blank is
 * {@code https://login.microsoftonline.com}</li>
 * <li>{@code ms_agent_blueprint_client_id}: the agent identity blueprint's app
 * id</li>
 * <li>the blueprint's credential, one of: {@code ms_agent_blueprint_secret};
 * {@code ms_agent_blueprint_certificate_path} with
 * {@code ms_agent_blueprint_certificate_thumbprint}; or
 * {@code ms_agent_blueprint_managed_identity} ({@code system} or a
 * user-assigned client id)</li>
 * <li>{@code ms_agent_identity_id}: the agent identity's client id</li>
 * <li>{@code ms_agent_obo_user_scope}: what the user's login is redeemed for,
 * as the assertion; blank is
 * {@code api://<blueprint_client_id>/access_as_user}</li>
 * <li>{@code ms_agent_graph_scope}: blank is
 * {@code https://graph.microsoft.com/.default}</li>
 * </ul>
 */
public final class MicrosoftOboSettings {

	static final String DEFAULT_AUTHORITY = "https://login.microsoftonline.com";
	static final String DEFAULT_GRAPH_SCOPE = "https://graph.microsoft.com/.default";
	/** Tenant names that stand for more than one tenant. */
	private static final Set<String> SHARED_TENANTS = Set.of("common", "organizations", "consumers");

	private final boolean obo;
	private final String authority;
	private final String tenantId;
	private final String blueprintClientId;
	private final String blueprintSecret;
	private final String certificatePath;
	private final String certificateThumbprint;
	private final String managedIdentity;
	private final String agentIdentityId;
	private final String oboUserScope;
	private final String graphScope;

	/**
	 * @param settings where settings are read from, by key
	 */
	public MicrosoftOboSettings(Function<String, String> settings) {
		String mode = get(settings, "ms_agent_mode");
		if (mode == null || mode.equalsIgnoreCase("user")) {
			this.obo = false;
		} else if (mode.equalsIgnoreCase("obo")) {
			this.obo = true;
		} else {
			throw new IllegalArgumentException(
					"ms_agent_mode is '" + mode + "'. Use user (the default) or obo.");
		}
		String authority = get(settings, "ms_agent_authority");
		this.authority = trimSlash(authority == null ? DEFAULT_AUTHORITY : authority);
		String tenant = get(settings, "ms_agent_tenant");
		this.tenantId = tenant == null ? get(settings, "ms_tenant") : tenant;
		this.blueprintClientId = get(settings, "ms_agent_blueprint_client_id");
		this.blueprintSecret = get(settings, "ms_agent_blueprint_secret");
		this.certificatePath = get(settings, "ms_agent_blueprint_certificate_path");
		this.certificateThumbprint = get(settings, "ms_agent_blueprint_certificate_thumbprint");
		this.managedIdentity = get(settings, "ms_agent_blueprint_managed_identity");
		this.agentIdentityId = get(settings, "ms_agent_identity_id");
		String userScope = get(settings, "ms_agent_obo_user_scope");
		this.oboUserScope = userScope != null || this.blueprintClientId == null ? userScope
				: "api://" + this.blueprintClientId + "/access_as_user";
		String graphScope = get(settings, "ms_agent_graph_scope");
		this.graphScope = graphScope == null ? DEFAULT_GRAPH_SCOPE : graphScope;
	}

	/**
	 * @return the deployment's settings, read now so a change is used on the next
	 *         reactor run
	 */
	public static MicrosoftOboSettings fromSocialProperties() {
		SocialPropertiesUtil social = SocialPropertiesUtil.getInstance();
		return new MicrosoftOboSettings(social::getProperty);
	}

	/**
	 * @return true when the Microsoft reactors act on the user's behalf through
	 *         the agent identity; false for the user's own login
	 */
	public boolean isObo() {
		return this.obo;
	}

	/**
	 * @return the settings the on-behalf-of flow needs that are not set; empty
	 *         when it is complete
	 */
	public List<String> missingSettings() {
		List<String> missing = new ArrayList<>();
		if (this.tenantId == null) {
			missing.add("ms_agent_tenant (or ms_tenant)");
		} else if (SHARED_TENANTS.contains(this.tenantId.toLowerCase(Locale.ROOT))) {
			// the blueprint asks for its exchange token in its own tenant; Entra
			// refuses client credentials at common, organizations and consumers
			missing.add("ms_agent_tenant (the agent's tenant id or domain; '" + this.tenantId
					+ "' names no one tenant)");
		}
		if (this.blueprintClientId == null) {
			missing.add("ms_agent_blueprint_client_id");
		}
		if (this.agentIdentityId == null) {
			missing.add("ms_agent_identity_id");
		}
		boolean certificate = this.certificatePath != null || this.certificateThumbprint != null;
		if (certificate && (this.certificatePath == null || this.certificateThumbprint == null)) {
			missing.add("ms_agent_blueprint_certificate_path and ms_agent_blueprint_certificate_thumbprint");
		} else if (this.blueprintSecret == null && !certificate && this.managedIdentity == null) {
			missing.add("ms_agent_blueprint_secret (or a certificate, or ms_agent_blueprint_managed_identity)");
		}
		return missing;
	}

	/** @return the Entra token endpoint of the agent's tenant */
	public String tokenEndpoint() {
		return this.authority + "/" + this.tenantId + "/oauth2/v2.0/token";
	}

	/**
	 * @return what identifies tokens made with these settings, so a changed
	 *         setting is a different cache entry
	 */
	String cacheKey() {
		return String.join("|", this.authority, String.valueOf(this.tenantId), String.valueOf(this.blueprintClientId),
				String.valueOf(this.agentIdentityId), String.valueOf(this.oboUserScope), this.graphScope);
	}

	private static String get(Function<String, String> settings, String key) {
		String value = settings.apply(key);
		return ValueUtils.isBlank(value) ? null : value.trim();
	}

	private static String trimSlash(String value) {
		String out = value.trim();
		while (out.endsWith("/")) {
			out = out.substring(0, out.length() - 1);
		}
		return out.toLowerCase(Locale.ROOT).startsWith("http") ? out : "https://" + out;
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

	public String getOboUserScope() {
		return this.oboUserScope;
	}

	public String getGraphScope() {
		return this.graphScope;
	}
}
