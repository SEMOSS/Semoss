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
package prerna.auth;

import java.io.Serializable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.io.connector.GenericTokenFiller;
import prerna.io.connector.IAccessTokenFiller;
import prerna.io.connector.adfs.AdfsTokenFiller;
import prerna.io.connector.dropbox.DropboxTokenFiller;
import prerna.io.connector.github.GithubTokenFiller;
import prerna.io.connector.gitlab.GitLabTokenFiller;
import prerna.io.connector.google.GoogleTokenFiller;
import prerna.io.connector.jira.JiraTokenFiller;
import prerna.io.connector.linkedin.LinkedInTokenFiller;
import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.io.connector.okta.OktaTokenFiller;
import prerna.io.connector.salesforce.SalesforceTokenFiller;
import prerna.io.connector.servicenow.ServiceNowTokenFiller;
import prerna.io.connector.siteminder.SiteminderTokenFiller;
import prerna.io.connector.surveymonkey.SurveyMonkeyTokenFiller;
import prerna.io.connector.twitter.TwitterTokenFiller;

public enum AuthProvider implements Serializable {

	// @formatter:off
	FORGEROCK("FORGEROCK", "Forgerock", true, GenericTokenFiller.class.getName()),
	GOOGLE("GOOGLE", "Google", true, GoogleTokenFiller.class.getName()), 
	GOOGLE_MAP("GOOGLE_MAP", "GoogleMap", true, null),
	GITHUB("GITHUB", "GitHub", true, GithubTokenFiller.class.getName()),
	GITLAB("GITLAB", "GitLab", true, GitLabTokenFiller.class.getName()),
	JIRA("JIRA", "Jira", true, JiraTokenFiller.class.getName()),
	KEYCLOAK("KEYCLOAK", "Keycloak", true, GenericTokenFiller.class.getName()),
	// Microsoft settings are also read under the alias prefix ms
	MICROSOFT("MICROSOFT", "Microsoft", true, MicrosoftTokenFiller.class.getName(), "ms"),
	SALESFORCE("SALESFORCE", "Salesforce", true, SalesforceTokenFiller.class.getName()),
	SERVICENOW("SERVICENOW", "ServiceNow", true, ServiceNowTokenFiller.class.getName()),
	SITEMINDER("SITEMINDER", "SiteMinder", true, SiteminderTokenFiller.class.getName()),
	SURVEYMONKEY("SURVEYMONKEY", "SurveyMonkey", true, SurveyMonkeyTokenFiller.class.getName()),
	ADFS("ADFS", "ADFS", true, AdfsTokenFiller.class.getName()),
	OKTA("OKTA", "Okta", true, OktaTokenFiller.class.getName()),

	// native login
	NATIVE("NATIVE", "Native", false, null),
	// saml
	SAML("SAML", "SAML", false, null),
	// using ldap
	LDAP("LDAP", "Active Directory", false, null),
	// linOTP
	LINOTP("LINOTP", "LinOTP", false, null),
	
	// this one is kinda special ...
	CAC("CAC", "CAC", false, null),
	WINDOWS_USER("WINDOWS_USER", "Windows NLTM", false, null),
	API_USER("API_USER", "API Login", false, null),
	
	// these are not used as much ...
	TWITTER("TWITTER", "Twitter", true, TwitterTokenFiller.class.getName()),
	DROPBOX("DROPBOX", "Dropbox", true, DropboxTokenFiller.class.getName()),
	LINKEDIN("LINKEDIN", "LinkedIn", true, LinkedInTokenFiller.class.getName()),

	// catch all for other OAuth
	GENERIC("GENERIC", "Generic", true, GenericTokenFiller.class.getName()),
	;
	// @formatter:on

	private static final Logger classLogger = LogManager.getLogger(AuthProvider.class);

	private String label;
	private String displayName;
	private boolean isOAuth;
	private String tokenFillerClass;
	private String socialPrefixAlias;

	AuthProvider(String label, String displayName, boolean isOAuth, String tokenFillerClass) {
		this(label, displayName, isOAuth, tokenFillerClass, null);
	}

	AuthProvider(String label, String displayName, boolean isOAuth, String tokenFillerClass, String socialPrefixAlias) {
		this.label = label;
		this.displayName = displayName;
		this.isOAuth = isOAuth;
		this.tokenFillerClass = tokenFillerClass;
		this.socialPrefixAlias = socialPrefixAlias;
	}

	public String getLabel() {
		return label;
	}

	/**
	 * The key this provider's settings use in social.properties: its lower-cased
	 * name, such as {@code microsoft} for {@code microsoft_client_id}. Settings are
	 * written under this key and read under it first.
	 *
	 * @return the social.properties key (no trailing underscore)
	 */
	public String getSocialPrefix() {
		return name().toLowerCase(Locale.ROOT);
	}

	/**
	 * The keys this provider's settings may use in social.properties, in the order
	 * they are read: {@link #getSocialPrefix()}, then the provider's alias when it
	 * has one, such as {@code microsoft} then {@code ms}.
	 *
	 * @return the social.properties keys (no trailing underscore)
	 */
	public List<String> getSocialPrefixes() {
		return socialPrefixAlias == null ? List.of(getSocialPrefix()) : List.of(getSocialPrefix(), socialPrefixAlias);
	}

	/**
	 * Instantiate the {@link IAccessTokenFiller} configured for this provider,
	 * falling back to {@link GenericTokenFiller} when none is set or instantiation
	 * fails. This lets the unified login endpoint pick the right provider strategy
	 * without naming any concrete filler class.
	 *
	 * @return a new token filler instance for this provider
	 */
	public IAccessTokenFiller newTokenFiller() {
		if (tokenFillerClass == null || tokenFillerClass.trim().isEmpty()) {
			return new GenericTokenFiller();
		}
		try {
			return (IAccessTokenFiller) Class.forName(tokenFillerClass).getDeclaredConstructor().newInstance();
		} catch (Exception e) {
			classLogger.error("Failed to instantiate token filler {} for provider {}; falling back to generic",
					tokenFillerClass, name(), e);
			return new GenericTokenFiller();
		}
	}

	/**
	 * Resolve the social.properties key for a raw {@code /login/{provider}} path
	 * value. Known providers (including aliases such as {@code ms}) resolve to
	 * their {@link #getSocialPrefix()}, such as {@code microsoft}; unknown values
	 * are returned as-is so a fully config-driven generic provider still reads its
	 * own {@code {value}_} properties.
	 *
	 * @param pathValue the raw provider path segment
	 * @return the canonical social.properties prefix key (no trailing underscore)
	 */
	public static String getSocialPrefixForPath(String pathValue) {
		if (pathValue == null) {
			return null;
		}
		AuthProvider provider = findProvider(pathValue);
		return provider != null ? provider.getSocialPrefix() : pathValue.toLowerCase(Locale.ROOT);
	}

	public String getDisplayName() {
		return displayName;
	}

	public boolean isOAuth() {
		return isOAuth;
	}

	public String getTokenFillerClass() {
		return tokenFillerClass;
	}

	@Override
	public String toString() {
		return getLabel();
	}

	/**
	 * Resolve provider names and social.properties aliases, retaining the generic
	 * fallback for unknown providers.
	 */
	public static AuthProvider getProviderFromString(String authProv) {
		AuthProvider provider = findProvider(authProv);
		return provider != null ? provider : AuthProvider.GENERIC;
	}

	/**
	 * Resolve a provider name or social.properties alias to its stored label.
	 * Unknown values (including custom group namespaces) and null are preserved.
	 *
	 * @param value provider name, configuration prefix, or custom group type
	 * @return the canonical provider label, or the original unknown value
	 */
	public static String getProviderLabel(String value) {
		AuthProvider provider = findProvider(value);
		return provider != null ? provider.getLabel() : value;
	}

	private static AuthProvider findProvider(String value) {
		return value == null ? null : getSocialPropKeysToEnum().get(value.trim().toLowerCase(Locale.ROOT));
	}

	/**
	 * Get all recognized social.properties keys, including provider aliases.
	 */
	public static Set<String> getSocialPropKeys() {
		return new HashSet<>(getSocialPropKeysToEnum().keySet());
	}

	public static Map<String, AuthProvider> getSocialPropKeysToEnum() {
		Map<String, AuthProvider> vals = new HashMap<>();
		for (AuthProvider auth : AuthProvider.values()) {
			// each key a provider's settings may use, such as microsoft and its alias ms
			for (String key : auth.getSocialPrefixes()) {
				vals.put(key, auth);
			}
		}
		return vals;
	}

}
