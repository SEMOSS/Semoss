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

import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.nimbusds.jwt.JWTClaimsSet;

import prerna.auth.AccessToken;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.HttpHelperUtility;
import prerna.security.OidcIdTokenVerifier;
import prerna.util.BeanFiller;
import prerna.util.SocialPropertiesUtil;
import prerna.util.ValueUtils;

/**
 * Base implementation of {@link IAccessTokenFiller} that owns the full OAuth2
 * authorization-code flow for a provider:
 * <ol>
 * <li>{@link #buildAuthorizeRedirect(String, String)} - the authorize
 * redirect</li>
 * <li>{@link #exchangeCodeForToken(String, String)} - code -&gt; token
 * exchange</li>
 * <li>{@link #fillAccessToken(AccessToken, String)} - userinfo -&gt; access
 * token</li>
 * </ol>
 * All three read their configuration from the social properties under the given
 * provider key, falling back to provider-specific defaults exposed as the
 * protected hooks below. A new provider is therefore added by defining an
 * {@link prerna.auth.AuthProvider} entry plus a subclass that overrides only
 * the hooks it needs - no changes are required in the web (Monolith) layer.
 */
public abstract class AbstractOAuthTokenFiller implements IAccessTokenFiller {

	protected static final Logger classLogger = LogManager.getLogger(AbstractOAuthTokenFiller.class);
	protected static final SocialPropertiesUtil socialData = SocialPropertiesUtil.getInstance();
	private static final String UTF8 = StandardCharsets.UTF_8.name();
	private static final ObjectMapper JSON = new ObjectMapper();

	// fallback redirect/callback URL used when the provider's redirect_uri is
	// not configured; supplied per request by the unified login endpoint
	private String defaultRedirectUri = null;

	@Override
	public void setDefaultRedirectUri(String defaultRedirectUri) {
		this.defaultRedirectUri = defaultRedirectUri;
	}

	/**
	 * Resolve the redirect URI for this provider: its configured
	 * {@code redirect_uri} when present, otherwise the fallback set via
	 * {@link #setDefaultRedirectUri(String)} (the current callback URL).
	 *
	 * @param providerKey the provider's key in social.properties
	 * @return the redirect URI to send to the provider
	 */
	protected String resolveRedirectUri(String providerKey) {
		return resolve(socialData.getProviderProperty(providerKey, "redirect_uri"), defaultRedirectUri);
	}

	// ------------------------------------------------------------------
	// provider override hooks - defaults keep everything driven by config
	// ------------------------------------------------------------------

	/**
	 * Default authorize endpoint used when the provider's {@code auth_url} is not
	 * set.
	 */
	protected String getDefaultAuthorizeUrl(String providerKey) {
		return null;
	}

	/**
	 * Default token endpoint used when the provider's {@code token_url} is not set.
	 */
	protected String getDefaultTokenUrl(String providerKey) {
		return null;
	}

	/**
	 * Default userinfo endpoint used when the provider's {@code userinfo_url} is
	 * not set. Returning {@code null}/empty means this provider does not fetch a
	 * profile at login time and {@link #fillAccessToken(AccessToken, String)}
	 * becomes a no-op.
	 */
	protected String getDefaultUserInfoUrl(String providerKey) {
		return null;
	}

	/**
	 * Default JMESPath query run against the JSON the IdP returns (from the
	 * userinfo endpoint, or the decoded id_token in {@link #usesIdToken() id_token
	 * mode}). It projects an ordered array of values out of that response, e.g.
	 * {@code [name, email, sub]} pulls three top-level fields; dotted/nested paths
	 * such as {@code result.name} are supported.
	 * <p>
	 * This is the "what to read from the provider" half;
	 * {@link #getDefaultBeanProps()} is the "where to put it" half. The two are
	 * matched by position.
	 */
	protected String getDefaultJsonPattern() {
		return null;
	}

	/**
	 * Default {@link prerna.auth.AccessToken} property names that receive the
	 * {@link #getDefaultJsonPattern() jsonPattern} results, matched by position:
	 * the i-th value the JMESPath query projects is written to the i-th property
	 * here (via a bean setter, e.g. {@code "name"} -&gt; {@code setName}). So a
	 * pattern of {@code [displayName, mail]} with beanProps {@code {"name",
	 * "email"}} maps the provider's {@code displayName} to {@code AccessToken.name}
	 * and its {@code mail} to {@code AccessToken.email}.
	 */
	protected String[] getDefaultBeanProps() {
		return null;
	}

	/** Default OAuth scope used when the provider's {@code scope} is not set. */
	protected String getDefaultScope(String providerKey) {
		return null;
	}

	/**
	 * The scope the sign in asks for: the provider's {@code scope} from
	 * social.properties, or the provider's default when that is not set.
	 *
	 * @param providerKey the provider's key in social.properties, such as
	 *                    {@code microsoft}
	 * @return the requested scopes as one string, or null when there are none
	 */
	public String getRequestedScope(String providerKey) {
		return resolve(socialData.getProviderProperty(providerKey, "scope"), getDefaultScope(providerKey));
	}

	/** Extra provider-specific query params appended to the authorize redirect. */
	protected Map<String, String> getExtraAuthorizeParams(String providerKey) {
		return new LinkedHashMap<>();
	}

	/**
	 * Whether {@code &response_mode=query} is appended to the authorize redirect.
	 */
	protected boolean includeResponseMode() {
		return true;
	}

	/** Whether {@code scope} is sent as part of the token exchange request. */
	protected boolean includeScopeInTokenRequest() {
		return false;
	}

	/**
	 * Whether this provider is OIDC-style and carries the user's claims inside the
	 * {@code id_token} itself. When {@code true} the token exchange requests an id
	 * token and {@link #fillAccessToken(AccessToken, String)} parses the JWT
	 * payload instead of calling a userinfo endpoint.
	 */
	protected boolean usesIdToken() {
		return false;
	}

	/**
	 * Whether the userinfo endpoint must be called with an HTTP POST rather than a
	 * GET (e.g. Dropbox's {@code /users/get_current_account}). Only consulted when
	 * {@link #usesIdToken()} is {@code false}.
	 */
	protected boolean userInfoUsesPost() {
		return false;
	}

	// ------------------------------------------------------------------
	// step 1: authorize redirect
	// ------------------------------------------------------------------

	@Override
	public String buildAuthorizeRedirect(String providerKey, String state) {
		String clientId = socialData.getProviderProperty(providerKey, "client_id");
		String redirectUri = resolveRedirectUri(providerKey);
		String scope = getRequestedScope(providerKey);
		String authUrl = resolve(socialData.getProviderProperty(providerKey, "auth_url"),
				getDefaultAuthorizeUrl(providerKey));

		if (ValueUtils.isBlank(authUrl)) {
			throw new IllegalArgumentException("Authorize URL can not be null or empty");
		}

		StringBuilder sb = new StringBuilder(authUrl);
		sb.append(authUrl.contains("?") ? "&" : "?");
		sb.append("client_id=").append(clientId);
		sb.append("&response_type=code");
		sb.append("&redirect_uri=").append(encode(redirectUri));
		if (includeResponseMode()) {
			sb.append("&response_mode=query");
		}
		if (!ValueUtils.isBlank(scope)) {
			sb.append("&scope=").append(encode(scope));
		}
		sb.append("&state=").append(state);
		for (Map.Entry<String, String> extra : getExtraAuthorizeParams(providerKey).entrySet()) {
			sb.append("&").append(extra.getKey()).append("=").append(extra.getValue());
		}

		String redirectUrl = sb.toString();
		classLogger.debug("Sending redirect for provider {}", providerKey);
		return redirectUrl;
	}

	// ------------------------------------------------------------------
	// step 2: authorization code -> access token
	// ------------------------------------------------------------------

	@Override
	public AccessToken exchangeCodeForToken(String providerKey, String code) {
		String clientId = socialData.getProviderProperty(providerKey, "client_id");
		String clientSecret = socialData.getProviderProperty(providerKey, "secret_key");
		String redirectUri = resolveRedirectUri(providerKey);
		String scope = getRequestedScope(providerKey);
		String tokenUrl = resolve(socialData.getProviderProperty(providerKey, "token_url"),
				getDefaultTokenUrl(providerKey));

		if (ValueUtils.isBlank(tokenUrl)) {
			throw new IllegalArgumentException("Token URL can not be null or empty");
		}

		Map<String, String> params = new HashMap<>();
		params.put("client_id", clientId);
		params.put("redirect_uri", redirectUri);
		params.put("code", code);
		params.put("grant_type", "authorization_code");
		params.put("client_secret", clientSecret);
		if (includeScopeInTokenRequest() && !ValueUtils.isBlank(scope)) {
			params.put("scope", scope);
		}

		if (usesIdToken()) {
			return HttpHelperUtility.getIdToken(tokenUrl, params, true, true);
		}
		return HttpHelperUtility.getAccessToken(tokenUrl, params, true, true);
	}

	// ------------------------------------------------------------------
	// step 3: fill user profile from userinfo endpoint
	// ------------------------------------------------------------------

	@Override
	public void fillAccessToken(AccessToken accessToken, String providerKey) {
		String jsonPattern = resolve(socialData.getProviderProperty(providerKey, "jsonPattern"),
				getDefaultJsonPattern());
		String[] beanProps = parseBeanProps(socialData.getProviderProperty(providerKey, "beanProps"));
		if (beanProps == null || beanProps.length == 0) {
			beanProps = getDefaultBeanProps();
		}
		boolean sanitize = Boolean.parseBoolean(socialData.getProviderProperty(providerKey, "sanitizeUserResponse"));

		String output;
		if (usesIdToken()) {
			// OIDC: the claims live in the id_token JWT itself, no userinfo call
			output = verifyIdTokenAndGetClaimsJson(accessToken.getAccess_token(), providerKey);
		} else {
			String userInfoUrl = resolve(socialData.getProviderProperty(providerKey, "userinfo_url"),
					getDefaultUserInfoUrl(providerKey));
			// no userinfo endpoint => profile is fetched lazily elsewhere; nothing to fill
			if (ValueUtils.isBlank(userInfoUrl)) {
				return;
			}
			output = userInfoUsesPost()
					? HttpHelperUtility.makePostCall(userInfoUrl, accessToken.getAccess_token(), null, true)
					: HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(), userInfoUrl,
							HttpHelperUtility.bearerJsonHeaders(accessToken.getAccess_token()));
		}

		if (sanitize) {
			output = output.replace("\\", "\\\\");
		}
		BeanFiller.fillFromJson(output, jsonPattern, beanProps, accessToken);
	}

	// ------------------------------------------------------------------
	// legacy signatures - still used by the /userinfo and /login2 endpoints
	// ------------------------------------------------------------------

	@Override
	public void fillAccessToken(AccessToken accessToken, String userInfoUrl, String jsonPattern, String[] beanProps,
			Map<String, Object> params) {
		fillAccessToken(accessToken, userInfoUrl, jsonPattern, beanProps, params, false);
	}

	@Override
	public void fillAccessToken(AccessToken accessToken, String userInfoUrl, String jsonPattern, String[] beanProps,
			Map<String, Object> params, boolean sanitizeResponse) {
		userInfoUrl = resolve(userInfoUrl, getDefaultUserInfoUrl(null));
		jsonPattern = resolve(jsonPattern, getDefaultJsonPattern());
		if (beanProps == null || beanProps.length == 0) {
			beanProps = getDefaultBeanProps();
		}
		fetchAndFill(accessToken, userInfoUrl, jsonPattern, beanProps, params, sanitizeResponse);
	}

	// ------------------------------------------------------------------
	// shared helpers
	// ------------------------------------------------------------------

	private void fetchAndFill(AccessToken accessToken, String userInfoUrl, String jsonPattern, String[] beanProps,
			Map<String, Object> params, boolean sanitize) {
		String output = HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(),
				HttpHelperUtility.withQueryParameters(userInfoUrl, params),
				HttpHelperUtility.bearerJsonHeaders(accessToken.getAccess_token()));
		if (sanitize) {
			output = output.replace("\\", "\\\\");
		}
		BeanFiller.fillFromJson(output, jsonPattern, beanProps, accessToken);
	}

	/**
	 * Generic implementation of the group lookup shared by all OAuth providers.
	 * <p>
	 * Gated by the provider's {@code groups} setting; when enabled, fetches its
	 * {@code group_url} with the access token and parses the response either as a
	 * delimited string ({@code group_string_return} + {@code group_string_regex})
	 * or as a flat JSON array ({@code groupJsonPattern}). The resulting groups are
	 * stored on the token, with the group type set to the token's provider.
	 * Providers that expose groups differently (e.g. the Microsoft Graph API) can
	 * override this hook.
	 */
	@Override
	public void fillUserGroups(AccessToken accessToken, String providerKey) {
		if (!Boolean.parseBoolean(socialData.getProviderProperty(providerKey, "groups"))) {
			return;
		}
		String group_url = socialData.getProviderProperty(providerKey, "group_url");
		String groupsJson = HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(), group_url,
				HttpHelperUtility.bearerJsonHeaders(accessToken.getAccess_token()));
		boolean sanitizeGroupResponse = Boolean
				.parseBoolean(socialData.getProviderProperty(providerKey, "sanitizeGroupResponse"));
		if (sanitizeGroupResponse) {
			groupsJson = groupsJson.replace("\\", "\\\\");
		}
		Set<String> userGroups = new HashSet<String>();
		boolean groupStringResponse = Boolean
				.parseBoolean(socialData.getProviderProperty(providerKey, "group_string_return"));
		if (groupStringResponse) {
			String groupJsonPattern = socialData.getProviderProperty(providerKey, "groupJsonPattern");
			JsonNode result = BeanFiller.getJmesResult(groupsJson, groupJsonPattern);
			try {
				String groupText = result.asText();
				String regexPattern = socialData.getProviderProperty(providerKey, "group_string_regex");
				try {
					Pattern.compile(regexPattern);
				} catch (PatternSyntaxException e) {
					classLogger.error("Invalid group_string_regex for provider {}", providerKey, e);
					throw new SemossPixelException("Pattern input is not a valid regex");
				}
				String[] groups = groupText.split(regexPattern);
				for (String group : groups) {
					userGroups.add(group);
				}
			} catch (SemossPixelException e) {
				throw e;
			} catch (Exception e) {
				classLogger.error("Could not parse group string response for provider {}", providerKey, e);
				throw new SemossPixelException("Could not parse response as string");
			}
		} else {
			String groupJsonPattern = socialData.getProviderProperty(providerKey, "groupJsonPattern");
			JsonNode result = BeanFiller.getJmesResult(groupsJson, groupJsonPattern);
			if ((result instanceof ArrayNode) && result.get(0) instanceof ObjectNode) {
				throw new SemossPixelException("Group result must return flat array. Please check groupJsonPattern");
			}
			for (int inputIndex = 0; result != null && inputIndex < result.size(); inputIndex++) {
				userGroups.add(result.get(inputIndex).asText());
			}
		}
		accessToken.setUserGroups(userGroups);
		accessToken.setUserGroupType(accessToken.getProvider().toString());
	}

	/**
	 * Returns {@code configured} when it holds a non-blank value, else
	 * {@code fallback}.
	 */
	protected String resolve(String configured, String fallback) {
		return ValueUtils.isBlank(configured) ? fallback : configured;
	}

	/**
	 * Parse a comma-separated beanProps value, or {@code null} when not configured.
	 */
	protected static String[] parseBeanProps(String beanProps) {
		if (ValueUtils.isBlank(beanProps)) {
			return null;
		}
		return beanProps.split(",", -1);
	}

	/**
	 * Verifies an id_token's signature against the provider's published JWKS
	 * (see {@link OidcIdTokenVerifier}) and returns its claims as a JSON string.
	 * Requires the provider's {@code jwks_url} and {@code issuer} settings to be
	 * configured; fails closed (throws) rather than trusting an unverified
	 * token when they are not, or when verification itself fails for any
	 * reason - a wrong signature, an unexpected algorithm, an issuer/audience
	 * mismatch, or an expired token.
	 *
	 * @param idToken     a compact JWS id_token ({@code header.payload.signature})
	 * @param providerKey the provider's name, alias or configured key, read the
	 *                    same way as its other settings
	 * @return the verified claims, serialized as a JSON string
	 */
	private static String verifyIdTokenAndGetClaimsJson(String idToken, String providerKey) {
		String jwksUrl = socialData.getProviderProperty(providerKey, "jwks_url");
		String issuer = socialData.getProviderProperty(providerKey, "issuer");
		String clientId = socialData.getProviderProperty(providerKey, "client_id");
		try {
			JWTClaimsSet claims = OidcIdTokenVerifier.verify(idToken, jwksUrl, issuer, clientId);
			return JSON.writeValueAsString(claims.toJSONObject());
		} catch (Exception e) {
			throw new SemossPixelException("Failed to verify id_token", e);
		}
	}

	private static String encode(String value) {
		try {
			return URLEncoder.encode(value, UTF8);
		} catch (UnsupportedEncodingException e) {
			// UTF-8 is always supported
			throw new IllegalStateException(e);
		}
	}

}
