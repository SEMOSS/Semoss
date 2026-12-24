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
package prerna.security;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UnsupportedEncodingException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import javax.net.ssl.HostnameVerifier;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.hc.client5.http.ClientProtocolException;
import org.apache.hc.client5.http.DnsResolver;
import org.apache.hc.client5.http.SystemDefaultDnsResolver;
import org.apache.hc.client5.http.classic.methods.HttpDelete;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpHead;
import org.apache.hc.client5.http.classic.methods.HttpPatch;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpPut;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.cookie.CookieStore;
import org.apache.hc.client5.http.entity.UrlEncodedFormEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.HttpsSupport;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpRequestInterceptor;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.FileEntity;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.http.ssl.TLS;
import org.apache.hc.core5.net.URIAuthority;
import org.apache.hc.core5.reactor.ssl.SSLBufferMode;
import org.apache.hc.core5.ssl.SSLContextBuilder;
import org.apache.hc.core5.ssl.TrustStrategy;
import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.GsonBuilder;

import prerna.auth.AccessToken;
import prerna.io.connector.antivirus.VirusScannerUtils;
import prerna.reactor.project.BuildAndPublishAppReactor;
import prerna.util.Constants;
import prerna.util.SandboxedClassLoading;
import prerna.util.SandboxedJavaExecution;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.unoserver.Unoserver;

public final class HttpHelperUtility {

	private static final Logger classLogger = LogManager.getLogger(HttpHelperUtility.class.getName());

	private static ObjectMapper mapper = new ObjectMapper();
	private static final int MAX_ERROR_RESPONSE_CHARS = 500;

	private static final StackWalker CALLERS = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE);

	/** How long a client waits to connect to an external agent, in seconds. */
	private static final int EXTERNAL_AGENT_CONNECT_SECONDS = 10;

	/**
	 * The methods that hand out a client. A project's custom reactor uses the
	 * request methods instead.
	 */
	private static final Set<String> CLIENT_BUILDERS = Set.of("getCustomClient", "getPlatformClient",
			"getSystemClient", "getExternalAgentClient");

	/**
	 * Checks the host of every request a client sends, including each redirect it
	 * follows, against the whitelist and the blacklist.
	 */
	private static final HttpRequestInterceptor URL_RULES = (request, entity, context) -> {
		URIAuthority authority = request.getAuthority();
		if (authority != null) {
			UrlAccessRules.checkHost(authority.getHostName());
		}
	};

	/**
	 * Builds a custom Apache HttpClient instance for connector requests.
	 * <p>
	 * The client trusts every certificate and does not check host names, so it
	 * reaches servers with self-signed or internal certificates. It takes the JVM's
	 * proxy settings, can load client key material from a keystore for mutual TLS,
	 * and applies the whitelist and the blacklist to every request, redirect and
	 * resolved address. {@link #getSystemClient()} is the same client with the
	 * server's certificate checked.
	 * </p>
	 *
	 * @param cookieStore  optional cookie store to attach to the client
	 * @param keyStore     optional path to a keystore file that contains client
	 *                     certificates
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password; when omitted, {@code keyStorePass}
	 *                     is used
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getCustomClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass) {
		return getCustomClient(cookieStore, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getCustomClient(CookieStore, String, String, String)}, with a
	 * limit on how long a request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getCustomClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass, Timeout timeout) {
		return buildClient(cookieStore, keyStore, keyStorePass, keyPass, timeout, Set.of(), true, false);
	}

	/**
	 * Builds an Apache HttpClient that checks every server's certificate and host
	 * name against the JVM's truststore, the one {@code javax.net.ssl.trustStore}
	 * names or the JDK's own {@code cacerts}. Requests that carry a sign in, such
	 * as an OAuth token exchange or the user information read with its token, use
	 * it. Everything else matches
	 * {@link #getCustomClient(CookieStore, String, String, String)}: the JVM's
	 * proxy settings, and the whitelist and the blacklist on every request,
	 * redirect and resolved address.
	 *
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getSystemClient() {
		return getSystemClient(null, null, null, null, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getSystemClient()}, with a cookie store and client key
	 * material for mutual TLS.
	 *
	 * @param cookieStore  optional cookie store to attach to the client
	 * @param keyStore     optional path to a keystore file that contains client
	 *                     certificates
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password; when omitted, {@code keyStorePass}
	 *                     is used
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getSystemClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass) {
		return getSystemClient(cookieStore, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getSystemClient(CookieStore, String, String, String)}, with a
	 * limit on how long a request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getSystemClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass, Timeout timeout) {
		return buildClient(cookieStore, keyStore, keyStorePass, keyPass, timeout, Set.of(), false, false);
	}

	/**
	 * Builds the client the platform uses to call its own services: the endpoint
	 * the scheduler runs jobs through, {@link Constants#SCHEDULER_ENDPOINT} in
	 * RDF_Map; the document conversion service, {@link Unoserver#UNOSERVER} in
	 * RDF_Map or the environment; and the service that builds a project's client
	 * app, {@link BuildAndPublishAppReactor#NODE_SERVER_ENDPOINT} in RDF_Map.
	 * Requests to the hosts those settings name do not go through the whitelist and
	 * the blacklist, so a list that closes localhost or the internal network leaves
	 * scheduled jobs, conversions and app builds running. A request to any other
	 * host, such as a redirect, follows the lists. Everything else matches
	 * {@link #getCustomClient(CookieStore, String, String, String)}.
	 *
	 * @param cookieStore  optional cookie store to attach to the client
	 * @param keyStore     optional path to a keystore file that contains client
	 *                     certificates
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password; when omitted, {@code keyStorePass}
	 *                     is used
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getPlatformClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass) {
		return getPlatformClient(cookieStore, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getPlatformClient(CookieStore, String, String, String)}, with
	 * a limit on how long a request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return configured {@link CloseableHttpClient}
	 */
	public static CloseableHttpClient getPlatformClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass, Timeout timeout) {
		return buildClient(cookieStore, keyStore, keyStorePass, keyPass, timeout, platformServiceHosts(), true, false);
	}

	/**
	 * The hosts of the platform's own services, read from the URLs an admin set for
	 * the scheduler endpoint, unoserver and the node builder.
	 *
	 * @return the hosts, matched without regard to case; empty when none is set
	 */
	private static Set<String> platformServiceHosts() {
		Set<String> hosts = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
		addServiceHost(hosts, Constants.SCHEDULER_ENDPOINT, Utility.getDIHelperProperty(Constants.SCHEDULER_ENDPOINT));
		addServiceHost(hosts, Unoserver.UNOSERVER, Unoserver.findConfiguredUrl());
		addServiceHost(hosts, BuildAndPublishAppReactor.NODE_SERVER_ENDPOINT,
				BuildAndPublishAppReactor.findConfiguredUrl());
		return hosts;
	}

	/**
	 * Adds the host of one service's URL to the platform's service hosts.
	 *
	 * @param hosts   the hosts to add to
	 * @param setting the name of the setting that holds the URL, for the log
	 * @param url     the URL the setting holds, or null
	 */
	private static void addServiceHost(Set<String> hosts, String setting, String url) {
		String trimmed = ValueUtils.trimToNull(url);
		if (trimmed == null) {
			return;
		}
		try {
			String host = URI.create(trimmed).getHost();
			if (host != null) {
				hosts.add(host);
			}
		} catch (IllegalArgumentException e) {
			classLogger.warn("{} is not a valid URL, so its host stays under the request lists", setting);
		}
	}

	/**
	 * A client that calls an external agent, whose address a person entered. It
	 * checks the server's certificate, applies the whitelist and the blacklist, and
	 * connects only to a public address or one an admin listed
	 * ({@link UrlAccessRules#checkExternalAgentAddresses}). It follows no redirect,
	 * so a sign in is never carried to another host.
	 *
	 * @param readTimeout how long a request waits for each read
	 * @return the client, for the caller to close
	 */
	public static CloseableHttpClient getExternalAgentClient(Timeout readTimeout) {
		return buildClient(null, null, null, null, readTimeout, Set.of(), false, true);
	}

	/**
	 * Builds a client that takes the JVM's proxy settings, can load client key
	 * material for mutual TLS, and applies the whitelist and the blacklist to every
	 * request and to every address a host resolves to. It either trusts every
	 * certificate without checking host names, or checks both against the JVM's
	 * truststore.
	 *
	 * @param cookieStore   optional cookie store to attach to the client
	 * @param keyStore      optional path to a keystore file
	 * @param keyStorePass  password for the keystore
	 * @param keyPass       optional key password
	 * @param timeout       how long a request waits to connect and for each read
	 * @param platformHosts hosts of the platform's own services that the lists do
	 *                      not apply to; empty for none
	 * @param trustAll      true to trust every certificate without checking host
	 *                      names; false to check both against the JVM's truststore
	 * @param externalAgent true for a client that calls an external agent: its host
	 *                      must have a public address or be listed by an admin, and
	 *                      it follows no redirect, repeats no request by itself and
	 *                      connects within {@value #EXTERNAL_AGENT_CONNECT_SECONDS}
	 *                      seconds
	 * @return configured {@link CloseableHttpClient}
	 */
	private static CloseableHttpClient buildClient(CookieStore cookieStore, String keyStore, String keyStorePass,
			String keyPass, Timeout timeout, Set<String> platformHosts, boolean trustAll, boolean externalAgent) {
		Caller caller = caller();
		boolean projectCaller = caller.isProjectCode();
		if (projectCaller && CLIENT_BUILDERS.contains(caller.entered())) {
			throw new SecurityException("HttpHelperUtility." + caller.entered()
					+ " is not permitted in project reactors; use the request methods of HttpHelperUtility");
		}
		if (projectCaller) {
			keyStore = SandboxedJavaExecution.sandboxedPath(keyStore);
		}

		TrustStrategy trustStrategy = new TrustStrategy() {
			@Override
			public boolean isTrusted(X509Certificate[] chain, String authType) throws CertificateException {
				return true;
			}
		};

		HostnameVerifier verifier = trustAll ? NoopHostnameVerifier.INSTANCE
				: HttpsSupport.getDefaultHostnameVerifier();
		DefaultClientTlsStrategy tlsStrategy = null;

		try {
			SSLContextBuilder sslContextBuilder = trustAll ? SSLContextBuilder.create().loadTrustMaterial(trustStrategy)
					: SSLContextBuilder.create().loadTrustMaterial((KeyStore) null, null);

			// add the cert if required
			if (keyStore != null && !keyStore.isEmpty() && keyStorePass != null && !keyStorePass.isEmpty()) {
				File keyStoreF = new File(keyStore);
				if (!keyStoreF.exists() && !keyStoreF.isFile()) {
					classLogger.warn("Defined a keystore to use in the request but the file {} does not exist",
							keyStoreF.getAbsolutePath());
				} else {
					if (keyPass == null || keyPass.isEmpty()) {
						sslContextBuilder.loadKeyMaterial(keyStoreF, keyStorePass.toCharArray(),
								keyStorePass.toCharArray());
					} else {
						sslContextBuilder.loadKeyMaterial(keyStoreF, keyStorePass.toCharArray(), keyPass.toCharArray());
					}
				}
			}

			tlsStrategy = new DefaultClientTlsStrategy(sslContextBuilder.build(),
					new String[] { TLS.V_1_2.getId(), TLS.V_1_3.getId() }, // Removed deprecated TLS versions
					null, // Use default cipher suites
					SSLBufferMode.DYNAMIC, verifier);

		} catch (Exception e) {
			classLogger.error("Failed to configure TLS strategy or keystore while creating an HTTP client", e);
		}

		PoolingHttpClientConnectionManager connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
				.setTlsSocketStrategy(tlsStrategy)
				.setDnsResolver(new RuleCheckingDnsResolver(projectCaller, platformHosts, externalAgent)).build();

		connectionManager.setDefaultConnectionConfig(ConnectionConfig.custom()
				.setConnectTimeout(externalAgent ? Timeout.ofSeconds(EXTERNAL_AGENT_CONNECT_SECONDS) : timeout).build());

		HttpClientBuilder builder = HttpClients.custom().useSystemProperties();
		if (cookieStore != null) {
			builder.setDefaultCookieStore(cookieStore);
		}
		builder.setConnectionManager(connectionManager);
		if (externalAgent) {
			builder.disableRedirectHandling().disableAutomaticRetries();
		}
		builder.setDefaultRequestConfig(
				RequestConfig.custom().setConnectionRequestTimeout(timeout).setResponseTimeout(timeout).build());
		builder.addRequestInterceptorFirst(platformHosts.isEmpty() ? URL_RULES : (request, entity, context) -> {
			URIAuthority authority = request.getAuthority();
			if (authority != null && !platformHosts.contains(authority.getHostName())) {
				UrlAccessRules.checkHost(authority.getHostName());
			}
		});
		return builder.build();
	}

	/**
	 * Finds how this class was entered: the first class on the stack that is not
	 * this one, and the method of this class it called.
	 *
	 * @return the caller
	 */
	private static Caller caller() {
		return CALLERS.walk(frames -> {
			String entered = null;
			for (StackWalker.StackFrame frame : (Iterable<StackWalker.StackFrame>) frames::iterator) {
				Class<?> declaring = frame.getDeclaringClass();
				if (declaring == HttpHelperUtility.class
						|| declaring.getName().startsWith(HttpHelperUtility.class.getName() + "$")) {
					entered = frame.getMethodName();
					continue;
				}
				return new Caller(declaring, entered);
			}
			return new Caller(null, entered);
		});
	}

	/**
	 * A local path a caller passed in. For a project's custom reactor it follows
	 * the sandbox path rule.
	 *
	 * @param path the path the caller passed
	 * @return the path to use
	 */
	private static String callerPath(String path) {
		return caller().isProjectCode() ? SandboxedJavaExecution.sandboxedPath(path) : path;
	}

	/**
	 * How this class was entered.
	 *
	 * @param type    the class that called this one, or null
	 * @param entered the method of this class it called
	 */
	private record Caller(Class<?> type, String entered) {

		/**
		 * True when a project's custom reactor made the call.
		 *
		 * @return true if the caller is project code
		 */
		boolean isProjectCode() {
			return SandboxedClassLoading.isProjectClass(this.type);
		}
	}

	/**
	 * Resolves a host the usual way, then applies the address rules to what it
	 * resolved to. The client connects to the addresses this returns, so a host
	 * cannot pass the check with one address and connect to another.
	 */
	private static final class RuleCheckingDnsResolver implements DnsResolver {

		private final boolean projectCaller;
		private final Set<String> platformHosts;
		private final boolean externalAgent;

		/**
		 * A resolver for one client.
		 *
		 * @param projectCaller whether a project's custom reactor asked for the client
		 * @param platformHosts hosts of the platform's own services that the address
		 *                      rules do not apply to; empty for none
		 * @param externalAgent whether the client calls an external agent, whose host
		 *                      must have a public address or be listed by an admin
		 */
		RuleCheckingDnsResolver(boolean projectCaller, Set<String> platformHosts, boolean externalAgent) {
			this.projectCaller = projectCaller;
			this.platformHosts = platformHosts;
			this.externalAgent = externalAgent;
		}

		@Override
		public InetAddress[] resolve(String host) throws UnknownHostException {
			InetAddress[] addresses = SystemDefaultDnsResolver.INSTANCE.resolve(host);
			if (host == null || !this.platformHosts.contains(host)) {
				UrlAccessRules.checkAddresses(host, addresses, this.projectCaller);
			}
			if (this.externalAgent) {
				UrlAccessRules.checkExternalAgentAddresses(host, addresses);
			}
			return addresses;
		}

		@Override
		public String resolveCanonicalHostname(String host) throws UnknownHostException {
			return SystemDefaultDnsResolver.INSTANCE.resolveCanonicalHostname(host);
		}
	}

	/**
	 * Executes an HTTP GET request and returns the response body as UTF-8 text.
	 *
	 * @param url          target URL
	 * @param headerMap    optional request headers
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String getRequest(String url, Map<String, String> headerMap, String keyStore, String keyStorePass,
			String keyPass) {
		return getRequest(url, headerMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Executes an HTTP GET request and returns the response body as UTF-8 text,
	 * taking only JDK types.
	 *
	 * @param url       target URL
	 * @param headerMap optional request headers
	 * @param timeout   how long the request waits to connect and for each read of
	 *                  the response; null waits for as long as the server stays
	 *                  silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the URL cannot be reached or the limit
	 *                                  passes
	 */
	public static String getRequest(String url, Map<String, String> headerMap, Duration timeout) {
		return getRequest(url, headerMap, null, null, null, toTimeout(timeout));
	}

	/**
	 * Same as {@link #getRequest(String, Map, String, String, String)}, with a
	 * limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String getRequest(String url, Map<String, String> headerMap, String keyStore, String keyStorePass,
			String keyPass, Timeout timeout) {
		return getRequest(getCustomClient(null, keyStore, keyStorePass, keyPass, timeout), url, headerMap);
	}

	/**
	 * Executes an HTTP GET request with the client given and returns the response
	 * body as UTF-8 text. {@link #getSystemClient()} checks the server's
	 * certificate, and
	 * {@link #getCustomClient(CookieStore, String, String, String)} trusts it. The
	 * client is closed when the request is done.
	 *
	 * @param httpClient the client to send the request with, which this closes
	 * @param url        target URL
	 * @param headerMap  optional request headers
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the URL cannot be reached
	 */
	public static String getRequest(CloseableHttpClient httpClient, String url, Map<String, String> headerMap) {
		try (httpClient) {
			HttpGet httpGet = new HttpGet(toUri(url));
			if (headerMap != null && !headerMap.isEmpty()) {
				for (String key : headerMap.keySet()) {
					httpGet.addHeader(requireSafeHeaderValue(key), requireSafeHeaderValue(headerMap.get(key)));
				}
			}

			return httpClient.execute(httpGet, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("GET", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute GET request to URL: {}", forMessage(url), e);
			throw buildConnectionException("GET", url, e);
		}
	}

	/**
	 * Executes an HTTP GET request and returns a reader over the response body,
	 * read as UTF-8 while it arrives. The request goes through the custom client,
	 * as {@link #getRequest(String, Map, Duration)} does, so the whitelist and the
	 * blacklist apply to it and to every redirect it follows. Closing the reader
	 * closes the response and its client.
	 *
	 * @param url       target URL
	 * @param headerMap optional request headers
	 * @param timeout   how long the request waits to connect and for each read of
	 *                  the response; null waits for as long as the server stays
	 *                  silent
	 * @return a reader over the response body, which the caller closes
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the response has no body
	 */
	public static BufferedReader getRequestReader(String url, Map<String, String> headerMap, Duration timeout) {
		return getRequestReader(getCustomClient(null, null, null, null, toTimeout(timeout)), url, headerMap);
	}

	/**
	 * Same as {@link #getRequestReader(String, Map, Duration)}, with the client
	 * given. {@link #getSystemClient()} checks the server's certificate, and
	 * {@link #getCustomClient(CookieStore, String, String, String)} trusts it.
	 * Closing the reader closes the client.
	 *
	 * @param httpClient the client to send the request with, which the reader
	 *                   closes
	 * @param url        target URL
	 * @param headerMap  optional request headers
	 * @return a reader over the response body, which the caller closes
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the URL cannot be reached, or the
	 *                                  response has no body
	 */
	public static BufferedReader getRequestReader(CloseableHttpClient httpClient, String url,
			Map<String, String> headerMap) {
		ClassicHttpResponse response = null;
		try {
			HttpGet httpGet = new HttpGet(toUri(url));
			if (headerMap != null) {
				for (Map.Entry<String, String> header : headerMap.entrySet()) {
					httpGet.addHeader(requireSafeHeaderValue(header.getKey()),
							requireSafeHeaderValue(header.getValue()));
				}
			}
			response = httpClient.executeOpen(null, httpGet, null);
			int statusCode = response.getCode();
			HttpEntity entity = response.getEntity();
			if (statusCode < 200 || statusCode >= 300) {
				throw buildHttpStatusException("GET", url, statusCode, readEntityAsStringOrEmpty(entity));
			}
			if (entity == null) {
				throw new IllegalArgumentException("GET request to '" + forMessage(url) + "' returned no body.");
			}
			ClassicHttpResponse openResponse = response;
			return new BufferedReader(new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8)) {
				@Override
				public void close() throws IOException {
					try (httpClient; openResponse) {
						super.close();
					}
				}
			};
		} catch (IOException e) {
			closeAfterFailure(url, response, httpClient);
			classLogger.error("Failed to execute GET request to URL: {}", forMessage(url), e);
			throw buildConnectionException("GET", url, e);
		} catch (RuntimeException e) {
			closeAfterFailure(url, response, httpClient);
			throw e;
		}
	}

	/**
	 * Closes what a GET request opened before it failed. A close that fails is
	 * logged, so the request's own failure is the one the caller sees.
	 *
	 * @param url       the URL of the request
	 * @param resources the response and the client, either of which may be null
	 */
	private static void closeAfterFailure(String url, AutoCloseable... resources) {
		for (AutoCloseable resource : resources) {
			if (resource == null) {
				continue;
			}
			try {
				resource.close();
			} catch (Exception e) {
				classLogger.warn("Failed to close the GET request to URL: {}", forMessage(url), e);
			}
		}
	}

	/**
	 * Adds query parameters to a URL, each key and value URL encoded, after a
	 * {@code ?}, or after a {@code &} when the URL already has a query.
	 *
	 * @param url    the URL
	 * @param params the parameters, or null or empty for none
	 * @return the URL with the parameters
	 */
	public static String withQueryParameters(String url, Map<String, ?> params) {
		if (params == null || params.isEmpty()) {
			return url;
		}
		StringBuilder withParams = new StringBuilder(url).append(url.contains("?") ? '&' : '?');
		boolean first = true;
		for (Map.Entry<String, ?> param : params.entrySet()) {
			if (!first) {
				withParams.append('&');
			}
			withParams.append(URLEncoder.encode(param.getKey(), StandardCharsets.UTF_8)).append('=')
					.append(URLEncoder.encode(String.valueOf(param.getValue()), StandardCharsets.UTF_8));
			first = false;
		}
		return withParams.toString();
	}

	/**
	 * The headers of a request that a bearer token signs and that asks for JSON.
	 *
	 * @param accessToken the bearer token
	 * @return the Authorization and Accept headers
	 */
	public static Map<String, String> bearerJsonHeaders(String accessToken) {
		return Map.of("Authorization", "Bearer " + accessToken, "Accept", "application/json");
	}

	/**
	 * Executes an HTTP GET request and returns the raw response bytes.
	 *
	 * @param url          target URL
	 * @param headerMap    optional request headers
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as bytes, or {@code null} when the response has no
	 *         entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static byte[] getRequestBytes(String url, Map<String, String> headerMap, String keyStore,
			String keyStorePass, String keyPass) {
		return getRequestBytes(url, headerMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getRequestBytes(String, Map, String, String, String)}, with a
	 * limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as bytes, or {@code null} when the response has no
	 *         entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static byte[] getRequestBytes(String url, Map<String, String> headerMap, String keyStore,
			String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpGet httpGet = new HttpGet(toUri(url));
			if (headerMap != null && !headerMap.isEmpty()) {
				for (String key : headerMap.keySet()) {
					httpGet.addHeader(key, headerMap.get(key));
				}
			}

			return httpClient.execute(httpGet, new HttpClientResponseHandler<byte[]>() {
				@Override
				public byte[] handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return entity != null ? EntityUtils.toByteArray(entity) : null;
					}
					String errorMsg = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("GET", url, statusCode, errorMsg);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute GET request to URL: {}", forMessage(url), e);
			throw buildConnectionException("GET", url, e);
		}
	}

	/**
	 * Downloads content from a URL and saves it to disk.
	 * <p>
	 * If {@code saveFileName} is {@code null}, the file name is inferred from the
	 * URL path. The final output path is made unique to avoid overwriting an
	 * existing file. When virus scanning is enabled, the downloaded bytes are
	 * scanned before writing to disk.
	 * </p>
	 *
	 * @param url          source URL
	 * @param headerMap    optional request headers
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @param saveFilePath destination directory path
	 * @param saveFileName optional destination file name
	 * @return saved file reference
	 * @throws IllegalArgumentException if the destination directory cannot be
	 *                                  created, the URL cannot be reached, the URL
	 *                                  does not include a file name when none is
	 *                                  provided, or malware is detected
	 */
	public static File getRequestFileDownload(String url, Map<String, String> headerMap, String keyStore,
			String keyStorePass, String keyPass, String saveFilePath, String saveFileName) {
		return getRequestFileDownload(url, headerMap, keyStore, keyStorePass, keyPass, saveFilePath, saveFileName,
				Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #getRequestFileDownload(String, Map, String, String, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return saved file reference
	 * @throws IllegalArgumentException if the destination directory cannot be
	 *                                  created, the URL cannot be reached, the
	 *                                  limit passes, the URL does not include a
	 *                                  file name when none is provided, or malware
	 *                                  is detected
	 */
	public static File getRequestFileDownload(String url, Map<String, String> headerMap, String keyStore,
			String keyStorePass, String keyPass, String saveFilePath, String saveFileName, Timeout timeout) {
		return getRequestFileDownload(getCustomClient(null, keyStore, keyStorePass, keyPass, timeout), url, headerMap,
				saveFilePath, saveFileName);
	}

	/**
	 * Same as
	 * {@link #getRequestFileDownload(String, Map, String, String, String, String, String)},
	 * with the client given. {@link #getSystemClient()} checks the server's
	 * certificate, and
	 * {@link #getCustomClient(CookieStore, String, String, String)} trusts it. The
	 * client is closed when the download is done. A download that breaks off leaves
	 * no file behind.
	 *
	 * @param httpClient   the client to send the request with, which this closes
	 * @param url          source URL
	 * @param headerMap    optional request headers
	 * @param saveFilePath destination directory path
	 * @param saveFileName optional destination file name
	 * @return saved file reference
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the destination directory cannot be
	 *                                  created, the URL cannot be reached, the URL
	 *                                  does not include a file name when none is
	 *                                  provided, or malware is detected
	 */
	public static File getRequestFileDownload(CloseableHttpClient httpClient, String url, Map<String, String> headerMap,
			String saveFilePath, String saveFileName) {
		try (httpClient) {
			final String savePath = callerPath(saveFilePath);
			String fileName = saveFileName;
			if (fileName == null) {
				// if not passed in, see if we can grab it from the URL
				String[] pathSeparated = url.split("/");
				fileName = pathSeparated[pathSeparated.length - 1];
				if (fileName == null || fileName.trim().isEmpty()) {
					throw new IllegalArgumentException("Cannot infer a file name from URL '" + forMessage(url)
							+ "'. Provide saveFileName explicitly.");
				}
			}
			final String resolvedFileName = fileName;

			HttpGet httpGet = new HttpGet(toUri(url));
			if (headerMap != null && !headerMap.isEmpty()) {
				for (String key : headerMap.keySet()) {
					httpGet.addHeader(key, headerMap.get(key));
				}
			}
			return httpClient.execute(httpGet, new HttpClientResponseHandler<File>() {
				@Override
				public File handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode < 200 || statusCode >= 300) {
						String responseData = readEntityAsStringOrEmpty(entity);
						throw buildHttpStatusException("GET", url, statusCode, responseData);
					}

					File fileDir = new File(savePath);
					if (!fileDir.exists()) {
						Boolean success = fileDir.mkdirs();
						if (!success) {
							classLogger.warn("Unable to make the directory to save the file at location: {}",
									Utility.cleanLogString(savePath));
							throw new IllegalArgumentException("Unable to create download directory '" + savePath
									+ "' for URL '" + forMessage(url) + "'.");
						}
					}

					String fileLocation = Utility.getUniqueFilePath(savePath, resolvedFileName);
					File savedFile = new File(fileLocation);
					if (entity == null) {
						throw new IllegalArgumentException("GET request to '" + forMessage(url)
								+ "' succeeded but returned no file content to save.");
					}

					try (InputStream is = entity.getContent()) {
						if (Utility.isVirusScanningEnabled()) {
							try (ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
								IOUtils.copy(is, baos);
								try (ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray())) {
									Map<String, Collection<String>> viruses = VirusScannerUtils
											.getViruses(resolvedFileName, bais);
									if (!viruses.isEmpty()) {
										String error = "Virus scan blocked downloaded file '" + resolvedFileName
												+ "' from URL '" + forMessage(url) + "': detected " + viruses.size()
												+ " threat";
										if (viruses.size() > 1) {
											error = error + "s";
										}

										throw new IllegalArgumentException(error + ".");
									}

									bais.reset();
									FileUtils.copyInputStreamToFile(bais, savedFile);
								}
							}
						} else {
							FileUtils.copyInputStreamToFile(is, savedFile);
						}
					} catch (IOException e) {
						classLogger.error("Failed while reading or scanning downloaded file content from URL: {}",
								forMessage(url), e);
						// the file holds only part of the content; its unique name means it is this
						// download's own
						FileUtils.deleteQuietly(savedFile);
						throw new IllegalArgumentException("Failed to read or save downloaded content from URL '"
								+ forMessage(url) + "' to '" + savedFile.getAbsolutePath() + "'.", e);
					}

					return savedFile;
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to download file from URL: {}", forMessage(url), e);
			throw buildConnectionException("GET (file download)", url, e);
		}
	}

	/**
	 * Executes an HTTP POST request with a URL-encoded form body.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param bodyMap      optional form parameters encoded as
	 *                     {@code application/x-www-form-urlencoded}
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String postRequestUrlEncodedBody(String url, Map<String, String> headersMap,
			Map<String, String> bodyMap, String keyStore, String keyStorePass, String keyPass) {
		return postRequestUrlEncodedBody(url, headersMap, bodyMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #postRequestUrlEncodedBody(String, Map, Map, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String postRequestUrlEncodedBody(String url, Map<String, String> headersMap,
			Map<String, String> bodyMap, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpPost httpPost = new HttpPost(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpPost.addHeader(key, headersMap.get(key));
				}
			}
			if (bodyMap != null && !bodyMap.isEmpty()) {
				List<NameValuePair> params = new ArrayList<NameValuePair>();
				for (String key : bodyMap.keySet()) {
					params.add(new BasicNameValuePair(key, bodyMap.get(key)));
				}
				httpPost.setEntity(new UrlEncodedFormEntity(params, StandardCharsets.UTF_8));
			}
			return httpClient.execute(httpPost, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("POST", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute POST request to URL: {}", forMessage(url), e);
			throw buildConnectionException("POST", url, e);
		}
	}

	/**
	 * Executes an HTTP POST request with a string payload.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param body         request payload; ignored when {@code null} or empty
	 * @param contentType  content type used for the request entity
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String postRequestStringBody(String url, Map<String, String> headersMap, String body,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass) {
		return postRequestStringBody(url, headersMap, body, contentType, keyStore, keyStorePass, keyPass,
				Timeout.DISABLED);
	}

	/**
	 * Executes an HTTP POST request with a text payload and returns the response
	 * body as UTF-8 text, taking only JDK types.
	 *
	 * @param url         target URL
	 * @param headersMap  optional request headers
	 * @param body        the payload
	 * @param contentType the payload's content type, such as
	 *                    {@code application/json}; a type that names no charset is
	 *                    sent as UTF-8
	 * @param timeout     how long the request waits to connect and for each read of
	 *                    the response; null waits for as long as the server stays
	 *                    silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the content type is missing, the URL
	 *                                  cannot be reached, or the limit passes
	 */
	public static String postRequestStringBody(String url, Map<String, String> headersMap, String body,
			String contentType, Duration timeout) {
		return postRequestStringBody(url, headersMap, body, toContentType(contentType), null, null, null,
				toTimeout(timeout));
	}

	/**
	 * Same as
	 * {@link #postRequestStringBody(String, Map, String, ContentType, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String postRequestStringBody(String url, Map<String, String> headersMap, String body,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpPost httpPost = new HttpPost(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpPost.addHeader(requireSafeHeaderValue(key), requireSafeHeaderValue(headersMap.get(key)));
				}
			}
			if (body != null && !body.isEmpty()) {
				httpPost.setEntity(new StringEntity(body, contentType));
			}
			return httpClient.execute(httpPost, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("POST", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute POST request to URL: {}", forMessage(url), e);
			throw buildConnectionException("POST", url, e);
		}
	}

	/**
	 * Executes an HTTP POST request with a byte-array payload.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param bodyBytes    request payload; ignored when {@code null} or empty
	 * @param contentType  content type used for the request entity
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String postRequestBytesBody(String url, Map<String, String> headersMap, byte[] bodyBytes,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass) {
		return postRequestBytesBody(url, headersMap, bodyBytes, contentType, keyStore, keyStorePass, keyPass,
				Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #postRequestBytesBody(String, Map, byte[], ContentType, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String postRequestBytesBody(String url, Map<String, String> headersMap, byte[] bodyBytes,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		return postRequestBytesBody(getCustomClient(null, keyStore, keyStorePass, keyPass, timeout), url, headersMap,
				bodyBytes, contentType);
	}

	/**
	 * Executes an HTTP POST request with a byte-array payload with the client
	 * given. {@link #getSystemClient()} checks the server's certificate, and
	 * {@link #getCustomClient(CookieStore, String, String, String)} trusts it. The
	 * client is closed when the request is done.
	 *
	 * @param httpClient  the client to send the request with, which this closes
	 * @param url         target URL
	 * @param headersMap  optional request headers
	 * @param bodyBytes   request payload; ignored when {@code null} or empty
	 * @param contentType content type used for the request entity
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws HttpStatusException      if the endpoint returns a non-2xx status
	 * @throws IllegalArgumentException if the URL cannot be reached
	 */
	public static String postRequestBytesBody(CloseableHttpClient httpClient, String url,
			Map<String, String> headersMap, byte[] bodyBytes, ContentType contentType) {
		try (httpClient) {
			HttpPost httpPost = new HttpPost(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (Map.Entry<String, String> entry : headersMap.entrySet()) {
					httpPost.addHeader(entry.getKey(), entry.getValue());
				}
			}
			if (bodyBytes != null && bodyBytes.length > 0) {
				httpPost.setEntity(new ByteArrayEntity(bodyBytes, contentType));
			}

			return httpClient.execute(httpPost, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("POST", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute POST request with byte[] payload to URL: {}", forMessage(url), e);
			throw buildConnectionException("POST", url, e);
		}
	}

	/**
	 * Executes an HTTP PUT request with a string payload.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param body         request payload; ignored when {@code null} or empty
	 * @param contentType  content type used for the request entity
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String putRequestStringBody(String url, Map<String, String> headersMap, String body,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass) {
		return putRequestStringBody(url, headersMap, body, contentType, keyStore, keyStorePass, keyPass,
				Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #putRequestStringBody(String, Map, String, ContentType, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String putRequestStringBody(String url, Map<String, String> headersMap, String body,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpPut httpPut = new HttpPut(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpPut.addHeader(key, headersMap.get(key));
				}
			}
			if (body != null && !body.isEmpty()) {
				httpPut.setEntity(new StringEntity(body, contentType));
			}
			return httpClient.execute(httpPut, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("PUT", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute PUT request to URL: {}", forMessage(url), e);
			throw buildConnectionException("PUT", url, e);
		}
	}

	/**
	 * Executes an HTTP PUT request with a byte-array payload.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param bodyBytes    request payload; ignored when {@code null} or empty
	 * @param contentType  content type used for the request entity
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String putRequestBytesBody(String url, Map<String, String> headersMap, byte[] bodyBytes,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass) {
		return putRequestBytesBody(url, headersMap, bodyBytes, contentType, keyStore, keyStorePass, keyPass,
				Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #putRequestBytesBody(String, Map, byte[], ContentType, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String putRequestBytesBody(String url, Map<String, String> headersMap, byte[] bodyBytes,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {

			HttpPut httpPut = new HttpPut(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (Map.Entry<String, String> entry : headersMap.entrySet()) {
					httpPut.addHeader(entry.getKey(), entry.getValue());
				}
			}
			if (bodyBytes != null && bodyBytes.length > 0) {
				httpPut.setEntity(new ByteArrayEntity(bodyBytes, contentType));
			}

			return httpClient.execute(httpPut, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("PUT", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute PUT request with byte[] payload to URL: {}", forMessage(url), e);
			throw buildConnectionException("PUT", url, e);
		}
	}

	/**
	 * Executes an HTTP PUT request with a URL-encoded form body.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param bodyMap      optional form parameters encoded as
	 *                     {@code application/x-www-form-urlencoded}
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String putRequestUrlEncodedBody(String url, Map<String, String> headersMap,
			Map<String, String> bodyMap, String keyStore, String keyStorePass, String keyPass) {
		return putRequestUrlEncodedBody(url, headersMap, bodyMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #putRequestUrlEncodedBody(String, Map, Map, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String putRequestUrlEncodedBody(String url, Map<String, String> headersMap,
			Map<String, String> bodyMap, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpPut httpPost = new HttpPut(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpPost.addHeader(key, headersMap.get(key));
				}
			}
			if (bodyMap != null && !bodyMap.isEmpty()) {
				List<NameValuePair> params = new ArrayList<NameValuePair>();
				for (String key : bodyMap.keySet()) {
					params.add(new BasicNameValuePair(key, bodyMap.get(key)));
				}
				httpPost.setEntity(new UrlEncodedFormEntity(params, StandardCharsets.UTF_8));
			}
			return httpClient.execute(httpPost, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("PUT", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute PUT request to URL: {}", forMessage(url), e);
			throw buildConnectionException("PUT", url, e);
		}
	}

	/**
	 * Executes an HTTP PATCH request with a string form body.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param body         optional body as string
	 * @param contentType  optional contenttype for the body
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String patchRequestStringBody(String url, Map<String, String> headersMap, String body,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass) {
		return patchRequestStringBody(url, headersMap, body, contentType, keyStore, keyStorePass, keyPass,
				Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #patchRequestStringBody(String, Map, String, ContentType, String, String, String)},
	 * with a limit on how long the request waits to connect and for each read of
	 * the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String patchRequestStringBody(String url, Map<String, String> headersMap, String body,
			ContentType contentType, String keyStore, String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpPatch httpPatch = new HttpPatch(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpPatch.addHeader(key, headersMap.get(key));
				}
			}
			if (body != null && !body.isEmpty()) {
				httpPatch.setEntity(new StringEntity(body, contentType));
			}
			return httpClient.execute(httpPatch, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("PATCH", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute PATCH request to URL: {}", forMessage(url), e);
			throw buildConnectionException("PATCH", url, e);
		}
	}

	/**
	 * Executes an HTTP HEAD request and returns response headers as JSON.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return JSON array of header name/value maps
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String headRequest(String url, Map<String, String> headersMap, String keyStore, String keyStorePass,
			String keyPass) {
		return headRequest(url, headersMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #headRequest(String, Map, String, String, String)}, with a
	 * limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return JSON array of header name/value maps
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String headRequest(String url, Map<String, String> headersMap, String keyStore, String keyStorePass,
			String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpHead httpHead = new HttpHead(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpHead.addHeader(key, headersMap.get(key));
				}
			}
			return httpClient.execute(httpHead, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						List<Map<String, String>> headersArray = new ArrayList<>();
						Header[] allHeaders = response.getHeaders();
						for (Header h : allHeaders) {
							Map<String, String> headerMap = new HashMap<>();
							headerMap.put(h.getName(), h.getValue());
							headersArray.add(headerMap);
						}
						return new GsonBuilder().disableHtmlEscaping().create().toJson(headersArray);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("HEAD", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute HEAD request to URL: {}", forMessage(url), e);
			throw buildConnectionException("HEAD", url, e);
		}
	}

	/**
	 * Executes an HTTP HEAD request and returns only the HTTP status code.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return HTTP status code from the response
	 * @throws IllegalArgumentException if the URL cannot be reached
	 */
	public static int headRequestStatus(String url, Map<String, String> headersMap, String keyStore,
			String keyStorePass, String keyPass) {
		return headRequestStatus(url, headersMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #headRequestStatus(String, Map, String, String, String)}, with
	 * a limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return HTTP status code from the response
	 * @throws IllegalArgumentException if the URL cannot be reached or the limit
	 *                                  passes
	 */
	public static int headRequestStatus(String url, Map<String, String> headersMap, String keyStore,
			String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpHead httpHead = new HttpHead(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpHead.addHeader(key, headersMap.get(key));
				}
			}
			return httpClient.execute(httpHead, new HttpClientResponseHandler<Integer>() {
				@Override
				public Integer handleResponse(ClassicHttpResponse response) throws IOException {
					return response.getCode();
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute HEAD request while fetching status for URL: {}", forMessage(url), e);
			throw buildConnectionException("HEAD", url, e);
		}
	}

	/**
	 * Executes an HTTP DELETE request and returns the response body as UTF-8 text.
	 *
	 * @param url          target URL
	 * @param headersMap   optional request headers
	 * @param keyStore     optional path to a keystore file for mutual TLS
	 * @param keyStorePass password for the keystore
	 * @param keyPass      optional key password
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached or the endpoint
	 *                                  returns a non-2xx status
	 */
	public static String deleteRequestStringBody(String url, Map<String, String> headersMap, String keyStore,
			String keyStorePass, String keyPass) {
		return deleteRequestStringBody(url, headersMap, keyStore, keyStorePass, keyPass, Timeout.DISABLED);
	}

	/**
	 * Same as
	 * {@link #deleteRequestStringBody(String, Map, String, String, String)}, with a
	 * limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response payload as a string, or {@code null} when the response has
	 *         no entity
	 * @throws IllegalArgumentException if the URL cannot be reached, the limit
	 *                                  passes, or the endpoint returns a non-2xx
	 *                                  status
	 */
	public static String deleteRequestStringBody(String url, Map<String, String> headersMap, String keyStore,
			String keyStorePass, String keyPass, Timeout timeout) {
		try (CloseableHttpClient httpClient = HttpHelperUtility.getCustomClient(null, keyStore, keyStorePass, keyPass,
				timeout)) {
			HttpDelete httpHead = new HttpDelete(toUri(url));
			if (headersMap != null && !headersMap.isEmpty()) {
				for (String key : headersMap.keySet()) {
					httpHead.addHeader(key, headersMap.get(key));
				}
			}
			return httpClient.execute(httpHead, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					int statusCode = response.getCode();
					HttpEntity entity = response.getEntity();
					if (statusCode >= 200 && statusCode < 300) {
						return readEntityAsString(entity);
					}
					String responseData = readEntityAsStringOrEmpty(entity);
					throw buildHttpStatusException("DELETE", url, statusCode, responseData);
				}
			});
		} catch (IOException e) {
			classLogger.error("Failed to execute DELETE request to URL: {}", forMessage(url), e);
			throw buildConnectionException("DELETE", url, e);
		}
	}

	/////////////////////////////////////////////////////
	/////////////////////////////////////////////////////
	/////////////////////////////////////////////////////

	/*
	 * Methods for generating an access token
	 */

	/**
	 * Requests an OAuth token endpoint and optionally parses the response into an
	 * {@link AccessToken}.
	 *
	 * @param url     token endpoint URL
	 * @param params  form parameters sent as URL-encoded body values
	 * @param json    {@code true} when the response is JSON; {@code false} for
	 *                key-value form responses
	 * @param extract {@code true} to parse and return a token object; {@code false}
	 *                to skip parsing
	 * @return parsed {@link AccessToken} when {@code extract} is {@code true} and
	 *         parsing succeeds; otherwise {@code null}
	 */
	public static AccessToken getAccessToken(String url, Map<String, String> params, boolean json, boolean extract) {
		return getAccessToken(url, params, null, json, extract);
	}

	/**
	 * Requests an OAuth token endpoint (HTTP POST, form-encoded body) with optional
	 * extra request headers, such as an HTTP Basic {@code Authorization} header for
	 * confidential clients (e.g. the X / Twitter token endpoint).
	 *
	 * @param url     token endpoint URL
	 * @param params  form parameters sent as URL-encoded body values
	 * @param headers optional additional request headers (may be {@code null})
	 * @param json    {@code true} when the response is JSON; {@code false} for
	 *                key-value form responses
	 * @param extract {@code true} to parse and return a token object
	 * @return parsed {@link AccessToken}, or {@code null}
	 */
	public static AccessToken getAccessToken(String url, Map<String, String> params, Map<String, String> headers,
			boolean json, boolean extract) {
		return getAccessToken(url, params, headers, json, extract, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getAccessToken(String, Map, Map, boolean, boolean)}, with a
	 * limit on how long the request waits to connect and for each read of the
	 * response. A request that passes the limit returns {@code null}.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return parsed {@link AccessToken}, or {@code null}
	 */
	public static AccessToken getAccessToken(String url, Map<String, String> params, Map<String, String> headers,
			boolean json, boolean extract, Timeout timeout) {
		AccessToken tok = null;
		CloseableHttpClient httpclient = null;
		String result = null;
		try {
			httpclient = getSystemClient(null, null, null, null, timeout);
			// this is a post
			HttpPost httppost = new HttpPost(toUri(url));
			if (headers != null) {
				headers.forEach(httppost::addHeader);
			}
			// loop through all keys and add as basic name value pair
			List<NameValuePair> paramList = new ArrayList<NameValuePair>();
			params.keySet().stream().forEach(param -> paramList.add(new BasicNameValuePair(param, params.get(param))));
			// set within post
			httppost.setEntity(new UrlEncodedFormEntity(paramList));

			final String[] resultHolder = new String[1];
			tok = httpclient.execute(httppost, new HttpClientResponseHandler<AccessToken>() {
				@Override
				public AccessToken handleResponse(ClassicHttpResponse response) throws IOException {
					int status = response.getCode();
					classLogger.info("Request for access token at {} returned status code = {}", forMessage(url),
							status);

					HttpEntity entity = response.getEntity();
					if (entity != null) {
						try (InputStream content = entity.getContent()) {
							resultHolder[0] = IOUtils.toString(content, StandardCharsets.UTF_8);
						}
					} else {
						resultHolder[0] = null;
					}
					classLogger.debug("Request response = {}", () -> Utility.cleanLogString(resultHolder[0]));

					if (status == 200 && extract) {
						if (json) {
							return getJAccessToken(resultHolder[0]);
						}
						return getAccessToken(resultHolder[0]);
					}
					return null;
				}
			});
			result = resultHolder[0];
		} catch (UnsupportedEncodingException e) {
			classLogger.error("Unsupported encoding while processing token response from URL: {}", forMessage(url), e);
		} catch (ClientProtocolException e) {
			classLogger.error("HTTP protocol error while requesting token from URL: {}", forMessage(url), e);
		} catch (UnsupportedOperationException e) {
			classLogger.error("Unsupported operation while requesting token from URL: {}", forMessage(url), e);
		} catch (IOException e) {
			classLogger.error("I/O error while requesting token from URL: {}", forMessage(url), e);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.error("Failed to close HTTP client after token request to URL: {}", forMessage(url), e);
				}
			}
		}

		if (tok != null && tok.getAccess_token() == null) {
			classLogger.warn("Error occurred grabbing the access token: {}", Utility.cleanLogString(result));
		}

		// send back the token
		return tok;
	}

	/**
	 * Requests an OAuth token endpoint and optionally parses the response into an
	 * ID-token-oriented {@link AccessToken}.
	 *
	 * @param url     token endpoint URL
	 * @param params  form parameters sent as URL-encoded body values
	 * @param json    {@code true} when the response is JSON; {@code false} for
	 *                key-value form responses
	 * @param extract {@code true} to parse and return a token object; {@code false}
	 *                to skip parsing
	 * @return parsed {@link AccessToken} when {@code extract} is {@code true} and
	 *         parsing succeeds; otherwise {@code null}
	 */
	public static AccessToken getIdToken(String url, Map<String, String> params, boolean json, boolean extract) {
		return getIdToken(url, params, json, extract, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #getIdToken(String, Map, boolean, boolean)}, with a limit on
	 * how long the request waits to connect and for each read of the response. A
	 * request that passes the limit returns {@code null}.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return parsed {@link AccessToken} when {@code extract} is {@code true} and
	 *         parsing succeeds; otherwise {@code null}
	 */
	public static AccessToken getIdToken(String url, Map<String, String> params, boolean json, boolean extract,
			Timeout timeout) {
		// still using accessToken object
		AccessToken tok = null;
		CloseableHttpClient httpclient = null;
		String result = null;
		try {
			httpclient = getSystemClient(null, null, null, null, timeout);
			// this is a post
			HttpPost httppost = new HttpPost(toUri(url));
			// loop through all keys and add as basic name value pair
			List<NameValuePair> paramList = new ArrayList<NameValuePair>();
			params.keySet().stream().forEach(param -> paramList.add(new BasicNameValuePair(param, params.get(param))));
			// set within post
			httppost.setEntity(new UrlEncodedFormEntity(paramList, StandardCharsets.UTF_8));

			final String[] resultHolder = new String[1];
			tok = httpclient.execute(httppost, new HttpClientResponseHandler<AccessToken>() {
				@Override
				public AccessToken handleResponse(ClassicHttpResponse response) throws IOException {
					int status = response.getCode();
					classLogger.info("Request for access token at {} returned status code = {}", forMessage(url),
							status);

					HttpEntity entity = response.getEntity();
					if (entity != null) {
						try (InputStream content = entity.getContent()) {
							resultHolder[0] = IOUtils.toString(content, StandardCharsets.UTF_8);
						}
					} else {
						resultHolder[0] = null;
					}
					classLogger.debug("Request response = {}", () -> Utility.cleanLogString(resultHolder[0]));

					if (status == 200 && extract) {
						if (json) {
							return getJIDToken(resultHolder[0]);
						}
						return getIDToken(resultHolder[0]);
					}
					return null;
				}
			});
			result = resultHolder[0];
		} catch (Exception e) {
			classLogger.error("Failed to request or parse ID token from URL: {}", forMessage(url), e);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.error("Failed to close HTTP client after ID token request to URL: {}", forMessage(url),
							e);
				}
			}
		}

		if (tok != null && tok.getAccess_token() == null) {
			classLogger.warn("Error occurred grabbing the id token: {}", Utility.cleanLogString(result));
		}

		// send back the token
		return tok;
	}

	/**
	 * Parses an access token from a URL-encoded key-value response body.
	 *
	 * @param input response body containing an {@code access_token} entry
	 * @return parsed {@link AccessToken}
	 */
	public static AccessToken getAccessToken(String input) {
		return getAccessToken(input, "access_token");
	}

	/**
	 * Parses an ID token from a URL-encoded key-value response body.
	 *
	 * @param input response body containing an {@code id_token} entry
	 * @return parsed {@link AccessToken}
	 */
	public static AccessToken getIDToken(String input) {
		return getAccessToken(input, "id_token");
	}

	/**
	 * Parses token values from a URL-encoded key-value response body.
	 * <p>
	 * Example input: {@code access_token=...&scope=...&token_type=bearer}.
	 * </p>
	 *
	 * @param input       response body in key-value pair format
	 * @param nameOfToken token key to read (for example {@code access_token} or
	 *                    {@code id_token})
	 * @return populated {@link AccessToken} including the refresh token when the
	 *         response carries one
	 */
	public static AccessToken getAccessToken(String input, String nameOfToken) {
		String accessToken = null;
		String refreshToken = null;
		String[] tokens = input.split("&");
		for (int tokenIndex = 0; tokenIndex < tokens.length; tokenIndex++) {
			String thisToken = tokens[tokenIndex];
			if (thisToken.startsWith(nameOfToken)) {
				accessToken = thisToken.replace(nameOfToken + "=", "");
			} else if (thisToken.startsWith("refresh_token=")) {
				refreshToken = thisToken.replace("refresh_token=", "");
			}
		}
		AccessToken tok = new AccessToken();
		tok.setAccess_token(accessToken);
		if (refreshToken != null && !refreshToken.isEmpty()) {
			try {
				tok.setRefresh_token(URLDecoder.decode(refreshToken, StandardCharsets.UTF_8.toString()));
			} catch (UnsupportedEncodingException e) {
				classLogger.error("Failed to decode refresh token value while parsing token response", e);
				tok.setRefresh_token(refreshToken);
			}
		}
		tok.init();

		return tok;
	}

	/**
	 * Parses an access token from a JSON token response.
	 *
	 * @param input token response JSON
	 * @return parsed {@link AccessToken}
	 */
	public static AccessToken getJAccessToken(String input) {
		AccessToken tok = new AccessToken();
		try {
			JsonNode json = mapper.readTree(input);
			JsonNode accessTokenNode = json.get("access_token");
			if (accessTokenNode != null && !accessTokenNode.isNull()) {
				String accessToken = accessTokenNode.asText();
				if (accessToken != null && !accessToken.isEmpty()) {
					tok.setAccess_token(accessToken);
				}
			}
			JsonNode tokenTypeNode = json.get("token_type");
			if (tokenTypeNode != null && !tokenTypeNode.isNull()) {
				String tokenType = tokenTypeNode.asText();
				if (tokenType != null && !tokenType.isEmpty()) {
					tok.setToken_type(tokenType);
				}
			}
			JsonNode expiresInNode = json.get("expires_in");
			if (expiresInNode != null && !expiresInNode.isNull()) {
				int expiresIn = expiresInNode.asInt();
				tok.setExpires_in(expiresIn);
			}
			JsonNode instanceUrlNode = json.get("instance_url");
			if (instanceUrlNode != null && !instanceUrlNode.isNull()) {
				String instanceUrl = instanceUrlNode.asText();
				if (instanceUrl != null && !instanceUrl.isEmpty()) {
					tok.setInstance_url(instanceUrl);
				}
			}
			JsonNode refreshTokenNode = json.get("refresh_token");
			if (refreshTokenNode != null && !refreshTokenNode.isNull()) {
				String refreshToken = refreshTokenNode.asText();
				if (refreshToken != null && !refreshToken.isEmpty()) {
					tok.setRefresh_token(refreshToken);
				}
			}
			tok.init();
		} catch (IOException e) {
			classLogger.error("Failed to parse access-token JSON response: {}", input, e);
		}
		return tok;

	}

	/**
	 * Parses an ID token from a JSON token response.
	 *
	 * @param input token response JSON
	 * @return parsed {@link AccessToken}
	 */
	public static AccessToken getJIDToken(String input) {
		AccessToken tok = new AccessToken();
		try {
			JsonNode json = mapper.readTree(input);
			JsonNode accessTokenNode = json.get("id_token");
			if (accessTokenNode != null && !accessTokenNode.isNull()) {
				String accessToken = accessTokenNode.asText();
				if (accessToken != null && !accessToken.isEmpty()) {
					tok.setAccess_token(accessToken);
				}
			}
			JsonNode tokenTypeNode = json.get("token_type");
			if (tokenTypeNode != null && !tokenTypeNode.isNull()) {
				String tokenType = tokenTypeNode.asText();
				if (tokenType != null && !tokenType.isEmpty()) {
					tok.setToken_type(tokenType);
				}
			}
			JsonNode expiresInNode = json.get("expires_in");
			if (expiresInNode != null && !expiresInNode.isNull()) {
				int expiresIn = expiresInNode.asInt();
				tok.setExpires_in(expiresIn);
			}
			JsonNode refreshTokenNode = json.get("refresh_token");
			if (refreshTokenNode != null && !refreshTokenNode.isNull()) {
				String refreshToken = refreshTokenNode.asText();
				if (refreshToken != null && !refreshToken.isEmpty()) {
					tok.setRefresh_token(refreshToken);
				}
			}
			tok.init();
		} catch (IOException e) {
			classLogger.error("Failed to parse ID-token JSON response: {}", input, e);
		}
		return tok;
	}

	/////////////////////////////////////////////////////
	/////////////////////////////////////////////////////
	/////////////////////////////////////////////////////

	/*
	 * Methods for making requests using the access token
	 */

	/**
	 * Executes an authenticated POST request with either URL-encoded form values or
	 * a JSON payload.
	 *
	 * @param url         target URL
	 * @param accessToken bearer token value
	 * @param input       request body object; expected to be a {@link Hashtable}
	 *                    when {@code json} is {@code false}
	 * @param json        {@code true} to serialize {@code input} as JSON;
	 *                    {@code false} to send URL-encoded form fields
	 * @return response body, or {@code null} when the request fails
	 */
	public static String makePostCall(String url, String accessToken, Object input, boolean json) {
		return makePostCall(url, accessToken, input, json, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #makePostCall(String, String, Object, boolean)}, with a limit
	 * on how long the request waits to connect and for each read of the response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response body, or {@code null} when the request fails or passes the
	 *         limit
	 */
	public static String makePostCall(String url, String accessToken, Object input, boolean json, Timeout timeout) {
		CloseableHttpClient httpclient = null;
		try {
			httpclient = getSystemClient(null, null, null, null, timeout);
			HttpPost httppost = new HttpPost(toUri(url));
			httppost.addHeader("Authorization", "Bearer " + accessToken);
			httppost.addHeader("Content-Type", "application/json; charset=utf-8");
			List<NameValuePair> paramList = new ArrayList<NameValuePair>();
			if (!json) {
				Map<String, String> params = (Map<String, String>) input;
				for (String key : params.keySet()) {
					String value = params.get(key);
					paramList.add(new BasicNameValuePair(key, value));
				}
				httppost.setEntity(new UrlEncodedFormEntity(paramList, StandardCharsets.UTF_8));
			}
			// this is a json input
			else {
				String inputJson = mapper.writeValueAsString(input);
				httppost.setEntity(new StringEntity(inputJson));
			}

			return httpclient.execute(httppost, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					HttpEntity entity = response.getEntity();
					if (entity == null) {
						return null;
					}

					try (BufferedReader rd = new BufferedReader(
							new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8))) {
						StringBuffer result = new StringBuffer();
						String line = "";
						while ((line = rd.readLine()) != null) {
							result.append(line);
						}
						return result.toString();
					}
				}
			});
		} catch (Exception ex) {
			classLogger.error("Failed to execute POST request to URL: {}", forMessage(url), ex);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.error("Failed to close HTTP client after POST request to URL: {}", forMessage(url), e);
				}
			}
		}

		return null;
	}

	/**
	 * Uploads a local file using an authenticated HTTP PUT request.
	 *
	 * @param url         target URL
	 * @param accessToken bearer token value
	 * @param fileName    file name label used by callers (not used directly in the
	 *                    request payload)
	 * @param localPath   path to the local file to upload
	 * @return response body, or {@code null} when the request fails
	 */
	public static String makeBinaryFilePutCall(String url, String accessToken, String fileName, String localPath) {
		return makeBinaryFilePutCall(url, accessToken, fileName, localPath, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #makeBinaryFilePutCall(String, String, String, String)}, with
	 * a limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response body, or {@code null} when the request fails or passes the
	 *         limit
	 */
	public static String makeBinaryFilePutCall(String url, String accessToken, String fileName, String localPath,
			Timeout timeout) {
		CloseableHttpClient httpclient = null;
		try {
			httpclient = getSystemClient(null, null, null, null, timeout);
			HttpPut httpput = new HttpPut(toUri(url));
			httpput.addHeader("Authorization", "Bearer " + accessToken);
			httpput.addHeader("Content-Type", "application/json; charset=utf-8");
			File fileupload = new File(callerPath(localPath));
			httpput.setEntity(new FileEntity(fileupload, ContentType.APPLICATION_OCTET_STREAM));
			return httpclient.execute(httpput, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					HttpEntity entity = response.getEntity();
					if (entity == null) {
						return null;
					}

					try (BufferedReader rd = new BufferedReader(
							new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8))) {
						StringBuffer result = new StringBuffer();
						String line = "";
						while ((line = rd.readLine()) != null) {
							result.append(line);
						}
						return result.toString();
					}
				}
			});
		} catch (Exception ex) {
			classLogger.error("Failed to upload file via PUT request to URL: {}", forMessage(url), ex);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.error("Failed to close HTTP client after PUT file upload to URL: {}", forMessage(url),
							e);
				}
			}
		}

		return null;

	}

	/**
	 * Uploads a local file using an authenticated HTTP POST request.
	 *
	 * @param url         target URL
	 * @param accessToken bearer token value
	 * @param filename    remote file name used in provider-specific headers
	 * @param filepath    path to the local file to upload
	 * @return response body, or {@code null} when the request fails
	 */
	public static String makeBinaryFilePostCall(String url, String accessToken, String filename, String filepath) {
		return makeBinaryFilePostCall(url, accessToken, filename, filepath, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #makeBinaryFilePostCall(String, String, String, String)}, with
	 * a limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response body, or {@code null} when the request fails or passes the
	 *         limit
	 */
	public static String makeBinaryFilePostCall(String url, String accessToken, String filename, String filepath,
			Timeout timeout) {
		CloseableHttpClient httpclient = null;
		try {
			httpclient = getSystemClient(null, null, null, null, timeout);
			HttpPost httppost = new HttpPost(toUri(url));
			httppost.addHeader("Authorization", "Bearer " + accessToken);
			httppost.addHeader("Content-Type", "application/octet-stream");
			httppost.addHeader("Dropbox-API-Arg",
					"{\"path\": \"/" + filename + "\",\"mode\": \"add\",\"autorename\": true,\"mute\": false}");
			File fileupload = new File(callerPath(filepath));
			httppost.setEntity(new FileEntity(fileupload, ContentType.APPLICATION_OCTET_STREAM));
			return httpclient.execute(httppost, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					HttpEntity entity = response.getEntity();
					if (entity == null) {
						return null;
					}

					try (BufferedReader rd = new BufferedReader(
							new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8))) {
						StringBuffer result = new StringBuffer();
						String line = "";
						while ((line = rd.readLine()) != null) {
							result.append(line);
						}
						return result.toString();
					}
				}
			});
		} catch (Exception ex) {
			classLogger.error("Failed to upload file via POST request to URL: {}", forMessage(url), ex);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.error("Failed to close HTTP client after POST file upload to URL: {}", forMessage(url),
							e);
				}
			}
		}
		return null;
	}

	/**
	 * Uploads a local file using an authenticated HTTP PATCH request.
	 *
	 * @param url         target URL
	 * @param accessToken bearer token value
	 * @param filepath    path to the local file to upload
	 * @return response body, or {@code null} when the request fails
	 */
	public static String makeBinaryFilePatchCall(String url, String accessToken, String filepath) {
		return makeBinaryFilePatchCall(url, accessToken, filepath, Timeout.DISABLED);
	}

	/**
	 * Same as {@link #makeBinaryFilePatchCall(String, String, String)}, with a
	 * limit on how long the request waits to connect and for each read of the
	 * response.
	 *
	 * @param timeout the limit; {@link Timeout#DISABLED} waits for as long as the
	 *                server stays silent
	 * @return response body, or {@code null} when the request fails or passes the
	 *         limit
	 */
	public static String makeBinaryFilePatchCall(String url, String accessToken, String filepath, Timeout timeout) {
		CloseableHttpClient httpclient = null;
		try {
			httpclient = getSystemClient(null, null, null, null, timeout);
			HttpPatch httppatch = new HttpPatch(toUri(url));
			httppatch.addHeader("Authorization", "Bearer " + accessToken);

			File fileupload = new File(callerPath(filepath));
			httppatch.setEntity(new FileEntity(fileupload, ContentType.APPLICATION_OCTET_STREAM));
			return httpclient.execute(httppatch, new HttpClientResponseHandler<String>() {
				@Override
				public String handleResponse(ClassicHttpResponse response) throws IOException {
					HttpEntity entity = response.getEntity();
					if (entity == null) {
						return null;
					}

					try (BufferedReader rd = new BufferedReader(
							new InputStreamReader(entity.getContent(), StandardCharsets.UTF_8))) {
						StringBuffer result = new StringBuffer();
						String line = "";
						while ((line = rd.readLine()) != null) {
							result.append(line);
						}
						return result.toString();
					}
				}
			});
		} catch (Exception ex) {
			classLogger.error("Failed to upload file via PATCH request to URL: {}", forMessage(url), ex);
		} finally {
			if (httpclient != null) {
				try {
					httpclient.close();
				} catch (IOException e) {
					classLogger.error("Failed to close HTTP client after PATCH file upload to URL: {}", forMessage(url),
							e);
				}
			}
		}
		return null;
	}

	/**
	 * Reads an HTTP entity as a UTF-8 string.
	 *
	 * @param entity response entity
	 * @return string representation of the entity, or {@code null} when no entity
	 *         is present
	 * @throws IOException if the entity cannot be read or parsed
	 */
	private static String readEntityAsString(HttpEntity entity) throws IOException {
		if (entity == null) {
			return null;
		}
		try {
			return EntityUtils.toString(entity, StandardCharsets.UTF_8);
		} catch (ParseException e) {
			throw new IOException("Failed to parse HTTP response body", e);
		}
	}

	/**
	 * Reads an HTTP entity as a UTF-8 string and normalizes {@code null} to an
	 * empty string.
	 *
	 * @param entity response entity
	 * @return entity contents as a string, or an empty string when no entity is
	 *         present
	 * @throws IOException if the entity cannot be read or parsed
	 */
	private static String readEntityAsStringOrEmpty(HttpEntity entity) throws IOException {
		String body = readEntityAsString(entity);
		return body == null ? "" : body;
	}

	/**
	 * The url as a log line or an error message may show it. A pre-authenticated
	 * url, such as a SharePoint download url or an Outlook upload session, carries
	 * its credential in the query string, and an error message reaches the user and
	 * the model, so the credential is redacted and the rest of the url kept.
	 *
	 * @param url the url of the request
	 * @return the url without secrets
	 */
	static String forMessage(String url) {
		return SecretRedactor.redactError(url);
	}

	/**
	 * The url as the request takes it. A url that is not a valid URI is refused
	 * here, with a message that leaves the query string out: the HTTP request
	 * classes quote the whole url in theirs, and the query string of a
	 * pre-authenticated url is its credential, which no pattern can find reliably
	 * in a url that does not parse, such as one with a space in it.
	 *
	 * @param url the url of the request
	 * @return the url as a URI
	 * @throws IllegalArgumentException if the url is not a valid URI
	 */
	static URI toUri(String url) {
		try {
			return URI.create(url);
		} catch (IllegalArgumentException e) {
			int query = url.indexOf('?');
			String address = query < 0 ? url : url.substring(0, query) + "?[query omitted]";
			String reason = e.getCause() instanceof java.net.URISyntaxException syntax ? syntax.getReason() : null;
			throw new IllegalArgumentException(
					"Invalid request URL " + forMessage(address) + (reason == null ? "" : ": " + reason));
		}
	}

	/**
	 * Builds a consistent exception for non-2xx HTTP responses.
	 *
	 * @param method       HTTP method (GET, POST, etc.)
	 * @param url          target URL
	 * @param statusCode   HTTP status code returned by the server
	 * @param responseBody response payload, if present
	 * @return populated {@link HttpStatusException}
	 */
	private static HttpStatusException buildHttpStatusException(String method, String url, int statusCode,
			String responseBody) {
		StringBuilder message = new StringBuilder();
		message.append(method).append(" request to ").append(forMessage(url)).append(" returned HTTP ")
				.append(statusCode);

		String normalizedBody = normalizeErrorBody(SecretRedactor.redactError(responseBody));
		if (!normalizedBody.isEmpty()) {
			message.append(". Response body: ").append(normalizedBody);
		}

		return new HttpStatusException(message.toString(), statusCode);
	}

	/**
	 * The client timeout for a JDK duration.
	 *
	 * @param timeout the limit, or null for none
	 * @return the limit as the HTTP client takes it
	 */
	private static Timeout toTimeout(Duration timeout) {
		return timeout == null ? Timeout.DISABLED : Timeout.ofMilliseconds(timeout.toMillis());
	}

	/**
	 * The content type for its text form. A type that names no charset is sent as
	 * UTF-8.
	 *
	 * @param contentType the content type as text, such as {@code application/json}
	 * @return the content type as the HTTP client takes it
	 * @throws IllegalArgumentException if the content type is missing
	 */
	private static ContentType toContentType(String contentType) {
		ContentType parsed = ContentType.parse(contentType);
		if (parsed == null) {
			throw new IllegalArgumentException("Must provide the content type of the request body");
		}
		return parsed.getCharset() == null ? parsed.withCharset(StandardCharsets.UTF_8) : parsed;
	}

	/**
	 * Builds a consistent exception for transport-level failures.
	 *
	 * @param method HTTP method or operation label
	 * @param url    target URL
	 * @param cause  root cause from the HTTP client
	 * @return populated {@link IllegalArgumentException}
	 */
	private static IllegalArgumentException buildConnectionException(String method, String url, Exception cause) {
		StringBuilder message = new StringBuilder();
		message.append("Failed to execute ").append(method).append(" request to ").append(forMessage(url));
		String causeMessage = SecretRedactor.redactError(cause.getMessage());
		if (causeMessage != null && !causeMessage.trim().isEmpty()) {
			message.append(". Cause: ").append(causeMessage.trim());
		}

		return new IllegalArgumentException(message.toString(), cause);
	}

	/**
	 * Normalizes and truncates response bodies for inclusion in exception messages.
	 *
	 * @param responseBody raw response body text
	 * @return one-line response text, truncated when very long
	 */
	private static String normalizeErrorBody(String responseBody) {
		if (responseBody == null) {
			return "";
		}

		String normalized = responseBody.replace("\r", " ").replace("\n", " ").trim();
		if (normalized.length() <= MAX_ERROR_RESPONSE_CHARS) {
			return normalized;
		}

		return normalized.substring(0, MAX_ERROR_RESPONSE_CHARS) + "... [truncated]";
	}

	/**
	 * Parses OAuth callback query parameters and extracts authorization code and
	 * state.
	 *
	 * @param queryStr query string from a callback URL
	 * @return array with two elements: index {@code 0} is {@code code}, index
	 *         {@code 1} is {@code state}
	 */
	public static String[] getCodes(String queryStr) {
		String[] retString = new String[2];
		String[] inputCodes = URLDecoder.decode(queryStr, StandardCharsets.UTF_8).split("&");
		for (int inputIndex = 0; inputIndex < inputCodes.length; inputIndex++) {
			String thisToken = Utility.inputSQLSanitizer(inputCodes[inputIndex]);
			if (thisToken.startsWith("state")) {
				retString[1] = thisToken.replace("state=", "");
			}
			if (thisToken.startsWith("code")) {
				retString[0] = thisToken.replace("code=", "");
			}
		}

		return retString;
	}

	/**
	 * Rejects header and cookie fields containing line breaks or NUL. Valid values
	 * are returned unchanged, including whitespace and credential/signature bytes.
	 * A null value is left to the calling API's existing handling.
	 *
	 * @param value header or cookie field
	 * @return the value without header delimiters
	 * @throws IllegalArgumentException if the value contains CR, LF or NUL
	 */
	public static String requireSafeHeaderValue(String value) {
		if (value == null) {
			return null;
		}
		String safeValue = value.replace("\r", "").replace("\n", "").replace("\0", "");
		if (!safeValue.equals(value)) {
			throw new IllegalArgumentException("Header and cookie fields must not contain CR, LF or NUL");
		}
		return safeValue;
	}

	/**
	 * Utility class constructor intentionally hidden.
	 */
	private HttpHelperUtility() {

	}
}
