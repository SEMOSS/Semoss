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
package prerna.util.runai;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.Supplier;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.apache.hc.client5.http.classic.methods.HttpDelete;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPatch;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicNameValuePair;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.hc.core5.util.Timeout;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * Lightweight NVIDIA Run:ai REST API client built over Apache HttpClient 5 and
 * Gson. Supports encoded path segments, repeated query parameters (such as
 * {@code filterBy} and {@code metricType}), OAuth2 Bearer token caching with
 * automatic retry-once on HTTP 401, bounded retry on transient 5xx responses
 * for GET requests, and Run:ai offset/limit pagination.
 */
public final class RunaiClient implements Closeable {

	private static final ContentType JSON = ContentType.create("application/json", StandardCharsets.UTF_8);
	private static final int MAX_TRANSIENT_RETRIES = 2;
	private static final long RETRY_BACKOFF_MILLIS = 250;
	private static final int DEFAULT_PAGE_LIMIT = 200;
	private static final int MAX_PAGES = 100;

	private final URI baseUrl;
	private final CloseableHttpClient http;
	private final RunaiTokenProvider tokenProvider;

	public RunaiClient(RunaiSettings.Config config) {
		this(config, Clock.systemUTC());
	}

	public RunaiClient(RunaiSettings.Config config, Clock clock) {
		this.baseUrl = config.baseUrl();
		this.http = buildHttpClient(config);
		this.tokenProvider = new RunaiTokenProvider(config, this.http, clock);
	}

	public URI getBaseUrl() {
		return this.baseUrl;
	}

	public RunaiTokenProvider getTokenProvider() {
		return this.tokenProvider;
	}

	/**
	 * Build a request path from encoded segments, e.g.
	 * {@code RunaiClient.path("api", "v1", "workloads")}.
	 */
	public static Request path(String... segments) {
		return new Request(Arrays.asList(segments));
	}

	public JsonObject get(Request request) {
		URI target = uri(request);
		return execute(() -> new HttpGet(target), true);
	}

	/**
	 * Follows Run:ai's {@code offset}/{@code limit}/{@code next} pagination and
	 * returns all JSON objects found under {@code arrayKey}.
	 */
	public List<JsonObject> getAllPages(Request request, String arrayKey) {
		return getAllPages(request, arrayKey, DEFAULT_PAGE_LIMIT);
	}

	public List<JsonObject> getAllPages(Request request, String arrayKey, int pageSize) {
		List<JsonObject> collected = new ArrayList<>();
		int offset = 0;
		for (int page = 0; page < MAX_PAGES; page++) {
			Request paged = request.copy().replaceQuery("offset", offset).replaceQuery("limit", pageSize);
			JsonObject response = get(paged);
			List<JsonObject> items = RunaiJson.objects(response, arrayKey);
			collected.addAll(items);
			Integer next = RunaiJson.integer(response, "next");
			if (next == null) {
				next = RunaiJson.integer(response, "pagination", "nextOffset");
			}
			if (next == null || next <= offset || items.isEmpty()) {
				break;
			}
			offset = next;
		}
		return collected;
	}

	public JsonObject post(Request request, JsonObject payload) {
		URI target = uri(request);
		String body = payload == null ? "{}" : payload.toString();
		return execute(() -> {
			HttpPost post = new HttpPost(target);
			post.setEntity(new StringEntity(body, JSON));
			return post;
		}, false);
	}

	public JsonObject patch(Request request, JsonObject payload) {
		URI target = uri(request);
		String body = payload == null ? "{}" : payload.toString();
		return execute(() -> {
			HttpPatch patch = new HttpPatch(target);
			patch.setEntity(new StringEntity(body, JSON));
			return patch;
		}, false);
	}

	public JsonObject delete(Request request) {
		URI target = uri(request);
		return execute(() -> new HttpDelete(target), false);
	}

	private JsonObject execute(Supplier<HttpUriRequestBase> requestFactory, boolean retryTransient) {
		boolean retriedAuth = false;
		int transientAttempt = 0;
		while (true) {
			String token = this.tokenProvider.getAccessToken();
			HttpUriRequestBase method = requestFactory.get();
			method.setHeader("Accept", "application/json");
			method.setHeader("Authorization", "Bearer " + token);
			try {
				return this.http.execute(method, response -> {
					HttpEntity entity = response.getEntity();
					String body = entity == null ? "" : EntityUtils.toString(entity, StandardCharsets.UTF_8);
					int code = response.getCode();
					if (code < 200 || code >= 300) {
						throw RunaiApiException.fromResponse(code, body);
					}
					return parseObjectOrEmpty(body);
				});
			} catch (RunaiApiException e) {
				if (e.getCode() == 401 && !retriedAuth) {
					retriedAuth = true;
					this.tokenProvider.invalidate(token);
					continue;
				}
				if (retryTransient && e.isTransient() && transientAttempt < MAX_TRANSIENT_RETRIES) {
					transientAttempt++;
					sleepBackoff(transientAttempt);
					continue;
				}
				throw e;
			} catch (IOException e) {
				throw new RunaiApiException(
						"Cannot reach the NVIDIA Run:ai API at " + this.baseUrl + ": " + e.getMessage(), e);
			}
		}
	}

	private static void sleepBackoff(int attempt) {
		try {
			Thread.sleep(RETRY_BACKOFF_MILLIS * attempt);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	private URI uri(Request request) {
		try {
			URIBuilder builder = new URIBuilder(this.baseUrl).appendPathSegments(request.segments);
			for (NameValuePair param : request.query) {
				builder.addParameter(param.getName(), param.getValue());
			}
			return builder.build();
		} catch (URISyntaxException e) {
			throw new IllegalArgumentException("Invalid Run:ai API path " + request.segments, e);
		}
	}

	private static JsonObject parseObjectOrEmpty(String body) {
		if (body == null || body.isBlank()) {
			return new JsonObject();
		}
		try {
			JsonElement parsed = JsonParser.parseString(body);
			if (parsed.isJsonObject()) {
				return parsed.getAsJsonObject();
			}
			if (parsed.isJsonArray()) {
				JsonObject wrapped = new JsonObject();
				wrapped.add("items", parsed.getAsJsonArray());
				return wrapped;
			}
		} catch (RuntimeException e) {
			// handled below
		}
		throw new RunaiApiException(200, "Expected JSON from the NVIDIA Run:ai API", null);
	}

	private static CloseableHttpClient buildHttpClient(RunaiSettings.Config config) {
		Timeout connectTimeout = Timeout.ofSeconds(config.connectTimeoutSeconds());
		Timeout responseTimeout = Timeout.ofSeconds(config.responseTimeoutSeconds());
		PoolingHttpClientConnectionManagerBuilder connections = PoolingHttpClientConnectionManagerBuilder.create()
				.setDefaultConnectionConfig(ConnectionConfig.custom().setConnectTimeout(connectTimeout)
						.setSocketTimeout(responseTimeout).build());
		if (config.caBundle() != null) {
			connections.setTlsSocketStrategy(new DefaultClientTlsStrategy(sslContextFromCaBundle(config.caBundle())));
		}
		return HttpClients.custom().setConnectionManager(connections.build())
				.setDefaultRequestConfig(RequestConfig.custom().setResponseTimeout(responseTimeout).build())
				.disableAutomaticRetries().disableCookieManagement().disableRedirectHandling().build();
	}

	static SSLContext sslContextFromCaBundle(Path caBundle) {
		try {
			byte[] pem = Files.readAllBytes(caBundle);
			CertificateFactory factory = CertificateFactory.getInstance("X.509");
			Collection<? extends Certificate> certs = factory.generateCertificates(new ByteArrayInputStream(pem));
			if (certs.isEmpty()) {
				throw new IllegalArgumentException("CA bundle " + caBundle + " contains no X.509 certificates");
			}
			KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
			trustStore.load(null, null);
			int index = 0;
			for (Certificate cert : certs) {
				trustStore.setCertificateEntry("runai-ca-" + index++, cert);
			}
			TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
			tmf.init(trustStore);
			SSLContext sslContext = SSLContext.getInstance("TLS");
			sslContext.init(null, tmf.getTrustManagers(), null);
			return sslContext;
		} catch (IOException e) {
			throw new IllegalArgumentException("Cannot read " + RunaiSettings.RUNAI_CA_BUNDLE + " at " + caBundle + ": "
					+ e.getMessage(), e);
		} catch (GeneralSecurityException e) {
			throw new IllegalArgumentException("Cannot load TLS certificates from " + caBundle + ": " + e.getMessage(),
					e);
		}
	}

	@Override
	public void close() throws IOException {
		this.http.close();
	}

	/**
	 * An encoded API path with ordered, multi-value query parameters. Null values
	 * are ignored so optional parameters can be chained unconditionally.
	 */
	public static final class Request {

		private final List<String> segments;
		private final List<NameValuePair> query = new ArrayList<>();

		private Request(List<String> segments) {
			for (String segment : segments) {
				if (segment == null || segment.isEmpty()) {
					throw new IllegalArgumentException("Empty segment in Run:ai API path " + segments);
				}
			}
			this.segments = List.copyOf(segments);
		}

		/** Append a query parameter (may be repeated for parameters like {@code filterBy} or {@code metricType}). */
		public Request query(String name, Object value) {
			if (value != null) {
				this.query.add(new BasicNameValuePair(name, value.toString()));
			}
			return this;
		}

		/** Append multiple values for the same query parameter name (repeated key). */
		public Request queryAll(String name, Iterable<?> values) {
			if (values != null) {
				for (Object value : values) {
					query(name, value);
				}
			}
			return this;
		}

		/**
		 * Append multiple values as a single comma-separated query parameter, as
		 * required by OpenAPI {@code explode: false} parameters (e.g. {@code metricType}).
		 */
		public Request queryCsv(String name, Iterable<?> values) {
			if (values != null) {
				List<String> parts = new ArrayList<>();
				for (Object value : values) {
					if (value != null && !value.toString().isBlank()) {
						parts.add(value.toString().strip());
					}
				}
				if (!parts.isEmpty()) {
					query(name, String.join(",", parts));
				}
			}
			return this;
		}

		/** Replace any existing occurrences of {@code name} with a single value. */
		public Request replaceQuery(String name, Object value) {
			this.query.removeIf(pair -> pair.getName().equals(name));
			return query(name, value);
		}

		Request copy() {
			Request clone = new Request(this.segments);
			clone.query.addAll(this.query);
			return clone;
		}

		@Override
		public String toString() {
			return "/" + String.join("/", this.segments) + (this.query.isEmpty() ? "" : "?" + this.query);
		}
	}
}
