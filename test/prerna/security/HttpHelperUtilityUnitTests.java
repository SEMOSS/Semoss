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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.Configurable;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.util.Timeout;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import prerna.auth.AccessToken;
import prerna.reactor.project.BuildAndPublishAppReactor;
import prerna.usertracking.AuditSanitizer;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.unoserver.Unoserver;

class HttpHelperUtilityUnitTests {

	private static final Duration LIMIT = Duration.ofSeconds(10);
	/**
	 * An unsigned JSON web token, shaped like the Microsoft access token of a user.
	 */
	private static final String USER_TOKEN = "eyJhbGciOiJub25lIn0.eyJzdWIiOiJ0ZXN0LXVzZXIifQ.";

	private static final String LONG_TOKEN = "A".repeat(100_000);

	private final AtomicInteger requests = new AtomicInteger();
	private HttpServer server;
	private String baseUrl;
	private String namedUrl;
	private CountDownLatch release;
	private Properties savedCoreProp;
	private Properties rdfMap;

	@BeforeEach
	void setRdfMap() {
		this.savedCoreProp = InternalUtility.getCoreProp();
		this.rdfMap = new Properties();
		InternalUtility.setCoreProp(this.rdfMap);
	}

	@AfterEach
	void restoreRdfMap() {
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@BeforeEach
	void startServer() throws IOException {
		release = new CountDownLatch(1);
		server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		server.createContext("/header",
				exchange -> reply(exchange, 200, exchange.getRequestHeaders().getFirst("X-Probe")));
		server.createContext("/echo",
				exchange -> reply(exchange, 200, exchange.getRequestHeaders().getFirst("Content-Type") + "|"
						+ new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
		server.createContext("/busy", exchange -> reply(exchange, 429, "slow down"));
		server.createContext("/health", exchange -> reply(exchange, 200, "{\"ok\": true}"));
		server.createContext("/count", exchange -> {
			requests.incrementAndGet();
			reply(exchange, 200, "counted");
		});
		server.createContext("/token",
				exchange -> reply(exchange, 200, "{\"access_token\":\"" + LONG_TOKEN + "\",\"expires_in\":3600}"));
		server.createContext("/redirect", exchange -> {
			exchange.getResponseHeaders().add("Location", "http://blocked.invalid/next");
			exchange.sendResponseHeaders(302, -1);
			exchange.close();
		});
		server.createContext("/broken-off", exchange -> {
			// promises more than it sends, then closes the connection
			exchange.sendResponseHeaders(200, 100);
			exchange.getResponseBody().write("half".getBytes(StandardCharsets.UTF_8));
			exchange.getResponseBody().flush();
			exchange.close();
		});
		server.createContext("/slow", exchange -> {
			try {
				release.await(30, TimeUnit.SECONDS);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			reply(exchange, 200, "late");
		});
		server.start();
		baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
		namedUrl = "http://localhost:" + server.getAddress().getPort();
	}

	@AfterEach
	void stopServer() {
		release.countDown();
		server.stop(0);
	}

	@Test
	void aClientWaitsWithoutLimitUnlessATimeoutIsGiven() throws Exception {
		try (CloseableHttpClient unlimited = HttpHelperUtility.getCustomClient(null, null, null, null);
				CloseableHttpClient limited = HttpHelperUtility.getCustomClient(null, null, null, null,
						Timeout.ofSeconds(5))) {
			assertEquals(Timeout.DISABLED, ((Configurable) unlimited).getConfig().getResponseTimeout());
			assertEquals(Timeout.ofSeconds(5), ((Configurable) limited).getConfig().getResponseTimeout());
		}
	}

	@Test
	void aGetWithADurationSendsTheHeadersAndReturnsTheBody() {
		assertEquals("seen", HttpHelperUtility.getRequest(baseUrl + "/header", Map.of("X-Probe", "seen"), LIMIT));
	}

	@Test
	void aGetWithNoDurationStillReturnsTheBody() {
		assertEquals("seen", HttpHelperUtility.getRequest(baseUrl + "/header", Map.of("X-Probe", "seen"), null));
	}

	@Test
	void aPostWithATextContentTypeSendsTheBodyAsUtf8() {
		String body = "{\"q\":\"caf\u00e9 \u6771\u4eac\"}";

		String echoed = HttpHelperUtility.postRequestStringBody(baseUrl + "/echo", null, body, "application/json",
				LIMIT);

		assertEquals("application/json; charset=UTF-8|" + body, echoed);
	}

	@Test
	void aPostKeepsTheCharsetTheContentTypeNames() {
		String echoed = HttpHelperUtility.postRequestStringBody(baseUrl + "/echo", null, "plain",
				"text/plain; charset=ISO-8859-1", LIMIT);

		assertEquals("text/plain; charset=ISO-8859-1|plain", echoed);
	}

	@Test
	void aPostWithoutAContentTypeIsRefused() {
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.postRequestStringBody(baseUrl + "/echo", null, "{}", null, LIMIT));

		assertEquals("Must provide the content type of the request body", error.getMessage());
	}

	@Test
	void aFailedStatusCarriesItsCode() {
		HttpStatusException get = assertThrows(HttpStatusException.class,
				() -> HttpHelperUtility.getRequest(baseUrl + "/busy", null, LIMIT));
		HttpStatusException post = assertThrows(HttpStatusException.class, () -> HttpHelperUtility
				.postRequestStringBody(baseUrl + "/busy", null, "{}", "application/json", LIMIT));

		assertEquals(429, get.getStatusCode());
		assertEquals(429, post.getStatusCode());
		assertTrue(get.getMessage().contains("returned HTTP 429"));
		assertTrue(get.getMessage().contains("slow down"));
	}

	@Test
	void aFailedUploadToASignedSharePointUrlDoesNotQuoteItsSignature() {
		String signature = "v1.c2hhcmVwb2ludC1zaWduYXR1cmU";
		HttpStatusException failed = assertThrows(HttpStatusException.class,
				() -> HttpHelperUtility.putRequestBytesBody(baseUrl + "/busy?tempauth=" + signature + "&chunk=1", null,
						new byte[] { 1 }, ContentType.APPLICATION_OCTET_STREAM, null, null, null));

		assertFalse(failed.getMessage().contains(signature), failed.getMessage());
		assertTrue(failed.getMessage().contains("/busy?tempauth=" + AuditSanitizer.REDACTED + "&chunk=1"),
				failed.getMessage());
		assertTrue(failed.getMessage().contains("returned HTTP 429"), failed.getMessage());
	}

	@Test
	void aFailedUploadToAnOutlookSessionDoesNotQuoteTheUsersToken() {
		HttpStatusException failed = assertThrows(HttpStatusException.class,
				() -> HttpHelperUtility.putRequestBytesBody(baseUrl + "/busy?authtoken=" + USER_TOKEN, null,
						new byte[] { 1 }, ContentType.APPLICATION_OCTET_STREAM, null, null, null));

		assertFalse(failed.getMessage().contains(USER_TOKEN), failed.getMessage());
	}

	@Test
	void aResponseBodyThatEchoesTheTokenIsRedacted() {
		server.createContext("/denied",
				exchange -> reply(exchange, 401, "{\"error\":\"invalid token " + USER_TOKEN + "\"}"));

		HttpStatusException failed = assertThrows(HttpStatusException.class,
				() -> HttpHelperUtility.getRequest(baseUrl + "/denied", null, LIMIT));

		assertFalse(failed.getMessage().contains(USER_TOKEN), failed.getMessage());
		assertTrue(failed.getMessage().contains("invalid token " + AuditSanitizer.REDACTED), failed.getMessage());
	}

	@Test
	void aSignedUrlThatIsNotAValidUriDoesNotQuoteItsQueryString() {
		// the space keeps the url from parsing, and the signature has one in it
		IllegalArgumentException failed = assertThrows(IllegalArgumentException.class, () -> HttpHelperUtility
				.getRequest(baseUrl + "/download?tempauth=SECRET SIGNATURE&chunk=1", null, LIMIT));

		assertFalse(failed.getMessage().contains("SECRET"), failed.getMessage());
		assertFalse(failed.getMessage().contains("SIGNATURE"), failed.getMessage());
		assertFalse(failed.getCause() != null && String.valueOf(failed.getCause().getMessage()).contains("SECRET"));
		assertTrue(failed.getMessage().contains("/download?[query omitted]"), failed.getMessage());
	}

	@Test
	void aConnectionFailureToASignedUrlDoesNotQuoteItsSignature() throws IOException {
		int closedPort;
		try (java.net.ServerSocket socket = new java.net.ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
			closedPort = socket.getLocalPort();
		}
		String signedUrl = "http://127.0.0.1:" + closedPort + "/download?tempauth=v1.c2lnbmF0dXJlLXZhbHVl";

		IllegalArgumentException failed = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(signedUrl, null, LIMIT));

		assertFalse(failed.getMessage().contains("c2lnbmF0dXJlLXZhbHVl"), failed.getMessage());
		assertTrue(failed.getMessage().contains("/download?tempauth=" + AuditSanitizer.REDACTED), failed.getMessage());
	}

	@Test
	void aUrlWithoutSecretsIsQuotedAsIs() {
		String url = "https://graph.microsoft.com/v1.0/me/messages?$select=id,subject&$top=10";

		assertEquals(url, HttpHelperUtility.forMessage(url));
	}

	@Test
	void aSilentServerFailsOnceTheDurationPasses() {
		IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(baseUrl + "/slow", null, Duration.ofMillis(300)));

		assertFalse(error instanceof HttpStatusException);
		assertInstanceOf(IOException.class, error.getCause());
	}

	@Test
	void aBlacklistedHostIsNotCalled() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(namedUrl + "/count", null, LIMIT));

		assertTrue(refused.getMessage().contains("You are not allowed to make requests to the host: localhost"));
		assertEquals("counted", HttpHelperUtility.getRequest(baseUrl + "/count", null, LIMIT));
		assertEquals(1, requests.get());
	}

	@Test
	void aHostThatResolvesIntoABlacklistedRangeIsNotCalled() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "127.0.0.0/8, ::1");

		assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(namedUrl + "/count", null, LIMIT));
		assertThrows(IllegalArgumentException.class, () -> HttpHelperUtility.postRequestStringBody(baseUrl + "/count",
				null, "{}", "application/json", LIMIT));
		assertEquals(0, requests.get());
	}

	@Test
	void aRedirectToABlacklistedHostIsNotFollowed() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "blocked.invalid");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(baseUrl + "/redirect", null, LIMIT));

		assertTrue(refused.getMessage().contains("blocked.invalid"), refused.getMessage());
	}

	@Test
	void withAWhitelistOnlyItsDomainsAreCalled() {
		this.rdfMap.setProperty(Constants.WHITE_LIST_DOMAINS, "example.com");

		assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(baseUrl + "/count", null, LIMIT));
		assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(namedUrl + "/count", null, LIMIT));
		assertEquals(0, requests.get());
	}

	@Test
	void aWhitelistCanNameAnInternalHost() {
		this.rdfMap.setProperty(Constants.WHITE_LIST_DOMAINS, "example.com, localhost");

		assertEquals("counted", HttpHelperUtility.getRequest(namedUrl + "/count", null, LIMIT));
		assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(baseUrl + "/count", null, LIMIT));
		assertEquals(1, requests.get());
	}

	@ParameterizedTest
	@ValueSource(strings = { Constants.SCHEDULER_ENDPOINT, Unoserver.UNOSERVER,
			BuildAndPublishAppReactor.NODE_SERVER_ENDPOINT })
	void thePlatformReachesItsOwnServicesWhenTheListsCloseTheirHost(String setting) throws Exception {
		this.rdfMap.setProperty(Constants.SCHEDULER_ENDPOINT, "http://scheduler.invalid/Monolith/api");
		this.rdfMap.setProperty(Unoserver.UNOSERVER, "http://unoserver.invalid");
		this.rdfMap.setProperty(BuildAndPublishAppReactor.NODE_SERVER_ENDPOINT, "http://node-builder.invalid");
		this.rdfMap.setProperty(setting, namedUrl + "/api");
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost, 127.0.0.0/8, ::1");
		this.rdfMap.setProperty(Constants.WHITE_LIST_DOMAINS, "example.com");

		try (CloseableHttpClient platform = HttpHelperUtility.getPlatformClient(null, null, null, null);
				CloseableHttpClient other = HttpHelperUtility.getCustomClient(null, null, null, null)) {
			assertEquals("counted", platform.execute(new HttpGet(namedUrl + "/count"),
					response -> EntityUtils.toString(response.getEntity())));
			assertThrows(IllegalArgumentException.class, () -> platform.execute(new HttpGet(baseUrl + "/count"),
					response -> EntityUtils.toString(response.getEntity())));
			assertThrows(IllegalArgumentException.class, () -> other.execute(new HttpGet(namedUrl + "/count"),
					response -> EntityUtils.toString(response.getEntity())));
		}
		assertEquals(1, requests.get());
	}

	@Test
	void thePlatformClientFollowsTheListsForAHostThatIsNotOneOfItsServices() throws Exception {
		// RDF_Map wins over a UNOSERVER environment variable on the machine that runs
		// the test
		this.rdfMap.setProperty(Unoserver.UNOSERVER, "http://unoserver.invalid");
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost, 127.0.0.0/8, ::1");

		try (CloseableHttpClient platform = HttpHelperUtility.getPlatformClient(null, null, null, null)) {
			assertThrows(IllegalArgumentException.class, () -> platform.execute(new HttpGet(namedUrl + "/count"),
					response -> EntityUtils.toString(response.getEntity())));
		}
		assertEquals(0, requests.get());
	}

	@Test
	void unoserverIsReachedWhenTheListsCloseItsHost() {
		this.rdfMap.setProperty(Unoserver.UNOSERVER, namedUrl);
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost, 127.0.0.0/8, ::1");
		this.rdfMap.setProperty(Constants.WHITE_LIST_DOMAINS, "example.com");

		assertTrue(new Unoserver().isHealthy());
	}

	@Test
	void theListsApplyToTheOlderRequestMethodsToo() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost, 127.0.0.0/8, ::1");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequestReader(namedUrl + "/count", null, LIMIT));
		HttpHelperUtility.makePostCall(baseUrl + "/count", "token", Map.of("a", "b"), true);

		assertTrue(refused.getMessage().contains("You are not allowed to make requests"), refused.getMessage());
		assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getAccessToken(baseUrl + "/count", Map.of("code", "abc"), true, true));
		assertEquals(0, requests.get());
	}

	@Test
	void withNoListsTheOlderRequestMethodsStillReachTheServer() throws IOException {
		try (BufferedReader reader = HttpHelperUtility.getRequestReader(baseUrl + "/count", null, LIMIT)) {
			reader.readLine();
		}
		HttpHelperUtility.makePostCall(baseUrl + "/count", "token", Map.of("a", "b"), true);

		assertEquals(2, requests.get());
	}

	@Test
	void aSystemClientWaitsWithoutLimitUnlessATimeoutIsGiven() throws Exception {
		try (CloseableHttpClient unlimited = HttpHelperUtility.getSystemClient();
				CloseableHttpClient limited = HttpHelperUtility.getSystemClient(null, null, null, null,
						Timeout.ofSeconds(5))) {
			assertEquals(Timeout.DISABLED, ((Configurable) unlimited).getConfig().getResponseTimeout());
			assertEquals(Timeout.ofSeconds(5), ((Configurable) limited).getConfig().getResponseTimeout());
		}
	}

	@Test
	void theSystemClientReachesAServerOverPlainHttp() {
		assertEquals("counted",
				HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(), baseUrl + "/count", null));
	}

	@Test
	void theListsApplyToTheSystemClient() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost, 127.0.0.0/8, ::1");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(), namedUrl + "/count", null));

		assertTrue(refused.getMessage().contains("You are not allowed to make requests"), refused.getMessage());
		assertEquals(0, requests.get());
	}

	@Test
	void onlyTheCustomClientTrustsASelfSignedCertificate(@TempDir Path folder) throws Exception {
		Path keytool = Path.of(System.getProperty("java.home"), "bin", "keytool");
		assumeTrue(Files.isExecutable(keytool), "keytool is not available");
		Path keyStore = folder.resolve("server.p12");
		Process process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "server", "-keyalg", "RSA",
				"-keysize", "2048", "-validity", "1", "-dname", "CN=localhost", "-ext",
				"SAN=dns:localhost,ip:127.0.0.1", "-storetype", "PKCS12", "-keystore", keyStore.toString(),
				"-storepass", "changeit", "-keypass", "changeit").redirectErrorStream(true).start();
		process.getInputStream().readAllBytes();
		assumeTrue(process.waitFor(60, TimeUnit.SECONDS) && process.exitValue() == 0,
				"keytool could not make a certificate");
		KeyStore store = KeyStore.getInstance("PKCS12");
		try (InputStream in = Files.newInputStream(keyStore)) {
			store.load(in, "changeit".toCharArray());
		}
		KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
		keys.init(store, "changeit".toCharArray());
		SSLContext context = SSLContext.getInstance("TLS");
		context.init(keys.getKeyManagers(), null, null);
		HttpsServer secure = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		secure.setHttpsConfigurator(new HttpsConfigurator(context));
		secure.createContext("/secure", exchange -> reply(exchange, 200, "secure"));
		secure.start();
		try {
			String url = "https://localhost:" + secure.getAddress().getPort() + "/secure";

			assertEquals("secure",
					HttpHelperUtility.getRequest(HttpHelperUtility.getCustomClient(null, null, null, null), url, null));
			assertThrows(IllegalArgumentException.class,
					() -> HttpHelperUtility.getRequest(HttpHelperUtility.getSystemClient(), url, null));
		} finally {
			secure.stop(0);
		}
	}

	@Test
	void theReaderStreamsTheBodyWithTheHeadersGiven() throws IOException {
		try (BufferedReader reader = HttpHelperUtility.getRequestReader(baseUrl + "/header",
				Map.of("X-Probe", "probe-value"), LIMIT)) {
			assertEquals("probe-value", reader.readLine());
		}
	}

	@Test
	void theReaderRefusesAStatusThatIsNotASuccess() {
		HttpStatusException refused = assertThrows(HttpStatusException.class,
				() -> HttpHelperUtility.getRequestReader(baseUrl + "/busy", null, LIMIT));

		assertEquals(429, refused.getStatusCode());
	}

	@Test
	void theReaderDoesNotFollowARedirectToABlacklistedHost() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "blocked.invalid");

		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequestReader(baseUrl + "/redirect", null, LIMIT));

		assertTrue(refused.getMessage().contains("blocked.invalid"), refused.getMessage());
	}

	@Test
	void aDownloadIsSavedWithTheClientGiven(@TempDir Path folder) throws IOException {
		File saved = HttpHelperUtility.getRequestFileDownload(HttpHelperUtility.getSystemClient(), baseUrl + "/header",
				Map.of("X-Probe", "probe-value"), folder.toString(), "probe.txt");

		assertEquals(folder.resolve("probe.txt"), saved.toPath());
		assertEquals("probe-value", Files.readString(saved.toPath()));
	}

	@Test
	void aDownloadThatBreaksOffLeavesNoFile(@TempDir Path folder) {
		assertThrows(IllegalArgumentException.class,
				() -> HttpHelperUtility.getRequestFileDownload(HttpHelperUtility.getSystemClient(),
						baseUrl + "/broken-off", null, folder.toString(), "half.txt"));

		assertEquals(0, folder.toFile().list().length);
	}

	@Test
	void queryParametersAreEncodedAndAddedAfterAnyQueryTheUrlHas() {
		Map<String, Object> params = new LinkedHashMap<>();
		params.put("q", "a b&c");
		params.put("page size", 10);

		assertEquals("http://example.com/find?q=a+b%26c&page+size=10",
				HttpHelperUtility.withQueryParameters("http://example.com/find", params));
		assertEquals("http://example.com/find?sort=name&q=a+b%26c&page+size=10",
				HttpHelperUtility.withQueryParameters("http://example.com/find?sort=name", params));
		assertEquals("http://example.com/find", HttpHelperUtility.withQueryParameters("http://example.com/find", null));
	}

	@Test
	void aTokenResponseKeepsItsRefreshTokenOnTheTokenAndNotInItsMetadata() {
		AccessToken json = HttpHelperUtility
				.getJAccessToken("{\"access_token\":\"access\",\"refresh_token\":\"refresh\",\"expires_in\":3600}");
		assertEquals("access", json.getAccess_token());
		assertEquals("refresh", json.getRefresh_token());
		assertNull(json.getMeta());

		AccessToken idToken = HttpHelperUtility.getJIDToken("{\"id_token\":\"id\",\"refresh_token\":\"refresh\"}");
		assertEquals("refresh", idToken.getRefresh_token());
		assertNull(idToken.getMeta());

		AccessToken form = HttpHelperUtility.getAccessToken("access_token=access&refresh_token=a%2Fb", "access_token");
		assertEquals("access", form.getAccess_token());
		assertEquals("a/b", form.getRefresh_token());
		assertNull(form.getMeta());
	}

	@Test
	void anAccessTokenOfAnySizeIsReturnedWhole() {
		AccessToken token = HttpHelperUtility.getAccessToken(namedUrl + "/token", Map.of("code", "abc"), true, true);

		assertEquals(LONG_TOKEN, token.getAccess_token());
	}

	private static void reply(HttpExchange exchange, int status, String body) throws IOException {
		byte[] bytes = String.valueOf(body).getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(bytes);
		}
	}
}
