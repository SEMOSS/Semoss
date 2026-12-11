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
package prerna.util;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Base64;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;

/**
 * A disposable <a href="https://docs.getmoto.org">moto</a> server, which
 * answers AWS calls on this machine the way AWS does. A test that calls AWS
 * points its client at {@link #endpoint()} and needs no AWS account: moto takes
 * any credentials. A test that starts one is skipped where Docker is not
 * running.
 */
public final class MotoServer implements AutoCloseable {

	/** The region a test's client is set to. */
	public static final String REGION = "us-east-1";
	/** The credentials a test's client is set to. */
	public static final String ACCESS_KEY = "test-access-key";
	public static final String SECRET_KEY = "test-secret-key";
	/** The password of the trust store of {@link #startWithTls(Path)}. */
	public static final String TRUST_STORE_PASSWORD = "test-only";

	private static final String IMAGE = "motoserver/moto:5.2.7";
	private static final int PORT = 5000;
	private static final String KEY_ALIAS = "moto";

	private final GenericContainer<?> container;
	private final String scheme;

	private MotoServer(GenericContainer<?> container, String scheme) {
		this.container = container;
		this.scheme = scheme;
		container.start();
	}

	/**
	 * Starts a server that answers over HTTP.
	 *
	 * @return the started server
	 */
	public static MotoServer start() {
		requireDocker();
		return new MotoServer(container(), "http");
	}

	/**
	 * Starts a server that answers over HTTPS, for a client that accepts nothing
	 * else. Its certificate is made for the test, so the client has to trust it.
	 *
	 * @param trustStore the file to write the PKCS12 trust store to, which must not
	 *                   exist yet
	 * @return the started server
	 * @throws IOException              if the certificate cannot be written
	 * @throws GeneralSecurityException if the certificate cannot be read back
	 * @throws InterruptedException     if the test is stopped while it is made
	 */
	public static MotoServer startWithTls(Path trustStore)
			throws IOException, GeneralSecurityException, InterruptedException {
		requireDocker();
		KeyStore keys = makeCertificate(trustStore);
		byte[] privateKey = keys.getKey(KEY_ALIAS, TRUST_STORE_PASSWORD.toCharArray()).getEncoded();
		byte[] certificate = keys.getCertificate(KEY_ALIAS).getEncoded();
		return new MotoServer(container().withCopyToContainer(pem("PRIVATE KEY", privateKey), "/tls/key.pem")
				.withCopyToContainer(pem("CERTIFICATE", certificate), "/tls/cert.pem")
				.withCommand("-c", "/tls/cert.pem", "-k", "/tls/key.pem"), "https");
	}

	/**
	 * Gets the address to point an AWS client at.
	 *
	 * @return the server's address
	 */
	public URI endpoint() {
		return URI.create(this.scheme + "://" + this.container.getHost() + ":" + this.container.getMappedPort(PORT));
	}

	@Override
	public void close() {
		this.container.stop();
	}

	private static void requireDocker() {
		assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "A disposable moto server requires Docker");
	}

	private static GenericContainer<?> container() {
		return new GenericContainer<>(IMAGE).withExposedPorts(PORT).waitingFor(Wait.forListeningPort());
	}

	/**
	 * Makes a key and a certificate for the address Docker's ports are on, with the
	 * JDK's keytool.
	 *
	 * @param file the PKCS12 file to write them to
	 * @return the key and the certificate
	 * @throws IOException              if the file cannot be written
	 * @throws GeneralSecurityException if the file cannot be read back
	 * @throws InterruptedException     if the test is stopped while keytool runs
	 */
	private static KeyStore makeCertificate(Path file)
			throws IOException, GeneralSecurityException, InterruptedException {
		String host = DockerClientFactory.instance().dockerHostIpAddress();
		String addresses = "SAN=dns:localhost,ip:127.0.0.1"
				+ (host.matches("[0-9.]+") ? ",ip:" + host : ",dns:" + host);
		Process keytool = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(),
				"-genkeypair", "-alias", KEY_ALIAS, "-keyalg", "RSA", "-validity", "2", "-dname", "CN=moto", "-ext",
				addresses, "-storetype", "PKCS12", "-keystore", file.toString(), "-storepass", TRUST_STORE_PASSWORD)
				.redirectErrorStream(true).start();
		String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
		if (keytool.waitFor() != 0) {
			throw new IOException("keytool could not make the certificate: " + output);
		}
		KeyStore keys = KeyStore.getInstance("PKCS12");
		try (var input = Files.newInputStream(file)) {
			keys.load(input, TRUST_STORE_PASSWORD.toCharArray());
		}
		return keys;
	}

	private static Transferable pem(String label, byte[] content) {
		return Transferable.of("-----BEGIN " + label + "-----\n" + Base64.getMimeEncoder().encodeToString(content)
				+ "\n-----END " + label + "-----\n");
	}
}
