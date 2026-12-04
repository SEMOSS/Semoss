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
package prerna.util.sandbox;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.EnumSet;
import java.util.Set;

/**
 * The persistent certificate authority a user's standalone {@code nono proxy} signs intercepted TLS
 * connections with. One CA is reused across proxy restarts, so the Python worker trusts it once at
 * start and keeps working when only the proxy is restarted to pick up a new secret route.
 *
 * <p>
 * Built with the JDK alone (a minimal DER certificate) rather than BouncyCastle, whose packaging
 * differs between the FIPS and non-FIPS builds. The key is ECDSA P-256 in PKCS#8 with the public
 * key embedded, the form {@code nono}'s TLS library accepts (it rejects RSA keys and PKCS#8 without
 * the public key). The private key never leaves the host-only directory.
 */
final class NonoProxyCa {

	static final int VALIDITY_DAYS = 90;
	static final int RENEW_BEFORE_DAYS = 14;
	private static final String COMMON_NAME = "semoss-nono-proxy-ca";
	private static final DateTimeFormatter UTC_TIME = DateTimeFormatter.ofPattern("yyMMddHHmmss'Z'")
			.withZone(ZoneOffset.UTC);
	private static final Set<PosixFilePermission> DIR_PERMS = PosixFilePermissions.fromString("rwx------");
	private static final Set<PosixFilePermission> KEY_PERMS = PosixFilePermissions.fromString("rw-------");
	private static final Set<PosixFilePermission> CERT_PERMS = PosixFilePermissions.fromString("rw-r--r--");

	/** The CA files: the public certificate and the private key (host-only). */
	record Material(Path certPem, Path keyPem) {
	}

	private NonoProxyCa() {
		// static utility
	}

	/**
	 * Returns the CA in {@code dir}, creating it, or making a new one when the existing certificate
	 * expires within {@value #RENEW_BEFORE_DAYS} days.
	 */
	static Material ensure(Path dir) throws IOException {
		return ensure(dir, Instant.now());
	}

	static Material ensure(Path dir, Instant now) throws IOException {
		if (!Files.exists(dir)) {
			Files.createDirectories(dir, PosixFilePermissions.asFileAttribute(DIR_PERMS));
		}
		Files.setPosixFilePermissions(dir, DIR_PERMS);
		Path cert = dir.resolve("ca.pem");
		Path key = dir.resolve("ca-key.pem");
		if (Files.isRegularFile(cert) && Files.isRegularFile(key) && stillValid(cert, now)) {
			return new Material(cert, key);
		}
		try {
			KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
			kpg.initialize(new ECGenParameterSpec("secp256r1"));
			KeyPair kp = kpg.generateKeyPair();
			byte[] certDer = selfSignedCa(kp, now.minus(Duration.ofHours(1)),
					now.plus(Duration.ofDays(VALIDITY_DAYS)));
			byte[] keyDer = pkcs8WithPublicKey((ECPrivateKey) kp.getPrivate(), (ECPublicKey) kp.getPublic());
			// the key first, so a certificate is never present without its key
			writeAtomically(key, pem("PRIVATE KEY", keyDer), KEY_PERMS);
			writeAtomically(cert, pem("CERTIFICATE", certDer), CERT_PERMS);
		} catch (GeneralSecurityException e) {
			throw new IOException("Cannot create the nono proxy CA", e);
		}
		return new Material(cert, key);
	}

	static boolean stillValid(Path certPem, Instant now) {
		try (var in = Files.newInputStream(certPem)) {
			X509Certificate c = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
			return c.getNotAfter().toInstant().isAfter(now.plus(Duration.ofDays(RENEW_BEFORE_DAYS)));
		} catch (IOException | GeneralSecurityException | RuntimeException e) {
			return false;
		}
	}

	// ------------------------------------------------------------------ DER

	static byte[] selfSignedCa(KeyPair kp, Instant notBefore, Instant notAfter) throws GeneralSecurityException {
		ECPublicKey pub = (ECPublicKey) kp.getPublic();
		byte[] spki = pub.getEncoded();
		byte[] name = seq(set(seq(oid("2.5.4.3"), der(0x0C, COMMON_NAME.getBytes(StandardCharsets.UTF_8)))));
		byte[] sigAlg = seq(oid("1.2.840.10045.4.3.2")); // ecdsa-with-SHA256
		byte[] serial = der(0x02, new BigInteger(127, new SecureRandom()).add(BigInteger.ONE).toByteArray());
		byte[] validity = seq(der(0x17, UTC_TIME.format(notBefore).getBytes(StandardCharsets.US_ASCII)),
				der(0x17, UTC_TIME.format(notAfter).getBytes(StandardCharsets.US_ASCII)));
		byte[] point = uncompressedPoint(pub);
		byte[] ski = MessageDigest.getInstance("SHA-1").digest(point);
		byte[] extensions = der(0xA3,
				seq(seq(oid("2.5.29.19"), der(0x01, new byte[] { (byte) 0xFF }), der(0x04, seq(der(0x01, new byte[] { (byte) 0xFF })))),
						seq(oid("2.5.29.15"), der(0x01, new byte[] { (byte) 0xFF }),
								der(0x04, der(0x03, new byte[] { 0x01, 0x06 }))), // keyCertSign, cRLSign
						seq(oid("2.5.29.14"), der(0x04, der(0x04, ski)))));
		byte[] tbs = seq(der(0xA0, der(0x02, new byte[] { 0x02 })), serial, sigAlg, name, validity, name, spki,
				extensions);
		Signature sig = Signature.getInstance("SHA256withECDSA");
		sig.initSign(kp.getPrivate());
		sig.update(tbs);
		byte[] signature = sig.sign();
		byte[] bits = new byte[signature.length + 1]; // 0 unused bits, then the signature
		System.arraycopy(signature, 0, bits, 1, signature.length);
		return seq(tbs, sigAlg, der(0x03, bits));
	}

	/** PKCS#8 PrivateKeyInfo whose ECPrivateKey carries the public point, as ring requires. */
	static byte[] pkcs8WithPublicKey(ECPrivateKey priv, ECPublicKey pub) {
		byte[] d = fixed(priv.getS(), 32);
		byte[] point = uncompressedPoint(pub);
		byte[] publicBits = new byte[point.length + 1];
		System.arraycopy(point, 0, publicBits, 1, point.length);
		byte[] ecPrivateKey = seq(der(0x02, new byte[] { 0x01 }), der(0x04, d), der(0xA1, der(0x03, publicBits)));
		return seq(der(0x02, new byte[] { 0x00 }), seq(oid("1.2.840.10045.2.1"), oid("1.2.840.10045.3.1.7")),
				der(0x04, ecPrivateKey));
	}

	private static byte[] uncompressedPoint(ECPublicKey pub) {
		byte[] x = fixed(pub.getW().getAffineX(), 32);
		byte[] y = fixed(pub.getW().getAffineY(), 32);
		byte[] p = new byte[65];
		p[0] = 0x04;
		System.arraycopy(x, 0, p, 1, 32);
		System.arraycopy(y, 0, p, 33, 32);
		return p;
	}

	private static byte[] fixed(BigInteger v, int len) {
		byte[] raw = v.toByteArray();
		byte[] out = new byte[len];
		int copy = Math.min(raw.length, len);
		System.arraycopy(raw, raw.length - copy, out, len - copy, copy);
		return out;
	}

	private static byte[] seq(byte[]... parts) {
		return der(0x30, parts);
	}

	private static byte[] set(byte[]... parts) {
		return der(0x31, parts);
	}

	private static byte[] der(int tag, byte[]... parts) {
		ByteArrayOutputStream content = new ByteArrayOutputStream();
		for (byte[] p : parts) {
			content.writeBytes(p);
		}
		byte[] body = content.toByteArray();
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		out.write(tag);
		if (body.length < 128) {
			out.write(body.length);
		} else {
			byte[] len = BigInteger.valueOf(body.length).toByteArray();
			int skip = len[0] == 0 ? 1 : 0;
			out.write(0x80 | (len.length - skip));
			out.write(len, skip, len.length - skip);
		}
		out.writeBytes(body);
		return out.toByteArray();
	}

	private static byte[] oid(String dotted) {
		String[] p = dotted.split("\\.");
		ByteArrayOutputStream body = new ByteArrayOutputStream();
		body.write(40 * Integer.parseInt(p[0]) + Integer.parseInt(p[1]));
		for (int i = 2; i < p.length; i++) {
			long v = Long.parseLong(p[i]);
			byte[] tmp = new byte[10];
			int n = 0;
			do {
				tmp[n++] = (byte) (v & 0x7F);
				v >>= 7;
			} while (v > 0);
			for (int j = n - 1; j >= 0; j--) {
				body.write(tmp[j] | (j > 0 ? 0x80 : 0));
			}
		}
		return der(0x06, body.toByteArray());
	}

	// ------------------------------------------------------------------ files

	static String pem(String label, byte[] der) {
		String b64 = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der);
		return "-----BEGIN " + label + "-----\n" + b64 + "\n-----END " + label + "-----\n";
	}

	static X509Certificate parse(String certPem) throws GeneralSecurityException {
		return (X509Certificate) CertificateFactory.getInstance("X.509")
				.generateCertificate(new ByteArrayInputStream(certPem.getBytes(StandardCharsets.US_ASCII)));
	}

	/** Creates the file with its final permissions and replaces any old one in one step. */
	private static void writeAtomically(Path target, String content, Set<PosixFilePermission> perms)
			throws IOException {
		Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
		Files.deleteIfExists(tmp);
		FileAttribute<Set<PosixFilePermission>> attr = PosixFilePermissions.asFileAttribute(perms);
		try (SeekableByteChannel ch = Files.newByteChannel(tmp,
				EnumSet.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), attr)) {
			ch.write(ByteBuffer.wrap(content.getBytes(StandardCharsets.US_ASCII)));
		}
		Files.setPosixFilePermissions(tmp, perms);
		Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
	}
}
