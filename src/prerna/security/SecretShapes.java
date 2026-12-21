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

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import prerna.security.SecretValueFinder.SecretValue;

/**
 * Finds the secrets that can be told by how they are written, with no key next
 * to them: private keys, bearer tokens, JSON web tokens, and the sign in of a
 * URL ({@code https://user:password@host}) or of an Oracle connection
 * ({@code jdbc:oracle:thin:user/password@host}). The values that are written
 * under a secret key are found by {@link SecretValueFinder}.
 */
public final class SecretShapes {

	// group 1 of each pattern is the secret

	/** A private key, which runs to the end of the text when it is cut short */
	private static final Pattern PRIVATE_KEY = Pattern
			.compile("(-----BEGIN [A-Z ]*PRIVATE KEY-----[\\s\\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|\\z))");
	/**
	 * The word after {@code bearer} is not a token in {@code the bearer token
	 * expired}, so up to 15 letters on their own are left
	 */
	private static final Pattern BEARER = Pattern
			.compile("(?i)bearer\\s++(?![a-z]{1,15}+\\.?+(?![a-z0-9._~+/=-]))([a-z0-9._~+/=-]++)");
	/**
	 * A JSON web token on its own, such as a Microsoft access token in the query
	 * string of an Outlook upload session url. Its header is a JSON object, which
	 * always starts {@code eyJ} in base64url. Text joined to the front of the token
	 * by a dash, as in {@code session-eyJ}, is not part of it.
	 */
	private static final Pattern JWT = Pattern.compile("(?<![A-Za-z0-9_-])(?>[A-Za-z0-9_-]*?\\b(?=eyJ))"
			+ "(eyJ[A-Za-z0-9_-]{8,}+\\.[A-Za-z0-9_-]{8,}+\\.[A-Za-z0-9_-]*+)");
	/** Group 2 is the password */
	private static final Pattern URL_SIGN_IN = Pattern.compile("://([^\\s/@:\"']++:([^\\s/@\"']++))@");
	/**
	 * The user ends at a colon and the password at a slash, so text that repeats
	 * the start of a connection is read only once
	 */
	private static final Pattern ORACLE_SIGN_IN = Pattern
			.compile("jdbc:oracle:[a-z0-9]++:([^\\s/@:\"']++/[^\\s/@\"']++)@");

	private SecretShapes() {

	}

	/**
	 * Finds every secret that can be told by how it is written.
	 *
	 * @param text the text
	 * @return the secrets, in order
	 */
	public static List<SecretValue> find(String text) {
		return SecretValueFinder.combine(
				List.of(find(PRIVATE_KEY, text), find(BEARER, text), text.contains("eyJ") ? find(JWT, text) : List.of(),
						find(URL_SIGN_IN, text), find(ORACLE_SIGN_IN, text)));
	}

	private static List<SecretValue> find(Pattern shape, String text) {
		List<SecretValue> found = new ArrayList<>();
		Matcher secret = shape.matcher(text);
		while (secret.find()) {
			found.add(new SecretValue(secret.start(1), secret.end(1)));
		}
		return found;
	}

	/**
	 * The passwords in the URLs of a text, as in
	 * {@code https://user:password@host}.
	 *
	 * @param text the text
	 * @return the passwords, in order
	 */
	static List<String> findUrlPasswords(String text) {
		List<String> passwords = new ArrayList<>();
		Matcher signIn = URL_SIGN_IN.matcher(text);
		while (signIn.find()) {
			passwords.add(signIn.group(2));
		}
		return passwords;
	}
}
