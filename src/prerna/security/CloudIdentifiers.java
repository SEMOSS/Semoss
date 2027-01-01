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
 * Finds the identifiers of the cloud deployment behind a call in a text, such
 * as the AWS ARNs and account ids a provider's refusal names: the IAM user, the
 * accounts and the service control policy that denied a Bedrock call. They are
 * not secrets, so the logs and the audit trail keep them for whoever fixes the
 * access, while the error text sent to users leaves them out
 * ({@link prerna.usertracking.AuditSanitizer#scrubErrorText(String)}). Each
 * kind of identifier is one pattern in {@link #IDENTIFIERS}.
 */
public final class CloudIdentifiers {

	/**
	 * An ARN in any AWS partition, such as
	 * {@code arn:aws:iam::111122223333:user/Name} or {@code arn:aws-us-gov:...}. It
	 * ends at a space, a quote, a bracket, a comma or a semicolon, and at the
	 * backslash that escapes a quote in JSON.
	 */
	private static final Pattern AWS_ARN = Pattern
			.compile("(?<![A-Za-z0-9])arn:aws[a-z-]*+:[^\\s'\"`\\\\<>()\\[\\]{},;]++");
	/**
	 * An AWS account id on its own: twelve digits with no letter, digit, underscore
	 * or dash on either side, so a longer number, or the last group of an id such
	 * as {@code 0193f5d2-7c1a-7b3e-9f00-123456789012}, is not one
	 */
	private static final Pattern AWS_ACCOUNT_ID = Pattern.compile("(?<![A-Za-z0-9_-])[0-9]{12}+(?![A-Za-z0-9_-])");
	/** Every kind of identifier error text leaves out */
	private static final List<Pattern> IDENTIFIERS = List.of(AWS_ARN, AWS_ACCOUNT_ID);

	private CloudIdentifiers() {

	}

	/**
	 * Finds every cloud identifier in a text.
	 *
	 * @param text the text
	 * @return the identifiers, in order, with overlapping ones joined
	 */
	public static List<SecretValue> find(String text) {
		List<List<SecretValue>> found = new ArrayList<>();
		for (Pattern identifier : IDENTIFIERS) {
			found.add(find(identifier, text));
		}
		return SecretValueFinder.combine(found);
	}

	private static List<SecretValue> find(Pattern identifier, String text) {
		List<SecretValue> found = new ArrayList<>();
		Matcher match = identifier.matcher(text);
		while (match.find()) {
			found.add(new SecretValue(match.start(), match.end()));
		}
		return found;
	}
}
