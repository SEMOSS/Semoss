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
package prerna.io.connector.ms.agent;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.io.connector.ConnectorGuards;
import prerna.util.ValueUtils;

/**
 * The Microsoft agent identity a reactor is running as, on this thread, for as
 * long as the reactor runs.
 *
 * <p>
 * {@code AbstractMicrosoftReactor} opens one when the insight's Microsoft
 * identity is an agent profile, and closes it when the reactor is done. While
 * it is open, {@code MicrosoftLoginUtils.getValidAccessToken(user)} answers with
 * the agent's Graph token for that same user, and the Graph helpers build the
 * signed in user's urls with {@link #userPath(String, String)}, which is
 * {@code /users/<target>} rather than {@code /me} when the token has no user in
 * it. With none open, everything is as it was: the user's own login and
 * {@code /me}.
 * </p>
 *
 * <p>
 * The identity is held by the thread, so work a reactor hands to another thread
 * has to resolve its urls and token before it does.
 * </p>
 */
public final class MicrosoftGraphIdentity implements AutoCloseable {

	private static final ThreadLocal<MicrosoftGraphIdentity> CURRENT = new ThreadLocal<>();

	private final MicrosoftAgentProfile profile;
	private final User user;
	private final MicrosoftAgentTokenProvider tokens;
	private final MicrosoftGraphIdentity previous;
	private boolean closed;

	private MicrosoftGraphIdentity(MicrosoftAgentProfile profile, User user, MicrosoftAgentTokenProvider tokens) {
		this.profile = profile;
		this.user = user;
		this.tokens = tokens;
		this.previous = CURRENT.get();
	}

	/**
	 * Makes the profile this thread's Microsoft identity until the result is
	 * closed.
	 *
	 * @param profile the profile, already checked as allowed
	 * @param user    the SEMOSS user the reactor runs for
	 * @param tokens  where the Graph token comes from
	 * @return the open identity; close it when the reactor is done
	 */
	public static MicrosoftGraphIdentity enter(MicrosoftAgentProfile profile, User user,
			MicrosoftAgentTokenProvider tokens) {
		MicrosoftGraphIdentity identity = new MicrosoftGraphIdentity(profile, user, tokens);
		CURRENT.set(identity);
		return identity;
	}

	@Override
	public void close() {
		if (this.closed) {
			return;
		}
		this.closed = true;
		if (this.previous == null) {
			CURRENT.remove();
		} else {
			CURRENT.set(this.previous);
		}
	}

	/**
	 * @return this thread's open identity, or null for the user's own login
	 */
	public static MicrosoftGraphIdentity current() {
		return CURRENT.get();
	}

	/**
	 * @param user a user a caller wants a Microsoft token for
	 * @return this thread's open identity when it was opened for that same user,
	 *         else null
	 */
	public static MicrosoftGraphIdentity forUser(User user) {
		MicrosoftGraphIdentity identity = CURRENT.get();
		return identity != null && user != null && identity.user == user ? identity : null;
	}

	/**
	 * The url up to a mailbox, calendar owner or drive owner.
	 *
	 * <p>
	 * No mailbox means the signed in user's own: {@code /me}, or, for an app-only
	 * agent, its target user. An app-only agent can reach any mailbox in the
	 * tenant that its application permissions cover, so a named mailbox has to be
	 * its target user or one the profile lists in {@code allowed_mailboxes}.
	 * </p>
	 *
	 * @param graphBase the Graph url up to the version, such as
	 *                  {@code https://graph.microsoft.com/v1.0}
	 * @param mailbox   a user principal name or id, or null for the signed in
	 *                  user's own
	 * @return the url, without a trailing slash
	 * @throws IllegalArgumentException when an app-only agent may not reach the
	 *                                  mailbox
	 */
	public static String userPath(String graphBase, String mailbox) {
		MicrosoftGraphIdentity identity = CURRENT.get();
		boolean appOnly = identity != null && identity.profile.isAppOnly();
		if (ValueUtils.isBlank(mailbox)) {
			if (appOnly) {
				return graphBase + "/users/" + ConnectorGuards.segment(identity.profile.getTargetUser());
			}
			return graphBase + "/me";
		}
		if (appOnly && !identity.profile.allowsMailbox(mailbox)) {
			throw new IllegalArgumentException("The Microsoft agent identity '" + identity.profile.getName()
					+ "' may only reach " + identity.profile.getTargetUser()
					+ " and the mailboxes its profile lists.");
		}
		return graphBase + "/users/" + ConnectorGuards.segment(mailbox.trim());
	}

	/**
	 * Whether Graph's {@code /me} on this thread is the SEMOSS user's own
	 * Microsoft account: there is no agent identity open, or it acts on the user's
	 * behalf. The user's own Brain settings (draft look, draft folder, emailRefs)
	 * apply only then; an agent's mailbox is not the user's.
	 *
	 * @return true when the mailbox is the user's own
	 */
	public static boolean actsAsSignedInUser() {
		MicrosoftGraphIdentity identity = CURRENT.get();
		return identity == null || identity.profile.getFlow() == MicrosoftAgentProfile.Flow.OBO;
	}

	/**
	 * @return the Graph token for this identity
	 */
	public String accessToken() {
		return this.tokens.getGraphToken(this.profile, this.user);
	}

	/**
	 * Forgets this identity's cached token, after Graph refused it.
	 */
	public void invalidate() {
		this.tokens.invalidate(this.profile, this.user);
	}

	/**
	 * @return the address Graph acts as: the agent's target or agent user, or for
	 *         the on-behalf-of flow the user's own Microsoft address; null when
	 *         it is not known
	 */
	public String email() {
		if (this.profile.getFlow() == MicrosoftAgentProfile.Flow.OBO) {
			AccessToken msToken = this.user == null ? null : this.user.getAccessToken(AuthProvider.MICROSOFT);
			return msToken == null ? null : msToken.getEmail();
		}
		return this.profile.actsAsAddress();
	}

	public MicrosoftAgentProfile getProfile() {
		return this.profile;
	}

	public User getUser() {
		return this.user;
	}
}
