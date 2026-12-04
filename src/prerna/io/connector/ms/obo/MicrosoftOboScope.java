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
package prerna.io.connector.ms.obo;

import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;

/**
 * While a Microsoft reactor runs in a deployment whose {@code ms_agent_mode} is
 * {@code obo}, the agent identity acting on the user's behalf, on the reactor's
 * thread.
 *
 * <p>
 * {@code MicrosoftLoginUtils.getValidAccessToken(user)} answers with the
 * agent's Graph token for that user while one is open. Nothing else changes:
 * Graph still sees the same user, so {@code /me} and everything built on it
 * stay as they are. With {@code ms_agent_mode} left at {@code user}, none is
 * ever opened.
 * </p>
 */
public final class MicrosoftOboScope implements AutoCloseable {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftOboScope.class);

	private static final ThreadLocal<MicrosoftOboScope> CURRENT = new ThreadLocal<>();

	private final MicrosoftOboSettings settings;
	private final User user;
	private final MicrosoftOboTokenProvider tokens;
	private final MicrosoftOboScope previous;
	private boolean closed;

	private MicrosoftOboScope(MicrosoftOboSettings settings, User user, MicrosoftOboTokenProvider tokens) {
		this.settings = settings;
		this.user = user;
		this.tokens = tokens;
		this.previous = CURRENT.get();
	}

	/**
	 * Opens the on-behalf-of scope for a reactor, when the deployment uses it.
	 * Called once the user's login has been checked.
	 *
	 * @param provider the reactor's provider
	 * @param insight  the insight the reactor runs in
	 * @return the open scope, to close when the reactor is done; null when the
	 *         reactor is not a Microsoft one or the deployment uses the user's
	 *         own login
	 * @throws IllegalArgumentException when {@code obo} is on but not set up
	 */
	public static MicrosoftOboScope openFor(AuthProvider provider, Insight insight) {
		if (provider != AuthProvider.MICROSOFT) {
			return null;
		}
		MicrosoftOboSettings settings;
		try {
			settings = MicrosoftOboSettings.fromSocialProperties();
		} catch (IllegalArgumentException e) {
			throw e;
		} catch (RuntimeException e) {
			// social.properties is not loaded, so nothing can have turned obo on: the
			// user's own login, as always
			classLogger.debug("Microsoft agent settings could not be read; using the user's own login", e);
			return null;
		}
		if (!settings.isObo()) {
			return null;
		}
		List<String> missing = settings.missingSettings();
		if (!missing.isEmpty()) {
			throw new IllegalArgumentException(
					"ms_agent_mode is obo, but social.properties is missing: " + String.join(", ", missing));
		}
		return enter(settings, insight.getUser(), MicrosoftOboTokenProvider.getInstance());
	}

	/**
	 * Makes the agent this thread's way to Graph for the user until the result is
	 * closed.
	 */
	static MicrosoftOboScope enter(MicrosoftOboSettings settings, User user, MicrosoftOboTokenProvider tokens) {
		MicrosoftOboScope scope = new MicrosoftOboScope(settings, user, tokens);
		CURRENT.set(scope);
		return scope;
	}

	/**
	 * @param user a user a caller wants a Microsoft token for
	 * @return this thread's open scope when it was opened for that same user,
	 *         else null
	 */
	public static MicrosoftOboScope forUser(User user) {
		MicrosoftOboScope scope = CURRENT.get();
		return scope != null && user != null && scope.user == user ? scope : null;
	}

	/**
	 * @return the agent's Graph token for the user
	 */
	public String accessToken() {
		return this.tokens.getGraphToken(this.settings, this.user);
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

	static MicrosoftOboScope current() {
		return CURRENT.get();
	}
}
