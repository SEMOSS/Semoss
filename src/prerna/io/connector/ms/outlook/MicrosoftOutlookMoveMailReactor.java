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
package prerna.io.connector.ms.outlook;

import prerna.auth.User;
import prerna.io.connector.mail.AbstractMoveMailReactor;
import prerna.io.connector.mail.MailApp;
import prerna.io.connector.ms.MicrosoftLoginUtils;

/**
 * Moves a message into another folder of the signed in user's own Microsoft 365
 * mailbox.
 *
 * <p>
 * Required delegated Microsoft Graph scope: {@code Mail.ReadWrite}.
 * </p>
 */
public class MicrosoftOutlookMoveMailReactor extends AbstractMoveMailReactor {

	@Override
	protected MailApp getMailApp() {
		return MailApp.OUTLOOK;
	}

	@Override
	protected String moveMail(User user, String id, String folder) throws Exception {
		MicrosoftOutlookArchive.requireMain(id);
		String accessToken = MicrosoftLoginUtils.getValidAccessToken(user);
		MicrosoftOutlookMailHelper helper = new MicrosoftOutlookMailHelper();
		String destination = helper.resolveDestination(accessToken, null, folder);
		// a move is a copy and a delete on the server, so the message has a new id
		return helper.moveMessage(accessToken, null, id, destination);
	}
}
