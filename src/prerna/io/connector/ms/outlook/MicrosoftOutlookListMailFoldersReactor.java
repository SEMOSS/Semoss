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

import java.util.ArrayList;
import java.util.List;

import prerna.auth.User;
import prerna.io.connector.ConnectorPage;
import prerna.io.connector.mail.AbstractListMailFoldersReactor;
import prerna.io.connector.mail.MailApp;
import prerna.io.connector.mail.MailFolder;
import prerna.io.connector.ms.MicrosoftLoginUtils;

/**
 * Lists the mail folders of the signed in user's own Microsoft 365 mailbox, the
 * ones nested inside others included, each followed by the folders inside it,
 * and after them the folders of their Online Archive when they have one. With
 * a parent id, pages only that folder's immediate children.
 *
 * <p>
 * Required delegated Microsoft Graph scope: {@code Mail.Read}, and
 * {@code User.Read.All} for the Online Archive to be listed.
 * </p>
 */
public class MicrosoftOutlookListMailFoldersReactor extends AbstractListMailFoldersReactor {

	public MicrosoftOutlookListMailFoldersReactor() {
		super(PARENT_ID);
	}

	@Override
	protected MailApp getMailApp() {
		return MailApp.OUTLOOK;
	}

	@Override
	protected ConnectorPage<MailFolder> listFolders(User user, int offset, int limit) throws Exception {
		String accessToken = MicrosoftLoginUtils.getValidAccessToken(user);
		String parentId = readString(PARENT_ID);
		if (parentId != null) {
			MicrosoftOutlookArchive.Read read = MicrosoftOutlookArchive.read(accessToken, parentId);
			var children = read.helper().listFolderChildren(accessToken, read.mailbox(), read.id(), offset, limit);
			List<MailFolder> folders = children.items().stream().map(child -> {
				var folder = read.mailbox() == null ? child : MicrosoftOutlookArchive.markId(child);
				var node = new MicrosoftOutlookMailHelper.FolderNode(folder, parentId, null, 1);
				return MicrosoftOutlookMessageMapper.toMailFolder(node, null);
			}).toList();
			return new ConnectorPage<>(folders, children.hasMore());
		}
		MicrosoftOutlookMailHelper helper = new MicrosoftOutlookMailHelper();
		// the inbox is named in the user's language, so it is told apart by its id
		String inboxId = helper.wellKnownFolderId(accessToken, null, MailFolder.INBOX);
		// graph lists one level at a time and has no way to skip into a tree, so the
		// tree is read from its top as far as one folder past the page, which says
		// whether more follow
		int wanted = offset + limit + 1;
		List<MicrosoftOutlookMailHelper.FolderNode> tree = new ArrayList<>(
				helper.listFolderTree(accessToken, null, wanted));
		// the Online Archive is a mailbox of its own, listed after the main one's
		// folders the way Outlook lists it
		if (tree.size() < wanted) {
			tree.addAll(MicrosoftOutlookArchive.folders(accessToken, wanted - tree.size()));
		}
		return ConnectorPage.of(
				tree.stream().map(node -> MicrosoftOutlookMessageMapper.toMailFolder(node, inboxId)).toList(), offset,
				limit);
	}
}
