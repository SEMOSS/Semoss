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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.io.connector.ms.MicrosoftTokenFiller;
import prerna.io.connector.ms.outlook.MicrosoftOutlookMailHelper.FolderNode;

/**
 * The Online Archive of the signed in user's Outlook mailbox: the In-Place
 * Archive mailbox Exchange keeps beside the main one, which Outlook lists under
 * the main mailbox's folders.
 *
 * <p>
 * Graph reads it as a mailbox of its own, named by an id in place of the user,
 * through its beta endpoint only, and by folder id rather than well known name.
 * So the reactors hand out each archive folder and message with a marked id,
 * and a reactor handed one back reads it from the archive. Which mailbox that
 * is comes from the signed in user's own settings every time, never from the
 * id. Where a large archive has spread into further mailboxes, Graph redirects
 * the read, which the http client follows.
 * </p>
 *
 * <p>
 * An archived message is handed out without its conversation, because a thread
 * is read from the main mailbox, where the message is not.
 * </p>
 */
public final class MicrosoftOutlookArchive {

	private static final Logger classLogger = LogManager.getLogger(MicrosoftOutlookArchive.class);

	/**
	 * What the archive is called in a folder listing, and what the path of each of
	 * its folders starts with.
	 */
	public static final String NAME = "Online Archive";

	// leads every archive id handed out; a Graph id holds no colon
	private static final String ID_PREFIX = "archive:";

	// how many of the archive's folders an unknown folder name is answered with
	private static final int MAX_NAMED_FOLDERS = 50;

	private static final MicrosoftOutlookMailHelper BETA = new MicrosoftOutlookMailHelper(
			MicrosoftTokenFiller.MS_GRAPH_BASE_API + "/beta");

	private MicrosoftOutlookArchive() {

	}

	/**
	 * @param id a folder or message id as a mail reactor handed it out
	 * @return true when it is the archive's, which only the reactors that read
	 *         mail take
	 */
	public static boolean isArchiveId(String id) {
		return id != null && id.startsWith(ID_PREFIX);
	}

	/**
	 * How a reactor reads the id it was handed.
	 *
	 * @param helper  the Graph calls to read with
	 * @param mailbox the mailbox to name in them: the archive's, or null for the
	 *                main one
	 * @param id      the id as Graph knows it
	 */
	record Read(MicrosoftOutlookMailHelper helper, String mailbox, String id) {

		/**
		 * @param message a message read this way, as Graph returned it
		 * @return the message to answer with: an archived one under its marked id and
		 *         without its conversation, any other as it is
		 */
		Map<String, Object> marked(Map<String, Object> message) {
			if (this.mailbox == null || message == null) {
				return message;
			}
			Map<String, Object> marked = markId(message);
			marked.remove("conversationId");
			return marked;
		}
	}

	/** Copy an archive folder or message with the id that routes later reads to this mailbox. */
	static Map<String, Object> markId(Map<String, Object> item) {
		Map<String, Object> marked = new LinkedHashMap<>(item);
		marked.computeIfPresent("id", (key, id) -> ID_PREFIX + id);
		return marked;
	}

	/**
	 * @param accessToken the signed in user's token
	 * @param id          a folder or message id as a mail reactor handed it out
	 * @return how to read it: from the archive when it is marked as the archive's,
	 *         and from the main mailbox otherwise
	 * @throws IllegalArgumentException when the id is the archive's and the user
	 *                                  has no archive, or it cannot be found
	 */
	static Read read(String accessToken, String id) {
		if (!isArchiveId(id)) {
			return new Read(new MicrosoftOutlookMailHelper(), null, id);
		}
		return new Read(BETA, requireMailbox(accessToken), id.substring(ID_PREFIX.length()));
	}

	/**
	 * How to read a folder somebody named. A folder of the archive is named by its
	 * marked id, or by its path under the archive's name, such as
	 * {@code Online Archive/Inbox}; anything else is the main mailbox's, to be
	 * looked up there.
	 *
	 * @param accessToken the signed in user's token
	 * @param folder      a folder id, name or path
	 * @return how to read it
	 * @throws IllegalArgumentException when the archive is named without one of its
	 *                                  folders, which the message lists
	 */
	static Read readFolder(String accessToken, String folder) {
		String wanted = folder.trim();
		if (!wanted.equalsIgnoreCase(NAME) && !wanted.regionMatches(true, 0, NAME + "/", 0, NAME.length() + 1)) {
			return read(accessToken, wanted);
		}
		String mailbox = requireMailbox(accessToken);
		// null for the archive itself, which no folder's path is equal to
		String path = wanted.length() > NAME.length() ? wanted.substring(NAME.length() + 1) : null;
		List<FolderNode> tree = BETA.listFolderTree(accessToken, mailbox);
		for (FolderNode node : tree) {
			if (node.path().equalsIgnoreCase(path) && node.folder().get("id") instanceof String id) {
				return new Read(BETA, mailbox, id);
			}
		}
		throw new IllegalArgumentException("Mail in the " + NAME + " is read one folder at a time, named as in "
				+ NAME + "/Inbox. " + (tree.isEmpty() ? "It has no folders."
						: "Its folders are: " + tree.stream().limit(MAX_NAMED_FOLDERS).map(FolderNode::path)
								.collect(Collectors.joining(", ")) + "."));
	}

	/**
	 * The archive's folders the way a folder listing gives them after the main
	 * mailbox's: the archive itself, then each of its folders below it, every id
	 * marked.
	 *
	 * @param accessToken the signed in user's token
	 * @param max         the most folders to list, the archive itself among them
	 * @return the folders, none when the user has no archive or it cannot be read,
	 *         so the main mailbox is still listed
	 */
	static List<FolderNode> folders(String accessToken, int max) {
		List<FolderNode> folders = new ArrayList<>();
		try {
			String mailbox = BETA.archiveMailboxId(accessToken);
			// the archive is found through its first folder, so one is read even when
			// only the archive itself is asked for
			List<FolderNode> tree = mailbox == null ? List.of()
					: BETA.listFolderTree(accessToken, mailbox, Math.max(1, max - 1));
			// every folder at the top sits in the archive's root, which holds the mail
			// filed on the archive itself
			if (tree.isEmpty() || !(tree.get(0).folder().get("parentFolderId") instanceof String rootId)) {
				return folders;
			}
			String root = ID_PREFIX + rootId;
			folders.add(new FolderNode(Map.of("id", root, "displayName", NAME), null, NAME, 0));
			for (FolderNode node : tree) {
				Map<String, Object> folder = markId(node.folder());
				folders.add(new FolderNode(folder, node.parentId() == null ? root : ID_PREFIX + node.parentId(),
						NAME + "/" + node.path(), node.depth() + 1));
			}
		} catch (RuntimeException e) {
			// most often a sign in without User.Read.All, which finding the archive takes
			classLogger.warn("The Online Archive was left out of the mail folders: {}", e.getMessage());
			folders.clear();
		}
		return folders;
	}

	/**
	 * Refuses a change to an archived message. Graph documents the archive for
	 * reading, so nothing here moves, deletes, marks or answers its mail.
	 *
	 * @param id the message a reactor was asked to change
	 * @throws IllegalArgumentException when the message is the archive's
	 */
	static void requireMain(String id) {
		if (isArchiveId(id)) {
			throw new IllegalArgumentException("An email in the " + NAME + " can only be read here. Move it into the "
					+ "mailbox in Outlook to reply to it, forward it or change it.");
		}
	}

	private static String requireMailbox(String accessToken) {
		String mailbox = BETA.archiveMailboxId(accessToken);
		if (mailbox == null) {
			throw new IllegalArgumentException("This mailbox has no " + NAME + ".");
		}
		return mailbox;
	}
}
