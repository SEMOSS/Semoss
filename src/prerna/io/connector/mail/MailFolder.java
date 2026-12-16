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
package prerna.io.connector.mail;

import java.util.LinkedHashMap;
import java.util.Map;

import prerna.io.connector.ConnectorOutput;

/**
 * One place mail can be filed: an Outlook folder, or a Gmail label.
 *
 * <p>
 * Folders inside other folders, and Gmail labels nested under others, are
 * listed right after the one they sit in, so a listing read in order with each
 * folder's {@code depth} draws the mailbox's tree.
 * </p>
 *
 * @param id               what the mail reactors take to read or move into it
 * @param name             its own name as a person knows it, without the
 *                         folders it sits in
 * @param kind             one of {@link #FOLDER}, {@link #LABEL} or
 *                         {@link #SYSTEM}
 * @param wellKnownName    the name every mailbox takes for it whatever the user
 *                         calls it, {@link #INBOX} for the inbox, or null for
 *                         any other folder
 * @param parentId         the id of the folder it sits in, or null at the top
 *                         of the mailbox
 * @param path             its name after the names of the folders it sits in,
 *                         separated by {@code /}, or null when the listing
 *                         cannot tell it
 * @param depth            its depth relative to the root of the listing
 * @param totalCount       how many messages it holds, when the provider says
 * @param unreadCount      how many of them nobody has opened, when the provider
 *                         says
 * @param childFolderCount how many folders it directly contains, when known
 */
public record MailFolder(String id, String name, String kind, String wellKnownName, String parentId, String path,
		int depth, Long totalCount, Long unreadCount, Long childFolderCount) {

	/** A folder from a listing that does not report the number of children. */
	public MailFolder(String id, String name, String kind, String wellKnownName, String parentId, String path,
			int depth, Long totalCount, Long unreadCount) {
		this(id, name, kind, wellKnownName, parentId, path, depth, totalCount, unreadCount, null);
	}

	/**
	 * The inbox's well known name, which the mail reactors take as a folder in
	 * every mailbox and language.
	 */
	public static final String INBOX = "inbox";

	/** An Outlook folder. */
	public static final String FOLDER = "folder";

	/** A label somebody made in Gmail. */
	public static final String LABEL = "label";

	/** A label Gmail itself keeps, such as the inbox or the trash. */
	public static final String SYSTEM = "system";

	/**
	 * @return the folder as a reactor answers with it
	 */
	public Map<String, Object> toMap() {
		Map<String, Object> output = new LinkedHashMap<>();
		output.put("id", this.id);
		ConnectorOutput.putIfPresent(output, "name", this.name);
		output.put("kind", this.kind);
		ConnectorOutput.putIfPresent(output, "wellKnownName", this.wellKnownName);
		ConnectorOutput.putIfPresent(output, "parentId", this.parentId);
		ConnectorOutput.putIfPresent(output, "path", this.path);
		output.put("depth", this.depth);
		ConnectorOutput.putIfPresent(output, "totalCount", this.totalCount);
		ConnectorOutput.putIfPresent(output, "unreadCount", this.unreadCount);
		ConnectorOutput.putIfPresent(output, "childFolderCount", this.childFolderCount);
		return output;
	}
}
