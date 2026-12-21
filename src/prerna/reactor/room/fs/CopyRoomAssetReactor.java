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
package prerna.reactor.room.fs;

import java.util.List;

import org.json.JSONObject;

import prerna.auth.User;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.FileSystemUtil;
import prerna.util.FileSystemUtil.SavedAsset;

public class CopyRoomAssetReactor extends AbstractRoomAssetsReactor {

	public static final String SOURCE_ROOM_ID = "sourceRoomId";

	public CopyRoomAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ROOM_ID.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.NEW_VALUE.getKey(), ReactorKeysEnum.OVERRIDE.getKey(), SOURCE_ROOM_ID };
		// newValue is only optional when copying from another room
		this.keyRequired = new int[] { 1, 1, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = requireUser();
		String roomFolder = getRoomFolder(user);

		String sourceFileName = this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey());
		String destFileName = this.keyValue.get(ReactorKeysEnum.NEW_VALUE.getKey());
		String sourceRoomId = this.keyValue.get(SOURCE_ROOM_ID);
		boolean override = getBoolean(ReactorKeysEnum.OVERRIDE.getKey(), false);
		if (sourceFileName == null || sourceFileName.trim().isEmpty()) {
			throw new IllegalArgumentException("Must pass the source path");
		}

		SavedAsset savedAsset;
		if (sourceRoomId != null && !sourceRoomId.trim().isEmpty() && !sourceRoomId.trim().equals(getRoomId())) {
			// the user must own the other room too; its folder may first come from cloud storage
			String sourceFolder = roomFolder(user, sourceRoomId.trim());
			savedAsset = FileSystemUtil.copyAssetBetweenRooms(sourceFolder, sourceFileName, roomFolder, destFileName,
					override);
		} else {
			if (destFileName == null || destFileName.trim().isEmpty()) {
				throw new IllegalArgumentException("Must pass both source path and destination path");
			}
			savedAsset = FileSystemUtil.copyAsset(roomFolder, sourceFileName, destFileName, override);
		}

		pushRoom();
		return FileSystemUtil.savedAssetsAsNounMetadata(List.of(savedAsset));
	}

	@Override
	public JSONObject getMcpProperties() {
		JSONObject properties = super.getMcpProperties();
		properties.getJSONObject(ReactorKeysEnum.OVERRIDE.getKey()).put("default", false);
		return properties;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Copy (clone) a file or directory in a room's folder to a new path, or, with sourceRoomId, "
						+ "copy one file from another room the user owns into this room's folder")
				.key(ReactorKeysEnum.FILE_PATH,
						"The source file or directory to copy, relative to the room's folder (or to the source room's "
								+ "folder with sourceRoomId).")
				.key(ReactorKeysEnum.NEW_VALUE,
						"The destination path for the copy, relative to the room's folder. When something already exists there, override decides whether it is replaced or the copy is written beside it under the next copy number. Required within one room; with sourceRoomId it defaults to the file's own name.")
				.key(SOURCE_ROOM_ID,
						"Optional. Another room the signed in user owns to copy from. Only a single file, not a folder "
								+ "or a link, of at most 10 MB.")
				.key(ReactorKeysEnum.OVERRIDE,
						key -> key.type(Boolean.class).description(FileSystemUtil.OVERRIDE_KEEP_DESCRIPTION))
				.outputList(SavedAsset.class, FileSystemUtil.SAVED_ASSETS_OUTPUT_DESCRIPTION);
	}

}
