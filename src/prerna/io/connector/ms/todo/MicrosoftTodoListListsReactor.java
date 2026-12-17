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
package prerna.io.connector.ms.todo;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import prerna.io.connector.ms.AbstractMicrosoftReactor;
import prerna.io.connector.ms.MicrosoftLoginUtils;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Lists the signed in user's Microsoft To Do task lists.
 *
 * <p>
 * Required delegated Microsoft Graph scope: {@code Tasks.Read} or {@code Tasks.ReadWrite}.
 * </p>
 */
public class MicrosoftTodoListListsReactor extends AbstractMicrosoftReactor {

	@Override
	protected NounMetadata executeAuthenticated() {
		String token;
		try {
			token = MicrosoftLoginUtils.getValidAccessToken(this.insight.getUser());
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			throw new IllegalStateException(e.getMessage(), e);
		}
		List<Map<String, Object>> lists = new ArrayList<>();
		for (Map<String, Object> list : MicrosoftTodoHelper.listLists(token)) {
			Map<String, Object> row = new LinkedHashMap<>();
			row.put("id", list.get("id"));
			row.put("name", list.get("displayName"));
			row.put("wellknownListName", list.get("wellknownListName"));
			row.put("isOwner", list.get("isOwner"));
			row.put("isShared", list.get("isShared"));
			lists.add(row);
		}
		return new NounMetadata(lists, PixelDataType.VECTOR);
	}
}
