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
package prerna.notifications;

import java.util.ArrayList;
import java.util.Arrays;

import org.javatuples.Pair;

import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.util.sql.AbstractSqlQueryUtil;

public class NotificationOwlCreator extends AbstractOwlCreator {

	public NotificationOwlCreator(AbstractSqlQueryUtil queryUtil) {
		super(queryUtil);
	}

	@Override
	public void createColumnsAndTypes(AbstractSqlQueryUtil queryUtil) {
		final String CLOB_DATATYPE_NAME = queryUtil.getClobDataTypeName();
		final String BOOLEAN_DATATYPE_NAME = queryUtil.getBooleanDataTypeName();
		final String TIMESTAMP_DATATYPE_NAME = queryUtil.getDateWithTimeDataType();
		final String VARCHAR_255 = "VARCHAR(255)";

		this.allSchemas = new ArrayList<>();

		// @formatter:off
		// one notification: its TYPE (such as ACCESS_REQUEST, ANNOUNCEMENT or DELEGATION_REQUEST),
		// its scope (SCOPE_TYPE SYSTEM, or APP with the project id in SCOPE_ID), its audience
		// (AUDIENCE_TYPE such as USER, with the user's id and login type, APP_MEMBERS of the scoped
		// app, or GLOBAL), the TITLE, MESSAGE and PRIORITY shown, the DISPLAY_SURFACE (BELL, MODAL,
		// TOAST or BANNER), who or what sent it (SOURCE_TYPE, SOURCE_ID), what it opens
		// (TARGET_TYPE, such as ROUTE, APP or ROOM, with TARGET_ID), METADATA_JSON, the login that
		// made it (CREATED_BY and CREATED_BY_TYPE, its user id and login type) and when. A user sees
		// the notifications whose audience includes them, newest first. A caller can choose the id
		// to find its notification again, and NOTIFICATION_EVENT_NOTIFICATION_ID_UNIQUE keeps one
		// notification per id when two sends of it are saved at once
		addTable("NOTIFICATION_EVENT", Arrays.asList(
				Pair.with("NOTIFICATION_ID", "VARCHAR(50)"),
				Pair.with("TYPE", "VARCHAR(50)"),
				Pair.with("SCOPE_TYPE", "VARCHAR(20)"),
				Pair.with("SCOPE_ID", "VARCHAR(50)"),
				Pair.with("AUDIENCE_TYPE", "VARCHAR(20)"),
				Pair.with("AUDIENCE_ID", VARCHAR_255),
				Pair.with("AUDIENCE_USER_TYPE", "VARCHAR(50)"),
				Pair.with("TITLE", VARCHAR_255),
				Pair.with("MESSAGE", CLOB_DATATYPE_NAME),
				Pair.with("PRIORITY", "VARCHAR(20)"),
				Pair.with("DISPLAY_SURFACE", "VARCHAR(20)"),
				Pair.with("SOURCE_TYPE", "VARCHAR(20)"),
				Pair.with("SOURCE_ID", "VARCHAR(50)"),
				Pair.with("TARGET_TYPE", "VARCHAR(30)"),
				Pair.with("TARGET_ID", "VARCHAR(50)"),
				Pair.with("METADATA_JSON", CLOB_DATATYPE_NAME),
				Pair.with("CREATED_BY", VARCHAR_255),
				Pair.with("CREATED_BY_TYPE", "VARCHAR(50)"),
				Pair.with("CREATED_AT", TIMESTAMP_DATATYPE_NAME)));
		addIndex(OwlIndex.unique("NOTIFICATION_EVENT_NOTIFICATION_ID_UNIQUE", "NOTIFICATION_EVENT", "NOTIFICATION_ID"));
		addIndex(OwlIndex.of("NOTIFICATION_EVENT_SCOPE_INDEX", "NOTIFICATION_EVENT", "SCOPE_TYPE", "SCOPE_ID"));
		addIndex(OwlIndex.of("NOTIFICATION_EVENT_AUDIENCE_INDEX", "NOTIFICATION_EVENT", "AUDIENCE_TYPE", "AUDIENCE_ID"));
		addIndex(OwlIndex.of("NOTIFICATION_EVENT_TARGET_INDEX", "NOTIFICATION_EVENT", "TARGET_TYPE", "TARGET_ID"));

		// one user's state of a notification: one row per NOTIFICATION_ID, USER_ID and USER_TYPE,
		// which NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE keeps when a read and a dismiss of
		// one notification are saved at once. The row is added the first time the user reads or
		// dismisses it, with when. A notification with no row here is unread, and a dismissed one
		// leaves the user's inbox
		addTable("NOTIFICATION_USER_STATE", Arrays.asList(
				Pair.with("NOTIFICATION_ID", "VARCHAR(50)"),
				Pair.with("USER_ID", VARCHAR_255),
				Pair.with("USER_TYPE", "VARCHAR(50)"),
				Pair.with("IS_READ", BOOLEAN_DATATYPE_NAME),
				Pair.with("READ_AT", TIMESTAMP_DATATYPE_NAME),
				Pair.with("IS_DISMISSED", BOOLEAN_DATATYPE_NAME),
				Pair.with("DISMISSED_AT", TIMESTAMP_DATATYPE_NAME)));
		addIndex(OwlIndex.unique("NOTIFICATION_USER_STATE_NOTIFICATION_USER_UNIQUE", "NOTIFICATION_USER_STATE",
				"NOTIFICATION_ID", "USER_ID", "USER_TYPE"));
		addIndex(OwlIndex.of("NOTIFICATION_USER_STATE_USER_INDEX", "NOTIFICATION_USER_STATE", "USER_ID", "USER_TYPE"));
		// @formatter:on
	}
}
