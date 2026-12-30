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
package prerna.engine.logging;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.javatuples.Pair;

import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.util.sql.AbstractSqlQueryUtil;

public class AuditLogsDbOwlCreator extends AbstractOwlCreator {

	public AuditLogsDbOwlCreator(AbstractSqlQueryUtil queryUtil) {
		this(queryUtil, true);
	}

	AuditLogsDbOwlCreator(AbstractSqlQueryUtil queryUtil, boolean systemDatabase) {
		super(queryUtil);
		if (systemDatabase) {
			addTable(ProjectErrorStore.TABLE, List.of(
					Pair.with("EVENT_ID", "VARCHAR(36)"),
					Pair.with("PROJECT_ID", "VARCHAR(255)"),
					Pair.with("ENGINE_ID", "VARCHAR(255)"),
					Pair.with("PROVIDER_STATUS", "VARCHAR(12)"),
					Pair.with("PROVIDER_REASON", "VARCHAR(128)"),
					Pair.with("OCCURRED_AT", "VARCHAR(24)"),
					Pair.with("ERROR_DAY", "VARCHAR(10)"),
					Pair.with("OPERATION_NAME", "VARCHAR(128)"),
					Pair.with("ERROR_CATEGORY", "VARCHAR(40)"),
					Pair.with("ERROR_TYPE", "VARCHAR(128)"),
					Pair.with("OUTCOME", "VARCHAR(16)"),
					Pair.with("REQUEST_ID", "VARCHAR(36)"),
					Pair.with("USER_ID", "VARCHAR(255)"),
					Pair.with("USER_TYPE", "VARCHAR(255)"),
					Pair.with("USER_NAME", "VARCHAR(255)"),
					Pair.with("USER_EMAIL", "VARCHAR(255)"),
					Pair.with("APP_ID", "VARCHAR(255)"),
					Pair.with("ROOM_ID", "VARCHAR(255)"),
					Pair.with("INSIGHT_ID", "VARCHAR(255)"),
					Pair.with("SESSION_ID", "VARCHAR(255)"),
					Pair.with("STACK_TRACE", queryUtil.getClobDataTypeName()),
					Pair.with("TRACE_TRUNCATED", queryUtil.getIntegerDataTypeName()),
					Pair.with("REQUEST_TEXT", queryUtil.getClobDataTypeName()),
					Pair.with("RESPONSE_TEXT", queryUtil.getClobDataTypeName()),
					Pair.with("REQUEST_TRUNCATED", queryUtil.getIntegerDataTypeName()),
					Pair.with("RESPONSE_TRUNCATED", queryUtil.getIntegerDataTypeName()),
					Pair.with("PAYLOAD_STATUS", "VARCHAR(20)")));
		}
	}

	@Override
	public void createColumnsAndTypes(AbstractSqlQueryUtil queryUtil) {
		final String CLOB_DATATYPE_NAME = queryUtil.getClobDataTypeName();
		final String BOOLEAN_DATATYPE_NAME = queryUtil.getBooleanDataTypeName();
		final String TIMESTAMP_DATATYPE_NAME = queryUtil.getDateWithTimeDataType();
		final String INTEGER_DATATYPE_NAME = queryUtil.getIntegerDataTypeName();
		final String VARCHAR_255 = "VARCHAR(255)";

		this.allSchemas = new ArrayList<>();

		// @formatter:off
		// one row per log entry of an engine call, written in the background by
		// AuditLogsJDBCAppender from the logging context PipelineInvocationHandler sets: who called
		// which engine method, in which session, insight, project and room, whether it succeeded,
		// the request and response when the engine keeps them, token counts, start and end times,
		// the input and output reactors, any GUARDRAIL_ACTION, and the usage limit source billed.
		// REQUEST_ID groups the rows of one request and SPAN_ID those of one engine call, such as
		// its guardrail, input and output rows. The table also lives in any engine configured as
		// the audit database. AuditLogsDbUtils and EnterpriseUsageUtils read it for activity
		// timelines and usage reports
		addTable("AUDIT_LOGS", Arrays.asList( 
				Pair.with("LOG_ID", VARCHAR_255),
				Pair.with("REQUEST_ID", VARCHAR_255),
				Pair.with("IS_SUCCESS", BOOLEAN_DATATYPE_NAME),
				Pair.with("SESSION_ID", VARCHAR_255),
				Pair.with("USER_ID", VARCHAR_255),
				Pair.with("USER_NAME", VARCHAR_255),
				Pair.with("USER_TYPE", VARCHAR_255),
				Pair.with("SPAN_ID", VARCHAR_255),
				Pair.with("INSIGHT_ID", VARCHAR_255),
				Pair.with("PROJECT_ID", VARCHAR_255),
				Pair.with("PROJECT_NAME", VARCHAR_255),
				Pair.with("ROOM_ID", VARCHAR_255),
				Pair.with("ENGINE_ID", VARCHAR_255),
				Pair.with("ENGINE_NAME", VARCHAR_255),
				Pair.with("ENGINE_TYPE", VARCHAR_255),
				Pair.with("METHOD_NAME", VARCHAR_255),
				Pair.with("ENGINE_SUBTYPE", VARCHAR_255),
				Pair.with("INPUT_REACTOR_NAME", VARCHAR_255),
				Pair.with("OUTPUT_REACTOR_NAME", VARCHAR_255),
				Pair.with("GUARDRAIL_ACTION", VARCHAR_255),
				Pair.with("BILLED_SOURCE_TYPE", VARCHAR_255),
				Pair.with("BILLED_SUBJECT_ID", VARCHAR_255),
				Pair.with("BILLED_SUBJECT_TYPE", VARCHAR_255),
				Pair.with("ACCESS_REASON", VARCHAR_255),
				Pair.with("ACCESS_DETAILS", CLOB_DATATYPE_NAME),
				Pair.with("MESSAGE", CLOB_DATATYPE_NAME),
				Pair.with("REQUEST", CLOB_DATATYPE_NAME),
				Pair.with("RESPONSE", CLOB_DATATYPE_NAME),
				Pair.with("NUMBER_OF_TOKENS_IN_PROMPT", INTEGER_DATATYPE_NAME),
				Pair.with("NUMBER_OF_TOKENS_IN_RESPONSE", INTEGER_DATATYPE_NAME),
				Pair.with("NUMBER_OF_CACHE_READ_TOKENS", INTEGER_DATATYPE_NAME),
				Pair.with("NUMBER_OF_CACHE_CREATION_TOKENS", INTEGER_DATATYPE_NAME),
				Pair.with("REQUEST_START_TIME", TIMESTAMP_DATATYPE_NAME),
				Pair.with("RESPONSE_END_TIME", TIMESTAMP_DATATYPE_NAME),
				Pair.with("LOG_LEVEL", VARCHAR_255),
				Pair.with("LOG_TIMESTAMP", TIMESTAMP_DATATYPE_NAME),
				Pair.with("LOGGER_NAME", VARCHAR_255),
				Pair.with("LOGGER_LOCATION", VARCHAR_255)));

		// one row per server log line, written in the background by ServerLogsJDBCAppender: its
		// LEVEL, logger and source location, thread, time and MESSAGE, with the request, session
		// and user it was logged for
		addTable("SERVER_LOGS", Arrays.asList(
				Pair.with("LOG_ID", VARCHAR_255),
				Pair.with("SESSION_ID", VARCHAR_255),
				Pair.with("REQUEST_ID", VARCHAR_255),
				Pair.with("USER_ID", VARCHAR_255),
				Pair.with("USER_TYPE", VARCHAR_255),
				Pair.with("LEVEL", "VARCHAR(50)"),
				Pair.with("LOGGER_NAME", VARCHAR_255),
				Pair.with("LOGGER_LOCATION", VARCHAR_255),
				Pair.with("THREAD_NAME", VARCHAR_255),
				Pair.with("LOG_TIMESTAMP", TIMESTAMP_DATATYPE_NAME),
				Pair.with("MESSAGE", CLOB_DATATYPE_NAME)));
		// @formatter:on
	}
}
