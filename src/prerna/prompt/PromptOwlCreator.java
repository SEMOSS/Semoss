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
package prerna.prompt;

import java.util.ArrayList;
import java.util.Arrays;

import org.javatuples.Pair;

import prerna.engine.impl.owl.AbstractOwlCreator;
import prerna.util.sql.AbstractSqlQueryUtil;

public class PromptOwlCreator extends AbstractOwlCreator {

	public PromptOwlCreator(AbstractSqlQueryUtil queryUtil) {
		super(queryUtil);
	}

	@Override
	public void createColumnsAndTypes(AbstractSqlQueryUtil queryUtil) {
		final String CLOB_DATATYPE_NAME = queryUtil.getClobDataTypeName();
		final String BOOLEAN_DATATYPE_NAME = queryUtil.getBooleanDataTypeName();
		final String TIMESTAMP_DATATYPE_NAME = queryUtil.getDateWithTimeDataType();
		final String INTEGER_DATATYPE_NAMEA = queryUtil.getIntegerDataTypeName();
		final String VARCHAR_255 = "VARCHAR(255)";

		this.allSchemas = new ArrayList<>();

		// @formatter:off
		// one version of a saved prompt: every version of a prompt shares its ID, VERSION counts up
		// from 0 and IS_LATEST marks the current one. CONTEXT is the prompt text, INTENT its
		// optional purpose, and GLOBAL true shows it to every user; otherwise only the login that
		// saved it (CREATED_BY and CREATED_BY_TYPE, its user id and login type) sees it. An agent
		// attaches a prompt by ID as a PROMPT row of the inference logs' WORKSPACE_RESOURCE
		addTable("PROMPT", Arrays.asList(
				Pair.with("ID", VARCHAR_255),
				Pair.with("TITLE", VARCHAR_255),
				Pair.with("CONTEXT", CLOB_DATATYPE_NAME),
				Pair.with("VERSION", INTEGER_DATATYPE_NAMEA),
				Pair.with("INTENT", VARCHAR_255),
				Pair.with("CREATED_BY", VARCHAR_255),
				Pair.with("CREATED_BY_TYPE", VARCHAR_255),
				Pair.with("DATE_CREATED", TIMESTAMP_DATATYPE_NAME),
				Pair.with("IS_LATEST", BOOLEAN_DATATYPE_NAME),
				Pair.with("GLOBAL", BOOLEAN_DATATYPE_NAME)));

		// the tags and metadata of a prompt, one row per value: PROMPT_ID is the prompt's ID,
		// shared by its versions, METAKEY is tag for a tag or one of the PROMPTMETAKEYS keys, and
		// METAORDER orders the values of a key. Editing a prompt replaces its rows
		addTable("PROMPTMETA", Arrays.asList(
				Pair.with("PROMPT_ID", VARCHAR_255),
				Pair.with("METAKEY", VARCHAR_255),
				Pair.with("METAVALUE", CLOB_DATATYPE_NAME),
				Pair.with("METAORDER", INTEGER_DATATYPE_NAMEA)));

		// the metadata keys a prompt can have and how each is shown: whether it takes one value or
		// many (SINGLEMULTI), its DISPLAYORDER, its input (DISPLAYOPTIONS, such as textarea or
		// select-box) and the choices it offers (DEFAULTVALUES, comma separated). PromptUtils seeds
		// the defaults (markdown, description, tag, domain, data classification and data
		// restrictions), and copies a key a prompt uses from the security database's USERMETAKEYS
		// when it is missing here
		addTable("PROMPTMETAKEYS", Arrays.asList(
				Pair.with("METAKEY", VARCHAR_255),
				Pair.with("SINGLEMULTI", VARCHAR_255),
				Pair.with("DISPLAYORDER", INTEGER_DATATYPE_NAMEA),
				Pair.with("DISPLAYOPTIONS", VARCHAR_255),
				Pair.with("DEFAULTVALUES", "VARCHAR(500)")));
		// @formatter:on
	}
}
