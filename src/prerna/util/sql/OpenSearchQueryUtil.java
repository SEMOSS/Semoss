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
package prerna.util.sql;

import java.util.Map;

import com.zaxxer.hikari.HikariDataSource;

import prerna.algorithm.api.ITableDataFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.sql.OpenSearchSqlInterpreter;

public class OpenSearchQueryUtil extends AnsiSqlQueryUtil {

	private String httpType;

	OpenSearchQueryUtil() {
		super();
		setDbType(RdbmsTypeEnum.OPEN_SEARCH);
	}

	OpenSearchQueryUtil(String connectionUrl, String username, String password) {
		super(connectionUrl, username, password);
		setDbType(RdbmsTypeEnum.OPEN_SEARCH);
	}

	@Override
	public String setConnectionDetailsfromMap(Map<String, Object> configMap) throws RuntimeException {
		if (configMap == null || configMap.isEmpty()) {
			throw new RuntimeException("Configuration map is null or empty");
		}

		this.connectionUrl = getOptionalStringValue(configMap, AbstractSqlQueryUtil.CONNECTION_URL, null);

		this.httpType = getOptionalStringValue(configMap, AbstractSqlQueryUtil.HTTP_TYPE, null);
		if (this.httpType == null || this.httpType.isEmpty()) {
			this.httpType = "https";
		}

		this.hostname = getOptionalStringValue(configMap, AbstractSqlQueryUtil.HOSTNAME, null);
		if ((this.connectionUrl == null || this.connectionUrl.isEmpty())
				&& (this.hostname == null || this.hostname.isEmpty())) {
			throw new RuntimeException("Must pass in a hostname");
		}

		this.port = getOptionalStringValue(configMap, AbstractSqlQueryUtil.PORT, null);
		String port = this.port;
		if (port != null && !port.isEmpty()) {
			port = ":" + port;
		} else {
			port = "";
		}

		this.additionalProps = getOptionalStringValue(configMap, AbstractSqlQueryUtil.ADDITIONAL, null);

		// do we need to make the connection url?
		if (this.connectionUrl == null || this.connectionUrl.isEmpty()) {
			// example:
			// jdbc:opensearch://https://remote-host-name?auth=aws_sigv4&region=us-west-1
			this.connectionUrl = this.dbType.getUrlPrefix() + "://" + httpType + "://" + hostname + port;

			this.connectionUrl = appendAdditionalProps(this.connectionUrl);
		}

		return this.connectionUrl;
	}

	@Override
	public String setConnectionDetailsFromSMSS(CaseInsensitiveProperties prop) throws RuntimeException {
		if (prop == null || prop.isEmpty()) {
			throw new RuntimeException("Properties object is null or empty");
		}

		this.connectionUrl = getOptionalStringValue(prop, AbstractSqlQueryUtil.CONNECTION_URL, null);

		this.httpType = getOptionalStringValue(prop, AbstractSqlQueryUtil.HTTP_TYPE, null);
		if (this.httpType == null || this.httpType.isEmpty()) {
			this.httpType = "https";
		}

		this.hostname = getOptionalStringValue(prop, AbstractSqlQueryUtil.HOSTNAME, null);
		if ((this.connectionUrl == null || this.connectionUrl.isEmpty())
				&& (this.hostname == null || this.hostname.isEmpty())) {
			throw new RuntimeException("Must pass in a hostname");
		}

		this.port = getOptionalStringValue(prop, AbstractSqlQueryUtil.PORT, null);
		String port = this.port;
		if (port != null && !port.isEmpty()) {
			port = ":" + port;
		} else {
			port = "";
		}

		this.additionalProps = getOptionalStringValue(prop, AbstractSqlQueryUtil.ADDITIONAL, null);

		// do we need to make the connection url?
		if (this.connectionUrl == null || this.connectionUrl.isEmpty()) {
			// example:
			// jdbc:opensearch://https://remote-host-name?auth=aws_sigv4&region=us-west-1
			this.connectionUrl = this.dbType.getUrlPrefix() + "://" + httpType + "://" + hostname + port;

			this.connectionUrl = appendAdditionalProps(this.connectionUrl);
		}

		return this.connectionUrl;
	}

	@Override
	public String buildConnectionString() {
		if (this.connectionUrl != null && !this.connectionUrl.isEmpty()) {
			return this.connectionUrl;
		}

		if (this.hostname == null || this.hostname.isEmpty()) {
			throw new RuntimeException("Must pass in a hostname");
		}

		if (this.httpType == null || this.httpType.isEmpty()) {
			this.httpType = "https";
		}

		String port = this.port;
		if (port != null && !port.isEmpty()) {
			port = ":" + port;
		} else {
			port = "";
		}

		// example:
		// jdbc:opensearch://https://remote-host-name?auth=aws_sigv4&region=us-west-1
		this.connectionUrl = this.dbType.getUrlPrefix() + "://" + httpType + "://" + hostname + port;

		this.connectionUrl = appendAdditionalProps(this.connectionUrl);

		return this.connectionUrl;
	}

	@Override
	/**
	 * OpenSearch takes ?key=value&key2=value2, as in
	 * jdbc:opensearch://https://remote-host-name?auth=aws_sigv4&region=us-west-1
	 */
	protected String getAdditionalPropsSeparator() {
		return "?";
	}

	@Override
	public void enhanceDataSource(HikariDataSource dataSource) {
		// the driver refuses to turn read only off, which the pool does by default
		dataSource.setReadOnly(true);
	}

	@Override
	public IQueryInterpreter getInterpreter(IDatabaseEngine engine) {
		return new OpenSearchSqlInterpreter(engine);
	}

	@Override
	public IQueryInterpreter getInterpreter(ITableDataFrame frame) {
		return new OpenSearchSqlInterpreter(frame);
	}

	/**
	 * Every index and field name is quoted, since a name may hold dots and dashes
	 * (logs-2026.12.10) or be a reserved word.
	 */
	@Override
	public boolean isSelectorKeyword(String selector) {
		return true;
	}

	@Override
	public String getEscapeKeyword(String selector) {
		return "`" + selector + "`";
	}

	@Override
	public String getArithmeticDataTypeName() {
		return "DOUBLE";
	}

	@Override
	public String getTextSearchDataTypeName() {
		return "STRING";
	}

}
