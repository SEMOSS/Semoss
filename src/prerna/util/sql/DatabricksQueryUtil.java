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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.function.Function;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.ITableDataFrame;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.interpreters.sql.DatabricksSqlInterpreter;
import prerna.util.ConnectionUtils;

public class DatabricksQueryUtil extends AnsiSqlQueryUtil {

	private static final Logger classLogger = LogManager.getLogger(DatabricksQueryUtil.class);

	/**
	 * Value of {@link AbstractSqlQueryUtil#AUTH_TYPE} for a personal access token
	 * passed as {@code UID}/{@code PWD}. Used when no auth type is given, so
	 * connections created before OAuth was supported keep working.
	 */
	public static final String AUTH_TYPE_TOKEN = "TOKEN";
	/**
	 * Value of {@link AbstractSqlQueryUtil#AUTH_TYPE} for OAuth machine-to-machine
	 * with a service principal's client id and secret. The driver fetches and
	 * refreshes the access token itself. Give {@link AbstractSqlQueryUtil#AZURE_TENANT_ID}
	 * as well when the service principal is a Microsoft Entra ID one.
	 */
	public static final String AUTH_TYPE_OAUTH_M2M = "OAUTH_M2M";

	private String httpPath = null;
	private String authType = null;
	private String uid = null;
	private transient String pwd = null;
	private String oauthClientId = null;
	private transient String oauthClientSecret = null;
	private String azureTenantId = null;

	DatabricksQueryUtil() {
		super();
		setDbType(RdbmsTypeEnum.DATABRICKS);
	}

	DatabricksQueryUtil(String connectionUrl, String username, String password) {
		super(connectionUrl, username, password);
		setDbType(RdbmsTypeEnum.DATABRICKS);
	}

	@Override
	public String setConnectionDetailsfromMap(Map<String, Object> configMap) throws RuntimeException {
		if (configMap == null || configMap.isEmpty()) {
			throw new RuntimeException("Configuration map is null or empty");
		}
		readConnectionDetails(configMap::get);
		return buildConnectionString();
	}

	@Override
	public String setConnectionDetailsFromSMSS(CaseInsensitiveProperties prop) throws RuntimeException {
		if (prop == null || prop.isEmpty()) {
			throw new RuntimeException("Properties object is null or empty");
		}
		readConnectionDetails(prop::get);
		return buildConnectionString();
	}

	private void readConnectionDetails(Function<String, Object> details) {
		this.connectionUrl = (String) details.apply(AbstractSqlQueryUtil.CONNECTION_URL);

		this.hostname = (String) details.apply(AbstractSqlQueryUtil.HOSTNAME);
		this.port = (String) details.apply(AbstractSqlQueryUtil.PORT);
		this.httpPath = (String) details.apply(AbstractSqlQueryUtil.HTTP_PATH);
		this.authType = (String) details.apply(AbstractSqlQueryUtil.AUTH_TYPE);
		this.uid = (String) details.apply(AbstractSqlQueryUtil.UID);
		this.pwd = (String) details.apply(AbstractSqlQueryUtil.PWD);
		this.oauthClientId = (String) details.apply(AbstractSqlQueryUtil.OAUTH_CLIENT_ID);
		this.oauthClientSecret = (String) details.apply(AbstractSqlQueryUtil.OAUTH_CLIENT_SECRET);
		this.azureTenantId = (String) details.apply(AbstractSqlQueryUtil.AZURE_TENANT_ID);
		this.additionalProps = (String) details.apply(AbstractSqlQueryUtil.ADDITIONAL);
		this.database = (String) details.apply(AbstractSqlQueryUtil.DATABASE);
		this.schema = (String) details.apply(AbstractSqlQueryUtil.SCHEMA);
		// these are not in connection url, but needed
		if (isEmpty(this.database)) {
			throw new RuntimeException("Must pass in a database");
		}
		if (isEmpty(this.schema)) {
			throw new RuntimeException("Must pass in a schema");
		}
	}

	@Override
	public String buildConnectionString() {
		if (!isEmpty(this.connectionUrl)) {
			return this.connectionUrl;
		}

		if (isEmpty(this.hostname)) {
			throw new RuntimeException("Must pass in a hostname");
		}

		String port = isEmpty(this.port) ? ":443" : ":" + this.port;

		if (isEmpty(this.httpPath)) {
			throw new RuntimeException("Must pass in http path");
		}

		StringBuilder url = new StringBuilder(this.dbType.getUrlPrefix()).append("://").append(this.hostname)
				.append(port).append(";httpPath=").append(this.httpPath);

		String auth = isEmpty(this.authType) ? AUTH_TYPE_TOKEN : this.authType.trim().toUpperCase();
		if (AUTH_TYPE_TOKEN.equals(auth)) {
			if (isEmpty(this.uid)) {
				throw new RuntimeException("Must pass in UID");
			}
			if (isEmpty(this.pwd)) {
				throw new RuntimeException("Must pass in PWD");
			}
			url.append(";UID=").append(this.uid).append(";PWD=").append(this.pwd);
		} else if (AUTH_TYPE_OAUTH_M2M.equals(auth)) {
			if (isEmpty(this.oauthClientId)) {
				throw new RuntimeException("Must pass in an OAuth Client ID");
			}
			if (isEmpty(this.oauthClientSecret)) {
				throw new RuntimeException("Must pass in an OAuth Client Secret");
			}
			url.append(";AuthMech=11;Auth_Flow=1;OAuth2ClientId=").append(this.oauthClientId)
					.append(";OAuth2Secret=").append(this.oauthClientSecret);
			if (!isEmpty(this.azureTenantId)) {
				url.append(";AzureTenantId=").append(this.azureTenantId);
			}
		} else {
			throw new RuntimeException("Auth type can only be one of the following values: '" + AUTH_TYPE_TOKEN
					+ "', '" + AUTH_TYPE_OAUTH_M2M + "'");
		}

		this.connectionUrl = appendAdditionalProps(url.toString());
		return this.connectionUrl;
	}

	private static boolean isEmpty(String value) {
		return value == null || value.trim().isEmpty();
	}

	@Override
	public void enhanceConnection(Connection con) {
		Statement stmt = null;
		try {
			if (this.database != null && !this.database.isEmpty() && this.database.matches("\\w+")
					&& this.schema != null && !this.schema.isEmpty() && this.schema.matches("\\w+")) {
				stmt = con.createStatement();
				stmt.execute("use `" + this.database + "`.`" + this.schema + "`");
			} else {
				classLogger.warn("Unable to enhance databricks connection with database '{}' and schema '{}'",
						this.database, this.schema);
			}
		} catch (SQLException e) {
			classLogger.error("Error running use command to set the database.schema for the connection", e);
		} finally {
			ConnectionUtils.closeAllConnections(null, stmt);
		}
	}

	@Override
	public String getDatabaseMetadataCatalogFilter() {
		return this.database;
	}

	@Override
	public String getDatabaseMetadataSchemaFilter() {
		return this.schema;
	}

	@Override
	public IQueryInterpreter getInterpreter(IDatabaseEngine engine) {
		return new DatabricksSqlInterpreter(engine);
	}

	@Override
	public IQueryInterpreter getInterpreter(ITableDataFrame frame) {
		return new DatabricksSqlInterpreter(frame);
	}
}
