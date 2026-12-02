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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.engine.impl.CaseInsensitiveProperties;

class DatabricksQueryUtilUnitTests {

	private static final String BASE = "jdbc:databricks://dbc.example.com:443;httpPath=/sql/1.0/warehouses/abc";

	private static Map<String, Object> baseDetails() {
		Map<String, Object> details = new HashMap<>();
		details.put(AbstractSqlQueryUtil.HOSTNAME, "dbc.example.com");
		details.put(AbstractSqlQueryUtil.HTTP_PATH, "/sql/1.0/warehouses/abc");
		details.put(AbstractSqlQueryUtil.DATABASE, "main");
		details.put(AbstractSqlQueryUtil.SCHEMA, "sales");
		return details;
	}

	@Test
	void tokenIsTheDefaultAuthTypeAndPortDefaultsTo443() {
		Map<String, Object> details = baseDetails();
		details.put(AbstractSqlQueryUtil.UID, "token");
		details.put(AbstractSqlQueryUtil.PWD, "dapi123");
		assertEquals(BASE + ";UID=token;PWD=dapi123", new DatabricksQueryUtil().setConnectionDetailsfromMap(details));
	}

	@Test
	void tokenAuthStillRequiresUidAndPwd() {
		Map<String, Object> details = baseDetails();
		details.put(AbstractSqlQueryUtil.AUTH_TYPE, DatabricksQueryUtil.AUTH_TYPE_TOKEN);
		details.put(AbstractSqlQueryUtil.UID, "token");
		RuntimeException e = assertThrows(RuntimeException.class,
				() -> new DatabricksQueryUtil().setConnectionDetailsfromMap(details));
		assertEquals("Must pass in PWD", e.getMessage());
	}

	@Test
	void oauthM2mUsesClientCredentialsWithoutUidOrPwd() {
		Map<String, Object> details = baseDetails();
		details.put(AbstractSqlQueryUtil.PORT, "8443");
		details.put(AbstractSqlQueryUtil.AUTH_TYPE, "oauth_m2m");
		details.put(AbstractSqlQueryUtil.OAUTH_CLIENT_ID, "client-id");
		details.put(AbstractSqlQueryUtil.OAUTH_CLIENT_SECRET, "client-secret");
		assertEquals("jdbc:databricks://dbc.example.com:8443;httpPath=/sql/1.0/warehouses/abc"
				+ ";AuthMech=11;Auth_Flow=1;OAuth2ClientId=client-id;OAuth2Secret=client-secret",
				new DatabricksQueryUtil().setConnectionDetailsfromMap(details));
	}

	@Test
	void oauthM2mAddsAzureTenantAndAdditionalProps() {
		Map<String, Object> details = baseDetails();
		details.put(AbstractSqlQueryUtil.AUTH_TYPE, DatabricksQueryUtil.AUTH_TYPE_OAUTH_M2M);
		details.put(AbstractSqlQueryUtil.OAUTH_CLIENT_ID, "app-id");
		details.put(AbstractSqlQueryUtil.OAUTH_CLIENT_SECRET, "entra-secret");
		details.put(AbstractSqlQueryUtil.AZURE_TENANT_ID, "tenant-id");
		details.put(AbstractSqlQueryUtil.ADDITIONAL, "ssl=1");
		assertEquals(BASE + ";AuthMech=11;Auth_Flow=1;OAuth2ClientId=app-id;OAuth2Secret=entra-secret"
				+ ";AzureTenantId=tenant-id;ssl=1", new DatabricksQueryUtil().setConnectionDetailsfromMap(details));
	}

	@Test
	void oauthM2mRequiresClientIdAndSecret() {
		Map<String, Object> details = baseDetails();
		details.put(AbstractSqlQueryUtil.AUTH_TYPE, DatabricksQueryUtil.AUTH_TYPE_OAUTH_M2M);
		details.put(AbstractSqlQueryUtil.OAUTH_CLIENT_ID, "client-id");
		RuntimeException e = assertThrows(RuntimeException.class,
				() -> new DatabricksQueryUtil().setConnectionDetailsfromMap(details));
		assertEquals("Must pass in an OAuth Client Secret", e.getMessage());
	}

	@Test
	void unknownAuthTypeIsRejected() {
		Map<String, Object> details = baseDetails();
		details.put(AbstractSqlQueryUtil.AUTH_TYPE, "BROWSER");
		assertThrows(RuntimeException.class, () -> new DatabricksQueryUtil().setConnectionDetailsfromMap(details));
	}

	@Test
	void smssKeysAreReadCaseInsensitively() {
		CaseInsensitiveProperties prop = new CaseInsensitiveProperties();
		prop.put("HOSTNAME", "dbc.example.com");
		prop.put("HTTPPATH", "/sql/1.0/warehouses/abc");
		prop.put("DATABASE", "main");
		prop.put("SCHEMA", "sales");
		prop.put("AUTHTYPE", DatabricksQueryUtil.AUTH_TYPE_OAUTH_M2M);
		prop.put("OAUTHCLIENTID", "client-id");
		prop.put("OAUTHCLIENTSECRET", "client-secret");
		assertEquals(BASE + ";AuthMech=11;Auth_Flow=1;OAuth2ClientId=client-id;OAuth2Secret=client-secret",
				new DatabricksQueryUtil().setConnectionDetailsFromSMSS(prop));
	}
}
