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
package prerna.auth.utils.reactors.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityExternalConnectorsUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.om.Insight;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * An admin reads the details of a project and its metadata.
 */
class AdminProjectInfoReactorUnitTests {

	private static final String APPLICATION_URL = "https://semoss.test/Monolith";
	private static final String PUBLIC_HOME = "public_home";

	private AdminProjectInfoReactor reactor;
	private Insight insight;
	private User user;

	private NounStore ns;
	private GenRowStruct grs;

	private Map<String, String> keyValues;

	/**
	 * The metadata, GitHub link, portal url and loaded project a project's info
	 * reads
	 */
	private MockedStatic<SecurityProjectUtils> projects;
	private MockedStatic<SecurityExternalConnectorsUtils> connectors;
	private MockedStatic<Utility> utility;

	@BeforeEach
	void setup() {
		projects = Mockito.mockStatic(SecurityProjectUtils.class);
		connectors = Mockito.mockStatic(SecurityExternalConnectorsUtils.class);
		utility = Mockito.mockStatic(Utility.class);
		utility.when(Utility::getApplicationUrl).thenReturn(APPLICATION_URL);
		utility.when(Utility::getPublicHomeFolder).thenReturn(PUBLIC_HOME);

		reactor = new AdminProjectInfoReactor();
		keyValues = reactor.keyValue;

		insight = mock(Insight.class);
		user = mock(User.class);
		reactor.setInsight(insight);
		when(insight.getUser()).thenReturn(user);

		ns = mock(NounStore.class);

		grs = mock(GenRowStruct.class);

		reactor.setNounStore(ns);
	}

	@AfterEach
	void closeMocks() {
		utility.close();
		connectors.close();
		projects.close();
	}

	@Test
	void aPersonWhoIsNotAnAdminIsRefused() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(null);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("User must be an admin to perform this function", e.getMessage());
		}
	}

	@Test
	void aMissingProjectIdIsRefused() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("Must input an project id", e.getMessage());
		}
	}

	@Test
	void anEmptyProjectIdIsRefused() {
		keyValues.put(ReactorKeysEnum.PROJECT.getKey(), "");
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("Must input an project id", e.getMessage());
		}
	}

	@Test
	void aProjectWhoseSettingsAreNullIsReportedAsNotFound() {
		Map<String, String> keyvalues = reactor.keyValue;
		keyvalues.put("project", "test");
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			when(s.getAllProjectSettings(any(List.class), eq(null), eq(null), eq(null), eq(null), eq(null)))
					.thenReturn(null);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("Could not find any project data", e.getMessage());

			ArgumentCaptor<List<String>> listCaptor = ArgumentCaptor.forClass(List.class);
			verify(s, times(1)).getAllProjectSettings(listCaptor.capture(), eq(null), eq(null), eq(null), eq(null),
					eq(null));
			assertEquals(1, listCaptor.getValue().size());
		}
	}

	@Test
	void aProjectWhoseSettingsAreEmptyIsReportedAsNotFound() {
		Map<String, String> keyvalues = reactor.keyValue;
		keyvalues.put("project", "test");
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			List<Map<String, Object>> baseInfo = new ArrayList<>();
			when(s.getAllProjectSettings(any(List.class), any(List.class), eq(null), eq(null), eq(null), eq(null)))
					.thenReturn(baseInfo);

			IllegalArgumentException e = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("Could not find any project data", e.getMessage());

			ArgumentCaptor<List<String>> listCaptor = ArgumentCaptor.forClass(List.class);
			verify(s, times(1)).getAllProjectSettings(listCaptor.capture(), eq(null), eq(null), eq(null), eq(null),
					eq(null));
			assertEquals(1, listCaptor.getValue().size());
		}
	}

	@Test
	void onlyTheMetadataKeysAskedForAreAdded() {
		reactor.keyValue.put("project", "test");
		GenRowStruct metaKeys = new GenRowStruct();
		metaKeys.add(new NounMetadata("description", PixelDataType.CONST_STRING));
		when(ns.getGenRowStruct(ReactorKeysEnum.META_KEYS.getKey())).thenReturn(metaKeys);

		try (MockedStatic<SecurityAdminUtils> admins = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils adminUtils = mock(SecurityAdminUtils.class);
			admins.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(adminUtils);
			when(adminUtils.getAllProjectSettings(List.of("test"), null, null, null, null, null))
					.thenReturn(List.of(new HashMap<>(Map.of("project_id", "test"))));
			projects.when(() -> SecurityProjectUtils.getAggregateProjectMetadata("test", List.of("description"), true))
					.thenReturn(Map.of("description", "About it"));

			Map<?, ?> info = assertInstanceOf(Map.class, reactor.execute().getValue());

			assertEquals("test", info.get("project_id"));
			assertEquals("About it", info.get("description"));
		}
	}

	@Test
	void allTheMetadataIsAddedWhenTheListOfKeysIsEmpty() {
		reactor.keyValue.put("project", "test");
		when(ns.getGenRowStruct(ReactorKeysEnum.META_KEYS.getKey())).thenReturn(new GenRowStruct());

		try (MockedStatic<SecurityAdminUtils> admins = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils adminUtils = mock(SecurityAdminUtils.class);
			admins.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(adminUtils);
			when(adminUtils.getAllProjectSettings(List.of("test"), null, null, null, null, null))
					.thenReturn(List.of(new HashMap<>(Map.of("project_id", "test"))));
			projects.when(() -> SecurityProjectUtils.getAggregateProjectMetadata("test", null, true))
					.thenReturn(Map.of("description", "About it", "domain", "Sales"));

			Map<?, ?> info = assertInstanceOf(Map.class, reactor.execute().getValue());

			assertEquals("About it", info.get("description"));
			assertEquals("Sales", info.get("domain"));
		}
	}

	@Test
	void theProjectHasItsPortalUrlAndAllItsMetadataIsRead() {
		Map<String, String> keyvalues = reactor.keyValue;
		keyvalues.put("project", "test");
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			List<Map<String, Object>> baseInfo = new ArrayList<>();
			Map<String, Object> temp = new HashMap<>();
			temp.put("test", "test");
			baseInfo.add(temp);
			when(s.getAllProjectSettings(any(List.class), eq(null), eq(null), eq(null), eq(null), eq(null)))
					.thenReturn(baseInfo);

			NounMetadata result = reactor.execute();
			assertNotNull(result.getValue());

			assertTrue(result.getValue().equals(temp));
			assertEquals(APPLICATION_URL + "/" + PUBLIC_HOME + "/test/" + Constants.PORTALS_FOLDER + "/",
					temp.get("project_portal_url"));
			projects.verify(() -> SecurityProjectUtils.getAggregateProjectMetadata("test", null, true));
		}
	}
}
