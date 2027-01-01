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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.Insight;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * An admin lists the projects of the platform with their metadata.
 */
class AdminMyProjectsReactorUnitTests {

	private AdminMyProjectsReactor reactor;
	private Insight insight;
	private User user;
	private NounStore ns;

	@BeforeEach
	void setup() throws Exception {
		reactor = new AdminMyProjectsReactor();
		insight = mock(Insight.class);
		user = mock(User.class);
		ns = mock(NounStore.class);
		reactor.setInsight(insight);
		reactor.setNounStore(ns);
		when(insight.getUser()).thenReturn(user);

		// curRow is accessed by getMetaMap() - use reflection since it's protected in
		// AbstractReactor
		GenRowStruct curRow = mock(GenRowStruct.class);
		Field curRowField = AbstractReactor.class.getDeclaredField("curRow");
		curRowField.setAccessible(true);
		curRowField.set(reactor, curRow);
	}

	@Test
	void thereAreFifteenKeysWithTheFilterWordFirst() {
		assertEquals(15, reactor.keysToGet.length);
		assertEquals(ReactorKeysEnum.FILTER_WORD.getKey(), reactor.keysToGet[0]);
		assertEquals("permissionUser", reactor.keysToGet[10]);
		assertEquals("permissionUserType", reactor.keysToGet[11]);
		assertEquals("createdByMe", reactor.keysToGet[14]);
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
	void anEmptyListIsStillACustomDataStructure() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class)) {
			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			stubProjectSettings(s, new ArrayList<>());

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.CUSTOM_DATA_STRUCTURE, result.getNounType());
		}
	}

	@Test
	void theSortKeyNamesTheFieldsItSupports() {
		String desc = reactor.getReactorDefinition().getKey(ReactorKeysEnum.SORT.getKey()).getDescription();
		assertEquals(
				"The sort is a map with key and direction. Supported keys are 'PROJECTNAME', 'DATECREATED', and 'DATELASTEDITED' (or 'DATE_LAST_EDITED').",
				desc);
	}

	@Test
	void theProjectKeySaysItIsAnOptionalFilter() {
		String desc = reactor.getReactorDefinition().getKey(ReactorKeysEnum.PROJECT.getKey()).getDescription();
		assertEquals("This is an optional project filter", desc);
	}

	@Test
	void aProjectIsListedWithEveryValueOfItsMetadata() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<SecurityProjectUtils> spu = Mockito.mockStatic(SecurityProjectUtils.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			List<Map<String, Object>> results = new ArrayList<>();
			Map<String, Object> project = new HashMap<>();
			project.put("project_id", "proj1");
			results.add(project);

			stubProjectSettings(s, results);

			IRawSelectWrapper wrapper = mock(IRawSelectWrapper.class);
			when(wrapper.hasNext()).thenReturn(true, true, false);
			IHeadersDataRow row1 = mock(IHeadersDataRow.class);
			when(row1.getValues()).thenReturn(new Object[] { "proj1", "description", "Test project" });
			IHeadersDataRow row2 = mock(IHeadersDataRow.class);
			when(row2.getValues()).thenReturn(new Object[] { "proj1", "description", "Another value" });
			when(wrapper.next()).thenReturn(row1, row2);
			spu.when(() -> SecurityProjectUtils.getProjectMetadataWrapper(any(), isNull(), eq(true)))
					.thenReturn(wrapper);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.CUSTOM_DATA_STRUCTURE, result.getNounType());
			List<?> value = (List<?>) result.getValue();
			assertEquals(1, value.size());
			assertEquals(List.of("Test project", "Another value"), ((Map<?, ?>) value.get(0)).get("description"));
		}
	}

	@Test
	void aMetadataValueOfNullIsLeftOut() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<SecurityProjectUtils> spu = Mockito.mockStatic(SecurityProjectUtils.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			List<Map<String, Object>> results = new ArrayList<>();
			Map<String, Object> project = new HashMap<>();
			project.put("project_id", "proj1");
			results.add(project);

			stubProjectSettings(s, results);

			IRawSelectWrapper wrapper = mock(IRawSelectWrapper.class);
			when(wrapper.hasNext()).thenReturn(true, false);
			IHeadersDataRow row1 = mock(IHeadersDataRow.class);
			when(row1.getValues()).thenReturn(new Object[] { "proj1", "description", null });
			when(wrapper.next()).thenReturn(row1);
			spu.when(() -> SecurityProjectUtils.getProjectMetadataWrapper(any(), isNull(), eq(true)))
					.thenReturn(wrapper);

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			List<?> value = (List<?>) result.getValue();
			assertEquals(1, value.size());
			assertEquals(false, ((Map<?, ?>) value.get(0)).containsKey("description"));
		}
	}

	@Test
	void aProjectIsListedWithoutReadingItsMetadataWhenThatIsTurnedOff() {
		try (MockedStatic<SecurityAdminUtils> sau = Mockito.mockStatic(SecurityAdminUtils.class);
				MockedStatic<SecurityProjectUtils> spu = Mockito.mockStatic(SecurityProjectUtils.class)) {

			SecurityAdminUtils s = mock(SecurityAdminUtils.class);
			sau.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(s);

			List<Map<String, Object>> results = new ArrayList<>();
			Map<String, Object> project = new HashMap<>();
			project.put("project_id", "proj1");
			results.add(project);

			stubProjectSettings(s, results);

			// noMeta=true and includeUserT=false -> skip metadata and usertracking blocks
			reactor.keyValue.put(ReactorKeysEnum.NO_META.getKey(), "true");

			NounMetadata result = reactor.execute();

			assertNotNull(result);
			assertEquals(PixelDataType.CUSTOM_DATA_STRUCTURE, result.getNounType());
			List<?> value = (List<?>) result.getValue();
			assertEquals(1, value.size());
			spu.verify(() -> SecurityProjectUtils.getProjectMetadataWrapper(any(), any(), anyBoolean()), never());
		}
	}

	/**
	 * Stubs the admin project list to return the projects given when the reactor
	 * reads it with no filters.
	 */
	private static void stubProjectSettings(SecurityAdminUtils adminUtils, List<Map<String, Object>> projects) {
		when(adminUtils.getAllProjectSettings(isNull(), isNull(), isNull(), isNull(), isNull(), isNull(), isNull(),
				isNull(), isNull(), isNull(), eq(List.of()))).thenReturn(projects);
	}
}
