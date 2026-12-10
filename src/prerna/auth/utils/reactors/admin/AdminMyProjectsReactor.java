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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.api.IRawSelectWrapper;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class AdminMyProjectsReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminMyProjectsReactor.class);

	private static final String PERMISSION_USER = "permissionUser";
	private static final String PERMISSION_USER_TYPE = "permissionUserType";
	private static final String EFFECTIVE_PERMISSIONS = "effectivePermissions";
	private static final String CREATED_BY = "createdBy";
	private static final String CREATED_BY_ME = "createdByMe";

	public AdminMyProjectsReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILTER_WORD.getKey(), ReactorKeysEnum.LIMIT.getKey(),
				ReactorKeysEnum.OFFSET.getKey(), ReactorKeysEnum.PROJECT.getKey(),
				ReactorKeysEnum.PROJECT_TYPE.getKey(), ReactorKeysEnum.META_KEYS.getKey(),
				ReactorKeysEnum.META_FILTERS.getKey(), ReactorKeysEnum.NO_META.getKey(),
				ReactorKeysEnum.INCLUDE_USERTRACKING_KEY.getKey(), ReactorKeysEnum.SORT.getKey(), PERMISSION_USER,
				PERMISSION_USER_TYPE, EFFECTIVE_PERMISSIONS, CREATED_BY, CREATED_BY_ME };
	}

	@Override
	public NounMetadata execute() {
		// add creator, upvotes, total views
		// sort by name, date created, views, upvotes, trending
		User user = requireUser();
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(user);
		if (adminUtils == null) {
			throw new IllegalArgumentException("User must be an admin to perform this function");
		}

		organizeKeys();

		String searchTerm = this.keyValue.get(ReactorKeysEnum.FILTER_WORD.getKey());
		String limit = this.keyValue.get(ReactorKeysEnum.LIMIT.getKey());
		String offset = this.keyValue.get(ReactorKeysEnum.OFFSET.getKey());
		List<String> projectIdFilters = getProjectIdFilters();
		List<String> projectTypeFilters = getProjectTypeFilters();
		Map<String, String> sortFields = getMap(ReactorKeysEnum.SORT.getKey());
		Boolean noMeta = Boolean.parseBoolean(this.keyValue.get(ReactorKeysEnum.NO_META.getKey()));
		Boolean includeUserT = Boolean
				.parseBoolean(this.keyValue.get(ReactorKeysEnum.INCLUDE_USERTRACKING_KEY.getKey()));
		Map<String, Object> projectMetadataFilter = getMetaMap();
		String permissionUser = getString(PERMISSION_USER);
		String permissionUserType = getString(PERMISSION_USER_TYPE);
		List<Integer> effectivePermissions = getListInteger(EFFECTIVE_PERMISSIONS);
		GenRowStruct createdByGrs = getGenRowStruct(CREATED_BY);
		List<Pair<String, String>> createdBy = AbstractSecurityUtils
				.getCreatorPairs(createdByGrs == null ? null : createdByGrs.getAllValues());
		// createdByMe adds every login of the caller's session to the creators
		if (getBoolean(CREATED_BY_ME, false)) {
			createdBy.addAll(User.getUserIdAndType(user));
		}

		List<Map<String, Object>> projectInfo = adminUtils.getAllProjectSettings(projectIdFilters, projectTypeFilters,
				projectMetadataFilter, searchTerm, limit, offset, sortFields, permissionUser, permissionUserType,
				effectivePermissions, createdBy);

		if (!projectInfo.isEmpty() && (!noMeta || includeUserT)) {
			// Each project's place in the page, so the rows read by project id below
			// are added to the right map
			Map<String, Integer> index = new HashMap<>(projectInfo.size());
			int size = projectInfo.size();
			// now we want to add most executed insights
			for (int i = 0; i < size; i++) {
				Map<String, Object> project = projectInfo.get(i);
				String projectId = project.get("project_id").toString();
				// keep list of project ids to get the index
				index.put(projectId, Integer.valueOf(i));
			}

			if (!noMeta) {
				// The metadata of every project on the page in one query, without
				// markdown
				try (IRawSelectWrapper wrapper = SecurityProjectUtils.getProjectMetadataWrapper(index.keySet(),
						getMetaKeys(), true)) {
					while (wrapper.hasNext()) {
						Object[] data = wrapper.next().getValues();
						String projectId = (String) data[0];

						String metaKey = (String) data[1];
						String metaValue = (String) data[2];
						if (metaValue == null) {
							continue;
						}

						int indexToFind = index.get(projectId);
						Map<String, Object> res = projectInfo.get(indexToFind);
						// whatever it is, if it is single send a single value, if it is multi send as
						// array
						if (res.containsKey(metaKey)) {
							Object obj = res.get(metaKey);
							if (obj instanceof List) {
								((List) obj).add(metaValue);
							} else {
								List<Object> newList = new ArrayList<>();
								newList.add(obj);
								newList.add(metaValue);
								res.put(metaKey, newList);
							}
						} else {
							res.put(metaKey, metaValue);
						}
					}
				} catch (Exception e) {
					classLogger.error("Failed to attach project metadata values to the admin project list response", e);
				}
			}
//			if(includeUserT) {
//				IRawSelectWrapper wrapper = null;
//				try {
//					wrapper = UserCatalogVoteUtils.getAllVotesWrapper(index.keySet());
//					while(wrapper.hasNext()) {
//						Object[] data = wrapper.next().getValues();
//						String databaseId = (String) data[0];
//						int upvotes = ((Number) data[1]).intValue();
//		
//						int indexToFind = index.get(databaseId);
//						Map<String, Object> res = projectInfo.get(indexToFind);
//						res.put("upvotes", upvotes);
//					}
//				} catch (Exception e) {
//					classLogger.error("Failed to attach vote totals to the admin project list response", e);
//				} finally {
//					if(wrapper!=null) {
//						try {
//							wrapper.close();
//						} catch (IOException e) {
//							classLogger.error("Failed to close vote wrapper while building admin project list response", e);
//						}
//					}
//				}
//				
//				Map<String, Boolean> voted = UserCatalogVoteUtils.userEngineVotes(User.getUserIdAndType(this.insight.getUser()), index.keySet());
//				for (String ks : index.keySet()) {
//					int indexToFind = index.get(ks);
//					Boolean hasUpvoted = voted.get(ks);
//					if (hasUpvoted == null) {
//						hasUpvoted = false;
//					}
//					engineInfo.get(indexToFind).put("hasUpvoted", hasUpvoted);
//				}
//			}
		}

		return new NounMetadata(projectInfo, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.DATABASE_INFO);
	}

	/**
	 * 
	 * @return
	 */
	private List<String> getProjectIdFilters() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.PROJECT.getKey());
		if (grs != null && !grs.isEmpty()) {
			return grs.getAllStrValues();
		}

		return null;
	}

	/**
	 * 
	 * @return
	 */
	private List<String> getProjectTypeFilters() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.PROJECT_TYPE.getKey());
		if (grs != null && !grs.isEmpty()) {
			return grs.getAllStrValues();
		}

		return null;
	}

	/**
	 * 
	 * @return
	 */
	private List<String> getMetaKeys() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.META_KEYS.getKey());
		if (grs != null && !grs.isEmpty()) {
			return grs.getAllStrValues();
		}

		return null;
	}

	/**
	 * 
	 * @return
	 */
	private Map<String, Object> getMetaMap() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(ReactorKeysEnum.META_FILTERS.getKey());
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<String, Object>) mapInputs.get(0).getValue();
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return (Map<String, Object>) mapInputs.get(0).getValue();
		}
		return null;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Admin Only: Returns every project on the server, filtered by id, type, search text, metadata, creator or a user's permission level, and sorted by name unless sort says otherwise. Each project carries its metadata unless noMeta is true.")
				.key(ReactorKeysEnum.LIMIT, key -> key.type(Integer.class))
				.key(ReactorKeysEnum.META_FILTERS, key -> key.type(Map.class))
				.key(ReactorKeysEnum.META_KEYS, key -> key.list(String.class))
				.key(ReactorKeysEnum.NO_META, key -> key.type(Boolean.class))
				.key(ReactorKeysEnum.OFFSET, key -> key.type(Integer.class))
				.key(ReactorKeysEnum.PROJECT_TYPE,
						key -> key.list(String.class).description("Keeps only the projects of these types."))
				.key(ReactorKeysEnum.INCLUDE_USERTRACKING_KEY, key -> key.type(Boolean.class))
				.key(ReactorKeysEnum.PROJECT,
						key -> key.list(String.class).description("This is an optional project filter"))
				.key(ReactorKeysEnum.SORT, key -> key.type(Map.class).description(
						"The sort is a map with key and direction. Supported keys are 'PROJECTNAME', 'DATECREATED', and 'DATELASTEDITED' (or 'DATE_LAST_EDITED')."))
				.key(PERMISSION_USER, "The login id of the user whose permission effectivePermissions checks.")
				.key(PERMISSION_USER_TYPE,
						"The login type of permissionUser, such as NATIVE or MICROSOFT. Without "
								+ "it, the id alone is matched.")
				.key(EFFECTIVE_PERMISSIONS, key -> key.list(Integer.class).description(
						"""
								Keep only the resources on which permissionUser holds one of these levels: 1 (owner), 2 (edit), \
								or 3 (read only). Counts that user's direct grants and their custom groups' grants; identity \
								provider groups are known only while the user is signed in, so they are not counted."""))
				.key(CREATED_BY, key -> key.list(Map.class).description("""
						Keep only the resources created by one of these creators. Each is a map with the creator's \
						login "id" and login "type", such as {"id": "abc", "type": "MICROSOFT"}; both must match."""))
				.key(CREATED_BY_ME, key -> key.type(Boolean.class).description(
						"When true, keep only the resources the calling user created, under any login in their session."));
	}
}
