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
import java.util.List;
import java.util.Map;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.insights.AbstractInsightReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class AdminSetProjectMetakeyOptionsReactor extends AbstractInsightReactor {

	private static final String METAOPTIONS = "metaoptions";

	public AdminSetProjectMetakeyOptionsReactor() {
		this.keysToGet = new String[] { METAOPTIONS };
	}

	@Override
	public NounMetadata execute() {
		User user = this.insight.getUser();
		boolean res = false;
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(user);
		if (adminUtils == null) {
			throw new IllegalArgumentException("User is not an admin.");
		} else {
			organizeKeys();
			List<Map<String, Object>> metaoptions = getMetaOptions();
			if (metaoptions == null || metaoptions.isEmpty()) {
				throw new IllegalArgumentException("Must provide a set of metadata values to store.");
			}
			res = SecurityProjectUtils.updateMetakeyOptions(metaoptions);
		}

		NounMetadata noun = new NounMetadata(res, PixelDataType.BOOLEAN);
		if (res) {
			noun.addAdditionalReturn(
					NounMetadata.getSuccessNounMessage("Successfully updated the new metakey for metakey options"));
		} else {
			noun.addAdditionalReturn(NounMetadata
					.getErrorNounMessage("Did not update metakey options. Please check your inputs and try again."));
		}
		return noun;
	}

	private List<Map<String, Object>> getMetaOptions() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(METAOPTIONS);
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				List<Map<String, Object>> res = new ArrayList<>();
				for (int i = 0; i < mapInputs.size(); i++) {
					res.add((Map<String, Object>) mapInputs.get(i).getValue());
				}
				return res;
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			List<Map<String, Object>> res = new ArrayList<>();
			for (int i = 0; i < mapInputs.size(); i++) {
				res.add((Map<String, Object>) mapInputs.get(i).getValue());
			}
			return res;
		}
		return null;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Replaces the metadata keys offered for projects with the ones given, each with \
				whether it takes one value or many, its place in the list and how the catalog shows it""")
				.key(METAOPTIONS, key -> key.list(Map.class).description("""
						Each metadata key as a map: metakey (its name), singlemulti (single or multi), order \
						(its place in the list), displayoptions (how the catalog shows it, such as \
						multi-typeahead or select-box) and, optionally, displayvalues (the values it offers, \
						separated by commas; a key given without them keeps the ones it has)"""))
				.output(Boolean.class, "Whether the metadata keys were saved");
	}
}
