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
package prerna.query.querystruct.filters;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.Set;

import org.junit.jupiter.api.Test;

import prerna.query.querystruct.selectors.QueryColumnSelector;

/**
 * Covers the copy of a filter that keeps the values of a column between a start
 * and an end.
 */
public class BetweenQueryFilterUnitTests {

	@Test
	void copyKeepsTheColumnAndBothEnds() {
		BetweenQueryFilter copy = assertInstanceOf(BetweenQueryFilter.class, yearsFilter().copy());

		assertEquals(Set.of("YEAR"), copy.getAllUsedColumns());
		assertEquals(Set.of("MOVIES"), copy.getAllUsedTables());
		assertEquals(1990, copy.getStart());
		assertEquals(1999, copy.getEnd());
	}

	@Test
	void changingACopyLeavesTheFilterAsItWas() {
		BetweenQueryFilter filter = yearsFilter();
		BetweenQueryFilter copy = (BetweenQueryFilter) filter.copy();
		((QueryColumnSelector) copy.getColumn()).setTable("SHOWS");
		copy.setEnd(2005);

		assertEquals(Set.of("MOVIES"), filter.getAllUsedTables());
		assertEquals(1999, filter.getEnd());
	}

	private static BetweenQueryFilter yearsFilter() {
		BetweenQueryFilter filter = new BetweenQueryFilter();
		filter.setColumn(new QueryColumnSelector("MOVIES__YEAR"));
		filter.setStart(1990);
		filter.setEnd(1999);
		return filter;
	}

}
