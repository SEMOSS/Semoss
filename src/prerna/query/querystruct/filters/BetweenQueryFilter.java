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

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Vector;

import prerna.query.querystruct.selectors.IQuerySelector;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class BetweenQueryFilter implements IQueryFilter, Serializable {

	IQuerySelector column = null;
	Object start = null;
	Object end = null;

	public void setColumn(IQuerySelector column) {
		this.column = column;
	}

	public IQuerySelector getColumn() {
		return column;
	}

	public void setStart(Object start) {
		this.start = start;
	}

	public Object getStart() {
		return this.start;
	}

	public void setEnd(Object end) {
		this.end = end;
	}

	public Object getEnd() {
		return this.end;
	}

	@Override
	public QUERY_FILTER_TYPE getQueryFilterType() {
		return QUERY_FILTER_TYPE.BETWEEN;
	}

	@Override
	public Set<String> getAllUsedColumns() {
		// only a column can be between two values
		Set<String> retSet = new HashSet<String>();
		retSet.add(((QueryColumnSelector) column).getColumn());
		return retSet;
	}

	@Override
	public List<QueryColumnSelector> getAllQueryColumns() {
		List<QueryColumnSelector> usedCol = new Vector<>();
		usedCol.add(((QueryColumnSelector) column));
		return usedCol;
	}

	@Override
	public Set<String> getAllQueryStructNames() {
		Set<String> retSet = new HashSet<String>();
		retSet.add(((QueryColumnSelector) column).getColumn());
		return retSet;
	}

	@Override
	public Set<String> getAllUsedTables() {
		Set<String> retSet = new HashSet<String>();
		retSet.add(((QueryColumnSelector) column).getTable());
		return retSet;
	}

	@Override
	public boolean containsColumn(String column) {
		return (((QueryColumnSelector) this.column).getColumn().equalsIgnoreCase(column));
	}

	/**
	 * Copies the filter with a column of its own, so that changing the column of
	 * the copy leaves this filter as it is. The start and the end are simple
	 * values, which both filters share.
	 */
	@Override
	public IQueryFilter copy() {
		BetweenQueryFilter copy = new BetweenQueryFilter();
		if (this.column != null) {
			NounMetadata columnCopy = new NounMetadata(this.column, PixelDataType.COLUMN).copy();
			copy.setColumn((IQuerySelector) columnCopy.getValue());
		}
		copy.setStart(this.start);
		copy.setEnd(this.end);
		return copy;
	}

	@Override
	public String getStringRepresentation() {
		return null;
	}

	@Override
	public Object getSimpleFormat() {
		return null;
	}

}
