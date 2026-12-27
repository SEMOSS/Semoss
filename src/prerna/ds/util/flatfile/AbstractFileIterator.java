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
package prerna.ds.util.flatfile;

import java.io.File;
import java.io.IOException;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.date.SemossDate;
import prerna.ds.util.IFileIterator;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IHeadersDataRow;
import prerna.om.HeadersDataRow;
import prerna.util.Utility;

/**
 * Iteration shared by the file iterators for CSV, Excel and Parquet files: the
 * offset and limit, converting each row's values to their column types, and
 * counting the records. Each iterator reads its own file in
 * {@link #getNextRow()}, which loads the next row ahead of time into
 * {@link #nextRow} so {@link #hasNext()} can answer without reading.
 */
public abstract class AbstractFileIterator implements IFileIterator {

	private static final Logger classLogger = LogManager.getLogger(AbstractFileIterator.class);

	/**
	 * The currency signs, thousands separators and spaces a number can be written
	 * with. They are removed before the number is read, as type prediction does.
	 */
	private static final Pattern NUMBER_FORMATTING = Pattern.compile("[$,\\s]");

	/**
	 * The path of the file being read, or null for an iterator given a file that
	 * was already open without its path.
	 */
	protected String fileLocation;

	/**
	 * The names of the columns returned, after any renames, in the order their
	 * values are returned.
	 */
	protected String[] headers;

	/**
	 * Each returned column's type, in the order of {@link #headers}.
	 */
	protected SemossDataType[] types;

	/**
	 * Each returned column's additional type, such as a date's pattern, or null, in
	 * the order of {@link #headers}.
	 */
	protected String[] additionalTypes;

	/**
	 * The next row's values as read from the file, loaded ahead by
	 * {@link #getNextRow()}; null once the file has no more rows.
	 */
	protected Object[] nextRow;

	/**
	 * The renamed columns from the query struct, each new name mapped to the
	 * column's header in the file.
	 */
	protected Map<String, String> newHeaders;

	/**
	 * Each column's type by its name, from the query struct, or predicted from the
	 * file when the query struct gives none.
	 */
	protected Map<String, String> dataTypeMap;

	/**
	 * Each column's additional type by its name, such as a date's pattern.
	 */
	protected Map<String, String> additionalTypesMap;

	/**
	 * The number of values in the file, rows times columns, as counted by
	 * {@link #getNumRecordsOverSize(long)}; -1 until a count within the limit
	 * finishes.
	 */
	protected long numRecords = -1;

	/**
	 * The most rows to return; 0 or less returns every row.
	 */
	protected long limit = -1;

	/**
	 * The number of rows to skip before the first one returned; 0 or less skips
	 * none.
	 */
	protected long offset = -1;

	/**
	 * The number of rows skipped so far for the {@link #offset}.
	 */
	protected long curOffset = 0;

	/**
	 * The number of rows returned so far, counted against the {@link #limit}.
	 */
	protected long curLimit = 0;

	/**
	 * Reads the file's next row into {@link #nextRow}, or sets it to null when the
	 * file has no more rows.
	 */
	public abstract void getNextRow();

	/**
	 * Whether another row can be returned. The first call skips the
	 * {@link #offset}'s rows. Once the file has no more rows, it is closed.
	 *
	 * @return true while rows remain within the limit
	 */
	@Override
	public boolean hasNext() {
		if (offset > 0) {
			while (curOffset++ < offset) {
				getNextRow();
				if (nextRow == null) {
					closeFile();
					return false;
				}
			}
		}
		// curLimit counts the rows already returned, so the limit's last row has gone
		if (limit > 0 && curLimit >= limit) {
			return false;
		}
		if (nextRow == null) {
			closeFile();
			return false;
		}
		return true;
	}

	/**
	 * Returns the next row, with its values converted to their column types beside
	 * the values as read, and reads the row after it.
	 *
	 * @return the row
	 */
	@Override
	public IHeadersDataRow next() {
		curLimit++;

		Object[] row = nextRow;
		getNextRow();

		Object[] cleanRow = cleanRow(row, types, additionalTypes);
		return new HeadersDataRow(this.headers, cleanRow, row);
	}

	/**
	 * Converts a row's values, as read from the file, to their column types.
	 * Numbers are read without currency signs, thousands separators or spaces, and
	 * dates with the column's pattern when it has one. For booleans and dates, the
	 * text "null" is no value.
	 *
	 * @param row             the values as read
	 * @param types           each column's type
	 * @param additionalTypes each column's additional type, such as a date's
	 *                        pattern, or null
	 * @return the converted values
	 */
	protected Object[] cleanRow(Object[] row, SemossDataType[] types, String[] additionalTypes) {
		Object[] cleanRow = new Object[row.length];
		for (int i = 0; i < row.length; i++) {
			SemossDataType type = types[i];
			Object objVal = row[i];
			if (objVal == null) {
				cleanRow[i] = null;
				continue;
			}
			String val = objVal.toString().trim();
			if (type == SemossDataType.INT) {
				cleanRow[i] = Utility.getInteger(NUMBER_FORMATTING.matcher(val).replaceAll(""));
			} else if (type == SemossDataType.DOUBLE) {
				cleanRow[i] = Utility.getDouble(NUMBER_FORMATTING.matcher(val).replaceAll(""));
			} else if (type == SemossDataType.BOOLEAN) {
				if (val.equals("null")) {
					cleanRow[i] = null;
				} else {
					cleanRow[i] = Boolean.parseBoolean(val);
				}
			} else if (type == SemossDataType.DATE || type == SemossDataType.TIMESTAMP) {
				if (val.equals("null")) {
					cleanRow[i] = null;
				} else if (additionalTypes[i] != null) {
					// the column's pattern reads the text as a date
					cleanRow[i] = new SemossDate(val, additionalTypes[i], Utility.getApplicationZoneIdObj());
				} else {
					cleanRow[i] = val;
				}
			} else {
				cleanRow[i] = val;
			}
		}

		return cleanRow;
	}

	/**
	 * Counts the file's values, rows times columns, after the offset, then starts
	 * over so the rows are read again from the first one. The count is kept in
	 * {@link #numRecords} only when every row was read within the limit.
	 *
	 * @param recordLimit the most values the caller can take
	 * @return true when the file holds more values than the limit
	 */
	@Override
	public boolean getNumRecordsOverSize(long recordLimit) {
		boolean overLimit = false;
		long counter = 0;
		while (this.hasNext()) {
			this.getNextRow();
			counter += this.headers.length;
			if (counter > recordLimit) {
				overLimit = true;
				break;
			}
		}

		if (!overLimit) {
			numRecords = counter;
		}

		// start the file over, and the offset and limit with it, so the rows read
		// next are the ones counted
		try {
			reset();
		} catch (Exception e) {
			classLogger.error("Failed to reset {} reading {} after counting its records", getClass().getSimpleName(),
					Utility.cleanLogString(this.fileLocation), e);
		}
		this.curOffset = 0;
		this.curLimit = 0;
		getNextRow();
		return overLimit;
	}

	/**
	 * Each returned column's type, in the order of {@link #getHeaders()}.
	 *
	 * @return the types
	 */
	@Override
	public SemossDataType[] getTypes() {
		return this.types;
	}

	/**
	 * The names of the columns returned, after any renames.
	 *
	 * @return the column names
	 */
	@Override
	public String[] getHeaders() {
		return this.headers;
	}

	/**
	 * The number of rows counted by {@link #getNumRecordsOverSize(long)}, found by
	 * dividing the values counted by the number of columns.
	 *
	 * @return the rows, once a count within the limit finishes
	 */
	@Override
	public long getNumRows() {
		return this.numRecords / getHeaders().length;
	}

	/**
	 * The number of values, rows times columns, counted by
	 * {@link #getNumRecordsOverSize(long)}.
	 *
	 * @return the values, or -1 until a count finishes
	 */
	@Override
	public long getNumRecords() {
		return this.numRecords;
	}

	/**
	 * Closes the file and deletes it from disk. A file that cannot be deleted is
	 * logged and left in place, and an iterator with no file path only closes.
	 */
	public void deleteFile() {
		closeFile();
		if (this.fileLocation == null) {
			return;
		}
		File file = new File(this.fileLocation);
		if (!file.delete() && file.exists()) {
			classLogger.warn("Failed to delete the file {}", Utility.cleanLogString(this.fileLocation));
		}
	}

	/**
	 * The path of the file this iterator reads.
	 *
	 * @return the file's path, or null when the iterator was given an open file
	 *         without it
	 */
	public String getFileLocation() {
		return this.fileLocation;
	}

	/**
	 * Closes the file, dropping its connection, once its rows are read or before it
	 * is deleted. A failure to close is logged, since the rows read stand.
	 */
	private void closeFile() {
		try {
			close();
		} catch (IOException e) {
			classLogger.error("Failed to close {} reading {}", getClass().getSimpleName(),
					Utility.cleanLogString(this.fileLocation), e);
		}
	}

	/*
	 * A file iterator reads its file directly and runs no query against an engine,
	 * so the query, engine and flush methods hold nothing.
	 */

	/**
	 * Does nothing: the rows are read from the file as they are iterated.
	 */
	@Override
	public void execute() {
		// the rows are read from the file as they are iterated
	}

	/**
	 * Does nothing: a file iterator runs no query.
	 *
	 * @param query ignored
	 */
	@Override
	public void setQuery(String query) {
		// a file iterator runs no query
	}

	/**
	 * A file iterator runs no query.
	 *
	 * @return null
	 */
	@Override
	public String getQuery() {
		return null;
	}

	/**
	 * Does nothing: a file iterator reads no engine.
	 *
	 * @param engine ignored
	 */
	@Override
	public void setEngine(IDatabaseEngine engine) {
		// a file iterator reads no engine
	}

	/**
	 * A file iterator reads no engine.
	 *
	 * @return null
	 */
	@Override
	public IDatabaseEngine getEngine() {
		return null;
	}

	/**
	 * A file iterator returns its rows through {@link #next()} and has nothing to
	 * flush.
	 *
	 * @return false
	 */
	@Override
	public boolean flushable() {
		return false;
	}

	/**
	 * A file iterator has nothing to flush.
	 *
	 * @return null
	 */
	@Override
	public String flush() {
		return null;
	}
}
