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
package prerna.reactor.export;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.poi.ss.usermodel.BorderStyle;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.CellStyle;
import org.apache.poi.ss.usermodel.DataFormat;
import org.apache.poi.ss.usermodel.FillPatternType;
import org.apache.poi.ss.usermodel.HorizontalAlignment;
import org.apache.poi.ss.usermodel.IndexedColors;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.VerticalAlignment;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.util.CellRangeAddress;
import org.apache.poi.ss.util.CellReference;
import org.apache.poi.xssf.usermodel.XSSFCellStyle;
import org.apache.poi.xssf.usermodel.XSSFColor;
import org.apache.poi.xssf.usermodel.XSSFFont;
import org.apache.poi.xssf.usermodel.XSSFSheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;

import cz.vutbr.web.css.CSSException;
import cz.vutbr.web.css.CSSFactory;
import cz.vutbr.web.css.Declaration;
import cz.vutbr.web.css.RuleSet;
import cz.vutbr.web.css.StyleSheet;
import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.engine.api.IRawSelectWrapper;
import prerna.om.Insight;
import prerna.query.parsers.ParamStruct;
import prerna.query.parsers.ParamStructDetails;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.reactor.AbstractReactor;
import prerna.reactor.project.template.TemplateUtility;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.VarStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.ValueUtils;

public class TableToXLSXReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(TableToXLSXReactor.class);

	List<Integer> autoWrappedColumns = new ArrayList<>();
	int startColumn = 0;
	int rowGutter = 2;
	int startRow = 0;
	int rowOffset = 2;
	int columnGutter = 0;
	int lastRow = startRow;
	int lastColumn = startColumn;
	boolean keepOpen = true;
	boolean mergeCells = true; // should we merge the cells or not.
	Map<String, Object> exportMap = new HashMap<>();
	final String DATA_TYPES_ARRAY_KEY = "DATA_TYPES_ARRAY_KEY";

	int lastDataRow = 0;
	int lastDataColumn = 0;
	boolean isGrid = false;

	public static final String ROW_COUNT = "ROW_COUNT";
	public static final String COLUMN_COUNT = "COLUMN_COUNT";
	public static final String HEADER = "header";
	public static final String FOOTER = "footer";
	public static final String PLACE_HOLDER = "placeholders";

	Map<String, Cell> colspanMatrix = new HashMap<>();
	Map<String, Cell> rowspanMatrix = new HashMap<>();
	Map<Sheet, List<CellRangeAddress>> mergeAreas = new HashMap<Sheet, List<CellRangeAddress>>();
	String exportTemplate = null;
	String sheetName = null;
	String html = null;

	Map<Integer, Integer> columnToWidth = new HashMap<Integer, Integer>();
	Map<String, CellStyle> styleHash = new HashMap<String, CellStyle>();

	public TableToXLSXReactor() {

		this.keysToGet = new String[] { ReactorKeysEnum.SHEET.getKey(), ReactorKeysEnum.HTML.getKey(),
				ReactorKeysEnum.FILE_NAME.getKey(), ReactorKeysEnum.MERGE_CELLS.getKey(),
				ReactorKeysEnum.EXPORT_TEMPLATE.getKey(), ReactorKeysEnum.HEADERS.getKey(),
				ReactorKeysEnum.ROW_GUTTER.getKey(), ReactorKeysEnum.COLUMN_GUTTER.getKey(),
				ReactorKeysEnum.TABLE_HEADER.getKey(), ReactorKeysEnum.TABLE_FOOTER.getKey(),
				ReactorKeysEnum.PROJECT.getKey()

		};
		this.keyMulti = new int[] { 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0 };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		User user = this.insight.getUser();
		// throw error if user doesn't have rights to export data
		if (AbstractSecurityUtils.adminSetExporter() && !SecurityQueryUtils.userIsExporter(user)) {
			AbstractReactor.throwUserNotExporterError();
		}
		String fileName = Utility.getRandomString(5);
		exportTemplate = null;

		getExportMap(insight.getInsightId());
		processPayload();

		// process the table
		// set in insight so FE can download the file
		String fileLocation = processTable(sheetName, html, fileName);
		NounMetadata retNoun = null;
		retNoun = new NounMetadata(fileLocation, PixelDataType.CONST_STRING);
		putMap();
		// merge the cells
		if (mergeCells) {
			mergeAreas();
		}
		return retNoun;
	}

	public void processPayload() {
		String fileName = null;
		if (keyValue.containsKey(ReactorKeysEnum.HTML.getKey())) {
			html = keyValue.get(ReactorKeysEnum.HTML.getKey());
		}
		if (keyValue.containsKey(ReactorKeysEnum.SHEET.getKey())) {
			sheetName = keyValue.get(ReactorKeysEnum.SHEET.getKey());
		}
		if (keyValue.containsKey(ReactorKeysEnum.FILE_NAME.getKey())) {
			fileName = Utility.normalizePath(keyValue.get(ReactorKeysEnum.FILE_NAME.getKey()));
		} else if (exportMap.containsKey("FILE_NAME")) {
			fileName = Utility.normalizePath((String) exportMap.get("FILE_NAME"));
		}

		if (fileName == null || fileName.length() == 0) {
			fileName = Utility.getRandomString(5);
		}
		exportMap.put("FILE_NAME", fileName);

		if (keyValue.containsKey(ReactorKeysEnum.MERGE_CELLS.getKey())) {
			mergeCells = keyValue.get(ReactorKeysEnum.MERGE_CELLS.getKey()).equalsIgnoreCase("true");
		}

		// check if any template has been selected to Export
		if (keyValue.containsKey(ReactorKeysEnum.EXPORT_TEMPLATE.getKey())) {
			// the template is a file of a project, so the user has to be able to view that
			// project
			String projectId = ValueUtils.trimToNull(keyValue.get(ReactorKeysEnum.PROJECT.getKey()));
			if (projectId == null) {
				throw new IllegalArgumentException("Must input the id of the project the export template is in");
			}
			if (!SecurityProjectUtils.userCanViewProject(this.insight.getUser(), projectId)) {
				throw new IllegalArgumentException(
						"Project does not exist or user does not have access to view the project");
			}
			exportTemplate = TemplateUtility.getTemplateFile(projectId,
					keyValue.get(ReactorKeysEnum.EXPORT_TEMPLATE.getKey()));
		}
		exportMap.put("EXPORT_TEMPLATE", exportTemplate);
		// get the headers
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.HEADERS.getKey());
		String para1 = null;
		String para2 = null;

		if (grs != null) {
			if (grs.size() > 1) {
				para1 = grs.get(0).toString();
			}
			if (grs.size() > 2) {
				para2 = grs.get(1).toString();
			}

			if (para1 != null) {
				exportMap.put("para1", para1);
			}
			if (para2 != null) {
				exportMap.put("para2", para2);
			}
		}

		// get the gutters
		if (keyValue.containsKey(ReactorKeysEnum.COLUMN_GUTTER.getKey())) {
			this.columnGutter = Integer.parseInt(keyValue.get(ReactorKeysEnum.COLUMN_GUTTER.getKey()));
		} else if (exportMap.containsKey(ReactorKeysEnum.COLUMN_GUTTER.getKey())) {
			this.columnGutter = Integer.parseInt(exportMap.get(ReactorKeysEnum.COLUMN_GUTTER.getKey()) + "");
		}

		if (keyValue.containsKey(ReactorKeysEnum.ROW_GUTTER.getKey())) {
			this.rowGutter = Integer.parseInt(keyValue.get(ReactorKeysEnum.ROW_GUTTER.getKey()));
		} else if (exportMap.containsKey(ReactorKeysEnum.COLUMN_GUTTER.getKey())) {
			this.rowGutter = Integer.parseInt(exportMap.get(ReactorKeysEnum.ROW_GUTTER.getKey()) + "");
		}
	}

	/**
	 * Open a workbook that starts with the content of a template. The template is
	 * read through a stream, because closing a workbook that was opened by its path
	 * saves the workbook to that path.
	 *
	 * @param template the path of the template
	 * @return the workbook, for the caller to close
	 * @throws IOException when the template cannot be read
	 */
	protected static XSSFWorkbook openTemplate(String template) throws IOException {
		try (InputStream in = new FileInputStream(template)) {
			return new XSSFWorkbook(in);
		}
	}

	public XSSFWorkbook getWorkBook() {
		XSSFWorkbook wb = null;
		if (exportMap.containsKey("FILE_NAME")) {
			String fileName = (String) exportMap.get("FILE_NAME");
			if (exportMap.containsKey(fileName)) {
				// keeping a map to be used for various things
				wb = (XSSFWorkbook) exportMap.get(fileName);
			} else {
				if (exportTemplate != null) {
					String fileLocation = (String) exportMap.get("FILE_LOCATION");
					try {
						if (fileLocation == null) {
							// if file location null generate a random path and set location
							String insightFolder = this.insight.getInsightFolder();
							fileLocation = insightFolder + DIR_SEPARATOR + fileName + ".xlsx";
						}
						FileUtils.copyFile(new File(exportTemplate), new File(fileLocation));
						wb = openTemplate(fileLocation);
						if (wb.getSheet(FOOTER) != null) {
							Sheet aSheet = wb.getSheet(FOOTER);
							if (aSheet.getRow(0) != null) {
								Row row = aSheet.getRow(0);
								if (row.getCell(0) != null && !row.getCell(0).getStringCellValue().isEmpty()) {
									String footer = row.getCell(0).getStringCellValue();
									exportMap.put(FOOTER, footer);
								}
							}
						}
						// check if the sheet contains place holders and export the place holder
						// details.
						if (wb.getSheet(PLACE_HOLDER) != null && wb.getSheet(HEADER) != null) {
							Sheet aSheet = wb.getSheet(PLACE_HOLDER);
							Sheet headerSheet = wb.getSheet(HEADER);
							if (aSheet.getRow(0) != null && headerSheet.getRow(0) != null) {
								// fetch the updated place holder details from the UI by calling
								// getPlaceHolderDetails method
								Map<String, List<String>> placeholderInfo = getPlaceHolderDetails();
								exportMap.put(PLACE_HOLDER, placeholderInfo);
							}
						}
					} catch (IOException e) {
						classLogger.error("Failed to load the export template {}", exportTemplate, e);
						throw new IllegalStateException("Could not read the export template", e);
					}
				} else {
					wb = new XSSFWorkbook();
				}

				exportMap.put(fileName, wb);
			}
		}
		return wb;
	}

	/*
	 * It will retrieve the required sheet from given workbook
	 * 
	 * @param wb
	 * 
	 * @param sheetName
	 */
	public XSSFSheet getSheet(XSSFWorkbook wb, String sheetName) {
		XSSFSheet aSheet = wb.getSheet(sheetName);
		if (aSheet == null) {
			if (this.exportTemplate != null) {
				// adding a check to throw an error on to the UI if the selected template does
				// not have Header info
				if (wb.getSheetIndex(HEADER) != -1 && wb.getSheet(HEADER).getRow(0) != null) {
					aSheet = wb.cloneSheet(wb.getSheetIndex(HEADER));
					wb.setSheetName(wb.getSheetIndex(aSheet), sheetName);
					startRow = 6;
					lastRow = 6;
					exportMap.put(sheetName + "ROW_COUNT", startRow);
				} else {
					// throwing the pixel Exception in case of invalid template
					throw new SemossPixelException(new NounMetadata("Selected template is in invalid format",
							PixelDataType.CONST_STRING, PixelOperationType.ERROR));
				}
			} else {
				aSheet = wb.createSheet(sheetName);
			}
		} else {
			if (this.exportTemplate != null && wb.getSheetIndex(HEADER) == -1) {
				// throwing the pixel Exception in case of invalid template
				throw new SemossPixelException(new NounMetadata("Selected template is in invalid format",
						PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			}
		}
		return aSheet;
	}

	public void getExportMap(String fileName) {
		if (insight.getVar(fileName) != null) {
			exportMap = (Map<String, Object>) insight.getVar(fileName);
		}
	}

	public void putMap() {
		insight.getVarStore().put(insight.getInsightId(),
				new NounMetadata(exportMap, PixelDataType.CUSTOM_DATA_STRUCTURE));
	}

	public String processTable(String sheetName, String html, String fileName) {
		Workbook wb = null;
		try {
			Document doc = Jsoup.parse(html, "UTF-8");

			if (exportMap.containsKey(fileName)) {
				// keeping a map to be used for various things

				wb = (Workbook) exportMap.get(fileName);
			} else {
				if (exportTemplate != null) {
					wb = openTemplate(exportTemplate);
					if (wb.getSheet(FOOTER) != null) {
						Sheet aSheet = wb.getSheet(FOOTER);
						if (aSheet.getRow(0) != null) {
							Row row = aSheet.getRow(0);
							if (row.getCell(0) != null) {
								String footer = row.getCell(0).getStringCellValue();
								exportMap.put(FOOTER, footer);
							}

						}
					}
				} else {
					wb = new XSSFWorkbook();
				}
				exportMap.put(fileName, wb);
			}

			Sheet aSheet = null;
			{
				aSheet = wb.getSheet(sheetName);
				if (aSheet == null) {
					if (this.exportTemplate != null) {
						aSheet = wb.cloneSheet(wb.getSheetIndex(HEADER));
						wb.setSheetName(wb.getSheetIndex(aSheet), sheetName);
						startRow = 6;

					} else {
						aSheet = wb.createSheet(sheetName);
					}

				}
			}
			Object oStartRow = exportMap.get(sheetName + "ROW_COUNT");

			if (oStartRow != null) {
				startRow = (Integer) oStartRow + rowGutter;
			}

			int offset = startRow;
			lastRow = offset;
			// this assumes a single table being there
			Elements trs = doc.select("tr");
			for (int rowIndex = 0; rowIndex < trs.size(); rowIndex++) {
				Row row = aSheet.createRow(offset + rowIndex);
				Element tr = trs.get(rowIndex);
				processRow(wb, row, tr);
				lastRow++;
			}
			// store the ending row so the next table starts below it
			exportMap.put(sheetName + "ROW_COUNT", lastRow);
			if (exportMap.containsKey(sheetName + "COLUMN_COUNT")) {
				int curLastColumn = (Integer) exportMap.get(sheetName + "COLUMN_COUNT");
				if (curLastColumn > lastColumn) {
					lastColumn = curLastColumn;
				}
			}
			exportMap.put(sheetName + "COLUMN_COUNT", lastColumn);
			exportMap.put("FILE_NAME", fileName);
			return "Waiting for next command";
		} catch (Exception ex) {
			classLogger.error("Error generating the XLSX sheet from the HTML table", ex);
		}
		return null;
	}

	public void processRow(Workbook wb, Row row, Element tr) {
		// iterate the cells (td) of this row
		Elements tds = tr.children();
		int offset = startColumn + columnGutter;
		lastColumn = offset;
		int tdIndex = 0;
		int cellIndex = 0;
		while (tdIndex < tds.size()) {
			Cell cell = row.createCell(cellIndex + offset);
			int rowIndex = cell.getRowIndex();
			int colIndex = cell.getColumnIndex();
			if (!colspanMatrix.containsKey(rowIndex + ":" + colIndex)
					&& !(rowspanMatrix.containsKey(rowIndex + ":" + colIndex))) {
				// find if the cell already has a value assigned
				Element td = tds.get(tdIndex);

				String value = td.text();
				String rowSpan = td.attr("rowspan");
				String colSpan = td.attr("colspan");

				String style = td.attr("Style");
				List<String>[] nameProps = null;
				if (style == null) {
					style = td.attr("style");
				}
				CellStyle input = null;

				if (style != null) {
					// read it from the hash if it has it
					// no need to create it
					nameProps = mapCSS(style);

					// Adding Index to styles to differentiate for each column's style
					String cellstyleIndex = style + cellIndex;

					if (styleHash.containsKey(cellstyleIndex)) {
						input = styleHash.get(cellstyleIndex);
					} else {
						input = wb.createCellStyle();
						// process border
						input = processBorders(input, nameProps[0], nameProps[1]);

						// process font
						input = processFont(input, nameProps[0], nameProps[1], wb);

						// process alignment
						input = processAlign(input, nameProps[0], nameProps[1]);

						// process background
						input = processBackground(input, nameProps[0], nameProps[1]);

						// store it for future
						styleHash.put(cellstyleIndex, input);
					}

					cell.setCellStyle(input);

					// THIS WILL ALSO SET THE CELL VALUE
					formatAndSetCellType(wb, input, cell, value);

					// process the column width
					processWidth(cell.getSheet(), cell.getColumnIndex(), nameProps[0], nameProps[1]);
				}

				if (rowSpan != null || colSpan != null) {
					processSpan(cell, rowSpan, colSpan, value);
				}
				// if we have a style
				// the format cell type already sets this
				if (style == null) {
					try {
						int intValue = Integer.parseInt(value);
						cell.setCellValue(intValue);
					} catch (Exception ex) {
						try {
							double doubleValue = Double.parseDouble(value);
							cell.setCellValue(doubleValue);
						} catch (Exception ex2) {
							cell.setCellValue(value);
						}
					}
				}
				tdIndex++;
				cellIndex++;
				lastColumn++;
			} else if (!colspanMatrix.containsKey(rowIndex + ":" + colIndex)) {
				Cell prevCell = rowspanMatrix.get(rowIndex + ":" + colIndex);
				cell.setCellStyle(prevCell.getCellStyle());
				cellIndex++;
			} else {
				// I need to paint the same style for this cell also
				Cell prevCell = colspanMatrix.get(rowIndex + ":" + colIndex);
				cell.setCellStyle(prevCell.getCellStyle());
				cellIndex++;
			}

		}
	}

	public List<String>[] mapCSS(String style) {
		List<String> names = new ArrayList<>();
		List<String> values = new ArrayList<>();
		try {
			style = "div { " + style + " ; }";
			StyleSheet sheet = CSSFactory.parseString(style, new URL("http://base.url"));
			if (sheet.size() > 0) {
				RuleSet rule = (RuleSet) sheet.get(0);
				for (int ruleIndex = 0; rule != null && ruleIndex < rule.size(); ruleIndex++) {
					Declaration cssName = rule.get(ruleIndex);
					for (int propIndex = 0; propIndex < cssName.size(); propIndex++) {

						String thisProp = cssName.get(propIndex).toString();
						names.add(cssName.getProperty());
						values.add(thisProp);
					}
				}
			}

		} catch (MalformedURLException e) {
			classLogger.error("Error parsing the CSS style due to a malformed base URL", e);
		} catch (IOException e) {
			classLogger.error("Error reading the CSS style", e);
		} catch (CSSException e) {
			classLogger.error("Error parsing the CSS style", e);
		}
		return new List[] { names, values };
	}

	public CellStyle processBorders(CellStyle input, List<String> names, List<String> cssProps) {
		BorderStyle styleToApply = BorderStyle.THIN;

		if (names.contains("border-style")) {
			int borderTypeIndex = names.indexOf("border-style");
			String borderType = cssProps.get(borderTypeIndex);
			if (borderType.equalsIgnoreCase("dotted")) {
				styleToApply = BorderStyle.DOTTED;
			}
			if (borderType.equalsIgnoreCase("dashed")) {
				styleToApply = BorderStyle.DASHED;
			}
			if (borderType.equalsIgnoreCase("double")) {
				styleToApply = BorderStyle.DOUBLE;
			}
		}

		if (names.contains("border")) // all borders requested; apply and move on
		{
			input.setBorderBottom(styleToApply);
			input.setBorderTop(styleToApply);
			input.setBorderLeft(styleToApply);
			input.setBorderRight(styleToApply);
		} else {
			if (names.contains("border-left")) {
				input.setBorderLeft(styleToApply);
			}
			if (names.contains("border-right")) {
				input.setBorderRight(styleToApply);
			}
			if (names.contains("border-top")) {
				input.setBorderTop(styleToApply);
			}
			if (names.contains("border-bottom")) {
				input.setBorderBottom(styleToApply);
			}
		}

		if (names.contains("border-color")) {
			int borderColorIndex = names.indexOf("border-color");
			String borderColor = cssProps.get(borderColorIndex);
			XSSFColor color = new XSSFColor();
			color.setARGBHex(borderColor.substring(1));
			((XSSFCellStyle) input).setBottomBorderColor(color);
			((XSSFCellStyle) input).setTopBorderColor(color);
			((XSSFCellStyle) input).setLeftBorderColor(color);
			((XSSFCellStyle) input).setRightBorderColor(color);
		} else {
			input.setBottomBorderColor(IndexedColors.BLACK.getIndex());
			input.setTopBorderColor(IndexedColors.BLACK.getIndex());
			input.setLeftBorderColor(IndexedColors.BLACK.getIndex());
			input.setRightBorderColor(IndexedColors.BLACK.getIndex());
		}

		return input;

	}

	public CellStyle processFont(CellStyle input, List<String> names, List<String> cssProps, Workbook wb) {
		XSSFFont font = (XSSFFont) wb.createFont();
		int fontSize = 10;
		boolean bold = false;
		boolean italic = false;
		if (names.contains("font-size")) {
			int fontSizeIndex = names.indexOf("font-size");
			String fontSizeStr = cssProps.get(fontSizeIndex);

			try {
				fontSize = Integer.parseInt(fontSizeStr.replace("px", ""));
			} catch (Exception ignored) {
			}
		}
		// font size
		font.setFontHeightInPoints((short) fontSize);

		// font name
		font.setFontName("Arial");

		if (names.contains("color")) {
			int fIndex = names.indexOf("color");
			String fColor = cssProps.get(fIndex);

			XSSFColor color = new XSSFColor();
			color.setARGBHex(fColor.substring(1));
			font.setColor(color);
		}
		if (names.contains("font-color")) {
			int fIndex = names.indexOf("font-color");
			String fColor = cssProps.get(fIndex);

			XSSFColor color = new XSSFColor();
			color.setARGBHex(fColor.substring(1));
			font.setColor(color);
		} else {
			// color
			font.setColor(IndexedColors.BLACK.getIndex());
		}

		if (names.contains("font-weight")) {
			int fontBoldIndex = names.indexOf("font-weight");
			String fontBold = cssProps.get(fontBoldIndex);
			bold = fontBold.equalsIgnoreCase("bold");
		}
		font.setBold(bold);

		if (names.contains("font-style")) {
			int fontStyleIndex = names.indexOf("font-style");
			String fontStyle = cssProps.get(fontStyleIndex);
			italic = fontStyle.equalsIgnoreCase("italic");
		}
		font.setItalic(italic);

		if (names.contains("text-decoration")) {
			int textDecorIndex = names.indexOf("text-decoration");
			String textDecor = cssProps.get(textDecorIndex);
			if (textDecor.equalsIgnoreCase("underline")) {
				font.setUnderline(XSSFFont.U_SINGLE);
			}
		}

		input.setFont(font);
		return input;
	}

	public CellStyle processAlign(CellStyle input, List<String> names, List<String> cssProps) {
		if (names.contains("text-align")) {
			int textAlignIndex = names.indexOf("text-align");
			String textAlign = cssProps.get(textAlignIndex);

			if (textAlign.equalsIgnoreCase("left")) {
				input.setAlignment(HorizontalAlignment.LEFT);
			}
			if (textAlign.equalsIgnoreCase("center")) {
				input.setAlignment(HorizontalAlignment.CENTER);
			}
			if (textAlign.equalsIgnoreCase("right")) {
				input.setAlignment(HorizontalAlignment.RIGHT);
			}
		}

		if (names.contains("vertical-align")) {
			int textAlignIndex = names.indexOf("vertical-align");
			String textAlign = cssProps.get(textAlignIndex);

			if (textAlign.equalsIgnoreCase("top")) {
				input.setVerticalAlignment(VerticalAlignment.TOP);
			}
			if (textAlign.equalsIgnoreCase("middle")) {
				input.setVerticalAlignment(VerticalAlignment.CENTER);
			}
			if (textAlign.equalsIgnoreCase("bottom")) {
				input.setVerticalAlignment(VerticalAlignment.BOTTOM);
			}
		}

		// wrap the words
		input.setWrapText(true);

		return input;
	}

	public CellStyle processBackground(CellStyle input, List<String> names, List<String> cssProps) {
		if (names.contains("background-color")) {
			int bgIndex = names.indexOf("background-color");
			String bgColor = cssProps.get(bgIndex);

			XSSFColor color = new XSSFColor();
			color.setARGBHex(bgColor.substring(1));
			((XSSFCellStyle) input).setFillForegroundColor(color);
			input.setFillPattern(FillPatternType.SOLID_FOREGROUND);
		}
		// background
		return input;
	}

	/**
	 * Format and set the cell value
	 * 
	 * @param wb
	 * @param input
	 * @param cell
	 * @param value
	 */
	public void formatAndSetCellType(Workbook wb, CellStyle input, Cell cell, String value) {
		if (value != null) {
			SemossDataType cellType = null;
			SemossDataType[] panelDatatypes = null;

			// checking for grid visualization and presence of existing datatypes
			if (isGrid && exportMap.containsKey(DATA_TYPES_ARRAY_KEY)) {
				panelDatatypes = (SemossDataType[]) exportMap.get(DATA_TYPES_ARRAY_KEY);
				// Assigning datatype to the cells of the grid
				cellType = panelDatatypes[cell.getColumnIndex()];
			}

			// checking for defined data types
			if (cellType != null && cellType == SemossDataType.STRING) {
				input.setDataFormat((short) 0x31);
				cell.setCellValue(value);
			} else {
				boolean isNumeric = NumberUtils.isCreatable(value);

				// see if it is $
				if (value.contains("$")) {

					// Adding Custom formatting to handle the decimal places.
					String fmt = "$#,##0";
					String tempValue = value;
					tempValue = tempValue.replace(",", "");
					int decimalPlaces = tempValue.lastIndexOf('.') > 0
							? tempValue.length() - tempValue.lastIndexOf('.') - 1
							: 0;
					if (decimalPlaces > 0) {
						fmt = fmt + ".";
						while (decimalPlaces-- > 0) {
							fmt = fmt + "0";
						}
					}
					DataFormat format = wb.createDataFormat();
					input.setDataFormat(format.getFormat(fmt));

					Double val = Utility.getDouble(value.replaceAll("[$,\\s]", ""));
					if (val != null) {
						cell.setCellValue(val);
					} else {
						cell.setCellValue(value);
					}
					cell.setCellStyle(input);
				} else if (isNumeric) {
					// see if it is a number
					// that starts with 0
					// so treat as a string
					boolean leadingZero = value.startsWith("0");
					try {
						double val = Double.parseDouble(value);
						if (leadingZero) {
							if (val < 1) {
								// it has a leading zero
								// but is just a small #
								cell.setCellValue(val);
							} else {
								// you are not a decimal
								// and you have a leading zero
								// so set you as a string
								input.setDataFormat((short) 0);
								cell.setCellValue(value);
							}
						} else {
							// just set the #
							cell.setCellValue(val);
						}
					} catch (Exception ex) {
						// a value that cannot be read as a number is written as text
						cell.setCellValue(value);
					}
				}
				// fallback: treat as text
				else {
					input.setDataFormat((short) 0x31);
					cell.setCellValue(value);
				}
			}
		}
	}

	public void processWidth(Sheet inputSheet, int cellNum, List<String> names, List<String> cssProps) {
		if (autoWrappedColumns.contains(cellNum)) // already auto-wrapped; do not override
		{
			inputSheet.autoSizeColumn(cellNum);
			return;
		}

		int width = 200;
		if (names.contains("width")) {
			int wIndex = names.indexOf("width");
			String w = cssProps.get(wIndex);
			if (w.equalsIgnoreCase("auto")) {
				inputSheet.autoSizeColumn(cellNum);
				autoWrappedColumns.add(cellNum);
				return;
			} else if (w.endsWith("px")) {
				w = w.replace("px", "");
				width = Integer.parseInt(w);
			}
		}
		// process to keep the greatest width for this column
		if (columnToWidth.containsKey(cellNum)) {
			int savedWidth = columnToWidth.get(cellNum);
			if (savedWidth > width) {
				width = savedWidth;
			}
		}

		// save it
		columnToWidth.put(cellNum, width);

		// convert the width from px to characters. Approx 1 character is 8px.
		width = width / 8;

		// bound it between 0 and 255
		if (width < 0) {
			width = 0;
		}

		if (255 <= width) {
			width = 255;
		}

		inputSheet.setColumnWidth(cellNum, width * 256);
	}

	public void processSpan(Cell cell, String rowSpan, String colSpan, String value) {
		// get the current cell row and column
		int colIndex = cell.getColumnIndex();
		int rowIndex = cell.getRowIndex();

		Sheet sh = cell.getSheet();
		List<CellRangeAddress> mergeCells = new ArrayList<>();
		if (mergeAreas.containsKey(sh)) {
			mergeCells = mergeAreas.get(sh);
		}

		if (colSpan != null && colSpan.length() > 0 && (rowSpan == null || rowSpan.length() == 0)) {
			int numCols = Integer.parseInt(colSpan);
			for (int colSpanIndex = 0; colSpanIndex < numCols; colSpanIndex++) {
				colspanMatrix.put(rowIndex + ":" + (colIndex + colSpanIndex), cell);
			}

			// put the merge
			CellRangeAddress cra = new CellRangeAddress(rowIndex, rowIndex, colIndex, (colIndex + numCols - 1));
			mergeCells.add(cra);
			mergeAreas.put(sh, mergeCells);
		}

		if ((colSpan == null || colSpan.length() == 0) && rowSpan != null && rowSpan.length() > 0) {
			int numRows = Integer.parseInt(rowSpan);
			for (int rowSpanIndex = 0; rowSpanIndex < numRows; rowSpanIndex++) {
				rowspanMatrix.put((rowIndex + rowSpanIndex) + ":" + colIndex, cell);
			}

			// put the merge
			CellRangeAddress cra = new CellRangeAddress(rowIndex, (rowIndex + numRows - 1), colIndex, colIndex);
			mergeCells.add(cra);
			mergeAreas.put(sh, mergeCells);
		}

		if (colSpan != null && rowSpan != null && rowSpan.length() > 0 && colSpan.length() > 0) {
			int numRows = Integer.parseInt(rowSpan);
			int numCols = Integer.parseInt(colSpan);
			for (int rowSpanIndex = 0; rowSpanIndex < numRows; rowSpanIndex++) {
				for (int colSpanIndex = 0; colSpanIndex < numCols; colSpanIndex++) {
					colspanMatrix.put((rowIndex + rowSpanIndex) + ":" + (colIndex + colSpanIndex), cell);
					rowspanMatrix.put((rowIndex + rowSpanIndex) + ":" + (colIndex + colSpanIndex), cell);
				}

			}

			// put the merge area
			CellRangeAddress cra = new CellRangeAddress(rowIndex, (rowIndex + numRows - 1), colIndex,
					(colIndex + numCols - 1));
			mergeCells.add(cra);
			mergeAreas.put(sh, mergeCells);
		}

	}

	public void mergeAreas() {
		Iterator<Sheet> sheets = mergeAreas.keySet().iterator();
		while (sheets.hasNext()) {
			Sheet sheet = sheets.next();
			List<CellRangeAddress> mergeCells = mergeAreas.get(sheet);
			for (int mergeIndex = 0; mergeIndex < mergeCells.size(); mergeIndex++) {
				sheet.addMergedRegion(mergeCells.get(mergeIndex));
			}
		}
	}

	public void fillHeader(Workbook wb, Map<String, Object> exportMap, String para1, String para2) {
		// usually the company name is in the first row 4th column
		for (int sheetIndex = 0; sheetIndex < wb.getNumberOfSheets(); sheetIndex++) {
			Sheet aSheet = wb.getSheetAt(sheetIndex);
			String sheetName = aSheet.getSheetName();

			// should already be there but
			Row para1Row = aSheet.getRow(0);
			if (para1Row == null) {
				para1Row = aSheet.createRow(0);
			}
			Row para2Row = aSheet.getRow(1);
			if (para2Row == null) {
				para2Row = aSheet.createRow(1);
			}

			Cell para1Cell = para1Row.getCell(3);
			Cell para2Cell = para2Row.getCell(3);

			if (para1Cell == null) {
				para1Cell = para1Row.createCell(3);
			}
			if (para2Cell == null) {
				para2Cell = para2Row.createCell(3);
			}

			if (para1 != null) {
				para1Cell.setCellValue(para1);
			}
			if (para2 != null) {
				para2Cell.setCellValue(para2);
			}
		}
	}

	public void fillFooter(Workbook wb, Map<String, Object> exportMap, String footer) {
		for (int sheetIndex = 0; sheetIndex < wb.getNumberOfSheets(); sheetIndex++) {
			Sheet aSheet = wb.getSheetAt(sheetIndex);
			String sheetName = aSheet.getSheetName();
			// skipping template sheets only to read Data Sheet
			if (sheetName.equalsIgnoreCase(HEADER) || sheetName.equalsIgnoreCase(PLACE_HOLDER)
					|| !sheetName.contains("Sheet") || sheetName.equalsIgnoreCase(FOOTER)
					|| wb.isSheetHidden(sheetIndex)) {
				continue;
			}

			// final row count
			int sheetTotalRows = 0;
			int sheetTotalColumns = 0;
			if (wb.getSheet(HEADER) != null && wb.getSheet(HEADER).getRow(0) != null) {
				sheetTotalRows = 5; // leave space for headers
			}
			if (exportMap.containsKey(sheetName + "ROW_COUNT")) {
				sheetTotalRows = (Integer) exportMap.get(sheetName + "ROW_COUNT");
			}
			if (exportMap.containsKey(sheetName + "COLUMN_COUNT")) {
				sheetTotalColumns = (Integer) exportMap.get(sheetName + "COLUMN_COUNT");
			}

			Row row = aSheet.createRow(sheetTotalRows + 2);
			Cell cell = row.createCell(0);
			CellStyle footerStyle = null;
			if (styleHash.containsKey("FOOTER")) {
				footerStyle = styleHash.get("FOOTER");
			} else {
				footerStyle = wb.createCellStyle(); // Create new style
				footerStyle.setWrapText(true); // Set wordwrap
				styleHash.put("FOOTER", footerStyle);
			}

			cell.setCellStyle(footerStyle); // Apply style to cell
			cell.setCellValue(footer);

			aSheet.addMergedRegion(
					new CellRangeAddress(sheetTotalRows + 2, sheetTotalRows + 4, 0, sheetTotalColumns + 4));
		}

	}

	/**
	 * This method will update the placeholder cells with required values.
	 * 
	 * @param wb
	 * @param exportMap
	 * @param placeHolderData - is a Map that contains Placeholder label as the key
	 *                        and [Placeholder value, placeholder cell position] as
	 *                        the list value.
	 */
	public void fillPlaceholders(Workbook wb, Map<String, Object> exportMap,
			Map<String, List<String>> placeHolderData) {

		for (int sheetIndex = 0; sheetIndex < wb.getNumberOfSheets(); sheetIndex++) {
			Sheet sheet = wb.getSheetAt(sheetIndex);
			String sheetName = sheet.getSheetName();
			// skipping template sheets only to read Data Sheet
			if (sheetName.equalsIgnoreCase(HEADER) || sheetName.equalsIgnoreCase(PLACE_HOLDER)
					|| sheetName.equalsIgnoreCase(FOOTER) || wb.isSheetHidden(sheetIndex)) {
				continue;
			}
			for (Map.Entry<String, List<String>> placeHolderMap : placeHolderData.entrySet()) {
				// fetching cell reference/position since index 1 will hold place holder
				// position
				List<String> placeHolderValues = placeHolderMap.getValue();
				String placeholderLabel = placeHolderMap.getKey();
				String rsSheet = "header";
				String targetCellRef = placeHolderValues.get(1);
				if (null != targetCellRef && targetCellRef.contains("!")) {
					String[] result = targetCellRef.split("!");
					rsSheet = result[0];
					targetCellRef = result[1];
					if (sheetName.equalsIgnoreCase(rsSheet) || rsSheet.contains("Sheet")) {
						// resolve the sheets with the target cells to place in it
						fillTargetCells(targetCellRef, placeHolderMap, sheet, wb.getSheet(rsSheet));
					}
				}
			}
		}
	}

	/**
	 * This method will Fill target cells based on the target sheet and target cell
	 * ref
	 * 
	 * @param workBook
	 */
	public void fillTargetCells(String targetCellRef, Entry<String, List<String>> placeHolderMap, Sheet targetSheet,
			Sheet templateSheet) {
		List<String> placeHolderValues = placeHolderMap.getValue();
		String placeholderLabel = placeHolderMap.getKey();
		String placeholderValue = placeHolderValues.get(0);
		String rowValueType = "";
		if (null != placeHolderValues.get(2)) {
			rowValueType = placeHolderValues.get(2);
		}
		CellReference cellRef = new CellReference(targetCellRef);
		int rowIndex = cellRef.getRow();
		int colIndex = cellRef.getCol();

		// identifying the required row in the target sheet
		Row row = targetSheet.getRow(rowIndex);
		// Identifying the required row in the template sheet
		Row headerTemplateRow = templateSheet.getRow(rowIndex);

		if (row == null) {
			// creating a new target row
			row = targetSheet.createRow(rowIndex);
		}
		if (headerTemplateRow == null) {
			headerTemplateRow = templateSheet.createRow(rowIndex);
		}

		// Identifying the required cell in the template sheet
		Cell headerTemplateCell = headerTemplateRow.getCell(colIndex);
		// identifying the required cell in the target sheet
		Cell cell = row.getCell(colIndex);
		if (cell == null) {
			// creating a new target cell
			cell = row.createCell(colIndex);
		}
		// retain the cell style provided in the header template
		if (headerTemplateCell != null) {
			CellStyle headCellStyle = getPreferredCellStyle(headerTemplateCell);
			cell.setCellStyle(headCellStyle);
		}
		// fetching place holder value since index 0 will hold the value
		String resolvedValue = resolvePlaceHolderValue(placeholderValue, rowValueType, placeholderLabel);
		cell.setCellValue(resolvedValue);
	}

	/**
	 * This method will remove the sheets from resulted export file after processing
	 * info
	 * 
	 * @param workBook
	 */
	public void removeSheet(Workbook workBook) {
		// removing the header sheet of the workbook during export
		if (workBook.getSheetIndex(HEADER) != -1) {
			workBook.removeSheetAt(workBook.getSheetIndex(HEADER));
		}
		// removing the footer sheet of the workbook during export
		if (workBook.getSheetIndex(FOOTER) != -1) {
			workBook.removeSheetAt(workBook.getSheetIndex(FOOTER));
		}
		// removing the placeholder sheet of the workbook during export
		if (workBook.getSheetIndex(PLACE_HOLDER) != -1) {
			workBook.removeSheetAt(workBook.getSheetIndex(PLACE_HOLDER));
		}
	}

	/**
	 * This method will resolve the place holder value parameters with dynamic
	 * filter values
	 * 
	 * @param placeHolderValue
	 * @param rowValueType
	 * @return
	 */
	private String resolvePlaceHolderValue(String placeHolderValue, String rowValueType, String placeholderLabel) {
		// the dynamic params with format <param> will be resolved
		String result = null;
		String databaseId = null;
		Pattern pattern = Pattern.compile("<[a-z_0-9]+>", Pattern.CASE_INSENSITIVE);
		Matcher matcher = pattern.matcher(placeHolderValue);
		Iterator<String> insightParamKeys = insight.getVarStore().getInsightParameterKeys().iterator();
		while (matcher.find()) {
			// fetching the value of parameter from ExportParamutility
			String paramName = matcher.group();
			paramName = paramName.replace("<", "");
			paramName = paramName.replace(">", "");
			// paramName now matches the insight parameter key format
			NounMetadata param = insight.getVarStore().get(VarStore.PARAM_STRUCT_PREFIX + paramName);
			if (param != null) {
				ParamStruct ps = (ParamStruct) param.getValue();
				// going to get just the first psd and get data from that
				result = ps.getDetailsList().get(0).getCurrentValue() + "";
				databaseId = ps.getDatabaseId();
			} else {
				// check for PREAPPLIED filters if param not there in paramterized store
				param = insight.getVarStore().get(VarStore.PARAM_STRUCT_PD_PREFIX + paramName);
				if (param != null) {
					ParamStruct ps = (ParamStruct) param.getValue();
					if (ps.isPreApplied()) {
						result = ps.getDetailsList().get(0).getCurrentValue() + "";
						databaseId = ps.getDatabaseId();
					}
				}
			}
			if (result != null) // && !result.isEmpty() - empty can be legit value
			{
				placeHolderValue = placeHolderValue.replace(matcher.group(), result);
			} else {
				placeHolderValue = placeHolderValue.replace(matcher.group(), "");
			}
		}
		// for getting data from Query mentioned in Template
		if (rowValueType.equalsIgnoreCase("Query") && databaseId != null) {
			placeHolderValue = (String) resolveQueryFromDB(placeHolderValue, placeholderLabel, databaseId);
		}
		return placeHolderValue;
	}

	/**
	 * This method will resolve the query string from excel to return value
	 * 
	 * @param queryToResolve
	 * @param placeholderLabel
	 * @param databaseId
	 * @return
	 */
	private Object resolveQueryFromDB(String queryToResolve, String placeholderLabel, String databaseId) {
		String resolvedVal = "";
		if (!SecurityEngineUtils.userCanViewEngine(this.insight.getUser(), databaseId)) {
			throw new IllegalArgumentException(
					"Database " + databaseId + " does not exist or user does not have access to database");
		}
		if (databaseId != null) {
			// triggering the query to get result set
			try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(Utility.getDatabase(databaseId),
					queryToResolve)) {
				while (wrapper.hasNext()) {
					Object[] values = wrapper.next().getValues();
					if (values[0] != null) {
						resolvedVal = values[0].toString();
					}
				}
			} catch (Exception e) {
				classLogger.error("Error executing the query to resolve placeholder {}", placeholderLabel, e);
			}
		}
		return resolvedVal;
	}

	/**
	 * This method will capture the place holder details from Pixel parameter place
	 * holder is a bookmark tagged to a cell with a name, default value and cell
	 * value. intent is to dynamically place the content
	 * 
	 * @return
	 */
	private Map<String, List<String>> getPlaceHolderDetails() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.PLACE_HOLDER_DATA.getKey());
		if (grs != null && !grs.isEmpty()) {
			List<Object> mapInput = grs.getValuesOfType(PixelDataType.MAP);
			if (mapInput != null && !mapInput.isEmpty()) {
				// return the updated place holder information as map with key as place holder
				// label and place holder value, cell position as value
				return (Map<String, List<String>>) mapInput.get(0);
			}
		}

		List<Object> mapInput = grs.getValuesOfType(PixelDataType.MAP);
		if (mapInput != null && !mapInput.isEmpty()) {
			// return the updated place holder information as map with key as place holder
			// label and place holder value, cell position as value
			return (Map<String, List<String>>) mapInput.get(0);
		}

		return null;
	}

	/**
	 * This method to get the preferred cell style for a cell
	 * 
	 * @param cell
	 * @return
	 */
	public CellStyle getPreferredCellStyle(Cell cell) {
		CellStyle cellStyle = cell.getCellStyle();
		if (cellStyle.getIndex() == 0) {
			cellStyle = cell.getRow().getRowStyle();
		}
		if (cellStyle == null) {
			cellStyle = cell.getSheet().getColumnStyle(cell.getColumnIndex());
		}
		if (cellStyle == null) {
			cellStyle = cell.getCellStyle();
		}
		return cellStyle;
	}

	/*
	 * It will add the parameters to excel file as new sheet
	 * 
	 * @param wb
	 * 
	 * @param insight
	 * 
	 * @param applyDefaultColor
	 * 
	 * @param exportMap-it stores all the export related properties
	 */
	public void makeParamSheet(Workbook wb, Insight insight, boolean applyDefaultColor, Map<String, Object> exportMap) {

		String PARAMETER_NAME = "Parameter Name";
		String OPERATOR = "Operator"; // Operator used in UI translated to English word
		String PARAMETER_VALUE = "Parameter Value(s)";
		int START_COLUMN_INDEX = 0;
		String AUDIT_SHEET_NAME = "Audit Parameters";
		int startRowIndex = 0;

		// creating a new Audit Parameters sheet applying the template
		Sheet paramSheet = getSheet((XSSFWorkbook) wb, AUDIT_SHEET_NAME);
		// fetching the start ROW_COUNT after applying the template
		Object startRow = exportMap.get(AUDIT_SHEET_NAME + "ROW_COUNT");
		if (startRow != null) {
			startRowIndex = ((Integer) startRow) + 1;
		}

		Row row = paramSheet.createRow(startRowIndex);

		// print all the headers
		Cell paramNameCellHeader = row.createCell(START_COLUMN_INDEX + 1);
		Cell operatorCellHeader = row.createCell(START_COLUMN_INDEX + 2);
		Cell paramValCellHeader = row.createCell(START_COLUMN_INDEX + 3);
		// applying style to the heading
		if (applyDefaultColor) {
			CellStyle cellHeaderStyle = getCellStyle(wb);
			paramNameCellHeader.setCellStyle(cellHeaderStyle);
			paramValCellHeader.setCellStyle(cellHeaderStyle);
			operatorCellHeader.setCellStyle(cellHeaderStyle);
		}
		// Header text being appended
		paramNameCellHeader.setCellValue(PARAMETER_NAME);
		operatorCellHeader.setCellValue(OPERATOR);
		paramValCellHeader.setCellValue(PARAMETER_VALUE);
		// fill the rows.
		List<String> insightParamKeys = insight.getVarStore().getInsightParameterKeys();
		List<String> preAppliedParamKeys = insight.getVarStore().getPreDefinedParametersKeys();
		// to make unique set of keys giving priority to insight paramkeys using Set
		Set<String> allParameters = new LinkedHashSet<>();
		allParameters.addAll(insightParamKeys);
		// add unique preApplied parameters to loop for Audit
		allParameters.addAll(preAppliedParamKeys);
		Iterator<String> parameterKeys = allParameters.iterator();
		CellStyle input = getCellStyle(wb);
		List<String> uniqueParamNames = new ArrayList<String>();

		int rowIndex = startRowIndex + 1;
		while (parameterKeys.hasNext()) {
			String paramName = parameterKeys.next();
			if (paramName != null) {
				// extracting parameter structure from meta data
				ParamStruct insightParamStruct = (ParamStruct) insight.getVarStore().get(paramName).getValue();
				// giving preference to Insight Params created by User to show in Audit page if
				// both(Insight and PreApplied) exists
				if (insightParamStruct.isPopulateInAudit()
						&& !uniqueParamNames.contains(insightParamStruct.getParamName())) {
					uniqueParamNames.add(insightParamStruct.getParamName());
					for (ParamStructDetails paramStructDetails : insightParamStruct.getDetailsList()) {
						row = paramSheet.createRow(rowIndex);
						// Friendly name given to param from UI
						String friendlyParamName = paramStructDetails.getColumnName();
						String paramValue = paramStructDetails.getCurrentValue() != null
								? paramStructDetails.getCurrentValue() + ""
								: null;
						String operator = paramStructDetails.getOperator();
						if (operator == null || operator.length() == 0) {
							operator = "=="; // forcing equals
						}

						// set the values
						Cell paramNameCell = row.createCell(START_COLUMN_INDEX + 1);
						paramNameCell.setCellValue(friendlyParamName);
						Cell paramOperatorCell = row.createCell(START_COLUMN_INDEX + 2);
						paramOperatorCell.setCellValue(IQueryFilter.getDisplayNameForComparator(operator));
						Cell paramValueCell = row.createCell(START_COLUMN_INDEX + 3);
						input = wb.createCellStyle();
						input.setDataFormat((short) 0);
						// Calling formatAndSetCellType() instead of just setting the string value in
						// the Cell.
						formatAndSetCellType(wb, input, paramValueCell, paramValue);

						// next row
						rowIndex++;
					}
				} else {
					continue;
				}
			}
		}
		// auto sizing the columns after adding all the values to it
		for (int colmnIndex = START_COLUMN_INDEX; colmnIndex < START_COLUMN_INDEX + 4; colmnIndex++) {
			paramSheet.autoSizeColumn(colmnIndex);
		}
		// storing the ROW_COUNT,COLUMN_COUNT information in map for appending footer
		exportMap.put(paramSheet.getSheetName() + "ROW_COUNT", rowIndex);
		exportMap.put(paramSheet.getSheetName() + "COLUMN_COUNT", START_COLUMN_INDEX + 4);

	}

	// default color and font to the audit sheet headers
	private CellStyle getCellStyle(Workbook wb) {
		if (styleHash.containsKey("PARAM")) {
			return styleHash.get("PARAM");
		} else {
			// create a CellStyle with the font
			CellStyle headerCellStyle = wb.createCellStyle();
			XSSFFont font = (XSSFFont) wb.createFont();
			XSSFColor fontColor = new XSSFColor();
			fontColor.setARGBHex("ffffff");
			font.setColor(fontColor);
			headerCellStyle.setFont(font);
			// Cell Background color
			XSSFColor color = new XSSFColor();
			color.setARGBHex("00a8c1");
			((XSSFCellStyle) headerCellStyle).setFillForegroundColor(color);
			headerCellStyle.setFillPattern(FillPatternType.SOLID_FOREGROUND);
			styleHash.put("PARAM", headerCellStyle);
			return headerCellStyle;
		}
	}

}
