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

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.poi.sl.usermodel.PictureData.PictureType;
import org.apache.poi.xddf.usermodel.chart.AxisPosition;
import org.apache.poi.xddf.usermodel.chart.ChartTypes;
import org.apache.poi.xddf.usermodel.chart.XDDFChartData;
import org.apache.poi.xddf.usermodel.chart.XDDFDataSourcesFactory;
import org.apache.poi.xslf.usermodel.XMLSlideShow;
import org.apache.poi.xslf.usermodel.XSLFChart;
import org.apache.poi.xslf.usermodel.XSLFGraphicFrame;
import org.apache.poi.xslf.usermodel.XSLFPictureData;
import org.apache.poi.xslf.usermodel.XSLFPictureShape;
import org.apache.poi.xslf.usermodel.XSLFShape;
import org.apache.poi.xslf.usermodel.XSLFSlide;
import org.apache.poi.xslf.usermodel.XSLFTextBox;
import org.apache.poi.xslf.usermodel.XSLFTextShape;
import org.openxmlformats.schemas.presentationml.x2006.main.CTPicture;
import org.openxmlformats.schemas.presentationml.x2006.main.CTShape;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.awt.geom.Rectangle2D;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.om.Insight;
import prerna.om.InsightFile;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Utility;

/**
 * Unit tests for TemplatePPTXReactor.
 *
 * These tests exercise the pure-logic methods directly (no Semoss runtime,
 * no Insight, no security layer). Each test constructs real Apache POI objects
 * in-memory and verifies the transformation.
 */
class TemplatePPTXReactorTest {

    private TemplatePPTXReactor reactor;

    @BeforeEach
    void setUp() {
        reactor = new TemplatePPTXReactor();
    }

    // =========================================================================
    // getReactorDefinition
    // =========================================================================

    @Test
    void getReactorDefinition_describesItsThreeKeys() {
        ReactorDefinition definition = reactor.getReactorDefinition();

        assertTrue(definition.getProblems().isEmpty(), definition.getProblems().toString());
        assertNotNull(definition.getDescription());
        assertEquals(3, definition.getKeys().size());
        assertEquals(Boolean.TRUE, definition.getKey(ReactorKeysEnum.TEMPLATE_FILE.getKey()).getRequired());
        assertEquals(Boolean.TRUE, definition.getKey(TemplatePPTXReactor.PAYLOAD_KEY).getRequired());
        // a caller cannot choose where on the server the deck is written
        assertNull(definition.getKey(ReactorKeysEnum.FILE_PATH.getKey()));
    }

    // =========================================================================
    // parsePayload
    // =========================================================================

    @Test
    void parsePayload_validJson_returnsAllKeys() {
        String json = "{"
                + "\"slide_title\": {\"type\": \"text\", \"value\": \"Hello\"},"
                + "\"company_logo\": {\"type\": \"image\", \"path\": \"/tmp/logo.png\"}"
                + "}";
        Map<String, JsonObject> result = reactor.parsePayload(json);
        assertEquals(2, result.size());
        assertTrue(result.containsKey("slide_title"));
        assertTrue(result.containsKey("company_logo"));
        assertEquals("text", result.get("slide_title").get("type").getAsString());
        assertEquals("Hello", result.get("slide_title").get("value").getAsString());
    }

    @Test
    void parsePayload_emptyString_throwsIllegalArgument() {
        assertThrows(IllegalArgumentException.class, () -> reactor.parsePayload(""));
    }

    @Test
    void parsePayload_nullInput_throwsIllegalArgument() {
        assertThrows(IllegalArgumentException.class, () -> reactor.parsePayload(null));
    }

    @Test
    void parsePayload_blankString_throwsIllegalArgument() {
        assertThrows(IllegalArgumentException.class, () -> reactor.parsePayload("   "));
    }

    @Test
    void parsePayload_emptyObject_returnsEmptyMap() {
        Map<String, JsonObject> result = reactor.parsePayload("{}");
        assertTrue(result.isEmpty());
    }

    @Test
    void parsePayload_preservesInsertionOrder() {
        String json = "{\"c\":{\"type\":\"text\",\"value\":\"C\"},\"a\":{\"type\":\"text\",\"value\":\"A\"},\"b\":{\"type\":\"text\",\"value\":\"B\"}}";
        Map<String, JsonObject> result = reactor.parsePayload(json);
        String[] keys = result.keySet().toArray(new String[0]);
        assertArrayEquals(new String[] { "c", "a", "b" }, keys);
    }

    // =========================================================================
    // detectPictureType
    // =========================================================================

    @Test
    void detectPictureType_png() {
        assertEquals(PictureType.PNG, reactor.detectPictureType("logo.png"));
    }

    @Test
    void detectPictureType_jpg() {
        assertEquals(PictureType.JPEG, reactor.detectPictureType("photo.jpg"));
    }

    @Test
    void detectPictureType_jpeg() {
        assertEquals(PictureType.JPEG, reactor.detectPictureType("photo.JPEG"));
    }

    @Test
    void detectPictureType_gif() {
        assertEquals(PictureType.GIF, reactor.detectPictureType("anim.gif"));
    }

    @Test
    void detectPictureType_emf() {
        assertEquals(PictureType.EMF, reactor.detectPictureType("vector.emf"));
    }

    @Test
    void detectPictureType_wmf() {
        assertEquals(PictureType.WMF, reactor.detectPictureType("vector.wmf"));
    }

    @Test
    void detectPictureType_svg() {
        assertEquals(PictureType.SVG, reactor.detectPictureType("icon.svg"));
    }

    @Test
    void detectPictureType_unknownExtension_defaultsPng() {
        assertEquals(PictureType.PNG, reactor.detectPictureType("file.tiff"));
    }

    @Test
    void detectPictureType_uppercasePng() {
        assertEquals(PictureType.PNG, reactor.detectPictureType("/some/path/IMAGE.PNG"));
    }

    // =========================================================================
    // replaceText
    // =========================================================================

    @Test
    void replaceText_singleRunSetsValue() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 200, 50));
            // Use POI's setText to establish content properly
            box.setText("OLD TEXT");

            reactor.replaceText(box, "NEW TEXT");

            assertEquals("NEW TEXT", box.getText());
        }
    }

    @Test
    void replaceText_multipleRunsCollapsedToOne() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 200, 50));
            // Build multiple runs directly on the XML bean (same as real PPTX content)
            org.openxmlformats.schemas.drawingml.x2006.main.CTTextBody txBody = box.getTextBody().getXmlObject();
            org.openxmlformats.schemas.drawingml.x2006.main.CTTextParagraph ctPara = txBody.getPArray(0);
            ctPara.addNewR().setT("Part1");
            ctPara.addNewR().setT("Part2");
            ctPara.addNewR().setT("Part3");

            reactor.replaceText(box, "REPLACED");

            assertEquals("REPLACED", box.getText());
            // Only one paragraph and one run survive
            assertEquals(1, txBody.sizeOfPArray());
            assertEquals(1, txBody.getPArray(0).sizeOfRArray());
        }
    }

    @Test
    void replaceText_multipleParagraphsCollapsedToOne() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 200, 100));
            // Build multiple paragraphs directly on the XML bean
            org.openxmlformats.schemas.drawingml.x2006.main.CTTextBody txBody = box.getTextBody().getXmlObject();
            txBody.getPArray(0).addNewR().setT("Line 1");
            txBody.addNewP().addNewR().setT("Line 2");
            txBody.addNewP().addNewR().setT("Line 3");

            reactor.replaceText(box, "SINGLE LINE");

            assertEquals("SINGLE LINE", box.getText());
            assertEquals(1, txBody.sizeOfPArray());
        }
    }

    @Test
    void replaceText_emptyShapeSetsText() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 200, 50));

            reactor.replaceText(box, "INJECTED");

            assertEquals("INJECTED", box.getText());
        }
    }

    // =========================================================================
    // applyReplacements - a replacement that cannot be applied fails the call
    // =========================================================================

    @Test
    void applyReplacements_unmatchedPayloadKey_throwsNamingTheKey() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            ppt.createSlide(); // slide with no named shapes
            String json = "{\"nonexistent_shape\": {\"type\": \"text\", \"value\": \"X\"}}";
            Map<String, JsonObject> replacements = reactor.parsePayload(json);

            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> reactor.applyReplacements(ppt, replacements));

            assertTrue(e.getMessage().contains("nonexistent_shape"), e.getMessage());
        }
    }

    @Test
    void applyReplacements_textReplacement_endToEnd(@TempDir File tempDir) throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();

            // Create a named text box
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 300, 60));
            ((CTShape) box.getXmlObject()).getNvSpPr().getCNvPr().setName("slide_title");
            box.setText("PLACEHOLDER");

            String json = "{\"slide_title\": {\"type\": \"text\", \"value\": \"Q3 Results\"}}";
            reactor.applyReplacements(ppt, reactor.parsePayload(json));

            // Verify the text was replaced
            boolean found = false;
            for (XSLFShape shape : slide.getShapes()) {
                if ("slide_title".equals(shape.getShapeName()) && shape instanceof XSLFTextShape) {
                    assertEquals("Q3 Results", ((XSLFTextShape) shape).getText());
                    found = true;
                }
            }
            assertTrue(found, "slide_title shape should have been found and updated");

            // Also verify the file round-trips without error
            File out = new File(tempDir, "test_output.pptx");
            try (FileOutputStream fos = new FileOutputStream(out)) {
                ppt.write(fos);
            }
            assertTrue(out.exists());
            assertTrue(out.length() > 0);
        }
    }

    @Test
    void applyReplacements_unknownType_throwsAndLeavesTheShape() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 100, 50));
            ((CTShape) box.getXmlObject()).getNvSpPr().getCNvPr().setName("my_shape");
            box.setText("original");

            String json = "{\"my_shape\": {\"type\": \"unknown_type\", \"value\": \"X\"}}";
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> reactor.applyReplacements(ppt, reactor.parsePayload(json)));

            // the failure names the shape, and it is not also reported as missing
            assertTrue(e.getMessage().contains("my_shape"), e.getMessage());
            assertTrue(e.getMessage().contains("1 shape(s)"), e.getMessage());
            assertEquals("original", box.getText());
        }
    }

    @Test
    void applyReplacements_textWithoutValue_throwsNamingTheMissingField() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFTextBox box = ppt.createSlide().createTextBox();
            ((CTShape) box.getXmlObject()).getNvSpPr().getCNvPr().setName("title");

            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> reactor.applyReplacements(ppt, reactor.parsePayload("{\"title\":{\"type\":\"text\"}}")));

            assertTrue(e.getMessage().contains("'value' is required"), e.getMessage());
        }
    }

    @Test
    void applyReplacements_emptyPayload_doesNotModifySlides() throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFSlide slide = ppt.createSlide();
            XSLFTextBox box = slide.createTextBox();
            box.setAnchor(new Rectangle2D.Double(0, 0, 100, 50));
            ((CTShape) box.getXmlObject()).getNvSpPr().getCNvPr().setName("title");
            box.setText("unchanged");

            reactor.applyReplacements(ppt, reactor.parsePayload("{}"));

            assertEquals("unchanged", box.getText());
        }
    }

    // =========================================================================
    // replaceImage - only files in the insight folder or the project assets
    // =========================================================================

    private static final byte[] PNG = Base64.getDecoder().decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==");

    @Test
    void replaceImage_fileInInsightFolder_isEmbedded(@TempDir Path tempDir) throws IOException {
        // any bytes will do: the reactor stores the file as it is
        byte[] logo = Arrays.copyOf(PNG, PNG.length + 1);
        Files.write(tempDir.resolve("logo.png"), logo);

        ByteArrayOutputStream generated = new ByteArrayOutputStream();
        try (XMLSlideShow ppt = deckWithPicture("logo")) {
            applyWithInsightFolder(tempDir, ppt, "{\"logo\":{\"type\":\"image\",\"path\":\"logo.png\"}}");
            ppt.write(generated);
        }

        // read the generated deck back: the shape itself has to point at the new image
        try (XMLSlideShow ppt = new XMLSlideShow(new ByteArrayInputStream(generated.toByteArray()))) {
            XSLFPictureShape picture = (XSLFPictureShape) ppt.getSlides().get(0).getShapes().get(0);
            assertArrayEquals(logo, picture.getPictureData().getData());
        }
    }

    @Test
    void replaceImage_fileOutsideTheInsightFolder_isRefused(@TempDir Path tempDir) throws IOException {
        Path insightFolder = Files.createDirectories(tempDir.resolve("insight"));
        byte[] secret = "db.password=secret".getBytes(StandardCharsets.UTF_8);
        Path outside = Files.write(tempDir.resolve("server.properties"), secret);

        try (XMLSlideShow ppt = deckWithPicture("logo")) {
            for (String path : new String[] { outside.toString(), "../server.properties" }) {
                String payload = "{\"logo\":{\"type\":\"image\",\"path\":" + new Gson().toJson(path) + "}}";

                IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> applyWithInsightFolder(insightFolder, ppt, payload), path);

                assertTrue(e.getMessage().contains("Image not found"), e.getMessage());
            }
            // the file's bytes never reach the deck the caller downloads
            for (XSLFPictureData data : ppt.getPictureData()) {
                assertFalse(Arrays.equals(secret, data.getData()));
            }
        }
    }

    private XMLSlideShow deckWithPicture(String shapeName) {
        XMLSlideShow ppt = new XMLSlideShow();
        XSLFPictureShape picture = ppt.createSlide().createPicture(ppt.addPicture(PNG, PictureType.PNG));
        ((CTPicture) picture.getXmlObject()).getNvPicPr().getCNvPr().setName(shapeName);
        return ppt;
    }

    private void applyWithInsightFolder(Path insightFolder, XMLSlideShow ppt, String payload) {
        Insight insight = mock(Insight.class);
        when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
        reactor.setInsight(insight);
        try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
            utility.when(() -> Utility.normalizePath(anyString()))
                    .thenAnswer(invocation -> invocation.getArgument(0));
            reactor.applyReplacements(ppt, reactor.parsePayload(payload));
        }
    }

    // =========================================================================
    // replaceChart
    // =========================================================================

    @Test
    void replaceChart_replacesDataAndSeriesNames() throws IOException {
        ByteArrayOutputStream template = new ByteArrayOutputStream();
        try (XMLSlideShow ppt = new XMLSlideShow()) {
            XSLFChart chart = ppt.createChart();
            ppt.createSlide().addChart(chart, new Rectangle2D.Double(100000, 100000, 5000000, 3000000));
            XDDFChartData data = chart.createData(ChartTypes.BAR, chart.createCategoryAxis(AxisPosition.BOTTOM),
                    chart.createValueAxis(AxisPosition.LEFT));
            data.addSeries(XDDFDataSourcesFactory.fromArray(new String[] { "A", "B" }),
                    XDDFDataSourcesFactory.fromArray(new Double[] { 1.0, 2.0 })).setTitle("Template series", null);
            chart.plot(data);
            ppt.write(template);
        }

        // read back, as the reactor works on a deck opened from a file
        try (XMLSlideShow ppt = new XMLSlideShow(new ByteArrayInputStream(template.toByteArray()))) {
            XSLFGraphicFrame frame = (XSLFGraphicFrame) ppt.getSlides().get(0).getShapes().get(0);
            JsonObject op = JsonParser.parseString("{\"type\":\"chart\",\"categories\":[\"Q1\",\"Q2\",\"Q3\"],"
                    + "\"series\":[{\"name\":\"Revenue\",\"values\":[10,20,30]},"
                    + "{\"name\":\"Cost\",\"values\":[4,5,6]}]}").getAsJsonObject();

            reactor.replaceChart(frame, op);

            XDDFChartData data = frame.getChart().getChartSeries().get(0);
            assertEquals(2, data.getSeriesCount());
            String xml = frame.getChart().getCTChart().xmlText();
            assertTrue(xml.contains("Q3"), "categories are replaced");
            assertTrue(xml.contains("<c:v>30"), "values are replaced");
            // the legend follows the payload, for the replaced series and the added one
            assertTrue(xml.contains("Revenue") && xml.contains("Cost"), "series are named from the payload");
            assertFalse(xml.contains("Template series"), "the template's series name is gone");
        }
    }

    // =========================================================================
    // resolveInputFile
    // =========================================================================
    @Test
    void resolveInputFile_insightRelativePath_returnsFileInInsightFolder(@TempDir Path tempDir)
            throws IOException {
        java.nio.file.Files.createFile(tempDir.resolve("template.pptx"));

        File resolved = resolveWithInsightFolder(tempDir, "template.pptx");

        assertEquals(new File(tempDir.toFile(), "template.pptx"), resolved);
    }

    @Test
    void resolveInputFile_insightRelativeSubfolder_returnsFileInInsightFolder(@TempDir Path tempDir)
            throws IOException {
        java.nio.file.Files.createDirectories(tempDir.resolve("assets"));
        java.nio.file.Files.createFile(tempDir.resolve("assets").resolve("template.pptx"));

        File resolved = resolveWithInsightFolder(tempDir, "assets/template.pptx");

        assertEquals(new File(tempDir.toFile(), "assets/template.pptx"), resolved);
    }

    @Test
    void resolveInputFile_notInInsightFolder_returnsFileFromProjectAssetsFolder(@TempDir Path tempDir)
            throws IOException {
        Path insightFolder = java.nio.file.Files.createDirectories(tempDir.resolve("insight"));
        Path assetsFolder = java.nio.file.Files.createDirectories(tempDir.resolve("assets"));
        java.nio.file.Files.createFile(assetsFolder.resolve("template.pptx"));

        File resolved = resolveWithProjectAssets(insightFolder, assetsFolder, "template.pptx");

        assertEquals(new File(assetsFolder.toFile(), "template.pptx"), resolved);
    }

    @Test
    void resolveInputFile_absolutePath_isNotUsed(@TempDir Path tempDir) throws IOException {
        Path insightFolder = java.nio.file.Files.createDirectories(tempDir.resolve("insight"));
        Path assetsFolder = java.nio.file.Files.createDirectories(tempDir.resolve("assets"));
        Path template = java.nio.file.Files.createFile(tempDir.resolve("template.pptx"));

        assertThrows(IllegalArgumentException.class,
                () -> resolveWithProjectAssets(insightFolder, assetsFolder, template.toString()));
    }

    @Test
    void resolveInputFile_parentTraversalOutOfAssetsFolder_throws(@TempDir Path tempDir) throws IOException {
        Path insightFolder = java.nio.file.Files.createDirectories(tempDir.resolve("insight"));
        Path assetsFolder = java.nio.file.Files.createDirectories(tempDir.resolve("assets"));
        java.nio.file.Files.createFile(tempDir.resolve("secret.pptx"));

        assertThrows(IllegalArgumentException.class,
                () -> resolveWithProjectAssets(insightFolder, assetsFolder, "../secret.pptx"));
    }

    @Test
    void resolveInputFile_missingRelativePath_throwsWithSearchedLocations(@TempDir Path tempDir) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> resolveWithInsightFolder(tempDir, "missing.pptx"));

        assertTrue(e.getMessage().contains("Template file not found"));
        assertTrue(e.getMessage().contains(new File(tempDir.toFile(), "missing.pptx").getAbsolutePath()));
    }

    @Test
    void resolveInputFile_normalizesRawValueBeforeLookup(@TempDir Path tempDir) throws IOException {
        java.nio.file.Files.createFile(tempDir.resolve("template.pptx"));
        Insight insight = mock(Insight.class);
        when(insight.getInsightFolder()).thenReturn(tempDir.toString());
        reactor.setInsight(insight);

        try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
            utility.when(() -> Utility.normalizePath("raw\\template.pptx")).thenReturn("template.pptx");

            File resolved = reactor.resolveInputFile("raw\\template.pptx", "Template file");

            assertEquals(new File(tempDir.toFile(), "template.pptx"), resolved);
            utility.verify(() -> Utility.normalizePath("raw\\template.pptx"));
        }
    }

    @Test
    void resolveInputFile_viewOnlyUser_readsOnlyThePublicAssetsFolder(@TempDir Path tempDir) throws IOException {
        Path insightFolder = Files.createDirectories(tempDir.resolve("insight"));
        Path assetsFolder = Files.createDirectories(tempDir.resolve("assets"));
        Path publicFolder = Files.createDirectories(assetsFolder.resolve("public"));
        Files.createFile(assetsFolder.resolve("private.pptx"));
        Files.createFile(publicFolder.resolve("shared.pptx"));

        assertEquals(new File(publicFolder.toFile(), "shared.pptx"),
                resolveWithProjectAssets(insightFolder, assetsFolder, "public/shared.pptx", false, true));
        for (String outsidePublic : new String[] { "private.pptx", "public/../private.pptx" }) {
            assertThrows(IllegalArgumentException.class,
                    () -> resolveWithProjectAssets(insightFolder, assetsFolder, outsidePublic, false, true),
                    outsidePublic);
        }
    }

    @Test
    void resolveInputFile_userWithoutProjectAccess_doesNotReadProjectAssets(@TempDir Path tempDir)
            throws IOException {
        Path insightFolder = Files.createDirectories(tempDir.resolve("insight"));
        Path assetsFolder = Files.createDirectories(tempDir.resolve("assets"));
        Files.createDirectories(assetsFolder.resolve("public"));
        Files.createFile(assetsFolder.resolve("public").resolve("shared.pptx"));

        assertThrows(IllegalArgumentException.class,
                () -> resolveWithProjectAssets(insightFolder, assetsFolder, "public/shared.pptx", false, false));
    }

    private File resolveWithProjectAssets(Path insightFolder, Path assetsFolder, String rawValue) {
        return resolveWithProjectAssets(insightFolder, assetsFolder, rawValue, true, true);
    }

    private File resolveWithProjectAssets(Path insightFolder, Path assetsFolder, String rawValue, boolean canEdit,
            boolean canView) {
        User user = mock(User.class);
        Insight insight = mock(Insight.class);
        when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
        when(insight.getProjectId()).thenReturn("project-id");
        when(insight.getUser()).thenReturn(user);
        reactor.setInsight(insight);
        try (MockedStatic<Utility> utility = mockStatic(Utility.class);
                MockedStatic<AssetUtility> assets = mockStatic(AssetUtility.class);
                MockedStatic<SecurityProjectUtils> security = mockStatic(SecurityProjectUtils.class)) {
            utility.when(() -> Utility.normalizePath(anyString()))
                    .thenAnswer(invocation -> invocation.getArgument(0));
            assets.when(() -> AssetUtility.getProjectAssetsFolder("project-id"))
                    .thenReturn(assetsFolder.toString());
            security.when(() -> SecurityProjectUtils.userCanEditProject(user, "project-id")).thenReturn(canEdit);
            security.when(() -> SecurityProjectUtils.userCanViewProject(user, "project-id")).thenReturn(canView);
            return reactor.resolveInputFile(rawValue, "Template file");
        }
    }

    private File resolveWithInsightFolder(Path insightFolder, String rawValue) {
        Insight insight = mock(Insight.class);
        when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
        reactor.setInsight(insight);
        try (MockedStatic<Utility> utility = mockStatic(Utility.class)) {
            utility.when(() -> Utility.normalizePath(anyString()))
                    .thenAnswer(invocation -> invocation.getArgument(0));
            return reactor.resolveInputFile(rawValue, "Template file");
        }
    }

    // =========================================================================
    // execute — SEMOSS runtime and Insight export registration
    // =========================================================================

    @Test
    void execute_registersGeneratedFileInInsightFolder(@TempDir Path tempDir) throws Exception {
        User user = mock(User.class);
        Insight insight = mock(Insight.class);
        when(insight.getUser()).thenReturn(user);
        when(insight.getInsightFolder()).thenReturn(tempDir.toString());
        TemplatePPTXReactor reactor = reactorForExecute(
                insight, createTemplate(tempDir.resolve("template.pptx")), null);

        try (MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
                MockedStatic<Utility> utility = mockStatic(Utility.class)) {
            security.when(AbstractSecurityUtils::adminSetExporter).thenReturn(false);
            stubUtility(utility, user);

            NounMetadata result = reactor.execute();

            assertSuccessfulExport(result, insight, tempDir, true);
        }
    }

    @Test
    void execute_ignoresAnOutputFolderFromTheCaller(@TempDir Path tempDir) throws Exception {
        Path insightFolder = tempDir.resolve("insight");
        Path outputFolder = tempDir.resolve("exports");
        java.nio.file.Files.createDirectories(insightFolder);
        java.nio.file.Files.createDirectories(outputFolder);

        User user = mock(User.class);
        Insight insight = mock(Insight.class);
        when(insight.getUser()).thenReturn(user);
        when(insight.getInsightFolder()).thenReturn(insightFolder.toString());
        TemplatePPTXReactor reactor = reactorForExecute(
                insight, createTemplate(insightFolder.resolve("template.pptx")), outputFolder);

        try (MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
                MockedStatic<Utility> utility = mockStatic(Utility.class)) {
            security.when(AbstractSecurityUtils::adminSetExporter).thenReturn(false);
            stubUtility(utility, user);

            NounMetadata result = reactor.execute();

            // the deck always lands in the insight folder, never where a caller says
            assertSuccessfulExport(result, insight, insightFolder, true);
            try (Stream<Path> written = Files.list(outputFolder)) {
                assertEquals(0, written.count());
            }
        }
    }

    @Test
    void execute_rejectsNonExporterWhenExportIsRestricted(@TempDir Path tempDir) {
        User user = mock(User.class);
        Insight insight = mock(Insight.class);
        when(insight.getUser()).thenReturn(user);
        TemplatePPTXReactor reactor = reactorForExecute(
                insight, tempDir.resolve("missing-template.pptx"), null);

        try (MockedStatic<AbstractSecurityUtils> security = mockStatic(AbstractSecurityUtils.class);
                MockedStatic<SecurityQueryUtils> securityQueries = mockStatic(SecurityQueryUtils.class)) {
            security.when(AbstractSecurityUtils::adminSetExporter).thenReturn(true);
            securityQueries.when(() -> SecurityQueryUtils.userIsExporter(user)).thenReturn(false);

            assertThrows(SemossPixelException.class, reactor::execute);
            verify(insight, never()).addExportFile(anyString(), any(InsightFile.class));
        }
    }

    private TemplatePPTXReactor reactorForExecute(Insight insight, Path template, Path outputFolder) {
        NounStore store = new NounStore("template-pptx-execute-test");
        store.makeGenRowStruct(ReactorKeysEnum.TEMPLATE_FILE.getKey())
                .add(template.getFileName().toString(), PixelDataType.CONST_STRING);
        store.makeGenRowStruct(TemplatePPTXReactor.PAYLOAD_KEY)
                .add("{\"slide_title\":{\"type\":\"text\",\"value\":\"Generated title\"}}",
                        PixelDataType.CONST_STRING);
        if (outputFolder != null) {
            store.makeGenRowStruct(ReactorKeysEnum.FILE_PATH.getKey())
                    .add(outputFolder.toString(), PixelDataType.CONST_STRING);
        }

        TemplatePPTXReactor executeReactor = new TemplatePPTXReactor();
        executeReactor.setInsight(insight);
        executeReactor.setNounStore(store);
        return executeReactor;
    }

    private Path createTemplate(Path templatePath) throws IOException {
        try (XMLSlideShow ppt = new XMLSlideShow();
                FileOutputStream outputStream = new FileOutputStream(templatePath.toFile())) {
            XSLFTextBox title = ppt.createSlide().createTextBox();
            title.setAnchor(new Rectangle2D.Double(0, 0, 300, 60));
            ((CTShape) title.getXmlObject()).getNvSpPr().getCNvPr().setName("slide_title");
            title.setText("PLACEHOLDER");
            ppt.write(outputStream);
        }
        return templatePath;
    }

    private void stubUtility(MockedStatic<Utility> utility, User user) {
        utility.when(() -> Utility.normalizePath(anyString()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        utility.when(() -> Utility.getCurrentZonedDateTimeForUser(user))
                .thenReturn(ZonedDateTime.parse("2024-01-02T03:04:05Z"));
    }

    private void assertSuccessfulExport(NounMetadata result, Insight insight, Path expectedFolder,
            boolean deleteOnInsightClose) throws Exception {
        assertEquals(PixelDataType.CONST_STRING, result.getNounType());
        assertTrue(result.getOpType().contains(PixelOperationType.FILE_DOWNLOAD));

        String downloadKey = (String) result.getValue();
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<InsightFile> fileCaptor = ArgumentCaptor.forClass(InsightFile.class);
        verify(insight).addExportFile(keyCaptor.capture(), fileCaptor.capture());

        assertEquals(downloadKey, keyCaptor.getValue());
        InsightFile export = fileCaptor.getValue();
        assertEquals(downloadKey, export.getFileKey());
        assertEquals(deleteOnInsightClose, export.isDeleteOnInsightClose());

        Path outputPath = Path.of(export.getFilePath());
        assertEquals(expectedFolder, outputPath.getParent());
        assertTrue(java.nio.file.Files.isRegularFile(outputPath));
        try (FileInputStream inputStream = new FileInputStream(outputPath.toFile());
                XMLSlideShow exportedPpt = new XMLSlideShow(inputStream)) {
            XSLFTextShape title = (XSLFTextShape) exportedPpt.getSlides().get(0).getShapes().get(0);
            assertEquals("Generated title", title.getText());
        }
    }
}
