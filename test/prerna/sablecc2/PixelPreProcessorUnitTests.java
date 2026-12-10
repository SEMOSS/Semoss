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
package prerna.sablecc2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import prerna.om.Insight;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

public class PixelPreProcessorUnitTests {

	private final List<String> encodingList = new ArrayList<>();
	private final Map<String, String> encodedTextToOriginal = new HashMap<>();

	private String preProcess(String pixel) {
		return PixelPreProcessor.preProcessPixel(pixel, this.encodingList, this.encodedTextToOriginal);
	}

	////////////////////////////////////////////////////////////////////////////////
	// blocks in quoted values
	////////////////////////////////////////////////////////////////////////////////

	@Test
	void preProcessPixel_encodesAValueThatIsOneBlock() {
		String processed = preProcess("Py(\"<encode>print(\"a; b\")</encode>\");");

		String encoded = Utility.encodeURIComponent("print(\"a; b\")");
		assertEquals("Py(\"" + encoded + "\");", processed);
		assertEquals(List.of(encoded), this.encodingList);
		assertEquals("<encode>print(\"a; b\")</encode>", this.encodedTextToOriginal.get(encoded));
	}

	@Test
	void preProcessPixel_encodesEachValueOnItsOwn() {
		String processed = preProcess("Foo(a=[\"<encode>x \"1\"</encode>\"], b=[\"<encode>y; 2</encode>\"]);");

		String first = Utility.encodeURIComponent("x \"1\"");
		String second = Utility.encodeURIComponent("y; 2");
		assertEquals("Foo(a=[\"" + first + "\"], b=[\"" + second + "\"]);", processed);
		assertEquals(List.of(first, second), this.encodingList);
	}

	@Test
	void preProcessPixel_readsAClosingTagInsideTheTextAsText() {
		String processed = preProcess("AskRoom(command=[\"<encode>what does </encode> do?</encode>\"]);");

		assertEquals("AskRoom(command=[\"" + Utility.encodeURIComponent("what does </encode> do?") + "\"]);",
				processed);
	}

	@Test
	void preProcessPixel_leavesATagInsidePlainTextAlone() {
		String pixel = "Foo(a=[\"wrap it in <encode> tags\"], b=[\"ends with </encode>\"]);";

		assertEquals(pixel, preProcess(pixel));
		assertTrue(this.encodedTextToOriginal.isEmpty());
	}

	@Test
	void preProcessPixel_keepsABlockNestedInsideABlock() {
		String step = "Query(\"<encode>select 1</encode>\")";
		String processed = preProcess("SaveStep(step=[\"<encode>" + step + "</encode>\"]);");

		assertEquals("SaveStep(step=[\"" + Utility.encodeURIComponent(step) + "\"]);", processed);
	}

	@Test
	void preProcessPixel_endsABlockWhoseTextOpensATagItNeverCloses() {
		String processed = preProcess("Foo(a=[\"<encode>use <encode> tags</encode>\"]);");

		assertEquals("Foo(a=[\"" + Utility.encodeURIComponent("use <encode> tags") + "\"]);", processed);
	}

	@Test
	void preProcessPixel_readsAValueThatStartsWithATagButNeverClosesAsText() {
		String pixel = "Foo(a=[\"<encode> starts this value\"]);";

		assertEquals(pixel, preProcess(pixel));
		assertTrue(this.encodedTextToOriginal.isEmpty());
	}

	@Test
	void preProcessPixel_endsAValueAtTheQuoteAfterAnEscapedBackslash() {
		// a is the text x\, so it ends at the quote after the two backslashes and
		// the tag in b is part of b's text
		String pixel = "Foo(a=[\"x\\\\\"], b=[\"note: <encode>\"]);";

		assertEquals(pixel, preProcess(pixel));
		assertTrue(this.encodedTextToOriginal.isEmpty());
	}

	@Test
	void preProcessPixel_encodesABlockInSingleQuotes() {
		String processed = preProcess("Foo(a=['<encode>it's</encode>']);");

		assertEquals("Foo(a=['" + Utility.encodeURIComponent("it's") + "']);", processed);
	}

	@Test
	void preProcessPixel_skipsQuotesInsideComments() {
		String processed = preProcess("/* don't */ Foo(a=[\"<encode>x y</encode>\"]);");

		assertEquals("/* don't */ Foo(a=[\"" + Utility.encodeURIComponent("x y") + "\"]);", processed);
	}

	////////////////////////////////////////////////////////////////////////////////
	// tag kinds
	////////////////////////////////////////////////////////////////////////////////

	@Test
	void preProcessPixel_encodesTheShortTag() {
		String processed = preProcess("Foo(a=[\"<e>a;b</e>\"]);");

		assertEquals("Foo(a=[\"" + Utility.encodeURIComponent("a;b") + "\"]);", processed);
	}

	@Test
	void preProcessPixel_keepsAnSEncodeBlockOutOfTheRecipeList() {
		String step = "Query(\"<encode>a b</encode>\")";
		String processed = preProcess("SaveInsight(recipe=[\"<sEncode>" + step + "</sEncode>\"]);");

		String encoded = Utility.encodeURIComponent(step);
		assertEquals("SaveInsight(recipe=[\"" + encoded + "\"]);", processed);
		assertEquals("<sEncode>" + step + "</sEncode>", this.encodedTextToOriginal.get(encoded));
		assertTrue(this.encodingList.isEmpty());
	}

	////////////////////////////////////////////////////////////////////////////////
	// blocks outside quoted values
	////////////////////////////////////////////////////////////////////////////////

	@Test
	void preProcessPixel_encodesABlockOutsideQuotes() {
		assertEquals("Foo(abc);", preProcess("Foo(<encode>abc</encode>);"));
		assertEquals("<encode>abc</encode>", this.encodedTextToOriginal.get("abc"));
	}

	@Test
	void preProcessPixel_throwsForABlockOutsideQuotesWithNoClosingTag() {
		assertThrows(SemossPixelException.class, () -> preProcess("Foo(<encode>abc);"));
	}

	////////////////////////////////////////////////////////////////////////////////
	// what a reactor receives
	////////////////////////////////////////////////////////////////////////////////

	@Test
	void runPixel_givesTheTextInsideAValueThatIsOneBlock() {
		// a value that is one whole block is read as a block on purpose: text a
		// user types as <encode>hi</encode>, which the frontend writes with
		// JSON.stringify as "<encode>hi</encode>", reaches the reactor as hi
		assertEquals("hi", resultOf("\"<encode>hi</encode>\";"));
		assertEquals("hi", resultOf("\"<e>hi</e>\";"));
		assertEquals("hi", resultOf("\"<sEncode>hi</sEncode>\";"));
		assertEquals("a b; <b>c</b>", resultOf("\"<encode>a b; <b>c</b></encode>\";"));
	}

	@Test
	void runPixel_givesABlocksTextAsWritten() {
		// escapes inside a block are not read, so the frontend's
		// JSON.stringify("<encode>say \"hi\"</encode>") reaches the reactor as
		// say \"hi\"
		assertEquals("say \\\"hi\\\"", resultOf("\"<encode>say \\\"hi\\\"</encode>\";"));
	}

	@Test
	void runPixel_givesAValueThatIsNotOneBlockAsWritten() {
		assertEquals("<div class=\"x\">hi</div>", resultOf("\"<div class=\\\"x\\\">hi</div>\";"));
		assertEquals("use <encode>hi</encode> here", resultOf("\"use <encode>hi</encode> here\";"));
		assertEquals("<config><e>a b</e></config>", resultOf("\"<config><e>a b</e></config>\";"));
		assertEquals("<encode>hi", resultOf("\"<encode>hi\";"));
	}

	@Test
	void runPixel_givesAValueWrittenByToPixelJsonAsItWas() {
		// toPixelJson writes a leading < as an escape, so a value code writes is
		// never read as a block
		assertEquals("<encode>hi</encode>", resultOf(PixelUtility.toPixelJson("<encode>hi</encode>") + ";"));
	}

	private static Object resultOf(String pixel) {
		List<NounMetadata> results = new Insight().runPixel(pixel).getResults();
		return results.get(results.size() - 1).getValue();
	}
}
