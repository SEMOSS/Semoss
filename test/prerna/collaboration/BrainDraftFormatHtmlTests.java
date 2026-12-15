package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class BrainDraftFormatHtmlTests {

	@Test
	void keepsTableColorsAndSpans() {
		String out = BrainDraftFormat.safeHtml("<table style=\"width:100%\"><tr><th style=\"background-color:#b4d79b\">Questions</th>"
				+ "<th>Answer</th></tr><tr><td colspan=\"2\" style=\"background-color:#b4d79b\"><b>Section 1</b></td></tr></table>");
		assertTrue(out.contains("background-color:#b4d79b"));
		assertTrue(out.contains("colspan=\"2\""));
		assertTrue(out.contains("<b>Section 1</b>"));
		assertTrue(out.contains("width:100%"));
	}

	@Test
	void givesBorderlessTablesBordersAndLeavesOptedOutOnesAlone() {
		String plain = BrainDraftFormat.safeHtml("<table><tr><td>a</td></tr></table>");
		assertTrue(plain.contains("border: 1px solid #000"));
		assertTrue(plain.contains("border-collapse: collapse"));
		String layout = BrainDraftFormat.safeHtml("<table border=\"0\"><tr><td>a</td></tr></table>");
		assertFalse(layout.contains("1px solid"));
	}

	@Test
	void dropsWhatCanRunOrFetch() {
		String out = BrainDraftFormat.safeHtml("<p onclick=\"x()\" style=\"color:red;background:url(http://t/p.png)\">hi</p>"
				+ "<script>alert(1)</script><img src=\"http://t/p.png\"><a href=\"javascript:x()\">l</a>"
				+ "<style>p{}</style><iframe src=\"http://t\"></iframe>");
		assertTrue(out.contains("color:red"));
		assertFalse(out.contains("url("));
		assertFalse(out.contains("onclick"));
		assertFalse(out.toLowerCase().contains("<script"));
		assertFalse(out.contains("<img"));
		assertFalse(out.contains("javascript:"));
		assertFalse(out.toLowerCase().contains("<iframe"));
	}

	@Test
	void keepsTheSignatureMarker() {
		assertTrue(BrainDraftFormat.safeHtml("<div id=\"Signature\">sig</div>").contains("id=\"Signature\""));
	}
}
