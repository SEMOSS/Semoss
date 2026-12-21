### Run from the py directory:
### python -m unittest vector_database.tests.test_text_splitting

import os
import tempfile
import unittest

import pandas as pd

from vector_database.utils.text_splitting import split_at_headings, split_text


class WordTokenizer:
    """Counts each word as one token."""

    def count_tokens(self, text):
        return len(text.split())


class TextSplittingTests(unittest.TestCase):

    def split(self, rows, strategy, chunk_size=50, source="report.docx"):
        """
        Splits the rows of a document.

        Args:
            rows: The divider and the text of each row.
            strategy: The chunking strategy.
            chunk_size: The most words in a chunk.
            source: The name of the document.

        Returns:
            The divider, the part and the text of each chunk.
        """
        with tempfile.TemporaryDirectory() as folder:
            file = os.path.join(folder, "extracted.csv")
            pd.DataFrame(
                [[source, "text", divider, 0, text] for divider, text in rows],
                columns=["Source", "Modality", "Divider", "Part", "Content"],
            ).to_csv(file, index=False)
            split_text(
                csv_file_location=file,
                cfg_tokenizer=WordTokenizer(),
                chunk_unit="tokens",
                chunk_size=chunk_size,
                chunk_overlap=0,
                chunking_strategy=strategy,
            )
            chunks = pd.read_csv(file)
        return list(zip(chunks["Divider"], chunks["Part"], chunks["Content"]))

    def test_all_splits_the_pages_together(self):
        rows = [(1, "one two three"), (2, "four five six")]

        for strategy in ("ALL", []):
            self.assertEqual(
                [("1, 2", 0, "one two three four five six")], self.split(rows, strategy)
            )

    def test_page_by_page_joins_the_rows_of_a_page(self):
        rows = [(1, "first paragraph"), (1, "second paragraph"), (2, "next page")]

        self.assertEqual(
            [(1, 0, "first paragraph second paragraph"), (2, 0, "next page")],
            self.split(rows, "PAGE_BY_PAGE"),
        )

    def test_page_by_page_cuts_a_long_page_to_size(self):
        rows = [(1, "a b c d"), (2, "e")]

        self.assertEqual(
            [(1, 0, "a b"), (1, 1, "c d"), (2, 0, "e")],
            self.split(rows, "PAGE_BY_PAGE", chunk_size=2),
        )

    def test_a_recording_is_split_at_its_timestamps(self):
        rows = [("0.0 - 2.5", "hello there"), ("2.5 - 5.0", "and goodbye")]

        for strategy in ("ALL", "PAGE_BY_PAGE", "MARKDOWN"):
            for source in ("call.mp3", "CALL.MP3"):
                chunks = self.split(rows, strategy, source=source)
                self.assertEqual(
                    [("0.0 - 2.5", 0, "hello there"), ("2.5 - 5.0", 0, "and goodbye")],
                    [(divider, part, text.strip()) for divider, part, text in chunks],
                )

    def test_markdown_is_split_at_its_headings(self):
        markdown = "# Guide\n\n## Install\n\n- run it\n- wait\n\n## Use\n\nopen it"

        for source in ("guide.md", "GUIDE.MD", "guide.markdown"):
            self.assertEqual(
                [
                    (1, 0, "# Guide\n\n## Install\n\n- run it\n- wait"),
                    (2, 0, "## Use\n\nopen it"),
                ],
                self.split([(1, markdown)], "MARKDOWN", source=source),
            )

    def test_markdown_splits_other_files_together(self):
        rows = [(1, "# one"), (2, "# two")]

        self.assertEqual(self.split(rows, "ALL"), self.split(rows, "MARKDOWN"))

    def test_a_strategy_that_does_not_exist_is_refused(self):
        with self.assertRaisesRegex(Exception, "Chunking strategy is not defined"):
            self.split([(1, "text")], "BY_CHAPTER")

    def test_headings_inside_code_lists_and_quotes_do_not_divide(self):
        markdown = "# One\n```\n# code\n```\n- # item\n\n> # quote\n\ntext"

        self.assertEqual([markdown], split_at_headings(markdown))

    def test_an_underlined_heading_divides(self):
        self.assertEqual(
            ["before\n", "Title\n=====\nafter"],
            split_at_headings("before\n\nTitle\n=====\nafter"),
        )

    def test_front_matter_stays_with_the_first_section(self):
        markdown = "---\ntitle: Guide\n---\n\n# Guide\ntext"

        self.assertEqual([markdown], split_at_headings(markdown))

    def test_blank_markdown_has_no_sections(self):
        self.assertEqual([], split_at_headings("\n\n"))


if __name__ == "__main__":
    unittest.main()
