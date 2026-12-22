from typing import Iterable, List, Optional, Tuple, Union

import re
import pandas as pd

from ..constants import (
    AUDIO_VIDEO_EXTENSIONS,
    ENCODING_OPTIONS,
    MARKDOWN_EXTENSIONS,
)


def clean_up_string(input_string: str):
    cleaned_string = re.sub(r"(\.\s)+", ". ", input_string)
    cleaned_string = re.sub(
        r"\s+", " ", cleaned_string
    )  # Replace multiple spaces with a single space
    cleaned_string = re.sub(r"\.+", ".", cleaned_string)
    # cleaned_string = re.sub(r'[\.\s]+', ' ', cleaned_string) # Replace multiple dots and spaces with a single space

    return cleaned_string.strip()  # Remove leading and trailing spaces


def extract_page_number(input_string):
    # Use regular expression to extract the integer
    match = re.search(r"\d+", input_string)

    if match:
        return match.group()
    else:
        raise ValueError("No integer found in the string.")


def find_keyword_indices(sentences: List[str], keywords):
    """
    This function takes a list of sentences and a list of keywords as inputs, and returns a list of indices in which the keywords occurred along with the sentences with all keywords removed.

    Args:
        sentences (List[str]): A list of sentences.
        keywords (List[str]): A list of keywords to find in sentences.

    Returns:
        list[tuple]: A tuple with a list of indices where keywords occurred and a list of sentences with all keywords removed.
    """
    from ordered_set import OrderedSet

    keyword_indices = []
    pages_in_chunk = OrderedSet()
    previous_match = "<CFG_IDENTIFIED_AS_PAGE_1>"

    # Remove the first page since we dont have to search for it
    keyword_position = 0
    modified_sentence = (
        sentences[0][:keyword_position]
        + sentences[0][keyword_position + len(previous_match) :]
    )
    sentences[0] = modified_sentence
    pages_in_chunk.append("1")

    for index, sentence in enumerate(sentences):
        for keyword in keywords:
            keyword_position = sentence.find(keyword)
            if keyword_position != -1:
                # We found a match
                if keyword_position > 0:
                    # Need to add the previous page since there is overlap
                    pages_in_chunk.add(extract_page_number(previous_match))

                pages_in_chunk.add(extract_page_number(keyword))
                previous_match = keyword

        if len(pages_in_chunk) == 0:
            pages_in_chunk.add(extract_page_number(previous_match))

        keyword_indices.append(pages_in_chunk)
        pages_in_chunk = OrderedSet()

    # Separate loop to remove keywords from sentences
    for keyword in keywords:
        sentences = [sentence.replace(keyword, "") for sentence in sentences]

    return [", ".join(indicies) for indicies in keyword_indices], sentences


def regex_split_text(text, pattern):
    parts = re.split(pattern, text)
    chunks = []

    for i in range(1, len(parts), 2):
        if i < len(parts):
            timestamp = parts[i].strip()
            content = parts[i + 1].strip()
            if timestamp:
                chunk = f"{timestamp} {content}".strip()
                chunks.append(chunk)

    return chunks


def extract_timestamp_range(input_string):
    match = re.search(r"([0-9]+\.?[0-9]*\s*-\s*[0-9]+\.?[0-9]*)", input_string)
    if match:
        return match.group(1)
    match = re.search(r"([0-9]+\.?[0-9]*)", input_string)
    if match:
        return match.group(1)
    raise ValueError("No timestamp found in the string.")


def find_timestamp_indices(sentences: List[str], timestamp_keywords):
    from ordered_set import OrderedSet

    timestamp_indices = []

    for sentence in sentences:
        timestamp_in_chunk = OrderedSet()
        for keyword in timestamp_keywords:
            keyword_position = sentence.find(keyword)
            if keyword_position != -1:
                timestamp_in_chunk.add(extract_timestamp_range(keyword))
        timestamp_indices.append(timestamp_in_chunk)

    for keyword in timestamp_keywords:
        sentences = [sentence.replace(keyword, "") for sentence in sentences]

    return [", ".join(indicies) for indicies in timestamp_indices], sentences


def split_text(
    csv_file_location: str,
    cfg_tokenizer,
    chunk_unit: str,
    chunk_size: int,
    chunk_overlap: int,
    chunking_strategy: Optional[Union[str, List[int]]] = [],
    chunking_method: Optional[str] = "recursive",
) -> None:
    """
    Splits text content in a CSV file into chunks based on specified parameters.

    Args:
        csv_file_location (`str`): Path to the CSV file containing text data.
        cfg_tokenizer: Tokenizer object used to count tokens (if chunk_unit is 'tokens').
        chunk_unit (`str`): Unit for chunk size ('characters' or 'tokens').
        chunk_size (`int`): Maximum size of each chunk (in tokens or characters).
        chunk_overlap (`int`): Number of characters/tokens to overlap between chunks.
        chunking_strategy (`Optional[Union[str, List[int]]]`): How the text is divided before it is cut to size, as described in `split_text_recursively` (defaults to splitting all text).
        chunking_method (`Optional[str]`): Method for splitting text (options are 'token' (default), 'semantic' (using Chonky), and 'recursive').

    Raises:
        AssertionError: If chunk_unit is not 'characters' or 'tokens'.
        Exception: If the CSV file cannot be read with any of the specified encodings.
    """

    assert chunk_unit in [
        "characters",
        "tokens",
    ], f"Unable to create chunks using {chunk_unit}. Please specify either 'characters' or 'tokens'."

    for encoding in ENCODING_OPTIONS:
        try:
            main_df = pd.read_csv(csv_file_location, encoding=encoding)
            break
        except:
            continue
    else:
        # The else clause is executed if the loop completes without encountering a break
        raise Exception("Unable to read the file with any of the specified encodings")

    # clean the csv to make sure all content was extracted for each row
    main_df = main_df.dropna(subset=["Content"])
    main_df.reset_index(
        inplace=True, drop=True
    )  # reset the index to make it a clean df

    # Separate text and other modalities
    assert "Modality" in main_df.columns
    text_rows = main_df["Modality"] == "text"
    text_results_df = main_df[text_rows]
    other_modalities_df = main_df[~text_rows]
    # else:
    #     text_results_df = main_df
    #     other_modalities_df = pd.DataFrame()

    # Guard against key error when checking for first row if there are no rows in the CSV file after dropping all invalid content
    if main_df.empty:
        raise Exception("No valid content found to chunk.")

    document_name = main_df["Source"][0]

    if chunking_method.lower() == "semantic":
        text_results_df = split_text_semantically(
            text_results_df=text_results_df,
            document_name=document_name,
            cfg_tokenizer=cfg_tokenizer,
        )
    else:
        # the token method is the recursive one, always measured in tokens
        is_recursive = chunking_method.lower() == "recursive"
        text_results_df = split_text_recursively(
            text_results_df=text_results_df,
            chunking_strategy=chunking_strategy,
            document_name=document_name,
            cfg_tokenizer=cfg_tokenizer,
            chunk_unit=chunk_unit if is_recursive else "tokens",
            chunk_size=chunk_size,
            chunk_overlap=chunk_overlap,
        )

    # Combine text chunks with other modalities and save to CSV
    result = pd.concat([text_results_df, other_modalities_df], ignore_index=True)

    result.to_csv(csv_file_location, index=False)


def has_extension(document_name: str, extensions: Tuple[str, ...]) -> bool:
    """
    Whether a file name ends in one of the extensions, in upper or lower case.

    Args:
        document_name (`str`): The file name.
        extensions (`Tuple[str, ...]`): Extensions in lower case, with their dot.

    Returns:
        True when the name ends in one of them.
    """
    return document_name.lower().endswith(extensions)


def split_at_headings(markdown: str) -> List[str]:
    """
    Divides Markdown into sections, one for each heading and the text under it.
    A heading with no text of its own, such as a title above the first chapter,
    stays with the section that follows it. Headings inside a code block, a list
    or a quote are part of the text around them.

    Args:
        markdown (`str`): The Markdown, with its line breaks.

    Returns:
        The sections in order, without the blank ones.
    """
    from markdown_it import MarkdownIt

    section_starts = [0]
    has_text = False
    for token in MarkdownIt("commonmark").parse(markdown):
        # only the opening tokens of the outermost blocks say where they start
        if token.level != 0 or token.map is None:
            continue
        if token.type == "heading_open":
            if has_text:
                section_starts.append(token.map[0])
            has_text = False
        elif token.type != "hr":
            has_text = True

    # the line breaks the parser counts
    lines = re.split(r"\r\n?|\n", markdown)
    section_ends = section_starts[1:] + [len(lines)]
    sections = [
        "\n".join(lines[start:end]) for start, end in zip(section_starts, section_ends)
    ]
    return [section for section in sections if section.strip()]


def split_at_timestamps(text_results_df: pd.DataFrame) -> Tuple[List[str], List[str]]:
    """
    Makes a chunk of the text at each timestamp of a recording.

    Args:
        text_results_df (`pd.DataFrame`): The text, with the timestamps in 'Divider'.

    Returns:
        The timestamps of each chunk, and the chunks.
    """
    timestamp_pattern = r"(<CFG_IDENTIFIED_AS_TIMESTAMP_[\d.]+ - [\d.]+>)"
    identified_timestamps = (
        "<CFG_IDENTIFIED_AS_TIMESTAMP_" + text_results_df["Divider"].astype(str) + ">"
    )
    combined_text = " ".join(
        identified_timestamps + text_results_df["Content"].apply(clean_up_string)
    )
    return find_timestamp_indices(
        regex_split_text(combined_text, timestamp_pattern),
        identified_timestamps.to_list(),
    )


def split_as_a_whole(
    text_results_df: pd.DataFrame, text_splitter
) -> Tuple[List[str], List[str]]:
    """
    Splits the text of all pages together, so a chunk can run from one page to
    the next.

    Args:
        text_results_df (`pd.DataFrame`): The text, with the page numbers in 'Divider'.
        text_splitter: What cuts text to size.

    Returns:
        The pages each chunk is from, and the chunks.
    """
    identified_pages = (
        "<CFG_IDENTIFIED_AS_PAGE_" + text_results_df["Divider"].astype(str) + ">"
    )
    chunks = text_splitter.split_text(
        " ".join(identified_pages + text_results_df["Content"].apply(clean_up_string))
    )
    return find_keyword_indices(chunks, identified_pages.to_list()[1:])


def split_each_page(
    pages: Iterable[Tuple[Union[int, str], str]], text_splitter
) -> Tuple[List[Union[int, str]], List[str]]:
    """
    Splits each page on its own, so no chunk runs from one page to the next.

    Args:
        pages (`Iterable[Tuple[Union[int, str], str]]`): The number and the text of each page or section.
        text_splitter: What cuts text to size.

    Returns:
        The page each chunk is from, and the chunks.
    """
    page_numbers = []
    chunks = []
    for page_number, page_text in pages:
        for chunk in text_splitter.split_text(page_text):
            page_numbers.append(page_number)
            chunks.append(chunk)
    return page_numbers, chunks


def number_parts(dividers: List[Union[int, str]]) -> List[int]:
    """
    Numbers the chunks of each page, from 0.

    Args:
        dividers (`List[Union[int, str]]`): The page, section or timestamps of each chunk.

    Returns:
        The number of each chunk among those with the same divider.
    """
    counter = {}
    parts = []
    for divider in dividers:
        part = counter.get(divider, 0)
        counter[divider] = part + 1
        parts.append(part)
    return parts


def split_text_recursively(
    text_results_df: pd.DataFrame,
    chunking_strategy: Union[str, List[int]],
    document_name: str,
    cfg_tokenizer,
    chunk_unit: str,
    chunk_size: int,
    chunk_overlap: int,
) -> pd.DataFrame:
    """
    This function splits a DataFrame containing text data (text_results_df) into chunks based on the chunking_strategy:

    - 'ALL', or an empty list, splits the text of all pages together.
    - 'PAGE_BY_PAGE', or a list with an entry for each row, splits each page on its own.
    - 'MARKDOWN' splits a Markdown file at its headings, and the text of any other file together.

    Every page or section longer than the chunk size is cut to size. A recording is split at its timestamps, whatever the strategy.

    Args:
        text_results_df (`pd.DataFrame`): DataFrame containing text data with columns like 'Divider' and 'Content'.
        chunking_strategy (`Union[str, List[int]]`): How the text is divided before it is cut to size.
        document_name (`str`): Name of the document being processed.
        cfg_tokenizer: Tokenizer object used to count tokens.
        chunk_unit (`str`): Unit for chunk size ('tokens' or 'characters').
        chunk_size (`int`): Maximum size of each chunk (in tokens or characters).
        chunk_overlap (`int`): Number of characters/tokens to overlap between chunks.

    Returns:
        A new DataFrame with the columns 'Source', 'Modality', 'Divider', 'Part', 'Tokens', and 'Content'.
    """
    from langchain_text_splitters import RecursiveCharacterTextSplitter

    # count_tokens works with any tokenizer type (tiktoken / HuggingFace / word-count)
    length_function = cfg_tokenizer.count_tokens if chunk_unit == "tokens" else len

    # Initialize text splitter with specified parameters
    text_splitter = RecursiveCharacterTextSplitter(
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        length_function=length_function,
        is_separator_regex=False,
    )

    is_markdown_file = has_extension(document_name, MARKDOWN_EXTENSIONS)
    has_entry_per_row = (
        isinstance(chunking_strategy, list)
        and len(chunking_strategy) == text_results_df.shape[0]
    )

    if has_extension(document_name, AUDIO_VIDEO_EXTENSIONS):
        dividers, chunks = split_at_timestamps(text_results_df)
    elif chunking_strategy == "MARKDOWN" and is_markdown_file:
        sections = split_at_headings("\n\n".join(text_results_df["Content"]))
        dividers, chunks = split_each_page(enumerate(sections, start=1), text_splitter)
    elif chunking_strategy in ("ALL", "MARKDOWN", []):
        dividers, chunks = split_as_a_whole(text_results_df, text_splitter)
    elif chunking_strategy == "PAGE_BY_PAGE" or has_entry_per_row:
        # a page can have several rows, such as the paragraphs of a Word document
        pages = text_results_df.groupby("Divider", sort=False, dropna=False)["Content"]
        dividers, chunks = split_each_page(
            pages.agg(" ".join).apply(clean_up_string).items(), text_splitter
        )
    elif all(isinstance(sublist, list) for sublist in chunking_strategy):
        # Raise exception for unsupported chunking strategy not implemented
        # The goal here is to create chunks from specific pages
        raise Exception("Specific chunking strategy is not implemented yet")
    else:
        raise Exception("Chunking strategy is not defined")

    return pd.DataFrame(
        [
            [
                document_name,
                "text",
                divider,
                part,
                cfg_tokenizer.count_tokens(chunk),
                chunk,
            ]
            for divider, part, chunk in zip(dividers, number_parts(dividers), chunks)
        ],
        columns=["Source", "Modality", "Divider", "Part", "Tokens", "Content"],
    )


def split_text_semantically(
    text_results_df: pd.DataFrame,
    document_name: str,
    cfg_tokenizer,
) -> pd.DataFrame:
    """
    This function uses Chonky's semantic TextSplitter to break the input text into meaningful chunks.

    Args:
        text_results_df (`pd.DataFrame`): DataFrame containing text data with columns like 'Divider' and 'Content'.
        document_name (`str`): Name of the document being processed.
        cfg_tokenizer: Tokenizer object used to count tokens.

    Returns:
        A new DataFrame with additional columns like 'Source', 'Modality', 'Divider', 'Part', 'Tokens', and 'Content'.
    """
    from chonky import TextSplitter

    # Combine all text into one string, cleaned up
    full_text = " ".join(text_results_df["Content"].apply(clean_up_string))

    # Initialize Chonky's semantic text splitter (uses transformer models under the hood)
    splitter = TextSplitter(device="cpu")

    chunks = splitter(full_text)

    text_results_df = pd.DataFrame(
        [
            [
                document_name,
                "text",
                0,  # No specific page number since it's semantic text splitting [Default - 0]
                part,
                cfg_tokenizer.count_tokens(chunk),
                chunk,
            ]
            for part, chunk in enumerate(chunks)
        ],
        columns=["Source", "Modality", "Divider", "Part", "Tokens", "Content"],
    )

    return text_results_df
