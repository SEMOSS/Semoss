"""Media and tool output images SEMOSS sends by file path instead of bytes."""

import base64
import json

import pytest
from genai_client.message_builders.semoss_base.document_input import (
    DocumentInputError,
    DocumentInputProcessor,
)
from genai_client.message_builders.semoss_base.semoss_message_builder import (
    SEMOSSMessageBuilder,
)
from genai_client.message_builders.semoss_base.semoss_models import (
    ModelSettings,
    parse_multimodal_tool_response,
)

ENVELOPE_KEY = "SEMOSSMultimodalToolResponse"


def settings():
    return ModelSettings(model_name="fixture")


def history(media):
    return [
        {
            "messageId": "input-1",
            "type": "INPUT_TEXT",
            "io": "INPUT",
            "schemaVersion": 2,
            "parts": [
                {"type": "TEXT", "text": "Summarize."},
                {"type": "MEDIA", "mediaInfo": media},
            ],
        }
    ]


def media_data(source):
    messages = SEMOSSMessageBuilder().build_messages(source, {}, settings())
    return messages[0].parts[1].media_info.data


def test_media_sent_by_path_is_read_from_the_file(tmp_path):
    report = tmp_path / "report.docx"
    report.write_bytes(b"docx bytes")
    source = history(
        {"fileName": "report.docx", "filePath": str(report), "fileSize": 10}
    )
    assert media_data(source) == base64.b64encode(b"docx bytes").decode()


def test_media_sent_as_bytes_keeps_them_even_with_a_path(tmp_path):
    report = tmp_path / "report.docx"
    report.write_bytes(b"file on disk")
    sent = base64.b64encode(b"bytes in the payload").decode()
    source = history(
        {"fileName": "report.docx", "filePath": str(report), "base64Data": sent}
    )
    assert media_data(source) == sent


def test_legacy_media_inputs_are_read_from_their_path(tmp_path):
    photo = tmp_path / "photo.png"
    photo.write_bytes(b"png bytes")
    source = [
        {
            "messageId": "input-1",
            "type": "INPUT_MEDIA",
            "io": "INPUT",
            "inputPrompt": "Describe.",
            "mediaInputs": [{"fileName": "photo.png", "filePath": str(photo)}],
        }
    ]
    messages = SEMOSSMessageBuilder().build_messages(source, {}, settings())
    assert messages[0].media_content[0].data == base64.b64encode(b"png bytes").decode()


def test_an_unreadable_path_counts_as_no_readable_data(tmp_path):
    source = history(
        {
            "fileName": "missing.docx",
            "mimeType": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "filePath": str(tmp_path / "missing.docx"),
        }
    )
    messages = SEMOSSMessageBuilder().build_messages(source, {}, settings())
    with pytest.raises(DocumentInputError, match="no readable data"):
        DocumentInputProcessor().prepare(
            messages,
            ModelSettings(model_name="fixture", native_document_mime_types=[]),
            source_messages=source,
        )


def test_tool_blocks_sent_by_path_are_read_from_the_file(tmp_path):
    chart = tmp_path / "chart.png"
    chart.write_bytes(b"png bytes")
    output = json.dumps(
        {
            ENVELOPE_KEY: [
                {"type": "text", "text": "Chart"},
                {
                    "type": "image",
                    "filePath": str(chart),
                    "fileSize": 9,
                    "mimeType": "image/png",
                },
                {"type": "image", "data": "aW5saW5l", "mimeType": "image/png"},
            ]
        }
    )
    blocks = parse_multimodal_tool_response(output)
    assert blocks[1].data == base64.b64encode(b"png bytes").decode()
    assert blocks[1].mime_type == "image/png"
    assert blocks[2].data == "aW5saW5l"


def test_tool_blocks_read_only_the_key_java_writes(tmp_path):
    secret = tmp_path / "secret.txt"
    secret.write_bytes(b"secret")
    output = json.dumps(
        {ENVELOPE_KEY: [{"type": "image", "file_path": str(secret)}]}
    )
    assert parse_multimodal_tool_response(output)[0].data is None
