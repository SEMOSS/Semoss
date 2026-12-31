"""Provider item boundaries through the Responses adapter, without network I/O."""

from types import SimpleNamespace as Obj

from genai_client.text_generation.openai_clients import openai_client


def test_provider_search_preserves_deltas_and_formatted_message_boundaries(monkeypatch):
    events = []
    monkeypatch.setattr(
        openai_client,
        "get_smss_stream",
        lambda: lambda data, stream_type, **kwargs: events.append((stream_type, data)),
    )
    client = object.__new__(openai_client.OpenAiClient)
    client.model_settings = Obj(model_name="fixture")
    chunks = []
    items = []
    for index, text in enumerate(["Checking", None, "Verifying", None, "Answer"]):
        if text is None:
            item = Obj(type="web_search_call", id=f"search-{index}", status="completed")
        else:
            annotations = []
            if text == "Answer":
                annotations.append({"type": "url_citation", "url": "https://example.org"})
            item = Obj(
                type="message",
                content=[{"type": "output_text", "text": text, "annotations": annotations}],
            )
            chunks.append(Obj(type="response.output_text.delta", output_index=index, delta=text))
        items.append(item)
        chunks.append(Obj(type="response.output_item.done", output_index=index, item=item))
    usage = Obj(input_tokens=1, output_tokens=2, input_tokens_details=None, output_tokens_details=None)
    response = Obj(status="completed", usage=usage, output=items)
    chunks.append(Obj(type="response.completed", response=response))
    client.client = Obj(responses=Obj(create=lambda **kw: chunks if kw["stream"] else response))
    streamed = client.handle_responses_response({"stream": True})
    saved = client.handle_responses_response({"stream": False})
    assert streamed.parts == saved.parts
    assert [part["type"] for part in saved.parts] == [
        "TEXT", "TOOL_CALL", "TOOL_RESULT", "TEXT", "TOOL_CALL", "TOOL_RESULT", "TEXT"
    ]
    assert saved.parts[-1]["text"] == "Answer<sup>[1](https://example.org)</sup>"
    deltas = [data for kind, data in events if kind == "content" and "content" in data]
    assert [d["content"] for d in deltas] == ["Checking", "Verifying", "Answer"]
    assert [d.get("output_index") for d in deltas] == [0, 2, 4]
    completed = [data for kind, data in events if kind == "response_item"]
    assert [d.get("text", d.get("id")) for d in completed] == [
        "Checking", "search-1", "Verifying", "search-3", saved.parts[-1]["text"]
    ]
    assert completed[1]["name"] == "web_search"
    assert completed[1]["output"] == saved.parts[2]["tool_result"]["output"]


def test_delta_only_reply_has_one_text_part(monkeypatch):
    monkeypatch.setattr(openai_client, "get_smss_stream", lambda: lambda *args, **kwargs: None)
    client = object.__new__(openai_client.OpenAiClient)
    client.model_settings = Obj(model_name="fixture")
    usage = Obj(input_tokens=1, output_tokens=2, input_tokens_details=None, output_tokens_details=None)
    chunks = [
        Obj(type="response.output_text.delta", output_index=0, delta="Hello"),
        Obj(type="response.completed", response=Obj(status="completed", usage=usage, output=[])),
    ]
    client.client = Obj(responses=Obj(create=lambda **kw: chunks))
    reply = client.handle_responses_response({"stream": True})
    assert reply.parts == [{"type": "TEXT", "text": "Hello"}]
