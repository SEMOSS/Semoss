# Rerankers (`py/genai_client/rerankers/`)

A reranker orders documents by how well each one answers a query. A vector search compares vectors that were made without knowing the question, which finds many documents quickly. A reranker reads the question and each document together, which orders a short list more precisely. The two work well as steps: search for more results than needed, then rerank them and keep the best few.

## From Pixel

`Rerank` takes the results of a vector database search and returns the best ones first. Each result keeps its columns and gets a `Rerank_Score`:

```
VectorDatabaseQuery(engine = ["<vector engine id>"], command = ["Who wrote the report?"], limit = [50])
    | Rerank(engine = ["<reranking model id>"], command = ["Who wrote the report?"], limit = [5]);
```

The results can also be given in the `searchResults` key. `engine` is a reranking model, or a function engine that reranks, which returns its own output.

`RerankDocuments` orders any texts, and returns each one's position in the list with its score:

```
RerankDocuments(engine = ["<reranking model id>"], command = ["Who wrote the report?"], values = ["The sky is blue.", "Ana wrote the report."], limit = [1]);
```

## From Python

```python
from gaas_gpt_model import ModelEngine

model = ModelEngine(engine_id="<reranking model id>")
output = model.rerank(
    query="Who wrote the report?",
    documents=["The sky is blue.", "Ana wrote the report."],
    top_n=1,
)
output[0]["response"]  # [{"index": 1, "score": 0.94}]
```

## From Java

```java
if (!(Utility.getModel(engineId) instanceof IRerankEngine reranker)) {
	throw new IllegalArgumentException("A reranking model is required");
}
RerankModelEngineResponse response = reranker.rerank(query, documents, 5, insight, null);
```

The call is held to the [model usage limits](../model_usage_limits/README.md) of the person calling, billed by its input tokens, and written to the inference logs.

## Creating the engine

A reranking model is a model engine with `MODEL_TYPE` `RERANK`, which opens as a `RerankEngine`. The reranking cards of the AWS Bedrock, NVIDIA NIM and Embedded import pages fill in the rest. See [model engines](../engines/model_engines.md#prernaengineimplmodelrerankengine) for an example of the settings.

## `abstract_reranker.py` - `AbstractReranker`

The base class of the rerankers. Its `rerank(query, documents, top_n=None, **kwargs)`:

*   Returns the `top_n` best documents, best first, or all of them without a `top_n`. Each result has the document's `index` in the list that was sent and its `score`.
*   Splits a long list into requests of `MAX_DOCUMENTS_PER_CALL` and makes one ranking of the replies.
*   Leaves blank documents out of the request and the results.
*   Refuses input that does not fit what is left of the caller's usage limit before the provider is called.
*   Estimates the tokens read when the provider does not give them.
*   Returns the provider's error response for a request the provider fails, which Java logs and shows the user as its status code, what it means and a reference (see [model provider errors](../platform_services/secret_settings.md#model-provider-errors)).

A higher score is a better match. Each model has its own scale, so scores compare within one call only.

To support another provider, extend the class and implement `rerank_call(query, documents, top_n, **kwargs)`, which makes one request and returns a `RerankReply`.

## `bedrock_reranker.py` - `BedrockReranker`

*   **Purpose**: Reranks with the Amazon and Cohere reranking models on AWS Bedrock.
*   **Initialization**: Requires `modelId` (or `model_name`), `access_key`, `secret_key`, and `region`. The region must be one where Bedrock [offers the model](https://docs.aws.amazon.com/bedrock/latest/userguide/rerank-supported.html).
*   **Permissions**: The access key needs `bedrock:Rerank` and `bedrock:InvokeModel`.
*   **Functionality**: Calls the `Rerank` operation of the "bedrock-agent-runtime" service. A document longer than Bedrock takes is ranked by its start.

## `local_reranker.py` - `LocalReranker`

*   **Purpose**: Reranks with a cross-encoder that runs in the model engine's own Python process, so it needs no provider and no API key.
*   **Initialization**: Requires `model_name`, a Hugging Face repository or the path of a folder with the model's files. A repository is downloaded the first time it is used.
    *   `device` is where the model runs, such as "cpu", "mps" or "cuda:0". Without it, the model runs on the machine's GPU when it has one.
    *   `max_length` is the most tokens the model reads of a query and a document together, and is the model's own maximum by default. A longer document is ranked by its start.
*   **Functionality**: Counts tokens with the model's own tokenizer.

`cross-encoder/ms-marco-MiniLM-L6-v2` is a small English model that runs on a laptop. This pixel creates an engine with it:

```
CreateModelEngine(
    catalogName = ["MiniLM Reranker"],
    modelDetails = [{
        "MODEL_TYPE": "RERANK",
        "MODEL_BRAND": "HUGGINGFACE",
        "MODEL": "cross-encoder/ms-marco-MiniLM-L6-v2",
        "CAPABILITY": "RERANKING",
        "VAR_NAME": "myModel",
        "INIT_MODEL_ENGINE": "import genai_client;${VAR_NAME} = genai_client.LocalReranker(model_name='${MODEL}')"
    }]
);
```

## `nvidia_reranker.py` - `NvidiaReranker`

*   **Purpose**: Reranks with a model NVIDIA hosts, or one served by a self-hosted NIM container.
*   **Initialization**: Requires `model_name` and, for a hosted model, `api_key`.
    *   `endpoint` is the model's own hosted URL, or the base URL of a NIM container, including `/v1`. Without it, the URL is made from the model name.
    *   `truncate` is "END" (the default) to rank a document that is too long by its start, or "NONE" to refuse it.
