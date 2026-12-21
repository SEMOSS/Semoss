# `VECTOR` Engines

Vector engines in SEMOSS are designed to interface with vector databases or vector search libraries. These are essential for AI-powered features like semantic search, retrieval-augmented generation (RAG), and other applications that rely on finding similarities between text embeddings or other types of vector representations. They generally extend `prerna.engine.impl.vector.AbstractVectorDatabaseEngine` and implement `prerna.engine.api.IVectorDatabaseEngine`.

## Core Concepts for Vector Engines

### `prerna.engine.api.IVectorDatabaseEngine` Interface

This interface outlines the standard functionalities for vector database engines:

*   `addDocument(List<String> filePaths, Map<String, Object> parameters)`: A key method for ingesting source documents. This typically involves a multi-step process managed by `AbstractVectorDatabaseEngine`:
    1.  **File Handling**: Copies of the source documents are moved to a dedicated `documents/` folder within the engine's storage.
    2.  **Custom Pre-processing (Optional)**: If a custom document processor (`IFunctionEngine` implementing `ICustomEmbeddingsFunctionEngine`) is configured and applicable, it's invoked to process the document. This custom processor is responsible for returning data in a structured format (typically CSV-like, compatible with `VectorDatabaseCSVTable`).
    3.  **Standard Text Extraction**: If no custom processor is used or if it's not applicable, standard text extraction occurs (e.g., using Python scripts like `vector_database.extract_text` via `PyTranslator` for PDFs, DOCX, etc.). The extracted text and basic metadata are typically saved into an intermediate CSV file in an `indexed_files/` or `extraction_files/` directory.
    4.  **Chunking**: The extracted text (or text from the custom processor's output) is then chunked into smaller segments based on configured strategies (e.g., token size, overlap, chunking method like 'recursive', and the [chunking strategy](#chunking-strategy)). This is also often handled by Python scripts (`vector_database.split_text`). The output is an updated CSV (`VectorDatabaseCSVTable` format) where each row represents a chunk.
    5.  **Embedding Generation**: Each chunk's text content is then sent to a configured `IModelEngine` (embedder) to generate a vector embedding.
    6.  **Storage**: Finally, these embeddings, along with their corresponding text chunks and metadata (source, modality, divider, part, tokens), are stored in the target vector database by the concrete `IVectorDatabaseEngine` implementation (e.g., `FaissDatabaseEngine`, `ChromaVectorDatabaseEngine`).
*   `addEmbeddings(String vectorCsvFile, Insight insight, Map<String, Object> parameters)`: Allows for bulk loading of pre-computed embeddings and their corresponding text/metadata, typically from a structured CSV file adhering to the `VectorDatabaseCSVTable` format. Implementations also exist for `List<String>` of CSV files and `File` objects.
*   `addEmbedding(List<? extends Number> embedding, String source, String modality, String divider, String part, int tokens, String content, Map<String, Object> additionalMetadata)`: Adds a single pre-computed embedding with its detailed metadata.
*   `nearestNeighbor(Insight insight, String searchStatement, Number limit, Map<String, Object> parameters)`: The core search functionality. It takes a user's search query (text), generates its embedding using the configured embedder model, and then queries the vector database to find the `limit` most similar items (embeddings/chunks). Returns a list of results, often including the original text, metadata, and similarity scores. `parameters` can include filters for metadata.
*   `removeDocument(List<String> filePaths, Map<String, Object> parameters)`: Deletes specified documents and their associated embeddings from the vector database.
*   `listDocuments(Map<String, Object> parameters)`: Returns a list of the source documents that have been indexed in the vector database, often with metadata like file names and processing status.
*   `listAllRecords(Map<String, Object> parameters)`: Returns a list of all individual records or chunks stored in the vector database.
*   `getVectorDatabaseType()`: Returns a `prerna.engine.api.VectorDatabaseTypeEnum` (e.g., `FAISS`, `CHROMA`, `PINECONE`) identifying the specific vector store technology.
*   `userCanAccessEmbeddingModels(User user)`: Checks if the provided user has access to the underlying embedding models configured for this vector engine.

### `prerna.engine.impl.vector.AbstractVectorDatabaseEngine` Class

This abstract class provides a significant amount of common logic for vector database engine implementations:

*   **Embedder Integration**: Manages the configuration and use of an associated `IModelEngine` (specified by the `EMBEDDER_ENGINE_ID` property in the SMSS file) responsible for generating text embeddings. It calls this embedder engine when new documents are added or when a search statement needs to be vectorized, and tells it which of the two it is with `EmbeddingPurposeEnum`, since some models embed a document and a question differently. The forms that create a vector database offer the models tagged `embeddings`, and a model created with the Embedding capability gets that tag.
*   **Text Processing Pipeline**:
    *   Often relies on a Python backend (via `prerna.ds.py.PyTranslator` and scripts like `py/vector_database.py`) for text extraction (from PDFs, etc.) and text chunking (splitting large texts into smaller, embeddable segments).
    *   Handles SMSS properties like `CONTENT_LENGTH` (max chunk size in tokens or characters), `CONTENT_OVERLAP` (overlap between chunks), `DEFAULT_CHUNK_UNIT` ('tokens' or 'characters'), and `DEFAULT_CHUNKING_METHOD` (e.g., 'recursive').
    *   `EXTRACTION_METHOD` (e.g., 'fitz' for PDFs) can also be configured.
*   **Local File Management**: Manages a local directory structure within the engine's folder (e.g., `/<BASE_ENGINE_FOLDER>/vector/<ENGINE_ID>/py/schema/<INDEX_CLASS>/`) for storing:
    *   `documents/`: Copies of the original source documents.
    *   `indexed_files/`: CSV files containing the extracted text, chunked text, and later, potentially their embeddings and metadata before being loaded into the actual vector DB.
*   **Python Server Lifecycle**: May start and manage its own Python TCP server process (via `prerna.om.ClientProcessWrapper`) if Python-based text processing is used.
*   **Configuration**: Loads and provides access to common SMSS properties related to chunking, embedding, and the specific vector database connection.
*   **Abstract Methods**: Concrete subclasses must implement methods specific to the target vector database, such as the actual storage/retrieval of vectors and metadata, and the execution of similarity search queries against that database. The `nearestNeighborCall` is a key abstract method.

### Chunking strategy

The chunking strategy decides how a document is divided before its text is cut to `CONTENT_LENGTH`. It is the `CHUNKING_STRATEGY` setting of the vector database, and one upload can ask for another with the `chunkingStrategy` parameter. The default is `ALL`.

| Strategy | Form name | How a document is divided | `Divider` of a chunk |
| --- | --- | --- | --- |
| `ALL` | Token | The text of all pages together, so a chunk can run from one page to the next | The pages it is from |
| `PAGE_BY_PAGE` | Page by page | Each page or slide on its own | The page or slide |
| `MARKDOWN` | Markdown | A Markdown file (`.md`, `.markdown`, `.mdtext`, `.mkd`) at its headings, with its line breaks kept; any other file as `ALL` | The number of the section, from 1 |

*   A page or section longer than `CONTENT_LENGTH` is cut to size, with `CONTENT_OVERLAP` between its chunks.
*   A heading with no text of its own, such as a title above the first chapter, stays with the section that follows it.
*   Audio and video are split at their timestamps with every strategy.
*   The strategy applies with the `recursive` and `token` chunking methods. The `semantic` method finds its own boundaries in the text.

### Reranking search results

A search compares vectors, which finds many chunks quickly. A [reranking model](../python_genai_client/rerankers_overview.md) reads the question with each chunk, which orders them more precisely. Search for more chunks than needed, then keep the best few with the `Rerank` reactor:

```
VectorDatabaseQuery(engine = ["<vector engine id>"], command = ["Who wrote the report?"], limit = [50])
    | Rerank(engine = ["<reranking model id>"], command = ["Who wrote the report?"], limit = [5]);
```

### Extending for a New Vector Database

To integrate a new vector database:

1.  **Implement `IVectorDatabaseEngine`**.
2.  **Extend `AbstractVectorDatabaseEngine`**: This provides much of the document processing pipeline and embedder integration logic.
3.  **Database-Specific Logic**:
    *   Implement methods for connecting to the new vector database.
    *   Implement `addEmbeddings(VectorDatabaseCSVTable vectorCsvTable, ...)` to take processed chunks and their embeddings (from the CSV table generated by the abstract class) and insert them into the target vector database using its client API. This includes handling both the vectors and associated metadata.
    *   Implement the abstract `nearestNeighborCall(...)` method. This involves:
        *   Taking the query vector (generated by the embedder via the abstract class).
        *   Executing a similarity search against the vector database using its specific API, including any metadata filters provided in the `parameters`.
        *   Formatting the database's search results into the expected `List<Map<String, Object>>` format.
    *   Implement `removeDocument(...)` to delete data from the vector database based on source file information.
    *   Implement `listDocuments(...)` and `listAllRecords(...)`.
4.  **SMSS Properties**: Define necessary SMSS properties for your engine (e.g., host, port, API keys, collection/index names, specific client settings).
5.  **Python Dependencies (if any)**: If the vector database has a preferred Python client or specific Python pre-processing needs not covered by the generic scripts, you might need to adjust the Python environment or provide custom scripts.
6.  **Define `VectorDatabaseTypeEnum`**: Add a new value to `prerna.engine.api.VectorDatabaseTypeEnum`.

## Example Implementations

### `prerna.engine.impl.vector.FaissDatabaseEngine`
*   **Purpose**: Interfaces with FAISS (Facebook AI Similarity Search), a library for efficient local similarity search. It's well-suited for scenarios where the vector index can be managed as local files or kept in memory.
*   **Implementation Highlights**:
    *   Typically manages FAISS index files directly on the file system.
    *   The `addEmbeddings` method would involve loading the existing index (if any), adding new vectors, and re-saving the index.
    *   `nearestNeighborCall` would load the FAISS index and use the FAISS Python library (via `PyTranslator`) to perform the search.
*   **SMSS Configuration**:
    *   `INDEX_PATH`: Path to the directory where FAISS index files are stored.
    *   `EMBEDDER_ENGINE_ID`: ID of the `IModelEngine` used for generating embeddings.
    *   `DEFAULT_INDEX_CLASS`: Name of the default index/collection.

### `prerna.engine.impl.vector.ChromaVectorDatabaseEngine`
*   **Purpose**: Connects to ChromaDB, an open-source, self-hostable or cloud-hosted embedding database.
*   **Implementation Highlights**:
    *   Uses the ChromaDB client API (often via Python, invoked through `PyTranslator`) to interact with the database.
    *   `addEmbeddings` involves creating or connecting to a Chroma collection and adding documents with their embeddings and metadata.
    *   `nearestNeighborCall` queries the Chroma collection using the client API.
*   **SMSS Configuration**:
    *   `CHROMA_HOST`, `CHROMA_PORT`: Connection details for the ChromaDB server.
    *   `DEFAULT_COLLECTION_NAME` (or `DEFAULT_INDEX_CLASS`): The default collection to use.
    *   `EMBEDDER_ENGINE_ID`.
    *   Authentication details if required by the ChromaDB instance.

### `prerna.engine.impl.vector.AwsS3VectorDatabaseEngine`
*   **Purpose**: Stores embeddings in an Amazon S3 Vectors index.
*   **Implementation Highlights**:
    *   Creates the index in the vector bucket when the engine opens, unless it is already there.
    *   Each vector carries its source, modality, divider, part, token count and text as metadata, which S3 returns with every search result. The text (`Content`) is stored as non-filterable metadata, so a chunk can be as long as S3 allows for such a field. Metadata filters use the other fields.
    *   `addEmbeddings` sends as many vectors in a request as S3 takes, by number (500) and by size (20 MiB), and reports what was stored for each file.
*   **SMSS Configuration**:
    *   `HOSTNAME`: The URL of the S3 Vectors endpoint, such as `https://s3vectors.us-east-1.api.aws` or the URL of a VPC endpoint.
    *   `API_KEY`, `SECRET_KEY`: The AWS access key id and secret access key that sign the requests.
    *   `REGION` (optional): The AWS region the vector bucket is in, which every request is signed for. Without it, the region comes from the host name in `HOSTNAME`, and is `us-east-1` for a host name that has none, such as a proxy's.
    *   `VECTOR_BUCKET_NAME`, `INDEX_NAME`: Where the vectors are stored.
    *   `DIMENSION`, `DISTANCE_METRIC` (`cosine` or `euclidean`), `DATA_TYPE`: What the index holds and how it compares vectors.
    *   `NON_FILTERABLE_KEYS` (optional): A comma separated list of more metadata names that searches return but never filter on, such as `Divider,Part`. S3 takes up to 10 names for an index, including `Content`, and sets them when the index is created.
    *   `EMBEDDER_ENGINE_ID`.

Other implementations in SEMOSS exist for services like PineCone, Milvus, and databases with vector capabilities like PGVector (PostgreSQL) and OpenSearch/Elasticsearch.

## Retrieval in agent workflows

Vector engines supply ingestion and retrieval capabilities; model engines supply embeddings and generation as configured by the integration. An agent combines these resources through its permitted tools. Attaching the `vector` skill supplies guidance, not an automatically created index or engine permission.

Use [IVectorDatabaseEngine](../../src/prerna/engine/api/IVectorDatabaseEngine.java) and the [vector implementations](../../src/prerna/engine/impl/vector/) for current method and configuration details. The [vector Docker examples](../../docker-compose-examples/engines/vector.md) cover development services; [agent configuration](../agents/agent_configuration.md) covers reusable tool/skill attachments.
