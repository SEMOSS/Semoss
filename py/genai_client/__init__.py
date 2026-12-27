# Deloitte GenAI Python bindings.
from typing import Any


# register all the clients in the init
def __getattr__(name: str) -> Any:
    if name == "TypeSafeClientWrapper":
        from .typesafe import TypeSafeClientWrapper

        return TypeSafeClientWrapper
    elif name == "AzureOpenAiClient":
        from .text_generation.openai_clients import AzureOpenAiClient

        return AzureOpenAiClient
    elif name == "OpenAiClient":
        from .text_generation.openai_clients import OpenAiClient

        return OpenAiClient
    elif name == "BedrockClient":
        from .text_generation.bedrock_clients.bedrock_client import BedrockClient

        return BedrockClient
    elif name == "BedrockImageClient":
        from .text_generation.bedrock_clients.bedrock_image_client import (
            BedrockImageClient,
        )

        return BedrockImageClient
    elif name == "VertexClient":
        from .text_generation.google_clients.vertex_controller import (
            VertexAiClientController as VertexClient,
        )

        return VertexClient
    elif name == "AnthropicClient":
        from .text_generation.anthropic_client.anthropic_text_client import (
            AnthropicTextClient as AnthropicClient,
        )

        return AnthropicClient
    elif name == "GoogleGenAiTextClient":
        from .text_generation.google_genai_clients.google_genai_client import (
            GoogleGenAiTextClient,
        )

        return GoogleGenAiTextClient
    elif name == "GoogleGenAiImageClient":
        from .text_generation.google_genai_clients.google_genai_image_client import (
            GoogleGenAiImageClient,
        )

        return GoogleGenAiImageClient
    elif name == "AskSageClient":
        from .text_generation.ask_sage_client.ask_sage_client import AskSage

        return AskSage
    elif name == "LocalEmbedder":
        from .embedders.local_embedder import LocalEmbedder

        return LocalEmbedder
    elif name == "OpenAiEmbedder":
        from .embedders.openai_embedder import OpenAiEmbedder

        return OpenAiEmbedder
    elif name == "AzureOpenAiEmbedder":
        from .embedders.azure_openai_embedder import AzureOpenAiEmbedder

        return AzureOpenAiEmbedder
    elif name == "TextEmbeddingsInference":
        from .embedders.textgen_embedder import TextEmbeddingsInference

        return TextEmbeddingsInference
    elif name == "VertexAiEmbedder":
        from .embedders.vertex_embedder import VertexAiEmbedder

        return VertexAiEmbedder
    elif name == "GoogleGenAiEmbedder":
        from .embedders.google_genai_embedder import GoogleGenAiEmbedder

        return GoogleGenAiEmbedder
    elif name == "OpenAiTokenizer":
        from .tokenizers.openai_tokenizer import OpenAiTokenizer

        return OpenAiTokenizer
    elif name == "HuggingfaceTokenizer":
        from .tokenizers.huggingface_tokenizer import HuggingfaceTokenizer

        return HuggingfaceTokenizer
    elif name == "BedrockEmbedder":
        from .embedders.bedrock_embedder import BedrockEmbedder

        return BedrockEmbedder
    elif name == "NvidiaEmbedder":
        from .embedders.nvidia_embedder import NvidiaEmbedder

        return NvidiaEmbedder
    elif name == "BedrockReranker":
        from .rerankers.bedrock_reranker import BedrockReranker

        return BedrockReranker
    elif name == "LocalReranker":
        from .rerankers.local_reranker import LocalReranker

        return LocalReranker
    elif name == "NvidiaReranker":
        from .rerankers.nvidia_reranker import NvidiaReranker

        return NvidiaReranker
    elif name == "ClaudeCodeClient":
        from .agents.claude_code.claude_code_client import ClaudeCodeClient

        return ClaudeCodeClient
    elif name == "LocalWordCountTokenizer":
        from .tokenizers.local_tokenizer import LocalWordCountTokenizer

        return LocalWordCountTokenizer
    elif name == "GitHubCopilotClient":
        from .agents.github_copilot.github_copilot_client import GitHubCopilotClient

        return GitHubCopilotClient
    else:
        raise AttributeError(f"Could not find: {name}")


def get_text_gen_client(client_type, **kwargs):
    """
    Utility method to  get the appropriate client based on the Model Engine
    """
    if client_type == "OPEN_AI":
        is_azure = kwargs.pop("IS_AZURE_OPEN_AI")
        if is_azure is not None and is_azure:
            from .text_generation.openai_clients import AzureOpenAiClient

            return AzureOpenAiClient(**kwargs)
        else:
            from .text_generation.openai_clients import OpenAiClient

            return OpenAiClient(**kwargs)
    elif client_type == "BEDROCK":
        from .text_generation.bedrock_clients.bedrock_client import BedrockClient

        return BedrockClient(**kwargs)
    elif client_type == "VERTEX":
        from .text_generation.google_clients.vertex_controller import (
            VertexAiClientController as VertexClient,
        )

        return VertexClient(**kwargs)
    else:
        raise ValueError("Client type has not been defined.")


def get_embedder(embedder_type, **kwargs):
    """
    Utility method to  get the appropriate embedder based on the Model Engine
    """
    if embedder_type == "OPEN_AI":
        is_azure = kwargs.pop("IS_AZURE_OPEN_AI")
        if is_azure is not None and is_azure:
            from .embedders.azure_openai_embedder import AzureOpenAiEmbedder

            return AzureOpenAiEmbedder(**kwargs)
        else:
            from .embedders.openai_embedder import OpenAiEmbedder

            return OpenAiEmbedder(**kwargs)
    elif embedder_type == "EMBEDDED":
        from .embedders.local_embedder import LocalEmbedder

        return LocalEmbedder(**kwargs)
    elif embedder_type == "TEXT_GENERATION":
        from .embedders.textgen_embedder import TextEmbeddingsInference

        return TextEmbeddingsInference(**kwargs)
    elif embedder_type == "VERTEX":
        from .embedders.vertex_embedder import VertexAiEmbedder

        return VertexAiEmbedder(**kwargs)
    elif embedder_type == "BEDROCK":
        from .embedders.bedrock_embedder import BedrockEmbedder

        return BedrockEmbedder(**kwargs)
    else:
        raise ValueError("Embedder type has not been defined.")


def get_tokenizer(tokenizer_type: str, tokenizer_name, max_tokens):
    """
    Utility method to  get the appropriate tokenizer based on the Model Engine
    """
    if (tokenizer_type == "EMBEDDED") or (tokenizer_type == "TEXT_GENERATION") or (tokenizer_type == "TEXT_EMBEDDINGS"):
        from .tokenizers.huggingface_tokenizer import HuggingfaceTokenizer

        return HuggingfaceTokenizer(encoder_name=tokenizer_name, max_tokens=max_tokens)
    elif (tokenizer_type == "OPEN_AI") or (tokenizer_type == "AZURE_OPEN_AI"):
        from .tokenizers.openai_tokenizer import OpenAiTokenizer

        return OpenAiTokenizer(encoder_name=tokenizer_name, max_tokens=max_tokens)
    elif (tokenizer_type == "VERTEX") or (tokenizer_type == "BEDROCK"):
        from .tokenizers.local_tokenizer import LocalWordCountTokenizer

        return LocalWordCountTokenizer()
    else:
        raise ValueError("Tokenizer type has not been defined.")


__all__ = [
    "TypeSafeClientWrapper",
    "AzureOpenAiClient",
    "OpenAiClient",
    "BedrockClient",
    "VertexClient",
    "AnthropicClient",
    "GoogleGenAiTextClient",
    "GoogleGenAiImageClient",
    "LocalEmbedder",
    "OpenAiEmbedder",
    "AzureOpenAiEmbedder",
    "TextEmbeddingsInference",
    "VertexAiEmbedder",
    "GoogleGenAiEmbedder",
    "OpenAiTokenizer",
    "HuggingfaceTokenizer",
    "LocalWordCountTokenizer",
    "get_text_gen_client",
    "get_embedder",
    "get_tokenizer",
    "BedrockEmbedder",
    "NvidiaEmbedder",
    "BedrockReranker",
    "LocalReranker",
    "NvidiaReranker",
    "ClaudeCodeClient",
    "GitHubCopilotClient",
]
