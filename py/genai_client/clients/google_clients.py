import re
from typing import Optional, Dict, Type, Union, cast
from google.genai import Client as GoogleGenAIClient
from anthropic import AnthropicVertex
from openai import OpenAI
from pydantic import BaseModel, Field
from .mistral_vertex import MistralVertex
from ..utils import StringEnum


class GoogleClientType(StringEnum):
    """Current providers we support for Google clients.
    Google covers the Google GenAI API & Gemini API.
    OpenAI covers the partner models Google serves in the OpenAI format, such as Grok.
    Mistral covers the Mistral models, which have an address and a format of their own.
    """

    GOOGLE = "google"
    ANTHROPIC = "anthropic"
    OPENAI = "openai"
    MISTRAL = "mistral"


class GoogleClientConfig(BaseModel):
    """
    For Google GenAI Vertex, Anthropic Vertex, OpenAI Vertex & Mistral Vertex clients the service_account_credentials, region and project are required.
    For Gemini clients, the api_key is required.
    """

    type: GoogleClientType = Field(
        description="The type of client (e.g., 'google', 'anthropic', 'openai', 'mistral')"
    )
    service_account_credentials: Optional[Dict] = None
    service_account_key_file: Optional[str] = None
    region: Optional[str] = None
    project: Optional[str] = None
    api_key: Optional[str] = None
    base_url: Optional[str] = None
    # Some engines set region="global" for regular inference, but Anthropic/
    # partner batch jobs reject "global" and tuned Gemini models may need a
    # specific region -- this lets the .smss configure a distinct region for
    # batch calls only. Base Gemini batch jobs work fine on "global".
    batch_region: Optional[str] = None


class GoogleClient:
    """
    A client for interacting with Google GenAI services.
    Use this class to load the client for text generation, embeddings, and other GenAI functionalities.
    """

    client: Union[GoogleGenAIClient, AnthropicVertex, OpenAI]

    def __init__(self, config: GoogleClientConfig, api_version: Optional[str] = None):
        self.config = config
        self.api_version = api_version

        if config.service_account_credentials or config.service_account_key_file:
            self.service_account_credentials = self._load_credentials(
                config.service_account_credentials, config.service_account_key_file
            )

        self.client = self._get_client()

    @property
    def anthropic_client(self) -> AnthropicVertex:
        """The underlying client narrowed to AnthropicVertex.

        Use this when the config type is ANTHROPIC so callers get a precisely
        typed client (with .messages/.beta) instead of the union stored on
        self.client.
        """
        return cast(AnthropicVertex, self.client)

    @property
    def openai_client(self) -> OpenAI:
        """The underlying client narrowed to OpenAI.

        Use this when the config type is OPENAI or MISTRAL so callers get a precisely
        typed client instead of the union stored on self.client.
        """
        return cast(OpenAI, self.client)

    @property
    def genai_client(self) -> GoogleGenAIClient:
        """The underlying client narrowed to GoogleGenAIClient.

        Use this when the config type is GOOGLE so callers get a precisely
        typed client instead of the union stored on self.client.
        """
        return cast(GoogleGenAIClient, self.client)

    def _load_credentials(self, service_account_credentials, service_account_key_file):
        """Load service account credentials with required scopes"""
        from google.oauth2 import service_account

        service_account_info = service_account_credentials or service_account_key_file
        if not isinstance(service_account_info, dict):
            import json

            with open(service_account_info) as credentials_file:
                service_account_info = json.load(credentials_file)

        credentials = service_account.Credentials.from_service_account_info(
            service_account_info
        )

        scoped_credentials = credentials.with_scopes(
            [
                "https://www.googleapis.com/auth/cloud-platform",
                "https://www.googleapis.com/auth/generative-language",
            ]
        )

        return scoped_credentials

    def _get_client(self) -> Union[GoogleGenAIClient, AnthropicVertex, OpenAI]:
        if self.config.type == GoogleClientType.GOOGLE:
            return self._get_google_client()
        elif self.config.type == GoogleClientType.ANTHROPIC:
            return self._get_anthropic_client()
        elif self.config.type == GoogleClientType.OPENAI:
            return self._get_openai_client(OpenAI, "endpoints/openapi")
        elif self.config.type == GoogleClientType.MISTRAL:
            return self._get_openai_client(
                MistralVertex, "publishers/mistralai/models"
            )
        else:
            raise ValueError(f"Unsupported provider type : {self.config.type}. ")

    def _get_google_client(
        self,
    ) -> GoogleGenAIClient:
        """Initialize the Google Gen AI client with credentials from SMSS."""
        import ssl
        from google.genai.types import HttpOptions

        try:
            # Reuse the process trust store; httpx2's second truststore conflicts with pip-system-certs.
            context = ssl.create_default_context()
            http_options = HttpOptions(
                api_version=self.api_version
                or ("v1beta" if self.config.api_key else "v1beta1"),
                client_args={"verify": context},
                async_client_args={"verify": context},
            )
            if self.config.api_key:
                # SDK 3 changed its default; legacy generation/media keep their API version.
                return GoogleGenAIClient(
                    api_key=self.config.api_key, http_options=http_options
                )
            elif (
                self.config.project
                and self.config.region
                and self.service_account_credentials
            ):
                kwargs = {
                    "credentials": self.service_account_credentials,
                    "vertexai": True,
                    "location": self.config.region,
                    "project": self.config.project,
                    "http_options": http_options,
                }
                if self.config.base_url:
                    http_options.base_url = self.config.base_url
                return GoogleGenAIClient(**kwargs)
            else:
                raise ValueError(
                    "Either api_key or each of project, location and service account credentials must be provided."
                )
        except Exception as e:
            raise RuntimeError(f"Failed to initialize Google Gen AI client: {e}")

    def _get_anthropic_client(self) -> AnthropicVertex:
        """Initialize the Anthropic Vertex client."""
        if (
            not self.config.project
            or not self.config.region
            or not self.service_account_credentials
        ):
            raise ValueError(
                "Project, region and service account credentials must be provided for Anthropic client."
            )

        return AnthropicVertex(
            credentials=self.service_account_credentials,
            project_id=self.config.project,
            region=self.config.region,
        )

    def _get_openai_client(self, client_class: Type[OpenAI], path: str) -> OpenAI:
        """Initialize an OpenAI client for partner models.

        path is where the region serves them: endpoints/openapi for Google's OpenAI
        compatible endpoint, publishers/mistralai/models for Mistral.

        The SDK's vertex provider signs each request with an access token of the
        service account. Google's tokens last an hour, and the provider gets a new
        one when the current one expires.
        """
        from openai.providers import vertex

        if (
            not self.config.project
            or not self.config.region
            or not (
                self.config.service_account_credentials
                or self.config.service_account_key_file
            )
        ):
            raise ValueError(
                "Project, region and service account credentials must be provided for OpenAI client."
            )

        return client_class(
            provider=vertex(
                base_url=self.config.base_url
                or self._region_url(self.config.project, self.config.region, path),
                credentials=self.service_account_credentials,
            )
        )

    @staticmethod
    def _region_url(project: str, region: str, path: str) -> str:
        """The url of a path in a project's region.

        region is a region (us-central1), a multi-region (us or eu) or global, and
        each of the three has its own form of host:
            https://us-central1-aiplatform.googleapis.com
            https://aiplatform.us.rep.googleapis.com
            https://aiplatform.googleapis.com
        """
        region = region.strip().lower()
        project = project.strip()
        # both become part of the url the access token is sent to
        if not re.fullmatch(r"[a-z0-9-]+", region):
            raise ValueError(
                f"'{region}' is not a Google Cloud region. Use one such as global, us or us-central1."
            )
        if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9_.:-]*", project):
            raise ValueError(f"'{project}' is not a Google Cloud project id.")

        if region == "global":
            host = "aiplatform.googleapis.com"
        elif region in ("us", "eu"):
            host = f"aiplatform.{region}.rep.googleapis.com"
        else:
            host = f"{region}-aiplatform.googleapis.com"
        return f"https://{host}/v1/projects/{project}/locations/{region}/{path}"
