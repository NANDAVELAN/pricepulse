from pathlib import Path
from typing import Literal
from pydantic_settings import BaseSettings, SettingsConfigDict


ENV_FILE = Path(__file__).resolve().parent / ".env"


def _split_csv(raw: str) -> list[str]:
    return [item.strip() for item in raw.split(",") if item.strip()]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=str(ENV_FILE),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    data_mode: Literal["mock", "aws"] = "mock"
    aws_region: str = "us-east-1"

    redshift_workgroup: str = "pricepulse-wg"
    redshift_database: str = "pricepulse_dw"
    redshift_schema: str = "gold"
    cache_ttl_seconds: int = 60

    # LLM Provider Order & Runtime Settings (all keys/models configured via .env)
    llm_provider_order: str = "bedrock,huggingface,openrouter"
    llm_timeout_seconds: float = 45.0
    llm_max_tokens: int = 1200
    llm_temperature: float = 0.2

    # Read-only role that runs the SQL written by the LLM. Empty = the chat cannot query Redshift
    chat_role_arn: str = ""

    # Amazon Bedrock. Uses the AWS login, so it has no key. Empty = off
    bedrock_model_id: str = ""

    # Hugging Face Inference Providers
    hf_token: str = ""
    hf_api_key: str = ""
    hf_model_id: str = "openai/gpt-oss-20b"
    hf_model: str = ""
    hf_fallback_models: str = ""
    hf_base_url: str = "https://router.huggingface.co/v1"

    # OpenRouter
    openrouter_api_key: str = ""
    openrouter_model: str = "nvidia/nemotron-3-ultra-550b-a55b:free"
    openrouter_fallback_models: str = (
        "nvidia/nemotron-3.5-lightning:free,"
        "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free,"
        "google/gemma-4-31b-it:free,"
        "google/gemma-4-26b-a4b-it:free,"
        "openrouter/free"
    )
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    openrouter_referer: str = "http://127.0.0.1:5173"
    openrouter_app_title: str = "PricePulse Store Console"

    firehose_stream_name: str = ""
    s3_bucket: str = "nandy-pricepulse-bronze"
    s3_streaming_prefix: str = "pricepulse/streaming/pos_bills/"

    price_sync_queue_url: str = ""

    # Cognito login. Leave both empty to run without a login (local use only)
    cognito_user_pool_id: str = ""
    cognito_client_id: str = ""

    cors_origins: str = "http://localhost:5173,http://127.0.0.1:5173"

    @property
    def cors_origin_list(self) -> list[str]:
        return _split_csv(self.cors_origins)

    @property
    def provider_order_list(self) -> list[str]:
        return [p.lower() for p in _split_csv(self.llm_provider_order)]

    @property
    def effective_hf_api_key(self) -> str:
        return self.hf_token.strip() or self.hf_api_key.strip()

    @property
    def hf_model_candidates(self) -> list[str]:
        primary = self.hf_model_id.strip() or self.hf_model.strip()
        return list(dict.fromkeys(m for m in [primary, *_split_csv(self.hf_fallback_models)] if m))

    @property
    def openrouter_model_candidates(self) -> list[str]:
        return list(dict.fromkeys([self.openrouter_model.strip(), *_split_csv(self.openrouter_fallback_models)]))


settings = Settings()
