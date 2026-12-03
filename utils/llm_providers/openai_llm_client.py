from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
from threading import Lock
from typing import Any

import instructor
from openai import OpenAI
from pydantic import BaseModel

from config import Config
from utils.llm_providers.base import BaseLLMClient


class OpenAILLMClient(BaseLLMClient):
    """Singleton wrapper around the Instructor-patched OpenAI client."""

    _instance: "OpenAILLMClient | None" = None
    _instance_lock = Lock()

    def __new__(cls) -> "OpenAILLMClient":
        if cls._instance is None:
            with cls._instance_lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._client = None
        return cls._instance

    @property
    def api_base(self) -> str:
        return Config.OPENAI_BASE_URL

    @property
    def api_key(self) -> str:
        api_key = Config.OPENAI_API_KEY
        if not api_key:
            raise ValueError("OPENAI_API_KEY is not set in the configuration.")
        return api_key

    def get_client(self) -> instructor.Instructor:
        cached = self._client
        if cached is not None:
            return cached
        with self._instance_lock:
            if self._client is None:
                openai_client = OpenAI(
                    base_url=self.api_base,
                    api_key=self.api_key,
                )
                self._client = instructor.from_openai(
                    openai_client,
                    mode=instructor.Mode.MD_JSON,
                )
            return self._client

    def create_completions_parallel(
        self,
        prompts: list[str],
        model: str,
        response_model: type[BaseModel],
        max_workers: int = 8,
        max_retries: int = 3,
        max_tokens: int | None = None,
        temperature: float = 0,
    ) -> list[Any]:
        logger = logging.getLogger(__name__)
        logger.info("Starting parallel LLM calls: count=%d max_workers=%d", len(prompts), max_workers)
        results: list[Any | None] = [None] * len(prompts)

        def _call_with_retry(prompt: str, idx: int) -> tuple[int, Any | None]:
            for attempt in range(max_retries):
                try:
                    create_kwargs: dict[str, Any] = {
                        "model": model,
                        "response_model": response_model,
                        "messages": [{"role": "user", "content": prompt}],
                        "temperature": temperature,
                        "extra_body": {
                            "chat_template_kwargs": {"enable_thinking": False}
                        },
                    }
                    if max_tokens is not None:
                        create_kwargs["max_tokens"] = max_tokens
                    response = self.get_client().chat.completions.create(**create_kwargs)
                    return idx, response
                except Exception as exc:
                    logger.info(
                        "LLM call failed: idx=%d attempt=%d error=%s",
                        idx,
                        attempt,
                        type(exc).__name__,
                    )
                    if attempt == max_retries - 1:
                        return idx, None
            return idx, None

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                executor.submit(_call_with_retry, prompt, idx)
                for idx, prompt in enumerate(prompts)
            ]
            for future in as_completed(futures):
                idx, result = future.result()
                results[idx] = result

        logger.info("Parallel LLM calls completed: count=%d", len(prompts))
        return results


def get_openai_llm_client() -> "OpenAILLMClient":
    """Return the singleton OpenAI LLM client instance."""
    return OpenAILLMClient()
