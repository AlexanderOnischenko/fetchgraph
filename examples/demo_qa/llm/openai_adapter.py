from __future__ import annotations

import logging
import os
from typing import Any, Dict, Tuple
from urllib.parse import urlparse

from fetchgraph.core.protocols import LLMInvoke


class OpenAILLM(LLMInvoke):
    """Thin wrapper around the OpenAI ChatCompletions API."""

    logger = logging.getLogger(__name__)

    def __init__(
        self,
        *,
        api_key: str | None,
        base_url: str | None = None,
        plan_model: str,
        synth_model: str,
        plan_temperature: float = 0.0,
        synth_temperature: float = 0.2,
        timeout_s: float | None = None,
        retries: int | None = None,
        recover_empty_plan: bool = False,
    ):
        try:
            import openai
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise RuntimeError("openai package is required for OpenAILLM") from exc

        resolved_key = self._resolve_api_key(api_key)
        validated_base = self._validate_base_url(base_url)
        normalized_base = validated_base.rstrip("/") if validated_base else None

        self.client = openai.OpenAI(api_key=resolved_key, base_url=normalized_base)
        self.plan_model = plan_model
        self.synth_model = synth_model
        self.plan_temperature = plan_temperature
        self.synth_temperature = synth_temperature
        self.timeout_s = timeout_s
        self.retries = retries
        self.recover_empty_plan = recover_empty_plan
        if normalized_base:
            endpoint = f"{normalized_base}/chat/completions"
            self.logger.info("OpenAILLM using endpoint %s", endpoint)

    def _resolve_api_key(self, api_key: str | None) -> str:
        if api_key:
            if api_key.startswith("env:"):
                env_var = api_key.split(":", 1)[1]
                value = os.getenv(env_var)
                return value or "unused"
            return api_key

        env_key = os.getenv("OPENAI_API_KEY")
        return env_key or "unused"

    def _validate_base_url(self, base_url: str | None) -> str | None:
        if base_url in (None, ""):
            return None
        parsed = urlparse(base_url)
        if not (parsed.scheme and parsed.netloc):
            raise RuntimeError(f"Invalid base_url for OpenAI provider: {base_url!r}.")
        return base_url

    def _select_model(self, sender: str) -> Tuple[str, float]:
        if sender == "generic_plan":
            return self.plan_model, self.plan_temperature
        if sender == "generic_synth":
            return self.synth_model, self.synth_temperature
        return self.plan_model, self.plan_temperature

    def __call__(self, prompt: str, /, sender: str, *, recovery_columns: str | None = None) -> str:  # type: ignore[override]
        model, temperature = self._select_model(sender)
        may_recover = self.recover_empty_plan and sender == "generic_plan" and bool(recovery_columns)
        client = self.client
        options: Dict[str, Any] = {}
        if self.timeout_s is not None:
            options["timeout"] = self.timeout_s
        if self.retries is not None:
            options["max_retries"] = self.retries
        if may_recover:
            options["max_retries"] = 0
        if options:
            client = self.client.with_options(**options)

        if not model:
            raise RuntimeError("Model must be provided for OpenAI calls.")
        payload: Dict[str, Any] = {
            "model": model,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": temperature,
        }

        resp = client.chat.completions.create(**payload)
        choice = resp.choices[0]
        message = choice.message
        if (may_recover and not message.content and choice.finish_reason == "length"
                and not getattr(message, "tool_calls", None) and not getattr(message, "function_call", None)
                and not getattr(message, "refusal", None) and getattr(message, "parsed", None) is None):
            recovery = (prompt + "\nPlanning recovery. The response reached its length limit before emitting any answer."
                        f" Return one concise JSON plan object only, once. Physical columns: {recovery_columns}.")
            self.logger.info("Retrying length-limited empty plan with JSON-object response format")
            payload["messages"] = [{"role": "user", "content": recovery}]
            payload["response_format"] = {"type": "json_object"}
            message = client.chat.completions.create(**payload).choices[0].message
        return message.content or ""


__all__ = ["OpenAILLM"]
