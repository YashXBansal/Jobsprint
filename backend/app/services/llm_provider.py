import json
from typing import Type, TypeVar
import httpx
from pydantic import BaseModel
from app.core.config import settings

T = TypeVar("T", bound=BaseModel)


class LLMProvider:
    """
    Provider-agnostic structured JSON LLM client.
    Supports OpenAI-compatible endpoints, Google Gemini, or deterministic local fallback.
    """

    def __init__(self) -> None:
        self.provider = settings.LLM_PROVIDER.lower()
        self.api_key = settings.LLM_API_KEY
        self.model = settings.LLM_MODEL

    def is_configured(self) -> bool:
        return self.provider in {"openai", "gemini"} and bool(self.api_key.strip())

    def generate_structured(self, system_prompt: str, user_prompt: str, response_model: Type[T]) -> T:
        if not self.is_configured():
            raise RuntimeError("LLM provider is not configured with an API key.")

        schema_json = json.dumps(response_model.model_json_schema())
        enforced_system = (
            f"{system_prompt}\n\n"
            f"CRITICAL RULES:\n"
            f"1. Output ONLY valid JSON matching this schema:\n{schema_json}\n"
            f"2. NEVER fabricate employment history, internships, skills, metrics, degrees, or dates.\n"
            f"3. Leave unknown fields as null or empty lists."
        )

        if self.provider == "openai":
            raw_json = self._call_openai(enforced_system, user_prompt)
        elif self.provider == "gemini":
            raw_json = self._call_gemini(enforced_system, user_prompt)
        else:
            raise ValueError(f"Unsupported LLM provider: {self.provider}")

        return response_model.model_validate_json(raw_json)

    def _call_openai(self, system_prompt: str, user_prompt: str) -> str:
        url = "https://api.openai.com/v1/chat/completions"
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        payload = {
            "model": self.model,
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        with httpx.Client(timeout=45.0) as client:
            resp = client.post(url, headers=headers, json=payload)
            resp.raise_for_status()
            return resp.json()["choices"][0]["message"]["content"]

    def _call_gemini(self, system_prompt: str, user_prompt: str) -> str:
        model_name = self.model or "gemini-2.5-flash"
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={self.api_key}"
        payload = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "temperature": 0.0,
                "responseMimeType": "application/json",
            },
        }
        with httpx.Client(timeout=45.0) as client:
            resp = client.post(url, json=payload)
            resp.raise_for_status()
            return resp.json()["candidates"][0]["content"]["parts"][0]["text"]