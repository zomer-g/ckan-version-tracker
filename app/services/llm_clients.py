"""LLM clients for public request paths, with bounded time and retries.

Both SDKs default to a 600-second timeout and two retries. On a request path
that is a ten-minute wait per call, so a slow provider ties up the server's
connection pool and takes every other route down with it. Every public call goes
through these helpers instead: a per-attempt timeout, one retry, and an overall
deadline (``deadline``) that also covers the retry.
"""
from __future__ import annotations

import asyncio
from typing import Awaitable, TypeVar

from app.config import settings

T = TypeVar("T")

DEEPSEEK_BASE_URL = "https://api.deepseek.com"


def anthropic_client():
    from anthropic import AsyncAnthropic

    return AsyncAnthropic(api_key=settings.anthropic_api_key,
                          timeout=settings.llm_request_timeout_s,
                          max_retries=settings.llm_max_retries)


def deepseek_client(base_url: str = DEEPSEEK_BASE_URL):
    from openai import AsyncOpenAI

    return AsyncOpenAI(api_key=settings.deepseek_api_key, base_url=base_url,
                       timeout=settings.llm_request_timeout_s,
                       max_retries=settings.llm_max_retries)


async def deadline(call: Awaitable[T]) -> T:
    """Await ``call`` for at most ``llm_call_deadline_s``; TimeoutError past it."""
    return await asyncio.wait_for(call, timeout=settings.llm_call_deadline_s)
