"""Helpers to detect cryptofeed ExhaustedRetries and trigger restarts."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator

from cryptofeed.exceptions import ExhaustedRetries


@asynccontextmanager
async def feed_restart_guard(logger, feed_name: str) -> AsyncIterator[asyncio.Event]:
    """Yield an Event that is set when cryptofeed exhausts retries.

    We temporarily install a custom asyncio exception handler so that
    background tasks raising ExhaustedRetries don't go unnoticed. When
    that happens we mark the event, allowing callers to break their wait
    loop and rebuild the FeedHandler.
    """

    loop = asyncio.get_running_loop()
    restart_event = asyncio.Event()
    previous_handler = loop.get_exception_handler()

    def _exception_handler(loop, context) -> None:  # type: ignore[override]
        exception = context.get("exception")
        if isinstance(exception, ExhaustedRetries):
            logger.error("%s feed exhausted retries, scheduling restart", feed_name)
            restart_event.set()
            return
        if previous_handler:
            previous_handler(loop, context)
        else:
            loop.default_exception_handler(context)

    loop.set_exception_handler(_exception_handler)
    try:
        yield restart_event
    finally:
        loop.set_exception_handler(previous_handler)
