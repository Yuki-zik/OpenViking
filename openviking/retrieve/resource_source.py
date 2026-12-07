# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0

"""Resolve an imported resource's original link from its ancestor summaries."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from openviking.core.namespace import classify_uri
from openviking.pyagfs.exceptions import AGFSNotFoundError
from openviking.storage.abstract_overview import (
    AbstractOverviewDocument,
    AbstractOverviewFormatError,
    parse_abstract_overview,
)
from openviking_cli.exceptions import NotFoundError

if TYPE_CHECKING:
    from openviking.server.identity import RequestContext
    from openviking.service.fs_service import FSService


async def resource_source_links(
    uris: list[str], *, fs: FSService, ctx: RequestContext
) -> dict[str, str]:
    """Share ancestor reads within this request and honor the caller's access."""
    semaphore = asyncio.Semaphore(10)
    cache: dict[str, asyncio.Task[AbstractOverviewDocument | None]] = {}

    async def read_summary(directory: str) -> AbstractOverviewDocument | None:
        async with semaphore:
            for name in (".abstract.md", ".overview.md"):
                try:
                    raw = await fs.read_visible(f"{directory}/{name}", ctx=ctx)
                except (AGFSNotFoundError, FileNotFoundError, NotFoundError):
                    continue
                except Exception:
                    return None
                try:
                    return parse_abstract_overview(raw)
                except (AbstractOverviewFormatError, TypeError):
                    return None
        return None

    async def lookup(uri: str) -> str:
        try:
            classification = classify_uri(uri)
        except ValueError:
            return ""
        parts = classification.parts
        if classification.scope == "resources":
            namespace_depth = 1
        elif (
            classification.content_index is not None
            and parts[classification.content_index] == "resources"
        ):
            namespace_depth = classification.content_index + 1
        else:
            return ""
        for depth in range(len(parts) - 1, namespace_depth, -1):
            directory = "viking://" + "/".join(parts[:depth])
            if directory not in cache:
                cache[directory] = asyncio.create_task(read_summary(directory))
            document = await cache[directory]
            if document is None or document.metadata.get("directory") != directory + "/":
                break
            source = document.metadata.get("source")
            if source is not None:
                link = source["uri"]
                try:
                    parsed = urlsplit(link)
                except ValueError:
                    return ""
                if (
                    parsed.scheme in {"http", "https"}
                    and parsed.hostname
                    and parsed.username is None
                    and not any(character.isspace() for character in link)
                ):
                    return link
                # An import with a non-clickable origin owns this subtree too.
                break
        return ""

    results = await asyncio.gather(*(lookup(uri) for uri in uris))
    return {uri: link for uri, link in zip(uris, results, strict=True) if link}
