import asyncio
import json
import math
from dataclasses import dataclass

import httpx

from .config import Settings, authorization

# Leave a slice of the retrieval deadline for the loading transaction that
# runs after this call, so a slow gateway can never turn a partial rerank into
# a DEADLINE_EXCEEDED for the whole search.
DEADLINE_RESERVE_SECONDS = 0.5

DEGRADE_DISABLED = "disabled"
DEGRADE_UNCONFIGURED = "unconfigured"
DEGRADE_TIMEOUT = "timeout"
DEGRADE_BUSY = "busy"
DEGRADE_UNAUTHORIZED = "unauthorized"
DEGRADE_FORBIDDEN = "forbidden"
DEGRADE_UPSTREAM = "upstream_error"
DEGRADE_INVALID = "invalid_response"


class RerankError(Exception):
    """Rerank is best effort: the caller degrades to the fused order."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Ranking:
    """Ordered candidate positions paired with the reranker's scores."""

    order: list[int]
    scores: dict[int, float]


def decode_ranking(payload, count: int) -> Ranking:
    """Return candidate indexes and scores ordered by relevance, best first."""
    try:
        results = payload["results"]
        if not isinstance(results, list) or not results:
            raise ValueError
        ranked = []
        scores: dict[int, float] = {}
        for item in results:
            index, score = item["index"], item["relevance_score"]
            if type(index) is not int or not 0 <= index < count or index in scores:
                raise ValueError
            if type(score) not in (int, float) or not math.isfinite(score):
                raise ValueError
            value = float(score)
            scores[index] = value
            ranked.append((-value, index))
    except (KeyError, TypeError, ValueError) as error:
        raise RerankError(DEGRADE_INVALID) from error
    # Documents the upstream left out keep no score, so they follow the scored
    # ones in their original order instead of disappearing from the results,
    # capped at or below the minimum scored value to keep result scores monotonic.
    ordered = [index for _, index in sorted(ranked)]
    unscored = [index for index in range(count) if index not in scores]
    if unscored:
        fallback = min(0.0, min(scores.values()))
        for index in unscored:
            scores[index] = fallback
    return Ranking(order=ordered + unscored, scores=scores)


class Rerank:
    def __init__(self, client: httpx.AsyncClient, settings: Settings):
        self.client = client
        self.url = settings.gateway_url.rstrip("/") + "/v1/rerank"
        self.model = settings.rerank_model
        self.auth = authorization(settings.service_token)

    async def rank(
        self,
        query: str,
        documents: list[str],
        parent_request_id: str,
        deadline: float,
        *,
        delegation_token: str | None = None,
    ) -> Ranking:
        """Rank document positions against the query, best first.

        A single attempt keeps the total deadline predictable: every failure
        raises RerankError with a stable reason code instead of retrying.
        """
        headers = {
            "Authorization": self.auth,
            "Content-Type": "application/json",
            "X-Parent-Request-Id": parent_request_id,
        }
        if delegation_token:
            headers["X-On-Behalf-Of"] = delegation_token
        body = json.dumps(
            {"model": self.model, "query": query, "documents": documents},
            ensure_ascii=False,
        ).encode()
        remaining = deadline - asyncio.get_running_loop().time()
        remaining -= DEADLINE_RESERVE_SECONDS
        if remaining <= 0:
            raise RerankError(DEGRADE_TIMEOUT)
        try:
            async with asyncio.timeout(remaining):
                response = await self.client.post(
                    self.url, content=body, headers=headers
                )
        except TimeoutError as error:
            raise RerankError(DEGRADE_TIMEOUT) from error
        except httpx.RequestError as error:
            raise RerankError(DEGRADE_UPSTREAM) from error
        status = response.status_code
        if status in (401, 403, 404, 429):
            raise RerankError(
                {
                    401: DEGRADE_UNAUTHORIZED,
                    403: DEGRADE_FORBIDDEN,
                    404: DEGRADE_UNCONFIGURED,
                    429: DEGRADE_BUSY,
                }[status]
            )
        if not response.is_success:
            raise RerankError(DEGRADE_UPSTREAM)
        try:
            payload = response.json()
        except ValueError as error:
            raise RerankError(DEGRADE_INVALID) from error
        return decode_ranking(payload, len(documents))
