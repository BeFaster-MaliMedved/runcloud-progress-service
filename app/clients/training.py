"""Training Plan Service internal snapshots (GET /internal/v1/progress/...), for rebuilding the
plan and workout projections. Authenticated with INTERNAL_PROGRESS_TOKEN (X-Internal-Token)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import httpx


class TrainingServiceError(Exception):
    pass


class TrainingClient:
    def __init__(self, base_url: str, token: str, http: httpx.Client) -> None:
        self.base_url = base_url.rstrip("/")
        self.headers = {"X-Internal-Token": token}
        self.http = http

    def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        try:
            response = self.http.get(f"{self.base_url}{path}", params=params, headers=self.headers)
        except httpx.HTTPError as exc:
            raise TrainingServiceError(f"Training Plan Service unreachable ({exc})") from None
        if response.status_code != 200:
            raise TrainingServiceError(
                f"Training Plan Service answered {response.status_code} for {path}"
            )
        return response.json()

    def user_plans(self, user_key: str) -> list[dict[str, Any]]:
        return self._get("/internal/v1/progress/plans", {"user_key": user_key})["plans"]

    def user_keys(self) -> Iterator[str]:
        after: str | None = None
        while True:
            params: dict[str, Any] = {"limit": 500}
            if after:
                params["after"] = after
            page = self._get("/internal/v1/progress/users", params)
            yield from page["user_keys"]
            after = page["next_after"]
            if not after:
                return
