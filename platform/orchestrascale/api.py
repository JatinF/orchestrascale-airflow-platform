"""Small read API for tenant showback.

The tenant comes from the bearer token. A path tenant that does not match
returns 404.
"""

from __future__ import annotations

from fastapi import FastAPI, Header, HTTPException

from orchestrascale.cost import showback

DEV_TOKENS = {
    "dev-team-a": "team-a",
    "dev-team-b": "team-b",
}


def create_app(events: list[dict] | None = None) -> FastAPI:
    ledger = list(events or [])
    app = FastAPI(title="OrchestraScale", version="0.1.0")
    app.state.events = ledger

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok", "real_customer_data": 0}

    @app.get("/v1/cost/{tenant}")
    def cost(tenant: str, authorization: str | None = Header(default=None)) -> dict:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="unauthorized")
        token = authorization.split(" ", 1)[1].strip()
        caller = DEV_TOKENS.get(token)
        if caller is None:
            raise HTTPException(status_code=401, detail="unauthorized")
        if caller != tenant:
            raise HTTPException(status_code=404, detail="tenant not found")
        report = showback([event for event in app.state.events if event["tenant"] == caller])
        return {"tenant": caller, "showback": report}

    return app
