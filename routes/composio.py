"""
Composio integration routes — per-user OAuth orchestration.

The agent builder (squidgy_agent_builder) provisions a Composio Custom MCP
Server per agent at deploy time. These routes handle the *runtime* half: when
a user wants to use a Composio-powered agent, they need to OAuth their own
Slack / Gmail / etc. accounts to Composio, scoped to a `composio_user_id`
(which mirrors the Squidgy user_id). Once active, the agent's N8N workflow
calls Composio's MCP with `?user_id=<composio_user_id>` and Composio routes
to the right end-user's connections.

Endpoints:
  POST  /api/composio/connect     start OAuth for (user, toolkit)
  POST  /api/composio/callback    Composio webhook on OAuth completion
  GET   /api/composio/status      list a user's active connections
  DELETE /api/composio/connection revoke (user, toolkit)

Persistence: composio_connections table, see
squidgy_updated_ui/database/composio_integration.sql
"""

import os
import logging
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from supabase import Client, create_client

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/composio", tags=["composio"])

COMPOSIO_API_BASE = "https://backend.composio.dev/api/v3"

SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY") or os.getenv("SUPABASE_KEY")
COMPOSIO_API_KEY = os.getenv("COMPOSIO_API_KEY")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY) if SUPABASE_URL and SUPABASE_KEY else None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# In-memory cache of toolkit -> auth_config_id. Composio creates a managed
# auth_config the first time you connect a toolkit through the dashboard; we
# look it up here so we don't hardcode the IDs in env. Cache survives the
# process lifetime — if a new toolkit is added at runtime, restart the API.
_AUTH_CONFIG_CACHE: dict[str, str] = {}


def _composio_headers() -> dict[str, str]:
    if not COMPOSIO_API_KEY:
        raise HTTPException(status_code=500, detail="COMPOSIO_API_KEY is not configured")
    return {
        "X-API-Key": COMPOSIO_API_KEY,
        "Content-Type": "application/json",
    }


async def _resolve_auth_config_id(toolkit: str) -> str:
    """Look up the (Composio-managed) auth config for a toolkit. Cached."""
    if toolkit in _AUTH_CONFIG_CACHE:
        return _AUTH_CONFIG_CACHE[toolkit]

    async with httpx.AsyncClient(timeout=15) as client:
        # The auth_configs endpoint doesn't filter by toolkit slug directly,
        # so we list and match. Most accounts will have <50 auth configs.
        resp = await client.get(f"{COMPOSIO_API_BASE}/auth_configs", headers=_composio_headers())
        resp.raise_for_status()
        items = resp.json().get("items", [])

    for item in items:
        # Each auth config name typically follows "<toolkit>-<short hash>".
        name = (item.get("name") or "").lower()
        if name.startswith(f"{toolkit.lower()}-") or name == toolkit.lower():
            _AUTH_CONFIG_CACHE[toolkit] = item["id"]
            return item["id"]

    raise HTTPException(
        status_code=404,
        detail=(
            f"No auth config found for toolkit '{toolkit}'. "
            f"Connect this toolkit once in the Composio dashboard so an auth_config is created, "
            f"then retry."
        ),
    )


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------

class ConnectRequest(BaseModel):
    user_id: str
    toolkit: str


class ConnectResponse(BaseModel):
    redirect_url: str
    connection_id: str
    status: str  # 'initiated'


class StatusResponse(BaseModel):
    user_id: str
    connections: list[dict]


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@router.post("/connect", response_model=ConnectResponse)
async def connect(req: ConnectRequest):
    """
    Initiate a Composio OAuth flow for the (user, toolkit) pair.
    Returns the URL the user should open to authorize.
    """
    if not supabase:
        raise HTTPException(status_code=500, detail="Supabase is not configured")

    auth_config_id = await _resolve_auth_config_id(req.toolkit)
    composio_user_id = req.user_id  # 1:1 mapping for now

    payload = {
        "auth_config": {"id": auth_config_id},
        "connection": {"user_id": composio_user_id},
    }

    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.post(
            f"{COMPOSIO_API_BASE}/connected_accounts",
            headers=_composio_headers(),
            json=payload,
        )
        if resp.status_code >= 400:
            logger.warning("Composio connect failed: %s %s", resp.status_code, resp.text)
            raise HTTPException(status_code=resp.status_code, detail=resp.text)
        data = resp.json()

    connection_id = data.get("id")
    redirect_url = data.get("redirect_url") or data.get("redirect_uri")
    if not (connection_id and redirect_url):
        raise HTTPException(status_code=502, detail="Unexpected Composio response shape")

    # Upsert the row keyed on (user_id, toolkit). Status flips to 'active' when
    # the OAuth callback fires.
    supabase.table("composio_connections").upsert(
        {
            "user_id": req.user_id,
            "toolkit": req.toolkit,
            "composio_connection_id": connection_id,
            "composio_user_id": composio_user_id,
            "status": "initiated",
            "redirect_url": redirect_url,
        },
        on_conflict="user_id,toolkit",
    ).execute()

    return ConnectResponse(redirect_url=redirect_url, connection_id=connection_id, status="initiated")


@router.post("/callback")
async def callback(payload: dict):
    """
    Composio webhook on OAuth state changes. We look up the connection by id
    (Composio sends `connection_id` or nests it under `data.id`) and mirror the
    new status into our table. Composio sends `status: "ACTIVE"` on success.
    """
    if not supabase:
        raise HTTPException(status_code=500, detail="Supabase is not configured")

    # Be tolerant of both shapes Composio has used historically.
    connection_id = (
        payload.get("connection_id")
        or payload.get("id")
        or payload.get("data", {}).get("id")
    )
    raw_status = (
        payload.get("status")
        or payload.get("data", {}).get("status")
        or "active"
    ).lower()

    if not connection_id:
        raise HTTPException(status_code=400, detail="Missing connection_id in payload")

    status = "active" if raw_status == "active" else raw_status

    update = {"status": status, "updated_at": datetime.now(timezone.utc).isoformat()}
    if status == "active":
        update["connected_at"] = datetime.now(timezone.utc).isoformat()

    result = (
        supabase.table("composio_connections")
        .update(update)
        .eq("composio_connection_id", connection_id)
        .execute()
    )
    return {"success": True, "updated": len(result.data) if result.data else 0}


@router.get("/status", response_model=StatusResponse)
async def status(user_id: str = Query(...)):
    """List a user's connections grouped by toolkit. Used by the frontend to
    render Connect/Reconnect buttons per agent."""
    if not supabase:
        raise HTTPException(status_code=500, detail="Supabase is not configured")

    rows = (
        supabase.table("composio_connections")
        .select("toolkit, status, connected_at, composio_connection_id")
        .eq("user_id", user_id)
        .execute()
    )
    return StatusResponse(user_id=user_id, connections=rows.data or [])


@router.delete("/connection")
async def disconnect(user_id: str = Query(...), toolkit: str = Query(...)):
    """Revoke a user's connection. Calls Composio's delete endpoint and marks
    our row as 'revoked' rather than deleting it (audit trail)."""
    if not supabase:
        raise HTTPException(status_code=500, detail="Supabase is not configured")

    row = (
        supabase.table("composio_connections")
        .select("composio_connection_id")
        .eq("user_id", user_id)
        .eq("toolkit", toolkit)
        .single()
        .execute()
    )
    composio_id: Optional[str] = row.data.get("composio_connection_id") if row.data else None
    if not composio_id:
        raise HTTPException(status_code=404, detail="Connection not found")

    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.delete(
            f"{COMPOSIO_API_BASE}/connected_accounts/{composio_id}",
            headers=_composio_headers(),
        )
        # 404 means already gone on Composio's side — still mark revoked locally
        if resp.status_code >= 400 and resp.status_code != 404:
            logger.warning("Composio disconnect failed: %s %s", resp.status_code, resp.text)
            raise HTTPException(status_code=resp.status_code, detail=resp.text)

    supabase.table("composio_connections").update(
        {"status": "revoked", "updated_at": datetime.now(timezone.utc).isoformat()}
    ).eq("user_id", user_id).eq("toolkit", toolkit).execute()

    return {"success": True}
