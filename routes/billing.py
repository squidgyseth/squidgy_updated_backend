"""
Billing routes — Stripe Checkout + webhook.

Endpoints:
  POST /api/billing/checkout  — create a Checkout Session for a subscription product
  POST /api/billing/webhook   — receive Stripe events; mirror subscriptions and refresh entitlements

Pricing model (see migration 003): one product/price ($199/mo). The "early bird"
$99 rate is achieved by attaching a Stripe coupon at checkout time, gated by a
valid entry in public.limited_activation_codes (see migration 004).
"""

import os
import logging
from typing import Optional
from datetime import datetime, timezone

import stripe
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field
from supabase import create_client, Client

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/billing", tags=["billing"])

STRIPE_SECRET_KEY = os.getenv("STRIPE_SECRET_KEY_TEST") or os.getenv("STRIPE_SECRET_KEY")
STRIPE_WEBHOOK_SECRET = os.getenv("STRIPE_WEBHOOK_SECRET")
SUPABASE_URL = os.getenv("SUPABASE_DEV_URL") or os.getenv("SUPABASE_URL")
SUPABASE_SERVICE_KEY = os.getenv("SUPABASE_DEV_SERVICE_KEY") or os.getenv("SUPABASE_SERVICE_KEY")

stripe.api_key = STRIPE_SECRET_KEY


def _supabase() -> Client:
    if not SUPABASE_URL or not SUPABASE_SERVICE_KEY:
        raise HTTPException(500, "Supabase not configured")
    return create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY)


# ---------------------------------------------------------------------------
# Auth: Bearer JWT → Supabase user
# ---------------------------------------------------------------------------

_bearer = HTTPBearer(auto_error=True)


class CurrentUser(BaseModel):
    id: str
    email: Optional[str] = None


def get_current_user(creds: HTTPAuthorizationCredentials = Depends(_bearer)) -> CurrentUser:
    """Verify a Supabase access token and return the user. Raises 401 on failure.

    Validates by calling Supabase auth.get_user(token). For high-throughput
    endpoints, switch to local JWT verification with SUPABASE_JWT_SECRET.
    """
    sb = _supabase()
    try:
        result = sb.auth.get_user(creds.credentials)
    except Exception:
        raise HTTPException(401, "Invalid or expired token")
    user = getattr(result, "user", None)
    if not user or not getattr(user, "id", None):
        raise HTTPException(401, "Invalid or expired token")
    return CurrentUser(id=user.id, email=getattr(user, "email", None))


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------

class CheckoutRequest(BaseModel):
    account_id: Optional[str] = Field(None, description="Account id; defaults to authenticated user id")
    price_id: str = Field(..., description="Stripe price id, e.g. price_1TQRJrS6tAD9tyl4PrkUI48g")
    invite_code: Optional[str] = Field(None, description="Optional limited_activation_codes.code")
    success_url: str
    cancel_url: str


class CheckoutResponse(BaseModel):
    session_id: str
    url: str
    discount_applied: bool
    invite_code_validated: Optional[bool] = None


class PortalRequest(BaseModel):
    return_url: str


class PortalResponse(BaseModel):
    url: str


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _resolve_invite_code(code: str, user_id: str) -> Optional[str]:
    """
    Look up the Stripe coupon id linked to an invite code.
    Returns None if the code doesn't exist, is inactive, or has no coupon.
    Usage caps and per-user uniqueness are enforced by the frontend signup flow
    (validate_and_use_limited_code RPC) — by the time we get here the code has
    already been claimed and counted, so we only resolve to the coupon.
    """
    sb = _supabase()
    res = (
        sb.table("limited_activation_codes")
        .select("is_active,expires_at,stripe_coupon_id")
        .eq("code", code)
        .limit(1)
        .execute()
    )
    rows = res.data or []
    if not rows:
        return None
    row = rows[0]
    if not row.get("is_active"):
        return None
    if row.get("expires_at"):
        expires = datetime.fromisoformat(row["expires_at"].replace("Z", "+00:00"))
        if expires < datetime.now(timezone.utc):
            return None
    return row.get("stripe_coupon_id")


def _find_or_create_customer(user_id: str, email: Optional[str]) -> str:
    """Look up Stripe customer for this user; create if missing. Cached via metadata search."""
    existing = stripe.Customer.search(query=f'metadata["squidgy_user_id"]:"{user_id}"', limit=1)
    if existing.data:
        return existing.data[0].id
    customer = stripe.Customer.create(
        email=email,
        metadata={"squidgy_user_id": user_id},
    )
    return customer.id


def _refresh_entitlements(subscription_id: str) -> None:
    """Recompute entitlement rows for a subscription. Idempotent."""
    sb = _supabase()
    sub_res = sb.table("subscriptions").select("*").eq("id", subscription_id).limit(1).execute()
    if not sub_res.data:
        return
    sub = sub_res.data[0]
    prod_res = sb.table("products").select("*").eq("id", sub["product_id"]).limit(1).execute()
    if not prod_res.data:
        return
    prod = prod_res.data[0]

    sb.table("entitlements").delete().eq("source_subscription_id", subscription_id).execute()
    if sub["status"] in ("active", "trialing"):
        bundle_ids = prod.get("bundle_team_ids") or []
        if bundle_ids:
            # Bundle product → one entitlement row per included team
            rows = [
                {
                    "account_id": sub["account_id"],
                    "whitelabel_id": sub["whitelabel_id"],
                    "team_id": tid,
                    "included_units": prod.get("included_units"),
                    "period_start": sub["current_period_start"],
                    "period_end": sub["current_period_end"],
                    "source_subscription_id": subscription_id,
                }
                for tid in bundle_ids
            ]
            sb.table("entitlements").insert(rows).execute()
        else:
            # Single-team or single-agent product
            sb.table("entitlements").insert({
                "account_id": sub["account_id"],
                "whitelabel_id": sub["whitelabel_id"],
                "team_id": prod.get("team_id"),
                "agent_id": prod.get("agent_id"),
                "included_units": prod.get("included_units"),
                "period_start": sub["current_period_start"],
                "period_end": sub["current_period_end"],
                "source_subscription_id": subscription_id,
            }).execute()


# ---------------------------------------------------------------------------
# POST /api/billing/checkout
# ---------------------------------------------------------------------------

@router.post("/checkout", response_model=CheckoutResponse)
async def create_checkout_session(req: CheckoutRequest, user: CurrentUser = Depends(get_current_user)):
    if not stripe.api_key:
        raise HTTPException(500, "Stripe not configured")

    sb = _supabase()
    prod_res = sb.table("products").select("*").eq("stripe_price_id", req.price_id).eq("active", True).limit(1).execute()
    if not prod_res.data:
        raise HTTPException(404, f"No active product for price {req.price_id}")
    product = prod_res.data[0]

    coupon_id: Optional[str] = None
    invite_validated: Optional[bool] = None
    if req.invite_code:
        coupon_id = _resolve_invite_code(req.invite_code, user.id)
        invite_validated = coupon_id is not None or _invite_exists_but_no_discount(req.invite_code)

    customer_id = _find_or_create_customer(user.id, user.email)
    account_id = req.account_id or user.id

    purchase_type = product.get("purchase_type") or "subscription"
    is_one_off = purchase_type == "one_off"

    base_metadata = {
        "squidgy_user_id": user.id,
        "squidgy_account_id": account_id,
        "whitelabel_id": product["whitelabel_id"],
        "product_id": product["id"],
        "purchase_type": purchase_type,
        "invite_code": req.invite_code or "",
    }

    session_kwargs: dict = {
        "mode": "payment" if is_one_off else "subscription",
        "customer": customer_id,
        "line_items": [{"price": req.price_id, "quantity": 1}],
        "success_url": req.success_url,
        "cancel_url": req.cancel_url,
        "client_reference_id": account_id,
        "metadata": base_metadata,
    }
    if not is_one_off:
        subscription_data: dict = {
            "metadata": {
                "squidgy_account_id": account_id,
                "whitelabel_id": product["whitelabel_id"],
                "product_id": product["id"],
            },
        }
        trial_days = int(product.get("trial_period_days") or 0)
        if trial_days > 0:
            subscription_data["trial_period_days"] = trial_days
        session_kwargs["subscription_data"] = subscription_data

    if coupon_id:
        session_kwargs["discounts"] = [{"coupon": coupon_id}]
    else:
        session_kwargs["allow_promotion_codes"] = True

    session = stripe.checkout.Session.create(**session_kwargs)
    return CheckoutResponse(
        session_id=session.id,
        url=session.url,
        discount_applied=bool(coupon_id),
        invite_code_validated=invite_validated,
    )


# ---------------------------------------------------------------------------
# Usage tracking (called from agent chokepoint; surfaced in /me/usage)
# ---------------------------------------------------------------------------

def record_usage(account_id: str, agent_id: Optional[str], event_type: str = "message",
                 units: int = 1, whitelabel_id: str = "squidgy",
                 request_id: Optional[str] = None) -> None:
    """Record a usage event. Idempotent on request_id.
    If the user is on a metered subscription, also push a Stripe meter event."""
    sb = _supabase()
    try:
        ins = sb.table("usage_events").insert({
            "account_id": account_id,
            "whitelabel_id": whitelabel_id,
            "agent_id": agent_id,
            "event_type": event_type,
            "units": units,
            "request_id": request_id,
        }).execute()
        event_row_id = ins.data[0]["id"] if ins.data else None
    except Exception as e:
        msg = str(e).lower()
        if "duplicate" in msg or "23505" in msg:
            return
        logger.warning(f"record_usage failed: {e}")
        return

    # Best-effort: report to Stripe meter if the matching product has one
    try:
        _maybe_report_meter_event(account_id, agent_id, units, request_id, event_row_id)
    except Exception as e:
        logger.warning(f"meter event push failed (non-fatal): {e}")


def _maybe_report_meter_event(account_id: str, agent_id: Optional[str], units: int,
                              request_id: Optional[str], event_row_id: Optional[str]) -> None:
    """If the account holds a subscription whose product has a stripe_meter_id,
    push a Stripe billing meter event under the customer."""
    sb = _supabase()
    # Find an active subscription for this account whose product has a meter
    subs = (
        sb.table("subscriptions")
        .select("id,stripe_customer_id,product_id")
        .eq("account_id", account_id)
        .in_("status", ["active", "trialing"])
        .limit(5)
        .execute()
    )
    if not subs.data:
        return
    product_ids = [s["product_id"] for s in subs.data]
    prods = sb.table("products").select("id,stripe_meter_id,stripe_meter_event_name,agent_id") \
        .in_("id", product_ids).execute()
    target = None
    for p in prods.data or []:
        if not p.get("stripe_meter_id"):
            continue
        # Prefer per-agent product if it matches; otherwise team product
        if agent_id and p.get("agent_id") and p["agent_id"] == agent_id:
            target = p
            break
        if not target:
            target = p
    if not target:
        return
    sub = next((s for s in subs.data if s["product_id"] == target["id"]), None) or subs.data[0]

    event_name = target.get("stripe_meter_event_name") or "ai_message"
    payload = {
        "event_name": event_name,
        "payload[stripe_customer_id]": sub["stripe_customer_id"],
        "payload[value]": str(units),
    }
    if request_id:
        payload["identifier"] = request_id  # Stripe-side dedupe key

    import urllib.parse
    body = urllib.parse.urlencode(payload)
    import urllib.request
    req = urllib.request.Request(
        "https://api.stripe.com/v1/billing/meter_events",
        data=body.encode(),
        headers={
            "Authorization": f"Bearer {STRIPE_SECRET_KEY}",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )
    try:
        resp = urllib.request.urlopen(req, timeout=5)
        meter_event_body = resp.read().decode()
        import json as _json
        meter_event = _json.loads(meter_event_body)
        meter_event_id = meter_event.get("id") or meter_event.get("identifier")
        if event_row_id:
            sb.table("usage_events").update({
                "reported_to_stripe_at": datetime.now(timezone.utc).isoformat(),
                "stripe_meter_event_id": meter_event_id,
            }).eq("id", event_row_id).execute()
    except Exception as e:
        logger.warning(f"Stripe meter event POST failed: {e}")


class MyUsageRow(BaseModel):
    agent_id: Optional[str]
    event_type: str
    total_units: int


class MyUsageResponse(BaseModel):
    period_start: str
    period_end: str
    total_units: int
    by_agent: list[MyUsageRow]


@router.get("/me/usage", response_model=MyUsageResponse)
async def list_my_usage(user: CurrentUser = Depends(get_current_user),
                        whitelabel_id: str = "squidgy"):
    """Aggregate usage for the authenticated user across the current billing
    period. Period derived from the user's active entitlement; defaults to the
    last 30 days if none."""
    sb = _supabase()
    now = datetime.now(timezone.utc)

    ent_res = (
        sb.table("entitlements")
        .select("period_start,period_end")
        .eq("account_id", user.id)
        .eq("whitelabel_id", whitelabel_id)
        .gt("period_end", now.isoformat())
        .order("period_end", desc=True)
        .limit(1)
        .execute()
    )
    if ent_res.data:
        ps = ent_res.data[0]["period_start"]
        pe = ent_res.data[0]["period_end"]
    else:
        ps = (now.replace(hour=0, minute=0, second=0, microsecond=0).replace(day=1)).isoformat()
        pe = now.isoformat()

    rows = (
        sb.table("usage_events")
        .select("agent_id,event_type,units")
        .eq("account_id", user.id)
        .eq("whitelabel_id", whitelabel_id)
        .gte("occurred_at", ps)
        .lte("occurred_at", pe)
        .execute()
    )
    bucket: dict[tuple, int] = {}
    total = 0
    for r in rows.data or []:
        key = (r.get("agent_id"), r["event_type"])
        bucket[key] = bucket.get(key, 0) + (r.get("units") or 0)
        total += (r.get("units") or 0)
    by_agent = [MyUsageRow(agent_id=k[0], event_type=k[1], total_units=v) for k, v in bucket.items()]
    return MyUsageResponse(period_start=ps, period_end=pe, total_units=total, by_agent=by_agent)


# ---------------------------------------------------------------------------
# Entitlement check (used by other routes, not exposed)
# ---------------------------------------------------------------------------

def has_entitlement(account_id: str, whitelabel_id: str,
                    team_id: Optional[str] = None,
                    agent_id: Optional[str] = None) -> bool:
    """True if the account has an active (non-expired) entitlement matching
    the given team_id or agent_id under the given whitelabel."""
    if not (team_id or agent_id):
        return False
    sb = _supabase()
    q = sb.table("entitlements").select("id,period_end") \
        .eq("account_id", account_id) \
        .eq("whitelabel_id", whitelabel_id) \
        .gt("period_end", datetime.now(timezone.utc).isoformat())
    if team_id:
        q = q.eq("team_id", team_id)
    if agent_id:
        q = q.eq("agent_id", agent_id)
    res = q.limit(1).execute()
    return bool(res.data)


def assert_entitled_for_agent(account_id: str, agent_name: str,
                              whitelabel_id: str = "squidgy") -> None:
    """Raise 403 if a billing requirement exists for this (agent_name, whitelabel_id)
    and the account does not hold a matching entitlement.
    No requirement row = open access (no gating)."""
    sb = _supabase()
    req = (
        sb.table("agent_billing_requirements")
        .select("required_team_id,required_agent_id")
        .eq("agent_name", agent_name)
        .eq("whitelabel_id", whitelabel_id)
        .eq("active", True)
        .limit(1)
        .execute()
    )
    if not req.data:
        return  # no gating configured for this agent
    rule = req.data[0]
    team_id = rule.get("required_team_id")
    agent_id = rule.get("required_agent_id")
    # Either the team OR the per-agent entitlement satisfies the gate
    if team_id and has_entitlement(account_id, whitelabel_id, team_id=team_id):
        return
    if agent_id and has_entitlement(account_id, whitelabel_id, agent_id=agent_id):
        return
    raise HTTPException(
        status_code=402,
        detail={
            "error": "subscription_required",
            "agent_name": agent_name,
            "required_team_id": rule.get("required_team_id"),
            "required_agent_id": rule.get("required_agent_id"),
            "whitelabel_id": whitelabel_id,
        },
    )


# ---------------------------------------------------------------------------
# GET /api/billing/products
# ---------------------------------------------------------------------------

class ProductView(BaseModel):
    sku: str
    name: str
    team_id: Optional[str]
    agent_id: Optional[str]
    whitelabel_id: str
    currency: str
    stripe_price_id: str
    base_monthly_cents: int
    trial_period_days: int = 0
    billing_interval: str = "month"
    purchase_type: str = "subscription"
    included_units: Optional[int] = None
    bundle_team_ids: Optional[list[str]] = None
    bundle_label: Optional[str] = None


class ProductsResponse(BaseModel):
    products: list[ProductView]


@router.get("/products", response_model=ProductsResponse)
async def list_products(whitelabel_id: str = "squidgy"):
    """Public catalogue: returns active products for a whitelabel.
    Used by the frontend to render pricing cards without hardcoding price ids."""
    sb = _supabase()
    res = (
        sb.table("products")
        .select("sku,name,team_id,agent_id,whitelabel_id,currency,stripe_price_id,"
                "base_monthly_cents,trial_period_days,billing_interval,purchase_type,"
                "included_units,bundle_team_ids,bundle_label")
        .eq("whitelabel_id", whitelabel_id)
        .eq("active", True)
        .execute()
    )
    return ProductsResponse(products=[ProductView(**r) for r in (res.data or [])])


# ---------------------------------------------------------------------------
# GET /api/billing/me/entitlements
# ---------------------------------------------------------------------------

class MyEntitlement(BaseModel):
    team_id: Optional[str]
    agent_id: Optional[str]
    whitelabel_id: str
    period_end: str
    included_units: Optional[int] = None


class MyEntitlementsResponse(BaseModel):
    entitlements: list[MyEntitlement]


@router.get("/me/entitlements", response_model=MyEntitlementsResponse)
async def list_my_entitlements(user: CurrentUser = Depends(get_current_user)):
    """Return the authenticated user's active entitlements."""
    sb = _supabase()
    res = (
        sb.table("entitlements")
        .select("team_id,agent_id,whitelabel_id,period_end,included_units")
        .eq("account_id", user.id)
        .gt("period_end", datetime.now(timezone.utc).isoformat())
        .execute()
    )
    return MyEntitlementsResponse(entitlements=[MyEntitlement(**r) for r in (res.data or [])])


# ---------------------------------------------------------------------------
# Prepaid balance + auto-topup
# ---------------------------------------------------------------------------

class MyBalance(BaseModel):
    currency: str
    balance_cents: int
    auto_topup_amount_cents: Optional[int] = None
    auto_topup_threshold_cents: Optional[int] = None


class AutoTopupConfig(BaseModel):
    enabled: bool
    threshold_cents: Optional[int] = None
    amount_cents: Optional[int] = None
    currency: str = "USD"


@router.put("/me/auto-topup", response_model=MyBalance)
async def set_auto_topup(req: AutoTopupConfig, user: CurrentUser = Depends(get_current_user)):
    """Configure (or disable) auto-topup for the authenticated user."""
    sb = _supabase()
    cur = req.currency.upper()
    # Ensure the row exists
    sb.table("account_balances").upsert({
        "account_id": user.id,
        "currency": cur,
    }, on_conflict="account_id,currency").execute()

    if req.enabled:
        if not (req.threshold_cents and req.amount_cents and
                req.threshold_cents > 0 and req.amount_cents >= 500):
            raise HTTPException(400, "Need threshold > 0 and amount >= 500 cents")
        sb.table("account_balances").update({
            "auto_topup_threshold_cents": req.threshold_cents,
            "auto_topup_amount_cents": req.amount_cents,
        }).eq("account_id", user.id).eq("currency", cur).execute()
    else:
        sb.table("account_balances").update({
            "auto_topup_threshold_cents": None,
            "auto_topup_amount_cents": None,
        }).eq("account_id", user.id).eq("currency", cur).execute()

    return await get_my_balance(user, cur)


@router.get("/me/balance", response_model=MyBalance)
async def get_my_balance(user: CurrentUser = Depends(get_current_user),
                         currency: str = "USD"):
    sb = _supabase()
    res = (
        sb.table("account_balances")
        .select("currency,balance_cents,auto_topup_amount_cents,auto_topup_threshold_cents")
        .eq("account_id", user.id)
        .eq("currency", currency)
        .limit(1)
        .execute()
    )
    if res.data:
        return MyBalance(**res.data[0])
    return MyBalance(currency=currency, balance_cents=0)


class TopupRequest(BaseModel):
    amount_cents: int = Field(..., ge=500, description="Min $5 / £5 / €5")
    currency: str = "USD"
    success_url: str
    cancel_url: str


@router.post("/topup", response_model=CheckoutResponse)
async def create_topup_session(req: TopupRequest, user: CurrentUser = Depends(get_current_user)):
    """Stripe Checkout in payment mode for a one-off balance top-up.
    On payment_intent.succeeded the webhook credits the user's balance."""
    if not stripe.api_key:
        raise HTTPException(500, "Stripe not configured")
    customer_id = _find_or_create_customer(user.id, user.email)
    session = stripe.checkout.Session.create(
        mode="payment",
        customer=customer_id,
        line_items=[{
            "price_data": {
                "currency": req.currency.lower(),
                "product_data": {"name": f"Squidgy balance top-up ({req.currency} {req.amount_cents/100:.2f})"},
                "unit_amount": req.amount_cents,
            },
            "quantity": 1,
        }],
        success_url=req.success_url,
        cancel_url=req.cancel_url,
        client_reference_id=user.id,
        metadata={
            "purpose": "topup",
            "squidgy_user_id": user.id,
            "squidgy_account_id": user.id,
            "topup_currency": req.currency,
            "topup_amount_cents": str(req.amount_cents),
        },
        payment_intent_data={
            "metadata": {
                "purpose": "topup",
                "squidgy_account_id": user.id,
                "topup_currency": req.currency,
                "topup_amount_cents": str(req.amount_cents),
            },
        },
    )
    return CheckoutResponse(
        session_id=session.id,
        url=session.url,
        discount_applied=False,
        invite_code_validated=None,
    )


# ---------------------------------------------------------------------------
# Commission engine (referrer / affiliate payouts)
# ---------------------------------------------------------------------------

def _compute_commission_for_invoice(invoice: dict) -> None:
    """On Stripe invoice.paid: look up the payer's signup_attribution, find the
    rule effective at their signup, compute the commission, write an immutable
    commission_event. Idempotent on invoice id."""
    sb = _supabase()
    invoice_id = invoice.get("id")
    if not invoice_id:
        return

    customer_id = invoice.get("customer")
    amount_paid = int(invoice.get("amount_paid") or 0)
    currency = (invoice.get("currency") or "usd").upper()
    if amount_paid <= 0 or not customer_id:
        return

    # Find the account by Stripe customer
    sub_lookup = (
        sb.table("subscriptions")
        .select("account_id")
        .eq("stripe_customer_id", customer_id)
        .limit(1)
        .execute()
    )
    if not sub_lookup.data:
        return
    account_id = sub_lookup.data[0]["account_id"]

    # Look up signup_attribution + rule
    attr = (
        sb.table("signup_attributions")
        .select("referrer_account_id,attribution_expires_at,rules_version")
        .eq("account_id", account_id)
        .limit(1)
        .execute()
    )
    if not attr.data or not attr.data[0].get("referrer_account_id"):
        return  # no referrer to pay
    a = attr.data[0]

    # Window check
    try:
        expires = datetime.fromisoformat(a["attribution_expires_at"].replace("Z", "+00:00"))
        if expires < datetime.now(timezone.utc):
            return
    except Exception:
        return

    rule_version = a.get("rules_version") or "v1"
    rule_res = (
        sb.table("commission_rules")
        .select("*")
        .eq("version", rule_version)
        .eq("rule_type", "platform_referrer")
        .limit(1)
        .execute()
    )
    if not rule_res.data:
        return
    rule = rule_res.data[0]

    # Native pricing model: platform owns 100% of native subs, so builder_share=0
    # and the entire commission comes from platform's slice.
    rate = float(rule["rate_pct"]) / 100.0
    cap = float(rule["stacking_cap_pct"]) / 100.0
    floor = float(rule["platform_floor_pct"]) / 100.0

    raw_commission = int(round(amount_paid * rate))
    # Stacking cap (currently no other discounts to combine — this is just the rate)
    capped_commission = int(min(raw_commission, amount_paid * cap))
    # Platform floor: platform slice (after commission) >= floor% of gross
    max_commission_for_floor = int(amount_paid * (1 - floor))
    final_commission = min(capped_commission, max_commission_for_floor)

    platform_share = amount_paid           # native: platform takes all of gross
    platform_share_after = platform_share - final_commission

    try:
        sb.table("commission_events").insert({
            "invoice_id": invoice_id,
            "account_id": account_id,
            "rule_id": rule["id"],
            "gross_cents": amount_paid,
            "currency": currency,
            "builder_share_cents": 0,
            "platform_share_cents": platform_share_after,
            "platform_referrer_cents": final_commission,
            "referrer_account_id": a["referrer_account_id"],
        }).execute()
    except Exception as e:
        msg = str(e).lower()
        if "duplicate" in msg or "23505" in msg:
            return
        logger.warning(f"commission_event insert failed: {e}")


# ---------------------------------------------------------------------------
# GET /api/billing/me/referrals
# ---------------------------------------------------------------------------

class ReferralStats(BaseModel):
    total_earned_cents: int
    pending_payout_cents: int
    paid_out_cents: int
    referee_count: int
    currency: str = "USD"


@router.get("/me/referrals", response_model=ReferralStats)
async def my_referrals(user: CurrentUser = Depends(get_current_user)):
    """How much the authenticated user has earned (and not yet been paid) from referrals."""
    sb = _supabase()
    res = (
        sb.table("commission_events")
        .select("platform_referrer_cents,paid_out_at,account_id,currency")
        .eq("referrer_account_id", user.id)
        .execute()
    )
    rows = res.data or []
    total = sum(r.get("platform_referrer_cents") or 0 for r in rows)
    paid = sum((r.get("platform_referrer_cents") or 0) for r in rows if r.get("paid_out_at"))
    pending = total - paid
    referees = len({r["account_id"] for r in rows})
    currency = rows[0]["currency"] if rows else "USD"
    return ReferralStats(
        total_earned_cents=total,
        pending_payout_cents=pending,
        paid_out_cents=paid,
        referee_count=referees,
        currency=currency,
    )


def _credit_balance_from_payment_intent(pi: dict) -> None:
    """Credit user balance when a payment_intent succeeds with purpose=topup.
    Also clears the auto-topup lock if it matches."""
    md = pi.get("metadata") or {}
    if md.get("purpose") != "topup":
        return
    account_id = md.get("squidgy_account_id")
    currency = (md.get("topup_currency") or "USD").upper()
    try:
        amount = int(md.get("topup_amount_cents") or 0)
    except (TypeError, ValueError):
        amount = 0
    if not account_id or amount <= 0:
        return
    sb = _supabase()
    try:
        sb.rpc("apply_balance_delta", {
            "p_account_id": account_id,
            "p_currency": currency,
            "p_delta_cents": amount,
            "p_txn_type": "topup",
            "p_reference": pi.get("id"),
            "p_metadata": {"payment_intent": pi.get("id")},
        }).execute()
    except Exception as e:
        logger.warning(f"balance topup credit failed: {e}")
        return
    # Clear the auto-topup lock if this PaymentIntent satisfied it
    try:
        sb.table("account_balances").update({
            "pending_topup_at": None,
            "last_topup_payment_intent": pi.get("id"),
        }).eq("account_id", account_id).eq("currency", currency).execute()
    except Exception:
        pass


def debit_balance(account_id: str, currency: str, amount_cents: int,
                  reference: Optional[str] = None,
                  metadata: Optional[dict] = None) -> int:
    """Atomically debit balance and return the new balance. Triggers auto-topup
    if configured and the post-debit balance dips below threshold."""
    if amount_cents <= 0:
        return 0
    sb = _supabase()
    res = sb.rpc("apply_balance_delta", {
        "p_account_id": account_id,
        "p_currency": currency.upper(),
        "p_delta_cents": -abs(amount_cents),
        "p_txn_type": "usage",
        "p_reference": reference,
        "p_metadata": metadata or {},
    }).execute()
    new_balance = int(res.data or 0)
    try:
        _maybe_trigger_auto_topup(account_id, currency.upper(), new_balance)
    except Exception as e:
        logger.warning(f"auto-topup trigger errored: {e}")
    return new_balance


def _maybe_trigger_auto_topup(account_id: str, currency: str, current_balance: int) -> None:
    """If the account has auto-topup configured and balance is below threshold,
    create an off-session PaymentIntent on the customer's default payment method.
    The payment_intent.succeeded webhook will credit the balance.
    Uses pending_topup_at as a lightweight lock (stale after 10 min)."""
    sb = _supabase()
    res = (
        sb.table("account_balances")
        .select("auto_topup_amount_cents,auto_topup_threshold_cents,pending_topup_at")
        .eq("account_id", account_id).eq("currency", currency).limit(1).execute()
    )
    if not res.data:
        return
    row = res.data[0]
    amount = row.get("auto_topup_amount_cents")
    threshold = row.get("auto_topup_threshold_cents")
    if not (amount and threshold) or current_balance >= threshold:
        return
    pending = row.get("pending_topup_at")
    if pending:
        try:
            ts = datetime.fromisoformat(pending.replace("Z", "+00:00"))
            if (datetime.now(timezone.utc) - ts).total_seconds() < 600:
                return  # in-flight, don't double-fire
        except Exception:
            pass

    # Take the lock (best-effort; race window acceptable for off-session billing)
    sb.table("account_balances").update({
        "pending_topup_at": datetime.now(timezone.utc).isoformat(),
    }).eq("account_id", account_id).eq("currency", currency).execute()

    # Find Stripe customer + default payment method
    existing = stripe.Customer.search(query=f'metadata["squidgy_user_id"]:"{account_id}"', limit=1)
    if not existing.data:
        logger.warning(f"auto-topup: no Stripe customer for {account_id}")
        sb.table("account_balances").update({"pending_topup_at": None}) \
            .eq("account_id", account_id).eq("currency", currency).execute()
        return
    customer = existing.data[0]
    default_pm = (customer.get("invoice_settings") or {}).get("default_payment_method")
    if not default_pm:
        logger.warning(f"auto-topup: no default payment method on customer {customer.id}")
        sb.table("account_balances").update({"pending_topup_at": None}) \
            .eq("account_id", account_id).eq("currency", currency).execute()
        return

    try:
        stripe.PaymentIntent.create(
            amount=amount,
            currency=currency.lower(),
            customer=customer.id,
            payment_method=default_pm,
            off_session=True,
            confirm=True,
            metadata={
                "purpose": "topup",
                "squidgy_account_id": account_id,
                "topup_currency": currency,
                "topup_amount_cents": str(amount),
                "trigger": "auto",
            },
        )
    except Exception as e:
        logger.warning(f"auto-topup PaymentIntent failed for {account_id}: {e}")
        sb.table("account_balances").update({"pending_topup_at": None}) \
            .eq("account_id", account_id).eq("currency", currency).execute()


# ---------------------------------------------------------------------------
# POST /api/billing/portal
# ---------------------------------------------------------------------------

@router.post("/portal", response_model=PortalResponse)
async def create_portal_session(req: PortalRequest, user: CurrentUser = Depends(get_current_user)):
    """Return a Stripe-hosted billing portal URL for the authenticated user.
    Lets them update payment method, cancel, view invoices, etc.
    Requires a Stripe customer to exist (created on first checkout)."""
    if not stripe.api_key:
        raise HTTPException(500, "Stripe not configured")

    existing = stripe.Customer.search(query=f'metadata["squidgy_user_id"]:"{user.id}"', limit=1)
    if not existing.data:
        raise HTTPException(404, "No Stripe customer for this user — no past purchases?")

    session = stripe.billing_portal.Session.create(
        customer=existing.data[0].id,
        return_url=req.return_url,
    )
    return PortalResponse(url=session.url)


# ---------------------------------------------------------------------------
# POST /api/billing/validate-invite-code
# ---------------------------------------------------------------------------

class ValidateInviteRequest(BaseModel):
    code: str


class ValidateInviteResponse(BaseModel):
    valid: bool
    discount_label: Optional[str] = None       # e.g. "$100 off / month, forever"
    discounted_price_cents: Optional[int] = None
    base_price_cents: Optional[int] = None
    message: Optional[str] = None              # human-readable, shown to user


@router.post("/validate-invite-code", response_model=ValidateInviteResponse)
async def validate_invite_code(req: ValidateInviteRequest, _: CurrentUser = Depends(get_current_user)):
    """Check whether an invite code is recognised and what discount it applies.
    Does NOT mark it used — that happens at signup time on the frontend."""
    code = (req.code or "").strip().upper()
    if not code:
        return ValidateInviteResponse(valid=False, message="Enter a code")

    sb = _supabase()
    res = (
        sb.table("limited_activation_codes")
        .select("is_active,expires_at,stripe_coupon_id,description")
        .eq("code", code)
        .limit(1)
        .execute()
    )
    rows = res.data or []
    if not rows:
        return ValidateInviteResponse(valid=False, message="Code not recognised")
    row = rows[0]
    if not row.get("is_active"):
        return ValidateInviteResponse(valid=False, message="This code is no longer active")
    if row.get("expires_at"):
        expires = datetime.fromisoformat(row["expires_at"].replace("Z", "+00:00"))
        if expires < datetime.now(timezone.utc):
            return ValidateInviteResponse(valid=False, message="This code has expired")

    coupon_id = row.get("stripe_coupon_id")
    if not coupon_id:
        return ValidateInviteResponse(valid=True, message="Code accepted (no discount attached)")

    try:
        coupon = stripe.Coupon.retrieve(coupon_id)
    except Exception:
        return ValidateInviteResponse(valid=True, message="Code accepted")

    label_parts = []
    if coupon.get("amount_off"):
        amt = coupon["amount_off"] / 100
        cur = (coupon.get("currency") or "usd").upper()
        label_parts.append(f"${amt:.0f} {cur} off")
    elif coupon.get("percent_off"):
        label_parts.append(f"{coupon['percent_off']:.0f}% off")
    duration = coupon.get("duration")
    if duration == "forever":
        label_parts.append("forever")
    elif duration == "once":
        label_parts.append("first month")
    elif duration == "repeating" and coupon.get("duration_in_months"):
        label_parts.append(f"for {coupon['duration_in_months']} months")
    label = ", ".join(label_parts) if label_parts else "Discount applied"

    return ValidateInviteResponse(
        valid=True,
        discount_label=label,
        message=f"Code accepted — {label}",
    )


def _invite_exists_but_no_discount(code: str) -> bool:
    sb = _supabase()
    res = sb.table("limited_activation_codes").select("id,is_active").eq("code", code).limit(1).execute()
    return bool(res.data) and res.data[0].get("is_active", False)


# ---------------------------------------------------------------------------
# POST /api/billing/webhook
# ---------------------------------------------------------------------------

@router.post("/webhook")
async def stripe_webhook(request: Request):
    if not STRIPE_WEBHOOK_SECRET:
        raise HTTPException(500, "Webhook secret not configured")

    payload = await request.body()
    sig_header = request.headers.get("stripe-signature", "")
    try:
        event = stripe.Webhook.construct_event(payload, sig_header, STRIPE_WEBHOOK_SECRET)
    except (ValueError, stripe.error.SignatureVerificationError) as e:
        logger.warning(f"Stripe webhook signature failed: {e}")
        raise HTTPException(400, "Invalid signature")

    etype = event["type"]
    obj = event["data"]["object"]
    logger.info(f"Stripe webhook: {etype}")

    if etype == "checkout.session.completed":
        _on_checkout_completed(obj)
    elif etype in ("customer.subscription.created", "customer.subscription.updated"):
        _upsert_subscription(obj)
    elif etype == "customer.subscription.deleted":
        _mark_subscription_canceled(obj)
    elif etype == "payment_intent.succeeded":
        _credit_balance_from_payment_intent(obj)
    elif etype in ("invoice.paid", "invoice.payment_succeeded"):
        _compute_commission_for_invoice(obj)

    return {"received": True}


def _on_checkout_completed(session: dict) -> None:
    """Two responsibilities:
    1. Record signup_attribution (idempotent per account).
    2. For one-off ('payment' mode) checkouts, create a lifetime entitlement —
       there is no subscription webhook to do this for us.
    """
    md = session.get("metadata") or {}
    invite_code = md.get("invite_code")
    account_id = md.get("squidgy_account_id") or session.get("client_reference_id")
    purchase_type = md.get("purchase_type") or ("payment" if session.get("mode") == "payment" else "subscription")
    if not account_id:
        return

    sb = _supabase()

    # 1. Signup attribution
    existing = sb.table("signup_attributions").select("account_id").eq("account_id", account_id).limit(1).execute()
    if not existing.data:
        invite_id = None
        if invite_code:
            ic = sb.table("limited_activation_codes").select("id").eq("code", invite_code).limit(1).execute()
            if ic.data:
                invite_id = ic.data[0]["id"]
        signed_up_at = datetime.now(timezone.utc)
        expires = signed_up_at.replace(year=signed_up_at.year + 1)
        sb.table("signup_attributions").insert({
            "account_id": account_id,
            "invite_code_id": invite_id,
            "signed_up_at": signed_up_at.isoformat(),
            "attribution_expires_at": expires.isoformat(),
        }).execute()

    # 2. One-off entitlement (no subscription event will fire for these)
    if purchase_type == "one_off" or session.get("mode") == "payment":
        product_id = md.get("product_id")
        whitelabel_id = md.get("whitelabel_id") or "squidgy"
        if not product_id:
            return
        # Idempotent on session id
        already = (
            sb.table("entitlements")
            .select("id")
            .eq("source_payment_session_id", session.get("id"))
            .limit(1)
            .execute()
        )
        if already.data:
            return
        prod = sb.table("products").select("*").eq("id", product_id).limit(1).execute()
        if not prod.data:
            return
        p = prod.data[0]
        now = datetime.now(timezone.utc)
        # "Lifetime" — set far-future period_end (year 9999 is portable across drivers)
        lifetime_end = datetime(9999, 12, 31, tzinfo=timezone.utc)
        sb.table("entitlements").insert({
            "account_id": account_id,
            "whitelabel_id": whitelabel_id,
            "team_id": p.get("team_id"),
            "agent_id": p.get("agent_id"),
            "included_units": p.get("included_units"),
            "period_start": now.isoformat(),
            "period_end": lifetime_end.isoformat(),
            "source_payment_session_id": session.get("id"),
        }).execute()


def _upsert_subscription(stripe_sub: dict) -> None:
    sb = _supabase()
    md = stripe_sub.get("metadata") or {}
    account_id = md.get("squidgy_account_id")
    whitelabel_id = md.get("whitelabel_id")
    product_id = md.get("product_id")

    if not (account_id and whitelabel_id and product_id):
        item = (stripe_sub.get("items", {}).get("data") or [{}])[0]
        price_id = (item.get("price") or {}).get("id")
        if price_id:
            prod_res = sb.table("products").select("id,whitelabel_id").eq("stripe_price_id", price_id).limit(1).execute()
            if prod_res.data:
                product_id = product_id or prod_res.data[0]["id"]
                whitelabel_id = whitelabel_id or prod_res.data[0]["whitelabel_id"]
    if not (account_id and whitelabel_id and product_id):
        logger.warning(f"Subscription {stripe_sub.get('id')} missing account/whitelabel/product")
        return

    def _ts(epoch):
        return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat() if epoch else None

    # Stripe API >= 2024 moved current_period_start/end onto items; older versions kept them top-level.
    items_data = (stripe_sub.get("items") or {}).get("data") or [{}]
    period_start = stripe_sub.get("current_period_start") or items_data[0].get("current_period_start")
    period_end = stripe_sub.get("current_period_end") or items_data[0].get("current_period_end")

    row = {
        "account_id": account_id,
        "whitelabel_id": whitelabel_id,
        "stripe_subscription_id": stripe_sub["id"],
        "stripe_customer_id": stripe_sub["customer"],
        "product_id": product_id,
        "status": stripe_sub["status"],
        "current_period_start": _ts(period_start),
        "current_period_end": _ts(period_end),
        "trial_end": _ts(stripe_sub.get("trial_end")),
        "canceled_at": _ts(stripe_sub.get("canceled_at")),
    }

    existing = sb.table("subscriptions").select("id").eq("stripe_subscription_id", stripe_sub["id"]).limit(1).execute()
    if existing.data:
        sub_id = existing.data[0]["id"]
        sb.table("subscriptions").update(row).eq("id", sub_id).execute()
    else:
        ins = sb.table("subscriptions").insert(row).execute()
        sub_id = ins.data[0]["id"]

    _refresh_entitlements(sub_id)


def _mark_subscription_canceled(stripe_sub: dict) -> None:
    sb = _supabase()
    existing = sb.table("subscriptions").select("id").eq("stripe_subscription_id", stripe_sub["id"]).limit(1).execute()
    if not existing.data:
        return
    sub_id = existing.data[0]["id"]
    sb.table("subscriptions").update({
        "status": stripe_sub["status"],
        "canceled_at": datetime.now(timezone.utc).isoformat(),
    }).eq("id", sub_id).execute()
    sb.table("entitlements").delete().eq("source_subscription_id", sub_id).execute()
