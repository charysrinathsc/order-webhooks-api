import hashlib
import json
import os
import sqlite3
import time
import uuid
from typing import Optional

from fastapi import FastAPI, Header, HTTPException, Query, Response
from pydantic import BaseModel

DB_PATH = os.environ.get("DB_PATH", "/tmp/orders.db")
app = FastAPI(title="Order & Webhooks Gateway", version="1.2.0")

# In-memory rate-limit window per tenant for webhook dispatch
rate_window: dict[str, list[float]] = {}
RATE_LIMIT_MAX = 3
RATE_LIMIT_WINDOW_SEC = 10.0


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


def init_db():
    conn = get_conn()
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_uid TEXT NOT NULL UNIQUE,
            tenant_id TEXT NOT NULL,
            customer_ref TEXT NOT NULL,
            amount_cents INTEGER NOT NULL,
            currency TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'confirmed',
            created_at REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS idempotency_v1 (
            idempotency_key TEXT PRIMARY KEY,
            response_json TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS idempotency_v2 (
            tenant_id TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            payload_hash TEXT NOT NULL,
            response_json TEXT NOT NULL,
            PRIMARY KEY (tenant_id, idempotency_key)
        );

        CREATE TABLE IF NOT EXISTS delivered_webhooks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            order_uid TEXT NOT NULL,
            trace_id TEXT,
            signature TEXT NOT NULL,
            received_at REAL NOT NULL
        );
        """
    )
    # Seed 12 baseline orders for pagination testing if empty
    cur = conn.execute("SELECT COUNT(*) AS c FROM orders")
    if cur.fetchone()["c"] == 0:
        base_ts = time.time() - 3600
        for i in range(1, 13):
            conn.execute(
                """
                INSERT INTO orders (order_uid, tenant_id, customer_ref, amount_cents, currency, status, created_at)
                VALUES (?, ?, ?, ?, ?, 'confirmed', ?)
                """,
                (f"ord_seed_{i:03d}", "tenant-alpha", f"cust_{i:02d}", 1000 * i, "USD", base_ts + i * 10),
            )
    conn.commit()
    conn.close()


init_db()


class CreateOrderRequest(BaseModel):
    customer_ref: str
    amount_cents: int
    currency: str = "USD"


class DispatchWebhookRequest(BaseModel):
    order_uid: str
    event_type: str = "order.confirmed"


def payload_digest(body: CreateOrderRequest) -> str:
    canonical = json.dumps(body.model_dump(), sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@app.get("/health")
def health():
    return {"status": "ok", "service": "order-webhooks-api"}


@app.post("/admin/reset")
def reset_state():
    rate_window.clear()
    if os.path.exists(DB_PATH):
        os.remove(DB_PATH)
    init_db()
    return {"status": "reset_complete"}


# ============================================================================
# V1 ENDPOINTS (Current production behavior with seeded contract bugs)
# ============================================================================
@app.post("/v1/orders", status_code=201)
def v1_create_order(
    body: CreateOrderRequest,
    response: Response,
    x_tenant_id: str = Header(..., alias="X-Tenant-Id"),
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    x_trace_id: Optional[str] = Header(None, alias="X-Trace-Id"),
):
    conn = get_conn()
    try:
        # BUG 1a: Idempotency key is global (ignores x_tenant_id)
        # BUG 1b: Does not verify payload hash — mismatched replay silently returns stale 200
        if idempotency_key:
            row = conn.execute(
                "SELECT response_json FROM idempotency_v1 WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if row:
                response.status_code = 200
                response.headers["X-Idempotent-Replay"] = "true"
                return json.loads(row["response_json"])

        uid = f"ord_{uuid.uuid4().hex[:10]}"
        ts = time.time()
        conn.execute(
            """
            INSERT INTO orders (order_uid, tenant_id, customer_ref, amount_cents, currency, status, created_at)
            VALUES (?, ?, ?, ?, ?, 'confirmed', ?)
            """,
            (uid, x_tenant_id, body.customer_ref, body.amount_cents, body.currency, ts),
        )
        result = {
            "order_uid": uid,
            "tenant_id": x_tenant_id,
            "customer_ref": body.customer_ref,
            "amount_cents": body.amount_cents,
            "currency": body.currency,
            "status": "confirmed",
            "api_version": "v1",
        }
        if idempotency_key:
            conn.execute(
                "INSERT INTO idempotency_v1 (idempotency_key, response_json) VALUES (?, ?)",
                (idempotency_key, json.dumps(result)),
            )
        conn.commit()
        # BUG 4a: X-Trace-Id is not echoed back in response headers on v1
        return result
    finally:
        conn.close()


@app.get("/v1/orders")
def v1_list_orders(
    x_tenant_id: str = Header(..., alias="X-Tenant-Id"),
    offset: int = Query(0, ge=0),
    limit: int = Query(5, ge=1, le=50),
):
    # BUG 2: Offset pagination ordered by id DESC shifts rows whenever new orders arrive
    conn = get_conn()
    try:
        rows = conn.execute(
            """
            SELECT id, order_uid, tenant_id, customer_ref, amount_cents, currency, status, created_at
            FROM orders
            WHERE tenant_id = ?
            ORDER BY id DESC
            LIMIT ? OFFSET ?
            """,
            (x_tenant_id, limit, offset),
        ).fetchall()
        return {
            "items": [dict(r) for r in rows],
            "pagination": {"mode": "offset", "offset": offset, "limit": limit},
        }
    finally:
        conn.close()


@app.post("/v1/webhooks/dispatch")
def v1_dispatch_webhook(
    body: DispatchWebhookRequest,
    x_tenant_id: str = Header(..., alias="X-Tenant-Id"),
    x_trace_id: Optional[str] = Header(None, alias="X-Trace-Id"),
):
    now = time.time()
    hist = [t for t in rate_window.get(x_tenant_id, []) if now - t < RATE_LIMIT_WINDOW_SEC]
    if len(hist) >= RATE_LIMIT_MAX:
        # BUG 3: Returns 429 without Retry-After header
        raise HTTPException(status_code=429, detail="rate_limit_exceeded")
    hist.append(now)
    rate_window[x_tenant_id] = hist

    conn = get_conn()
    try:
        ev_id = f"evt_{uuid.uuid4().hex[:10]}"
        sig = hashlib.sha256(f"{ev_id}:{body.order_uid}".encode()).hexdigest()[:24]
        # BUG 4b: Drops x_trace_id when recording downstream webhook delivery
        conn.execute(
            """
            INSERT INTO delivered_webhooks (event_id, tenant_id, order_uid, trace_id, signature, received_at)
            VALUES (?, ?, ?, NULL, ?, ?)
            """,
            (ev_id, x_tenant_id, body.order_uid, sig, now),
        )
        conn.commit()
        return {"event_id": ev_id, "order_uid": body.order_uid, "delivered": True, "api_version": "v1"}
    finally:
        conn.close()


# ============================================================================
# V2 CANDIDATE ENDPOINTS (Fixed contract semantics for verification)
# ============================================================================
@app.post("/v2/orders", status_code=201)
def v2_create_order(
    body: CreateOrderRequest,
    response: Response,
    x_tenant_id: str = Header(..., alias="X-Tenant-Id"),
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    x_trace_id: Optional[str] = Header(None, alias="X-Trace-Id"),
):
    trace = x_trace_id or f"trc_{uuid.uuid4().hex[:12]}"
    response.headers["X-Trace-Id"] = trace
    digest = payload_digest(body)

    conn = get_conn()
    try:
        if idempotency_key:
            row = conn.execute(
                """
                SELECT payload_hash, response_json
                FROM idempotency_v2
                WHERE tenant_id = ? AND idempotency_key = ?
                """,
                (x_tenant_id, idempotency_key),
            ).fetchone()
            if row:
                if row["payload_hash"] != digest:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "error": "idempotency_payload_mismatch",
                            "message": "Idempotency-Key was already used with a different request payload.",
                        },
                    )
                response.status_code = 200
                response.headers["X-Idempotent-Replay"] = "true"
                return json.loads(row["response_json"])

        uid = f"ord_{uuid.uuid4().hex[:10]}"
        ts = time.time()
        conn.execute(
            """
            INSERT INTO orders (order_uid, tenant_id, customer_ref, amount_cents, currency, status, created_at)
            VALUES (?, ?, ?, ?, ?, 'confirmed', ?)
            """,
            (uid, x_tenant_id, body.customer_ref, body.amount_cents, body.currency, ts),
        )
        result = {
            "order_uid": uid,
            "tenant_id": x_tenant_id,
            "customer_ref": body.customer_ref,
            "amount_cents": body.amount_cents,
            "currency": body.currency,
            "status": "confirmed",
            "trace_id": trace,
            "api_version": "v2",
        }
        if idempotency_key:
            conn.execute(
                """
                INSERT INTO idempotency_v2 (tenant_id, idempotency_key, payload_hash, response_json)
                VALUES (?, ?, ?, ?)
                """,
                (x_tenant_id, idempotency_key, digest, json.dumps(result)),
            )
        conn.commit()
        return result
    finally:
        conn.close()


@app.get("/v2/orders")
def v2_list_orders(
    response: Response,
    x_tenant_id: str = Header(..., alias="X-Tenant-Id"),
    cursor: Optional[int] = Query(None, description="Exclusive upper-bound order id"),
    limit: int = Query(5, ge=1, le=50),
    x_trace_id: Optional[str] = Header(None, alias="X-Trace-Id"),
):
    response.headers["X-Trace-Id"] = x_trace_id or f"trc_{uuid.uuid4().hex[:12]}"
    conn = get_conn()
    try:
        if cursor is None:
            rows = conn.execute(
                """
                SELECT id, order_uid, tenant_id, customer_ref, amount_cents, currency, status, created_at
                FROM orders
                WHERE tenant_id = ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (x_tenant_id, limit + 1),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT id, order_uid, tenant_id, customer_ref, amount_cents, currency, status, created_at
                FROM orders
                WHERE tenant_id = ? AND id < ?
                ORDER BY id DESC
                LIMIT ?
                """,
                (x_tenant_id, cursor, limit + 1),
            ).fetchall()
        has_more = len(rows) > limit
        page = [dict(r) for r in rows[:limit]]
        next_cursor = page[-1]["id"] if (has_more and page) else None
        return {
            "items": page,
            "pagination": {"mode": "cursor", "limit": limit, "next_cursor": next_cursor, "has_more": has_more},
        }
    finally:
        conn.close()


@app.post("/v2/webhooks/dispatch")
def v2_dispatch_webhook(
    body: DispatchWebhookRequest,
    response: Response,
    x_tenant_id: str = Header(..., alias="X-Tenant-Id"),
    x_trace_id: Optional[str] = Header(None, alias="X-Trace-Id"),
):
    trace = x_trace_id or f"trc_{uuid.uuid4().hex[:12]}"
    response.headers["X-Trace-Id"] = trace
    now = time.time()
    hist = [t for t in rate_window.get(x_tenant_id, []) if now - t < RATE_LIMIT_WINDOW_SEC]
    if len(hist) >= RATE_LIMIT_MAX:
        retry_after = max(1, int(RATE_LIMIT_WINDOW_SEC - (now - hist[0])) + 1)
        raise HTTPException(
            status_code=429,
            detail="rate_limit_exceeded",
            headers={"Retry-After": str(retry_after), "X-Trace-Id": trace},
        )
    hist.append(now)
    rate_window[x_tenant_id] = hist

    conn = get_conn()
    try:
        ev_id = f"evt_{uuid.uuid4().hex[:10]}"
        sig = hashlib.sha256(f"{ev_id}:{body.order_uid}:{trace}".encode()).hexdigest()[:24]
        conn.execute(
            """
            INSERT INTO delivered_webhooks (event_id, tenant_id, order_uid, trace_id, signature, received_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (ev_id, x_tenant_id, body.order_uid, trace, sig, now),
        )
        conn.commit()
        return {
            "event_id": ev_id,
            "order_uid": body.order_uid,
            "trace_id": trace,
            "delivered": True,
            "api_version": "v2",
        }
    finally:
        conn.close()


@app.get("/mock-receiver/events")
def list_delivered_webhooks(limit: int = Query(20, ge=1, le=100)):
    conn = get_conn()
    try:
        rows = conn.execute(
            """
            SELECT id, event_id, tenant_id, order_uid, trace_id, signature, received_at
            FROM delivered_webhooks
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return {"events": [dict(r) for r in rows]}
    finally:
        conn.close()
