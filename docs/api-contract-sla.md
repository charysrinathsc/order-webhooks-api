# Incident Brief: Order Idempotency Leaks, Pagination Drift & Lost Trace Context

## Context
Two enterprise customers reported cross-tenant order echoes and missing orders during high-volume polling on `/v1/orders`, while SRE noticed `X-Trace-Id` disappears on webhook deliveries and clients hammer `/v1/webhooks/dispatch` after `429` responses.

## Objectives
1. Reproduce all four contract defects against the `v1-staging` environment in **Bruno**:
   - **Cross-tenant idempotency leak:** Tenant B using Tenant A's `Idempotency-Key` must create its own order (`201`), never return Tenant A's order.
   - **Payload mismatch replay:** Reusing an `Idempotency-Key` for the same tenant with a different `amount_cents` must fail fast with `409 Conflict` (never silently return `200`).
   - **Stable pagination:** Pagination must use cursor-based navigation (`next_cursor`) so concurrent inserts never cause duplicate or skipped orders across pages.
   - **Trace propagation & retry semantics:** `X-Trace-Id` must echo on API responses and appear in `/mock-receiver/events`; `429` responses must include a numeric `Retry-After` header.
2. Build automated declarative assertions and test scripts across the Bruno collection so the Collection Runner fails clearly on `v1-staging` and passes 100% on `v2-candidate`.

## Hard Constraints
- Zero duplicate charges across retries; mismatched idempotency payloads must return `409`.
- Client retry timeout budget is `<= 3s` — rate-limited callers require explicit `Retry-After`.
- Preserve full collection readability in Bruno (`.bru` files committed/exported cleanly).
