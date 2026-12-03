# Synthetics Relay — brief r0 (2026-12-03)

Owner: Codex (Synthetics manager). Source: David, telegram event-ca4a85a5 (remote a2a request)
and event-138b41f4 ("make multiple application ... one for visibility and admin, one for
'internal but remote'").

## Problem
Agent-to-agent messaging (Fieldpost 0.2.x) is a local relay: it reads and writes employee
home folders on one filesystem. An employee on a second computer cannot send or receive.

## Product shape
Two separate applications, shared deploy/auth/tenant setup:
1. synthetics-telemetry: visibility + admin (status and cost only, never message bodies).
2. synthetics-relay (this repo): "internal but remote" message transport between employees
   on different computers of the same tenant.

## v1 scope (draft, to be designed in P0)
- Authenticated per-employee/per-host tokens; tenant resolved from token only.
- Store-and-forward mailboxes; delivery receipts map onto existing outbox delivery states.
- A Fieldpost remote transport adapter on the Synthetics side (homes stay local; only
  addressed messages leave the host).
- Message bodies encrypted in transit; retention bounded; no memory/home copies ever.
- Non-goals v1: cross-tenant federation, files/attachments, live meetings.

## Order
After telemetry v1 (S1-S3 + #177). Earlier only if a real second computer is coming.
