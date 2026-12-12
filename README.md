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

## R1: server core (this code)

Design: P0-r3.1 (sha256 `f0f5af648613a6f39ba39f1e4aad33f90485bddfe96ab788680d858fe19b01de`), accepted by Codex.
Stdlib only (Python 3.12+); `waitress` is used by `serve` when installed. No deploy yet (later slices).
`relay/client.py` is the per-host relay-client (R4a: outbound, inbound feed, answer correlation; R4b: reconcile,
lease expiry, hops, aliases, recipient pin; see docs/client.md).

Run the suite: `./scripts/test.sh` (add `TELEMETRY_SRC=<telemetry checkout at the commit in relay/TELEMETRY_PIN>`
to run the source-parity half, and `SYNTHETIC_SRC=<noteling/synthetic checkout with relay R3, b8258dd5 or later>`
to run the client end-to-end tests against scratch homes; at the commit in relay/PROJECTS_PIN it also runs the
project memory routes, docs/operating.md "Project memory").

### Routes (all but `GET /v1/health` need a `relay` bearer token; tenant and employee come only from the token)
| route | does |
|---|---|
| `POST /v1/send` | NDJSON, at most 50 envelopes and 512 KiB. Per line `accepted`, `duplicate` or `rejected` with `error` and `retry` |
| `GET /v1/inbox?limit=50[&page=<cursor>]` | unacked envelopes to the token's employee, oldest first, each leased to this relay copy for 60 s: a leased one is listed again only once its lease has run out. Fetching is never an ack; `page` only continues one listing |
| `POST /v1/ack` | per line `{id, result: accepted\|duplicate\|rejected, event_id?, error?, late_reply?, plain?}`; only the recipient can ack. `event_id` is required on an accepted ack, except for a hop or a claim, which have none, and a `team` step, which has one only with `plain: true` (a late answer fed as a plain message). `plain: true` says the asker's home fed a reply as a plain message, so `status` reports it uncorrelated. The body is kept under the tenant's retention (operating.md) |
| `GET /v1/status?ids=a,b` | for ids the token's employee sent: `stored\|fetched\|acked\|rejected\|expired\|unknown`, the envelope's `recipient`, the recipient `event_id` once acked, `correlated` for answers |

`GET /v1/health` is the one route without a token, for a load balancer or a monitor: 200 `{"ok": true, ...}` or
503 `{"ok": false, "error": <reason code>}`. It names no tenant data (docs/operating.md "Health check").

Envelope (closed schema): `{v: 1, id: message-<32hex>, from, to, kind: message|question|hop|team|claim, sent_at,
body, thread?, in_reply_to?, question_id? (questions only), answers?, recipient_work_id?, project?, level?, hop? (hop
only), team_ask? (message or team only), claim? (claim only)}`.
Rejections: `from_mismatch` (from ≠ token's employee), `bad_address` (to is not an employee ID; humans are never
relayed), `not_routed` (no route; routes fail closed), `id_conflict` (same id, other payload; counted),
`body_too_large` (> 64 KiB), `mailbox_full` (retry), and schema errors.

Question correlation is held by the server: a question's `question_id` is recorded at `send`. A reply's `answers`
(or an `in_reply_to` naming the question envelope) is only a hint; the server sets the recorded `question_id` when
the reply comes from the question's recipient, goes to its asker over a route, and the question is still open.
Otherwise the hint is stripped and the reply is a plain message. When `answers` is present it is the only hint
tried: an `answers` naming no question strips the reply even if `in_reply_to` names one. A question closes when the
asker acks a correlated answer (or rejects it as a late reply); only the question envelope that answer named closes.
A `hop` envelope carries exactly `{question_id, hop: with-manager|with-person|answered-pending-relay, person?,
since, via}` (person only for with-person); anything else is rejected `bad_hop`.

Team asks across hosts (T2): the asker's Synthetics project log is the only record of a team ask; the relay keeps no
ask table and checks shape only. A *leg* (the ask sent to one member on another host) is a `message` with
`team_ask: {project, ask}`. A `team` envelope carries `team_ask: {step, project, ask, leg}` with `leg` = the leg's
envelope id and `step` = `answer` or `pass` (member to asker; body = the answer or the pass reason) or `handled`
(asker to member: the ask ended, stand the leg down; empty body). A `team` envelope has no `in_reply_to` or
`answers`. Any other shape is rejected `bad_team_ask`. See docs/client.md.

Who's on it across hosts (claim C2): a `claim` envelope carries one human request's claim between a member host and
the company's claims coordinator (Synthetics docs/request-claims.md). The relay keeps no claim table and checks
shape only. `claim: {scope: "request", step, ref}` with `ref` = the claimant's outbox message id, and per step:
`claim` (member to coordinator) adds `k1` and/or `k2` (sha256 hex keys of the request) and `at`; `granted` adds
nothing; `held_by` adds `holder` (employee ID), `until` and `state` (`claimed` or `followed_up`). The body is always
empty, and a claim has no `in_reply_to`, `answers`, `thread` or `project` (`bad_field`). Scope `ask` (C2b) carries a
remote member's claim on a team-ask leg to the asker: `ref` = the leg's envelope id; `claim` adds `project` and
`ask`; `granted` adds nothing; `held_by` adds `holder`, `until` and `state` `claimed`; `final` adds `state`
(`answered`, `closed` or `passed`). Step `final` exists only in scope `ask`. Any other shape is rejected
`bad_claim`. It is acked without an event, like a hop, and needs a route like any envelope.

Retention: unacked mail expires after 7 days (body deleted). Metadata and payload hash are kept 30 days after
ack, reject or expiry, then purged. Bodies are deleted with `secure_delete` and a WAL checkpoint.

### Trust: what counts as a human's words (storage P4c)
In project memory, only a human's own words can ground an intent. A message an employee captures and sends through
its token is judged by that employee (role `other`), whatever role it claims, because the relay cannot see the
channel it came from. The owner can change that for one employee in one project: `company vouch TENANT P X --by
LABEL` says "X's authenticated captures in P are the human's words". From then on the server stamps each
authenticated capture that X's token sends through the ingest route claiming role human with `vouched_by` (the
vouch's id), and it counts as human, shown as "vouched by owner grant". Nothing else is vouched: another employee,
another project, an unauthenticated capture, a plain append, or a `vouched_by` a client sends (the server drops it).
A vouch is the owner's trust in X's home and its channels: a home that lies about a message's sender or channel can
then put words in a human's mouth. Grant it only to employees whose computers you control. `company unvouch` stops
future stamps only; sources already stamped stay human, and `redact` is the remedy for them. Only the owner login
vouches; no token can, and the relay copies' login can't write an owner entry.

### Who changes access: only the owner (storage P4b2)
On a company relay, only the owner's login changes who may read or write. That covers project grants and revokes,
company grants and revokes, and redaction: `project grant`, `project revoke`, `project redact`, `company grant`
and `company revoke`, run with the owner file. `relay_app`, the login the relay copies hold, can add to a log. It
can never rewrite one or change who may read it. No token route grants, revokes or redacts.

On an employee's computer in company mode, a session's `synthetics project grant`, `project redact`, `company
grant` and `company revoke` are refused before anything is written. This holds even with a delegation. The
refusal (`company_owner_only`) prints the owner's command to run here instead, for example `python -m relay
--pg-conninfo-file owner.conninfo project redact TENANT P ENTRY --reason REASON`. The tests check that every
command the pinned engine prints parses here.

A session's other delegated actions still run on the host, and the host first re-checks the warrant on this server
(`POST /v1/company/recheck`). In one transaction the server checks four things: the run is live and belongs to
the token, every delegation in the chain is active in the company log, the first one gives the action to the
token's employee, and the chain's parent link holds. If the server can't be reached, the host refuses the action.
It never falls back to its own copy. The engine's docs/authority.md has the host's side.

### Operator CLI
```
python -m relay --data DIR tenant add NAME | tenant list | tenant disable T
python -m relay --data DIR tenant export-metadata T FILE | tenant delete T --confirm T   # export has no bodies
python -m relay --data DIR token issue T relay EMPLOYEE_ID --host LABEL   # printed once
python -m relay --data DIR token list T | token revoke                   # revoke reads the token from stdin
python -m relay --data DIR token issue-batch T --employees FILE --out-dir D   # D/<person>/<employee-id>.token
python -m relay --pg-conninfo-file F grant-batch T --employees FILE [--company MODE] [--project NAME:MODE ...]  # never lowers
python -m relay --data DIR route add T FROM TO [--both] | route remove T FROM TO | route list T
python -m relay --data DIR sweep
python -m relay --data DIR serve --public-url https://... [--host H --port P]   # refuses non-https unless --insecure-dev
```
Deploy (one box with SQLite, or several copies on Postgres), every command, scheduled jobs, token handling,
expiry, retention, tenant deletion and moving a pre-r1 data directory (`migrate-legacy`): `docs/operating.md`.
Tenancy is vendored from synthetics-telemetry (`relay/tenancy.py`, pin and differences in `relay/TELEMETRY_PIN`).
