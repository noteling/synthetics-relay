# relay-client (R4a + R4b)

One `relay-client` per host carries mail between this host's Synthetics homes and the relay. It uses only the
Synthetics channel contract (`synthetics channel ...`) and the relay's HTTP API; it never opens a home's database.

    python3 -m relay.client --config /path/relay-client.json     # one pass; run it from a timer

Config (JSON, keep it and every file it names outside the homes, mode 0600):

    {"server": "https://relay.example", "tenant": "<tenant id>", "state": "/path/relay-client.state.json",
     "synthetics": ["python3", "-m", "synthetics"], "pythonpath": null,
     "aliases": {"codex-manager": "employee-<32 hex>"},
     "homes": [{"home": "/path/home", "employee_id": "employee-<32 hex>",
                "key_file": "/path/relay.key", "token_file": "/path/relay.token"}]}

Each home needs a channel `relay` registered with `--source-prefix relay:` and a `--route` for each remote
employee only (same-host pairs stay with Fieldpost). The token is the employee's `relay` token for this host.

Run it from a host timer, not inside an employee session: the client passes its environment through, so a channel
started with `SYNTHETICS_SESSION_RUN` set refuses (`in_session`) and the pass reports the home `pin_failed`.

A pass, per home, after pinning it (`channel identity` must equal `employee_id`, else the home is skipped and
reported `pin_mismatch`; an identity error skips only that home, `pin_failed`):

1. **Reconcile.** Every `channel uncertain` row is looked up in `status`: `acked` → `channel reconcile delivered`
   with receipt `relay:<tenant>:<recipient event id>` (`relay:<tenant>:hop:<id>` for a hop); `rejected`,
   `expired` or unknown → `reconcile failed`, which returns the row to pending; `stored`/`fetched` → left
   uncertain (`uncertain_waiting`). A question addressed by alias is reconciled with `--routed-to` = the
   envelope's real recipient from `status` (relay #9), or, from an older relay without it, the alias resolved
   again from the row's own `to` (never from client state, which the lease path drops), when the home has
   `reconcile.routed_to` (synthetic #188, main e0a16ada). If the alias now names someone else (it was
   retargeted after the send), the status recipient is stamped and the pass reports
   `reconcile_recipient_mismatch` with both. If the home lacks the feature, or there is no recipient from either
   source, the row is still reconciled `delivered` and reported `reconciled_delivered` and `reconciled_unrouted`
   (a refused reconcile reports only `reconcile_refused`); its answer will arrive plain unless the operator records
   the route with `synthetics question-routed ID --to-id EMPLOYEE --by WHO`. A recorded unrouted reconcile still
   settles the question, so a hop notice for it is rejected, not held.
2. **Poll** sent rows: `acked` → ack `delivered` with that receipt (plus `routed_to` for a question sent by
   alias); `rejected`/`expired` → `failed`; still `stored`/`fetched` 540 s after the claim (60 s before its lease
   ends) → ack `uncertain`, detail `relay_stored`, so the outbox shows the honest state and step 1 finishes it.
3. **Inbound.** Fetch the inbox. An envelope whose `to` is not the pinned employee is acked `rejected:
   wrong_recipient` and never fed (invariant c). A hop goes to `channel hop` (sender = envelope `from`) and is
   acked `accepted` with no event id when the home says `recorded`, `duplicate` or `stale`. Every other envelope
   is fed with `source relay:<tenant>` (per tenant, not per host, so a sender that moves hosts is still deduped),
   `external_id` = envelope id, the Fieldpost header block, and `question_id` only from the server's `answers`.
   A reply the home won't take as its question's answer (`invalid_state`) is fed again as a plain message and
   acked `accepted` with `plain: true` (and `late_reply: true` when the channel says `error.late_reply`), so the
   relay's `status` reports it `correlated: false`; the client reports `late_reply` or `uncorrelated_reply`.
4. **Outbound.** Claim each pending row, then: a sender that isn't the pinned employee → `failed`
   `sender_mismatch` (invariant b); a `to` that is neither an employee ID nor a configured alias → `failed`
   `unknown_alias`; a question addressed by alias when the home's channel lacks `ack.routed_to` → `failed`
   `needs_routed_to`. Otherwise send with `to` = the canonical ID. If the relay may have received the send but
   the answer was lost (timeout, reset, 5xx, 429) → `uncertain`, detail `relay_send_unknown`, never a blind
   resend; a refused connection → `failed` retryable, detail `relay_unreachable`.

Channel output is split on `\n` only (the channel writes non-ASCII as is, so U+2028/U+2029/U+0085 can appear
inside a line).

**Held hops.** A home takes a hop only from the channel that delivered the question. If the hop arrives while that
question's delivery is still claimed or uncertain here, `channel hop` says `invalid_state`; the client then
leaves the hop unacked (`hop_held`) and the relay lists it again next pass, after reconcile. Any other
`invalid_state` is acked `rejected`. Held hops stay in the 50-envelope inbox page, so many of them at once delay
newer mail until their questions settle.

**State.** The client keeps `inflight` (sent rows within their lease) and a hint map of inbound question events
used only to fill a reply's `answers` hint. Hints older than 7 days (the relay's question expiry) are pruned on
every pass.

Known limits:
- An alias-addressed question reconciled `delivered` on a home older than synthetic e0a16ada (no
  `reconcile.routed_to`) is not stamped with `routed_to` (`reconciled_unrouted`). Its answer arrives as a plain
  message (`uncorrelated_reply`) and its hop notices are rejected; upgrade the home or run `question-routed`.
- An inbound hop needs the home's `hop` feature; without it the hop is acked `rejected: hop_unsupported`.
