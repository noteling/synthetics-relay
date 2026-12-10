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
   with receipt `relay:<tenant>:<recipient event id>` (`relay:<tenant>:hop:<id>` for a hop); `rejected` or
   `expired` → `reconcile failed --final` (see **Never deliverable** below); unknown → `reconcile failed`, which
   returns the row to pending; `stored`/`fetched` → left uncertain (`uncertain_waiting`). A question addressed by alias is reconciled with `--routed-to` = the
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
   alias); `rejected`/`expired` → `failed` (not retryable, plus the notice below); still `stored`/`fetched` 540 s after the claim (60 s before its lease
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
   resend; a refused connection → `failed` retryable, detail `relay_unreachable`. A send the relay refuses for
   good (`retry` false) → `failed`, not retryable, plus the notice below.

**Never deliverable (S5, issue #12).** When the relay says a message is `expired` (nobody fetched it within 7
days) or `rejected`, or refuses a send for good, the row ends final `failed` and is never resent, and the sending
employee gets **one** inbox notice (`kind: delivery_failed`, from `runtime`) quoting the reason: `relay expired`,
`relay rejected: <error>` or `relay refused the send: <error>`. The client uses `channel reconcile --outcome failed
--final --note <reason>` (synthetic feature `reconcile.final`): for an uncertain row it is the reconcile itself;
after a non-retryable `failed` ack it adds the notice to a row that is already final. Reports: `reconciled_failed`
with `final: true`, or `failed_final`. A home without the feature keeps the old behaviour (an uncertain row
returns to pending and is resent as a new envelope; no notice) and the pass reports `reconcile_final_unsupported`
once for that home. `unknown` (no status) stays retryable.

Channel output is split on `\n` only (the channel writes non-ASCII as is, so U+2028/U+2029/U+0085 can appear
inside a line).

**Held hops.** A home takes a hop only from the channel that delivered the question. If the hop arrives while that
question's delivery is still claimed or uncertain here, `channel hop` says `invalid_state`; the client then
leaves the hop unacked (`hop_held`) and the relay lists it again once its lease (60 s) has run out, after
reconcile. Any other `invalid_state` is acked `rejected`. A held hop is leased while it waits, so it does not hold
newer mail back.

**Team asks across hosts (T2, synthetic feature `team_ask`, channel contract §4.3).** On one host a team ask is held
by one member at a time: the engine claims it in the shared project log. A member whose home is on another host
gets a *leg*: the asker's home lists it (`channel asks-out --member ...`) and this client sends it as a relay
`message` with `team_ask: {project, ask}`. The asker's project log stays the only record; the relay keeps no ask
table and there is no remote lock (team-ask P0 r0 ruling u1).

- `remote_members` in the config lists the employees this client routes to other hosts. Only they get legs, and
  asks-out is asked about them only (never "every member"). Empty or absent: this host sends no legs.
- Asker side, after step 4: (a) sent legs are polled; `rejected` or `expired` → `channel ask-in` kind `failed`, which
  the asker's home records as that member's pass (`leg_failed`), so "nobody could answer" still comes. (b) each new
  leg is sent with an id derived from (tenant, home, project, ask, member), so a resend after a crash is a relay
  duplicate, then recorded with `channel ask-leg` (`final`: the ask ended meanwhile, and the client stands the leg
  down at once). A send the relay refuses for good is recorded and counted `leg_failed`. (c) each leg of an ask
  that ended is stood down: a `team` envelope, step `handled`, then `ask-leg handled: true`.
- Member side: a leg is fed with `team_ask: {project, ask, asker}` (asker = envelope `from`) and remembered by its
  event. A reply to that event, addressed to the asker, goes out as a `team` envelope step `answer` (a text reply
  is always an answer); a `team_pass` row (the member's `team_pass` with `event=`) goes out as step `pass`, never
  as text (a pass for a leg the client doesn't know is acked `failed`, `unknown_leg`). A `handled` step from the
  leg's asker runs `channel leg-handled`: the leg's event is consumed with no session (`leg_settled`), or `leg_late`
  when a session already took it. A `handled` step from anyone else, or for a leg the client doesn't know, is
  rejected `unknown_leg`.
- Asker side inbound: a `team` step `answer` or `pass` goes to `channel ask-in` with `member` = the envelope's
  `from`, which the relay authenticated; the asker's home checks that member has a leg. `recorded`/`duplicate` →
  acked with no event. `late` (the ask had already ended): an answer is fed as a plain message (acked `plain`), a
  pass is dropped.
- A home without `team_ask` acks a leg or a `team` envelope `rejected: team_ask_unsupported`; the asker's client
  then counts that leg `leg_failed`.

The stand-down window: a remote member is stood down only if its session has not started before the asker's next
pass and its own next pass. Between passes (your timer's interval) a member on another host may still spend one
session on an ask someone else answered. Only the first answer is recorded; a later one reaches the asker as a plain
message.

**Who's on it across hosts (claim C2; synthetic feature `request_claim`).** Config `claims_via` names the company's
claims coordinator (an employee ID; unset means no hop) and `claim_wait_seconds` (60-86400, default 600) how long a
held follow-up waits for its answer. Each pass, for each home with the feature:
- `channel claims-via` tells the home who coordinates (`--none` when unset).
- Member side, after outbound: `channel claims-out` lists the follow-ups waiting; each gets one `claim` envelope to the
  coordinator (deterministic id per row, so a resend is a relay duplicate), kept in state `claims`. With no answer
  within the wait, or when the relay refuses the claim (for example `not_routed`), or when `claims_via` is unset,
  the row is released through `channel claim-result` `unconfirmed`.
- A coordinator whose claim timed out is **known silent** (state `claims_silent`, kept across restarts; a host
  asleep for hours is normal). While it is, each new row still sends its claim but is released at once
  (`claim_unconfirmed_silent`), so replies don't each wait `claim_wait_seconds`. The first answer from that
  coordinator, even a late one, ends the silence (`claim_coordinator_back`) and rows wait for answers again.
- Coordinator side, inbound: a `claim` to a home that is not the configured coordinator is rejected
  `not_coordinator`. Otherwise `channel claim-in` (claimant = the envelope's `from`, which the relay authenticated)
  answers granted or held_by, which goes back as a `claim` envelope (deterministic id per claim). If that send is
  down, the claim is left unacked and asked again after its lease.
- Member side, inbound: an answer from anyone but the coordinator the claim went to is rejected `not_coordinator`,
  and one for a claim this client didn't send (or already released) `unknown_claim`. Otherwise it goes to
  `channel claim-result`; `granted` rows are sent by the next outbound, `held_by` rows are cancelled in the home.
- A home without the feature rejects a `claim` envelope `claim_unsupported`.

**Team-ask legs (claim C2b; synthetic feature `ask_leg_claim` on the asker's home).** Only with `claims_via` set,
a member's client claims each leg from its asker before feeding it: a `claim` envelope, scope `ask` (`ref` = the
leg's id, `project`, `ask`), kept in state `leg_claims`. The leg is left unacked, so the relay lists it again after
its 60 s lease. On the next listing: `granted` → fed; `held_by` → still waiting, asked again at the holder's lease
end or 2 minutes after the answer, whichever comes first; `final` → acked `rejected` `ask_ended` and never fed. No
answer within `claim_wait_seconds` → fed and noted `leg_claim_unconfirmed`, and the asker is known silent. While it
is, new legs are claimed but fed at once (`leg_claim_unconfirmed_silent`) until it answers again. On the asker's
side, a scope `ask` claim goes to `channel ask-claim-in`, and the answer goes back as a `claim` envelope. A home
without `ask_leg_claim` rejects it `claim_unsupported`. A refusal `no_leg` (the leg was sent but isn't recorded
yet) leaves the claim unacked for the next listing.

**State.** The client keeps `inflight` (sent rows within their lease) and a hint map of inbound question events
used only to fill a reply's `answers` hint, the legs it sent and is still polling (`legs`) and the legs fed to each
member here (`legs_in`), the claims it sent and is waiting on (`claims`), a silent coordinator or asker (`claims_silent`), and leg claims (`leg_claims`). Hints, `legs_in` and `leg_claims` entries older than 7 days (the relay's question expiry) are pruned on
every pass.

Known limits:
- An alias-addressed question reconciled `delivered` on a home older than synthetic e0a16ada (no
  `reconcile.routed_to`) is not stamped with `routed_to` (`reconciled_unrouted`). Its answer arrives as a plain
  message (`uncorrelated_reply`) and its hop notices are rejected; upgrade the home or run `question-routed`.
- An inbound hop needs the home's `hop` feature; without it the hop is acked `rejected: hop_unsupported`.
- A home without synthetic `reconcile.final` resends an expired message every 7 days with no notice
  (`reconcile_final_unsupported`); upgrade the home.
- **Team asks across hosts** need synthetic feature `team_ask` on both hosts' homes and this client on both hosts
  (an older client feeds a leg as a plain message). See **Team asks across hosts** above.
