# relay-client (R4a)

One `relay-client` per host carries mail between this host's Synthetics homes and the relay. It uses only the
Synthetics channel contract (`synthetics channel ...`) and the relay's HTTP API; it never opens a home's database.

    python3 -m relay.client --config /path/relay-client.json     # one pass; run it from a timer

Config (JSON, keep it and every file it names outside the homes, mode 0600):

    {"server": "https://relay.example", "tenant": "<tenant id>", "state": "/path/relay-client.state.json",
     "synthetics": ["python3", "-m", "synthetics"], "pythonpath": null,
     "homes": [{"home": "/path/home", "employee_id": "employee-<32 hex>",
                "key_file": "/path/relay.key", "token_file": "/path/relay.token"}]}

Each home needs a channel `relay` registered with `--source-prefix relay:` and a `--route` for each remote
employee only (same-host pairs stay with Fieldpost). The token is the employee's `relay` token for this host.

Run it from a host timer, not inside an employee session: the client passes its environment through, so a channel
started with `SYNTHETICS_SESSION_RUN` set refuses (`in_session`) and the pass reports the home `pin_failed`.

A pass, per home: pin the home (`channel identity` must equal `employee_id`, else the home is skipped and reported
`pin_mismatch`; an identity error skips only that home, `pin_failed`), fetch the
inbox and feed each envelope (`source relay:<tenant>`, `external_id` = envelope id, the Fieldpost header block,
`question_id` only from the server's `answers`), ack the relay, then send pending outbox rows and poll `status`
for sent ones: `acked` acks the home `delivered` with receipt `relay:<tenant>:<recipient event id>`;
`rejected`/`expired` ack `failed`. A reply the home won't take as its question's answer (`invalid_state`) is fed
again as a plain message and acked `accepted`; it is reported `late_reply` when the channel says so
(`error.late_reply`), else `uncorrelated_reply`. Channel output is split on `\n` only (the channel writes
non-ASCII as is, so U+2028/U+2029/U+0085 can appear inside a line).

What R4a does not do yet (R4b): reconcile an `uncertain` row, lease expiry (`uncertain`, detail `relay_stored`),
hops, alias-addressed rows (left pending, reported `deferred`), and the recipient check on inbound. A send the
relay could not take is left claimed; the claim lapses, the row returns to pending and the resend is a duplicate.
Also left for R4b: the server still reports `correlated: true` in `status` for a reply the asker fed plain (Vesper
R4a L2), and the client's `questions` map is never pruned (n3).
