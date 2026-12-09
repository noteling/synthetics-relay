# Operating synthetics-relay (R2)

Design: P0-r3.1 (sha256 `f0f5af648613a6f39ba39f1e4aad33f90485bddfe96ab788680d858fe19b01de`). v1 trust model: the
relay operator is trusted; TLS protects bodies in transit. Since P0 r1 S3 bodies are **kept** after ack, reject and
expiry, under each tenant's retention (David's call, event-9cec64a9 (4)); only the operator's `sweep --purge`
deletes them (T2 is an accepted v1 risk; signatures and end-to-end encryption are v2).

## Deploy
One container, one volume. HTTP on port 8080 behind a proxy or platform that terminates TLS.

    docker build -t synthetics-relay .
    docker run -d -p 8080:8080 -v relay-data:/data \
        -e RELAY_PUBLIC_URL=https://relay.example.com synthetics-relay

`serve` refuses to start unless the public URL (`--public-url` or `RELAY_PUBLIC_URL`) is `https://`, and it refuses
before it opens the data directory. `--insecure-dev` (local development only) serves plain HTTP; without waitress
it falls back to `wsgiref`. The only dependency, waitress, is installed with `pip --require-hashes` from
`requirements.txt`. The container runs as uid 10001 and writes only `/data`: one database file, `relay.sqlite3`
(mode 0600, with its `-wal`/`-shm` files), holding every tenant's tokens, routes and mail. Every row of a tenant's
mail carries its tenant id and every query is limited to the tenant of the caller's token.

## Operator commands
All take `--data DIR` first (in the container: `docker exec <c> python -m relay --data /data ...`), or, for
Postgres, `--pg-conninfo-file FILE` (see the Postgres section).

| Command | What it does |
|---|---|
| `tenant add NAME` | new tenant; prints its id |
| `tenant list` | id, name, created, retention, and when disabled |
| `tenant retention ID DAYS\|keep` | days a done message (delivered, rejected or expired) is kept before `sweep --purge` deletes it; `keep` (the default) never deletes |
| `tenant disable ID` | every token of the tenant stops at once; its mail stays until it expires |
| `tenant export-metadata ID FILE` | NDJSON of routes, envelope metadata (ids, sender, recipient, kind, state, payload sha256, times, recipient event id, error) and questions; **never a body**. New FILE only, mode 0600 |
| `tenant delete ID --confirm ID` | removes the tenant's rows (routes, mail, questions, counters) and its tokens; irreversible |
| `token issue ID relay EMPLOYEE --host LABEL` | token for one employee on one computer; printed once, only its sha256 is stored |
| `token list ID` | token ids, employee, host, times; never the token |
| `token revoke` | reads the token from stdin (never on the command line) |
| `route add ID FROM TO [--both]` | allow FROM to send to TO (employee IDs). No route, no delivery |
| `route remove ID FROM TO` | one direction |
| `route list ID` | the tenant's routes |
| `sweep [--purge]` | expire undelivered mail older than 7 days (once; the body is kept). `--purge`: also delete done messages past each tenant's retention, with their bodies, and (Postgres) create the coming month partitions |
| `migrate` | create or upgrade the database schema and print its version (opening the file also does this) |
| `serve [--public-url URL] [--host H --port P] [--insecure-dev] [--lease-s N]` | the HTTP API; https public URL required. A pickup leases what it returns for N seconds (default 60) |

## Tokens
- Hand a new token to the employee's host owner through a private channel and do not keep a copy. It is shown
  once; if it is lost, issue another and revoke the old one.
- Revoke: `printf '%s\n' "$TOKEN" | docker exec -i <c> python -m relay --data /data token revoke` from a shell
  whose history you control, or paste it into the command's stdin. No command takes a token as an argument, so
  a token never shows in a process list.
- One token per (employee, host). Revoking one host's token leaves the employee's other hosts working.

## Pickup, expiry and retention (P0 r1 S3)
- **Leases.** `/v1/inbox` leases each envelope it returns to the relay copy that served it, for 60 s (`--lease-s`).
  A leased envelope is not handed out again until its lease runs out; then the next pickup by any copy returns
  it. An ack is accepted whether or not the lease is still live. A client sees only that an unacked envelope comes
  back after the lease instead of on the next poll; the home dedups it by message id.
- **Expiry.** Every request expires its tenant's undelivered mail older than 7 days, once; the sender's
  `/v1/status` then says `expired`. The body is kept.
- **Retention and purge.** Requests never delete anything. The scheduled `sweep --purge` (run it daily: host cron or
  the platform's scheduler, e.g. `docker exec <c> python -m relay --data /data sweep --purge`) deletes messages that
  were done longer ago than the tenant's retention (`tenant retention`), and their bodies; a tenant without one keeps
  everything. Undelivered mail is never purged.
- **Status names.** The database says `leased` and `delivered`; `/v1/status` keeps the v1 names `fetched` and
  `acked`, so clients from before S3 keep working. `tenant export-metadata` shows the database's names.
- **Rate limit and clock.** The per-token rate limit (20 requests/s, burst 20) is kept in the database, so all
  copies share it. `serve` refuses to start, and a running copy answers `503` until fixed, when its clock and the
  database's differ by more than 5 s (checked every minute; always 0 on one SQLite box).

## Upgrades
The schema is versioned (`schema_migrations`: version, name, sha256 of its statements, time applied). On this
single-box backend the relay applies missing migrations when it opens the file, one transaction each; `migrate`
does the same and prints the version. A database that records a migration this relay does not have (a newer relay
wrote it), or a different one under the same number, is refused and nothing is changed.

A data directory with the layout from before the single file (`control.sqlite3` and `tenants/<id>.sqlite3`) and
no `relay.sqlite3` is refused by every command, so a relay never starts empty over old mail. Copying that layout is
`relay migrate-legacy` (a later slice).

## Backups and exports
- `/data` holds message bodies, delivered ones included, until the tenant's retention purges them. A backup holds
  message text; protect it like the database. A restored backup can re-deliver mail that was already acked (the
  home dedups it by message id).
- `tenant export-metadata` is the export to hand out (audits, a tenant leaving). It has no body column.

## Deleting a tenant
Disable it first (`tenant disable ID`) so its hosts stop, export its metadata if needed, then
`tenant delete ID --confirm ID`. The tenant's rows and tokens are deleted in one transaction, and the WAL is
checkpointed after it. `secure_delete` zeroes deleted rows in the database file, including their bodies;
copies the filesystem or a backup made earlier are not reached. Use encrypted storage for the data volume if that
matters.

## Postgres (P0 r1 S2, S3)
`relay/storage/postgres.py` is the backend for several relay copies on one database. `serve` and the operator CLI
use it with `--pg-conninfo-file FILE` instead of `--data`: FILE holds one libpq connection string on one line and
must be a regular file of mode 0600 (no symlink); the string never appears on a command line. Copies (`serve`) use
the `relay_app` login; the operator commands, `migrate` and `sweep --purge` use the `relay_owner` login, kept on the
server.

- **Database.** A database of its own, never a company business database. Everything is in the schema `relay`.
  The administrator runs `BOOTSTRAP_SQL` once (in `relay/storage/postgres.py`): roles `relay_owner` and
  `relay_app`, the database, `CONNECT` for those two only, and the schema owned by `relay_owner`. Passwords are set
  by the administrator out of band, never in a file in this repository or in a relay copy's environment.
- **Roles.** `relay_owner` (kept on the server) owns the tables. It alone runs migrations, creates month
  partitions, does the operator work (tenants, tokens, routes, retention, delete) and `sweep --purge`.
  `relay_app` is the only credential relay copies hold. It has `SELECT, INSERT, UPDATE` on the mail tables,
  `SELECT` on tenants, tokens and routes, `UPDATE` of `tokens.last_used_at`, and `SELECT, INSERT, UPDATE` on
  `rate_buckets`. It has no `DELETE` or `TRUNCATE` anywhere, and no rights on a partition read directly. A stolen
  app login can read and change mail through the relay's tables, but cannot erase history. Its sweep only expires;
  a purge with it is refused.
- **Tenants.** Every tenant table has Row Level Security. The relay sets `relay.tenant` at the start of every
  transaction, and `relay_app` sees and writes only that tenant's rows. Every query also names the tenant.
- **Migrations.** Postgres is never migrated by opening it. The owner runs `migrate` (one transaction per
  migration, under an advisory lock, so two owners at once apply each migration once). A relay copy refuses a
  database that is behind its code, newer than it, or whose migration was changed.
- **Months.** `messages` is partitioned by month of `created_at`. `migrate` and `ensure_partitions(now)` create
  this month and the next three. Rows outside every month land in the `DEFAULT` partition; making their month
  later moves them into it (message `seq` kept). `sweep --purge` (the owner's daily job) creates them too. A month
  can later be detached and archived without touching the others.
- **Bodies** are stored as bytes (`bytea`) with `body_encoding` `utf8-v1`. A row with another encoding is
  refused, never misread.
- **Deleting.** Postgres does not overwrite deleted or cleared rows in place. A tenant's deleted rows and the bodies
  purged by retention stay in the table files until the space is reused, and in the WAL and backups.
  `secure_delete` has no Postgres equivalent: use encrypted storage if that matters.
- **Mailbox cap.** Since S3 the per-recipient mailbox cap is exact across copies: a send takes a transaction-level
  advisory lock per (tenant, recipient) of its batch, in sorted order (no deadlock between two batches), before it
  counts and inserts. Sends to one recipient take turns; sends to different recipients do not wait.
- **Pickup.** `FOR UPDATE SKIP LOCKED`: two copies picking up for one employee at once get different envelopes, and
  neither waits for the other.
- **Driver.** psycopg 3, installed only for a Postgres relay:
  `pip install --require-hashes -r requirements.txt -r requirements-postgres.txt`.
- **Tests.** `RELAY_TEST_PG_BIN=/path/to/postgres/bin ./scripts/test.sh` runs the Postgres tests on a private
  cluster: initdb in a new 0700 directory under `/tmp`, a unix socket in that directory only, removed at exit. It
  never connects to another Postgres. Without the variable, or without psycopg, those tests skip and say so.

## Acceptance: several copies, one killed (P0 r1 S4)
`scripts/acceptance.py` checks the promise of §3.5 (no loss, no duplicates) with real `serve` copies:

    RELAY_TEST_PG_BIN=/path/to/postgres/bin python3 scripts/acceptance.py [--pairs 20] [--messages 2000]

It starts a private cluster like the tests (never another Postgres), 3 `serve --insecure-dev` copies on
127.0.0.1 with the `relay_app` login, and 20 sender/receiver pairs whose fake homes dedup by message id. Copy 2 is
SIGKILLed once right after a pickup commits (its response never leaves) and once right after a send batch commits,
and restarted each time; a sender with no answer sends the same batch again through another copy. Requests go to
random copies, except that while a kill is armed its kind of request (pickups, then sends) goes to copy 2, and each
sender holds its last batch until the send kill is armed, so both kills happen at any size.

- **A1 passes** when every message ends `delivered` exactly once, nothing is left stored or leased, each home holds
  each id once and acked one of them `accepted`, both kills happened, and redeliveries happened, all of envelopes
  the killed copy held leased when it died; the envelopes whose pickup answer died with the copy reached their
  home only once that lease ran out. The report counts raw redeliveries (Q5).
- **A2 passes** when a message to a recipient that never polls expires once (a sweep 8 days on expires 1, the next
  0), the sender's status says `expired`, the inbox no longer hands it out and a late ack is `unknown`.

It prints a JSON report and `ACCEPTANCE PASS` or `ACCEPTANCE FAIL` (exit 0 only on pass).
`tests/test_s4_faults.py` runs it at a small size when `RELAY_TEST_PG_BIN` is set.

The kills use two test hooks, `RELAY_TEST_PAUSE_AFTER_PICKUP` and `RELAY_TEST_PAUSE_AFTER_SEND` (each names a
marker file). `serve` refuses to start with either one set unless `--insecure-dev` is given, and `make_app` never
reads them. Never set them on a real relay.
