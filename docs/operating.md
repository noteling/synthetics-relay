# Operating synthetics-relay (P0 r1)

Design: P0-r3.1 (sha256 `f0f5af648613a6f39ba39f1e4aad33f90485bddfe96ab788680d858fe19b01de`) and the relay storage
P0 r1 (slices S1-S6). v1 trust model: the relay operator is trusted; TLS protects bodies in transit. Since P0 r1 S3
bodies are **kept** after ack, reject and expiry, under each tenant's retention (David's call, event-9cec64a9 (4));
only the operator's `sweep --purge` deletes them (T2 is an accepted v1 risk; signatures and end-to-end encryption
are v2).

## Choose a backend
- **One box (SQLite).** One relay process and one file, `relay.sqlite3`. For a team or a trial: nothing to run
  but the container. Its limit is one machine.
- **Several copies (Postgres).** Any number of relay copies on one Postgres database. For a company: copies can
  restart, move or be killed without losing or doubling mail (tested by the acceptance run below).

Both keep the same data (tenants, tokens, routes, mail, questions, counters, rate buckets) and speak the same HTTP
API; clients cannot tell them apart. A company that wants another database implements the one interface in
`relay/storage/base.py` and runs the contract tests against it.

## Deploy on one box (SQLite)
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

Then schedule the daily job (see **Scheduled jobs**).

## Deploy with Postgres
`relay/storage/postgres.py` is the backend for several relay copies on one database. Everything below is done once,
in this order.

**In one command (corp deploy CD3).** With the driver installed (step 3) and, for project memory, the engine at the
pin (Project memory, step 2), the administrator puts a superuser connection string in a new 0600 file and runs
(a managed database's admin role with CREATEROLE and CREATEDB is accepted too, but only a true superuser is tested):

    python -m relay --pg-conninfo-file su.conninfo init --owner-conninfo-out owner.conninfo --app-conninfo-out app.conninfo

`init` writes `connect_timeout=10` into both files it writes, so a copy waits at most 10 s for the database
(libpq's own default is to wait indefinitely). A `connect_timeout` in `su.conninfo` is kept instead; keep it below
30, because a laptop's `synthetics company join` and `doctor` wait 30 s for the relay on the rule that the relay's
database wait is shorter. By hand (below), put the same `connect_timeout=10` in both files.

`init` does steps 1, 2 and 4 below and the project memory steps 1-2: it runs `BOOTSTRAP_SQL` as written, gives
`relay_owner` and `relay_app` new random passwords (hashed on this side as SCRAM, so the server never receives them
in clear), makes the schema `projects`, writes the two connection files (new files, mode 0600, with the superuser
file's host, port and TLS settings, the new login and `dbname=relay`), then runs `migrate` and `project migrate` as
`relay_owner`. Without the engine it says so and skips `project migrate`; run it later with the owner file.
- The superuser file is only read. Its string is never written to another file, printed or put in an error; delete
  the file once `init` is done if you made it for this.
- `init` never overwrites a file: if either output file exists it stops before touching the database.
- On a cluster that already has the roles and the database `relay` at this relay's schemas it changes nothing,
  writes no file and says so. If only part is there (a role, the database without its schema, an older schema) it
  stops, names what exists and changes nothing: finish by hand (below) or with `migrate` / `project migrate`.
- If it fails after writing the two files, it says so: finish with `migrate` and `project migrate` and the owner
  file. If it fails before, it removes the two files and says the cluster may be partly set up.
Then continue with steps 5-7. To do it by hand instead:

1. **Database.** A database of its own, never a company business database. The administrator runs `BOOTSTRAP_SQL`
   (in `relay/storage/postgres.py`) as a superuser: roles `relay_owner` and `relay_app`, the database `relay`,
   `CONNECT` for those two only, and the schema `relay` owned by `relay_owner`. Passwords are set by the
   administrator out of band, never in a file in this repository or in a relay copy's environment.
2. **Two connection files.** Each holds one libpq connection string on one line, is a regular file of mode 0600 (no
   symlink) and is passed with `--pg-conninfo-file FILE`; the string never appears on a command line. The *owner*
   file (login `relay_owner`) stays on the operator's server. The *app* file (login `relay_app`) is the only
   credential a relay copy holds.
3. **Driver.** psycopg 3, installed only for a Postgres relay:
   `pip install --require-hashes -r requirements.txt -r requirements-postgres.txt`.
4. **Schema.** With the owner file: `python -m relay --pg-conninfo-file owner.conninfo migrate`. It applies the
   migrations (one transaction each, under an advisory lock) and creates this month's partition and the next three,
   then prints the schema version. Postgres is never migrated by opening it: a copy refuses a database that is
   behind its code, newer than it, or whose migration was changed.
5. **Tenants, tokens, routes** with the owner file (operator commands below).
6. **Copies.** Start each `serve` with the app file and the same https public URL behind your load balancer. A
   copy checks its clock against the database's at start and every minute (see **Rate limit and clock**).
7. **Daily owner job** (see **Scheduled jobs**).

**Running the copies (corp deploy CD1).** Both ways below install the driver and the engine at the pin and run each
copy with the app file only. First write the engine at the pin from a checkout of noteling/synthetic that has the
PROJECTS_PIN commit (it checks every pinned file and stops on a difference):

    python3 scripts/deploy-check.py archive /path/to/synthetic engine

- **systemd, no containers** (`deploy/synthetics-relay@.service`). What our tests prove: the unit's `ExecStartPre`
  and `ExecStart` lines run for real (paths swapped for the test's) against a cluster `init` set up and must serve
  `/v1/health` 200; its hardening lines (user, confinement) are checked by text only.
  Put this repository at `/opt/synthetics-relay/app`, the `engine` directory at `/opt/synthetics-relay/engine`, and
  make the venv: `python3 -m venv /opt/synthetics-relay/venv`, then `/opt/synthetics-relay/venv/bin/pip install
  --require-hashes -r app/requirements.txt -r app/requirements-postgres.txt`. Create the system user
  `synthetics-relay`; put the app file at `/etc/synthetics-relay/app.conninfo` (owner `synthetics-relay`, mode 0600)
  and `RELAY_PUBLIC_URL=https://...` in `/etc/synthetics-relay/relay.env`. Copy the unit to `/etc/systemd/system/`
  and start one copy per port: `systemctl enable --now synthetics-relay@8080 synthetics-relay@8081`. Each copy
  listens on 127.0.0.1; your TLS proxy forwards to the ports. Before every start the unit re-checks the engine
  against the pin and does not start on a difference.
- **Container** (`Dockerfile.postgres`). With `engine/` in the build context:
  `docker build -f Dockerfile.postgres -t synthetics-relay-pg .` The image holds no connection string; mount the app
  file at `/run/secrets/app.conninfo` as a file owned by uid 10001 with mode 0600 (a mode-0444 secret mount is
  refused), set `RELAY_PUBLIC_URL`, and publish port 8080. Owner commands run the same image with the owner file
  in its place (same owner and mode), e.g. `docker run --rm -v /secure/owner.conninfo:/run/secrets/owner.conninfo:ro synthetics-relay-pg
  --pg-conninfo-file /run/secrets/owner.conninfo migrate`. The image is checked by text in our tests; we have not
  built or run it on our side.

Then check each copy, and the address clients use: `python3 scripts/deploy-check.py health https://relay.example.com`
passes only when `/v1/health` answers 200 with this checkout's pin and project memory on (`--no-projects` for a
messaging-only relay, `--cafile F` for a company CA).

What each login may do:
- `relay_owner` owns the tables. It alone runs migrations, creates month partitions, does the operator work
  (tenants, tokens, routes, retention, delete, migrate-legacy) and `sweep --purge`.
- `relay_app` has `SELECT, INSERT, UPDATE` on the mail tables, `SELECT` on tenants, tokens and routes, `UPDATE` of
  `tokens.last_used_at`, and `SELECT, INSERT, UPDATE` on `rate_buckets`. It has no `DELETE` or `TRUNCATE`
  anywhere, and no rights on a partition read directly. A stolen app login can read and change mail through the
  relay's tables, but cannot erase history. Its sweep only expires; a purge with it is refused.
- **Tenants.** Every tenant table has Row Level Security. The relay sets `relay.tenant` at the start of every
  transaction, and `relay_app` sees and writes only that tenant's rows. Every query also names the tenant.

## Operator commands

For the separate Pennant hub and laptop credentials, queue lifetime and
schema 3 upgrade see [Pennant transport](pennant.md). Mail rules below
apply to mail only; tenant deletion also removes Pennant queues.

All take `--data DIR` first (in the container: `docker exec <c> python -m relay --data /data ...`), or, for
Postgres, `--pg-conninfo-file FILE` with the owner file.

| Command | What it does |
|---|---|
| `tenant add NAME` | new tenant; prints its id |
| `tenant list` | id, name, created, retention, and when disabled |
| `tenant retention ID DAYS\|keep` | days a done message (delivered, rejected or expired) is kept before `sweep --purge` deletes it; `keep` (the default) never deletes |
| `tenant disable ID` | every token of the tenant stops at once; its mail stays until it expires |
| `tenant export-metadata ID FILE` | NDJSON of routes, envelope metadata (ids, sender, recipient, kind, state, payload sha256, times, recipient event id, error) and questions; **never a body**. New FILE only, mode 0600 |
| `tenant delete ID --confirm ID` | removes the tenant's rows (routes, mail, questions, counters), its tokens and their rate buckets; irreversible |
| `token issue ID relay EMPLOYEE --host LABEL` | token for one employee on one computer; printed once, only its sha256 is stored |
| `token list ID` | token ids, employee, host, times; never the token |
| `token revoke` | reads the token from stdin (never on the command line) |
| `token revoke-id ID LISTED_ID` | revoke by the id `token list` shows, for a token whose text is gone (what a failed `issue-batch` lists); the token text itself is refused |
| `token issue-batch ID --employees FILE --out-dir D` | one token per row of FILE into the new folder D; all or none (see **A batch of people**) |
| `grant-batch ID --employees FILE [--company MODE] [--project NAME:MODE ...]` | Postgres: the company log and/or projects for every row of FILE (at least one of the two); never lowers a grant; stops at the first error, a rerun completes it |
| `route add ID FROM TO [--both]` | allow FROM to send to TO (employee IDs). No route, no delivery |
| `route remove ID FROM TO` | one direction |
| `route list ID` | the tenant's routes |
| `sweep [--purge]` | expire undelivered mail older than 7 days (once; the body is kept). `--purge` (owner): also delete done messages past each tenant's retention, with their bodies, drop the rate buckets of revoked tokens, and (Postgres) create the coming month partitions |
| `migrate` | create or upgrade the database schema and print its version (on SQLite, opening the file also does this) |
| `migrate-legacy --from DIR [--tenant ID] [--resume]` | copy a pre-r1 data directory into this database (see **Moving from the pre-r1 layout**) |
| `serve [--public-url URL] [--host H --port P] [--insecure-dev] [--lease-s N]` | the HTTP API; https public URL required. A pickup leases what it returns for N seconds (default 60) |

## Tokens
- Hand a new token to the employee's host owner through a private channel and do not keep a copy. It is shown
  once; if it is lost, issue another and revoke the old one.
- Revoke: `printf '%s\n' "$TOKEN" | docker exec -i <c> python -m relay --data /data token revoke` from a shell
  whose history you control, or paste it into the command's stdin. No command takes a token as an argument, so
  a token never shows in a process list.
- One token per (employee, host). Revoking one host's token leaves the employee's other hosts working.

### A batch of people (corp deploy CD4b)
Two commands per batch for IT, then one command per person.
- FILE is a CSV with the header `person,employee-id` and one row per employee; a person with several employees has
  several rows. `person` is a folder name and the label of that person's tokens (letters, digits and `. _ -`, at
  most 64, starting with a letter or digit). Any bad row (another header, an id that is not `employee-<32 hex>`, an
  id given twice, two persons that differ only in case) refuses the whole file, listing every bad row, before
  anything is issued or granted.
- `token issue-batch ID --employees FILE --out-dir D`: D must be new. It writes `D/<person>/<employee-id>.token`
  (mode 0600, one line) in 0700 folders and prints one line per employee (person, id, file), never a token. If
  anything fails part way, it revokes every token it issued and removes D. If a revoke itself fails, it exits
  non-zero and prints each token still live by its id with the `token revoke-id` command to run.
- Hand each `D/<person>` folder to that person privately and delete your copy. On their laptop they run
  `synthetics --home H company join --server URL --tenant ID --token-dir <their folder> --all-homes --confirm`.
- `grant-batch ID --employees FILE [--company read|write] [--project NAME:read|write ...]` (Postgres): give
  `--company`, `--project` or both; with neither it refuses with `usage_error` and writes nothing. Without
  `--company` the company log is not touched. It checks that every named log exists before any grant, then grants
  each one to every employee in FILE. A grant that is already there is `unchanged`; read is raised to write and shown
  as `changed from read`. It never lowers a grant: a write it finds stays write and is shown as `kept write (asked
  read)`. The last lines count `added`, `raised`, `kept` and `unchanged`. **To lower or remove a grant**, use the
  per-grant path on purpose: `company grant ID EMPLOYEE read`, `project grant ID P EMPLOYEE read`, or `company
  revoke` / `project revoke`. Rows that need other modes go in another file and a second run. It stops at the first
  error, says which rows are done, and the same command run again completes the batch.

## Scheduled jobs
- **Expiry needs no job.** Every request expires its own tenant's undelivered mail older than 7 days, once; any
  copy may, and on Postgres the app login can.
- **Daily `sweep --purge`** (owner only), from host cron or the platform's scheduler, e.g.
  `docker exec <c> python -m relay --data /data sweep --purge`, or on Postgres
  `python -m relay --pg-conninfo-file owner.conninfo sweep --purge` from the operator's server. It expires every
  tenant (also those with no traffic), deletes done messages past each tenant's retention, drops the rate buckets
  of revoked tokens, and on Postgres creates the month partitions three months ahead. Run it at least monthly on
  Postgres even with no retention set, or new mail lands in the `DEFAULT` partition (still correct, but slower to
  archive). Running it again is harmless: what was expired or purged is not counted twice.
- Its output, one line per tenant (`expired N purged N`) and one per partition created, is the audit trail; keep
  the job's log.

## Pickup, expiry and retention (P0 r1 S3)
- **Leases.** `/v1/inbox` leases each envelope it returns to the relay copy that served it, for 60 s (`--lease-s`).
  A leased envelope is not handed out again until its lease runs out; then the next pickup by any copy returns
  it. An ack is accepted whether or not the lease is still live. A client sees only that an unacked envelope comes
  back after the lease instead of on the next poll; the home dedups it by message id.
- **Expiry.** Undelivered mail older than 7 days expires once; the sender's `/v1/status` then says `expired`. The
  body is kept.
- **Retention and purge.** Requests never delete anything. `sweep --purge` deletes messages that were done longer
  ago than the tenant's retention (`tenant retention`), and their bodies; a tenant without one keeps everything.
  Undelivered mail is never purged.
- **Status names.** The database says `leased` and `delivered`; `/v1/status` keeps the v1 names `fetched` and
  `acked`, so clients from before S3 keep working. `tenant export-metadata` shows the database's names.
- **Rate limit and clock.** The per-token rate limit (20 requests/s, burst 20) is kept in the database, so all
  copies share it. `serve` refuses to start, and a running copy answers `503` until fixed, when its clock and the
  database's differ by more than 5 s (checked every minute; always 0 on one SQLite box).
- **Database down.** When a copy cannot reach Postgres (the server is stopped, the connection was cut, the socket
  is gone), every route answers `503` with `Retry-After: 5`: `store unavailable` on the mail routes,
  `project_store_unavailable` on the project routes. The answer and the copy's stderr name only the driver's error
  class, never its message (it can name the host and login). The next request after the database is back opens a
  new connection. Any other database error is a bug and stays a `500`. A client still treats a 5xx on send as
  uncertain (the copy may have committed before the connection broke).

## Upgrades
The schema is versioned (`schema_migrations`: version, name, sha256 of its statements, time applied). SQLite: the
relay applies missing migrations when it opens the file, one transaction each; `migrate` does the same and prints
the version. Postgres: only the owner's `migrate` applies them (deploy step 4). A copy checks the version when it starts and
refuses any other, so stop the copies, run `migrate` with the new relay's owner file, then start the new copies. A database that records a migration this relay does not have (a newer relay wrote it), or a different one
under the same number, is refused and nothing is changed.

## Health check (`GET /v1/health`, corp deploy CD2)
The one route without a token, for a load balancer, a container health check or a monitor. It answers whether this
copy can serve; it names no tenant, employee, project, token or count. The body always has the keys `ok`, `error`,
`schema` (the relay schema version in the database), `projects` (`on` when the project routes serve, else
`disabled`), `project_schema` (the project schema version, when `projects` is `on`), `pin` (the engine commit in
relay/PROJECTS_PIN), `pin_files` (the files PROJECTS_PIN lists, `{name: sha256}`, null when the pin is unreadable) and
`engine_version` (the installed engine's version, null when none is installed). A laptop's `synthetics company join`
hashes its own engine's copies of `pin_files` and refuses to join on any difference (`pin_mismatch`, naming which side
to upgrade) or when the list is missing (`pin_unverifiable`); the relay's own pin check uses the same engine function
(CD4b). 200 with `"ok": true` when all of these hold, else 503 with `Retry-After` and one reason code:

| reason (`error`) | means | do |
|---|---|---|
| **store_unavailable** | the database did not answer (server down, connection dropped) | check Postgres; the copy reconnects by itself |
| **schema_behind** | the database lacks a migration this relay has (restored from an older backup?) | the owner runs `migrate` |
| **schema_mismatch** | the database has a migration this relay doesn't know, or a different one under its number | a newer relay migrated it: run the newer relay |
| **clock_skew** | this copy's clock and the database's differ by more than 5 s (`Retry-After: 60`) | fix NTP on the copy's host |
| **project_schema_behind** | the project schema lacks a migration the engine at the pin has, or was never made | the owner runs `project migrate` |
| **project_schema_mismatch** | the project schema has a migration this engine doesn't know, or a changed one | run the relay whose pin matches |

`projects: disabled` is not a failure (a SQLite relay, or no engine installed): the mail routes still serve, and
`/v1/project...` answers 404 `projects_disabled`. A copy keeps its answer for 2 s, so probes cannot make it open
database connections faster than that; GET only (any other method is 405). Like every route, put it behind the TLS
proxy; if the monitor sits outside, let the proxy pass `/v1/health` without client auth. Set the monitor's probe
timeout above the database connect timeout (`connect_timeout=10`, see **Deploy with Postgres**): probes of one copy
wait in turn while the database does not answer, so a shorter probe timeout reports a slow database as a dead relay.

## Moving from the pre-r1 layout (`migrate-legacy`, P0 r1 S6)
Relays before P0 r1 (R1-R4) kept `control.sqlite3` (tenants, tokens) and one `tenants/<id>.sqlite3` per tenant. The
new relay refuses such a directory (and every command on it) so it never starts empty over old mail. To move:

1. Stop the old relay cleanly (a clean stop checkpoints its WAL). `migrate-legacy` refuses a legacy file whose
   `-wal` still holds changes.
2. Into a **new** directory, or a Postgres database at the current schema (`migrate` first, with the owner file):

        python -m relay --data /new-data migrate-legacy --from /old-data
        python -m relay --pg-conninfo-file owner.conninfo migrate-legacy --from /old-data

3. Read its output: one line per tenant and table, `TENANT TABLE legacy N new N`. It exits non-zero if any pair
   differs. Then start the new relay on the new database.

It copies tenants, token hashes (issued tokens keep working, revoked ones stay revoked), routes, mail in its
original order with its states (`fetched` becomes `leased` and is handed out again at the next pickup; `acked`
becomes `delivered`), bodies of mail not yet delivered, questions (answers keep correlating) and counters. Each
tenant is copied in one transaction. A tenant already in the target is refused unless `--resume`, which copies only
the rows still missing (use it after an interrupted run). `--tenant ID` copies one. The legacy directory is only
read, never written (each file is opened read-only and immutable), and `--data` may not name it or a directory
inside it. Keep it until the new relay has run for a while, then delete it like a backup holding message text.

## Backups and exports
- The database holds message bodies, delivered ones included, until the tenant's retention purges them. A backup
  holds message text; protect it like the database. A restored backup can re-deliver mail that was already acked
  (the home dedups it by message id).
- `tenant export-metadata` is the export to hand out (audits, a tenant leaving). It has no body column.

## Deleting a tenant
Disable it first (`tenant disable ID`) so its hosts stop, export its metadata if needed, then
`tenant delete ID --confirm ID`. The tenant's rows, tokens and their rate buckets are deleted in one transaction.
- **SQLite:** the WAL is checkpointed after it. `secure_delete` zeroes deleted rows in the database file, including
  their bodies; copies the filesystem or a backup made earlier are not reached.
- **Postgres** does not overwrite deleted or cleared rows in place. A tenant's deleted rows and the bodies purged by
  retention stay in the table files until the space is reused, and in the WAL and backups.
Use encrypted storage for the data volume if that matters.

## Postgres details (P0 r1 S2, S3)
- **Months.** `messages` is partitioned by month of `created_at`. `migrate` and `sweep --purge` create this month
  and the next three. Rows outside every month (for example mail copied by `migrate-legacy` from earlier months)
  land in the `DEFAULT` partition; making their month later moves them into it (message `seq` kept). A month can
  later be detached and archived without touching the others.
- **Bodies** are stored as bytes (`bytea`) with `body_encoding` `utf8-v1`. A row with another encoding is
  refused, never misread.
- **Mailbox cap.** Since S3 the per-recipient mailbox cap is exact across copies: a send takes a transaction-level
  advisory lock per (tenant, recipient) of its batch, in sorted order (no deadlock between two batches), before it
  counts and inserts. Sends to one recipient take turns; sends to different recipients do not wait.
- **Pickup.** `FOR UPDATE SKIP LOCKED`: two copies picking up for one employee at once get different envelopes, and
  neither waits for the other.
- **Tests.** `RELAY_TEST_PG_BIN=/path/to/postgres/bin ./scripts/test.sh` runs the Postgres tests on a private
  cluster: initdb in a new 0700 directory `/tmp/<prefix>XXXX`, a unix socket in that directory only, removed at exit.
  It never connects to another Postgres. Without the variable, or without psycopg, those tests skip and say so. The
  prefix is `RELAY_TEST_PG_PREFIX` (1-6 lowercase letters, default `rpg`). Before initdb the directory gets
  `owner.json` (the test process's pid and start time), the engine's format: if a test process is killed and leaves
  its cluster running, `python -m tests.pgreap --prefix rpg` from a noteling/synthetic checkout lists it (a dry run)
  and with `--apply` stops and removes it once its owner is gone, never by its name alone.

## Project memory (storage P3b; Postgres only)
A relay on Postgres can also hold the company's project memory (team knowledge), so employees on several computers
share one log per project. A SQLite relay never does: its `/v1/project` and `/v1/runs` routes answer
`404 projects_disabled`. The project rules (validation, the fold, grants, the author, the run fence) are the
engine's: the relay mounts `synthetics.projectservice` from the engine package at the commit in
`relay/PROJECTS_PIN` and serves only when the installed engine's pinned files hash as listed there (otherwise
`projects_disabled`, with the reason). The engine is stdlib plus psycopg, which a Postgres relay already has.

**One engine install per relay venv.** The pin check imports the `synthetics` package Python finds and hashes the
files under that package's own directory, so keep exactly one engine where the relay's Python looks (one venv per
deploy: the relay's requirements and the engine at the pin, nothing else). Two installs (say one in the venv and
one on `PYTHONPATH` or in the user site) can make the code that runs differ from the code that was checked. The
checks that catch a mismatch: at each start the unit's `ExecStartPre` (`scripts/deploy-check.py engine`) stops on
a difference; a running copy answers `/v1/project...` with `404 projects_disabled` naming the file and
`/v1/health` shows `"projects": "disabled"`; a laptop's `synthetics company join` or `doctor` fails with
`pin_mismatch`, naming the side to upgrade.

Once, after deploy steps 1-4:
1. The administrator runs the engine's `BOOTSTRAP_SQL` (`synthetics/projectstore/postgres.py`): the schema
   `projects` owned by `relay_owner`, in the relay's database.
2. Install the engine at the pinned commit beside the relay (`pip install <noteling/synthetic checkout at the
   PROJECTS_PIN commit>`, or `scripts/deploy-check.py archive` as in **Running the copies**), then with the owner file: `python -m relay --pg-conninfo-file owner.conninfo project
   migrate`. Upgrading the engine means a new relay with a new pin: stop the copies, `project migrate`, start them.
3. Per project, with the owner file: `project add TENANT NAME`, then `project grant TENANT NAME EMPLOYEE read|write`
   for each employee (`project revoke`, `project list TENANT`). A project made by `project add` is closed: no token
   of the tenant reads or writes it until it is granted.
4. To remove text from a project: `project redact TENANT NAME ENTRY --reason REASON` (storage P4b2). It empties a
   source's bytes or a post's body and appends a tombstone with the old bytes' sha256 and size, the reason and
   `operator:relay-owner`. The project's `redact_gen` moves, so each home's mirror rebuilds without the text.
   Copies a home already received (board events, session transcripts) are not removed; for a post the command
   prints this note.
5. To carry a computer's own project log here (storage P5a): a home is refused company mode while any
   `projects/*/memory.sqlite3` on its computer holds entries. With every worker on that computer stopped, per project:
   ```
   synthetics --home H project push P --out /secure/dir/P.bundle                                   # on the computer
   python -m relay --pg-conninfo-file owner.conninfo project import TENANT P /secure/dir/P.bundle --by LABEL
   synthetics --home H project push P --confirm /secure/dir/P.bundle                               # company.json in place
   ```
   **Several laptops with history? Stop before the import line.** Collect a separate push bundle from
   each stopped laptop. Keep them private. On the server, run this as the owner first:

   ```
   python -m relay --pg-conninfo-file owner.conninfo project preflight TENANT P /secure/a.bundle /secure/b.bundle
   ```

   `project preflight TENANT P FILE [FILE ...]` numbers files in argument order. It compares every pair,
   including the server if present.
   It never creates or closes a project, writes a bundle or imports. The snapshot can go stale: stop
   writers and repeat after changes. Equal means identical log entries, including source bytes. A prefix
   means the shorter history ends before the other, with every shared entry identical. If the server
   is longer, do not import the shorter file. If the server is a nonempty prefix, see --resume below.
   Review one-sided keys and grants separately: missing from one side does not mean revoked; an import
   can restore access. Grant comparisons check mode, not attribution. A fork (even between two laptops
   that both extend the server), different modes for the same employee or different values for the
   same key returns nonzero. Stop and resolve with the owners; never concatenate or discard histories.
   A clean comparison is not import validation or permission to merge. Keep each original for recovery.

   **Join without importing twice.** Freeze all writers (including server clients and owner changes)
   through the last confirmation. Back up both roots and the server first. Check the separate company
   log below before starting: project preflight cannot reconcile people, policies or delegations.
   If laptops have independent company histories, stop for owner resolution. Do not overwrite either.
   For equal project histories with reviewed access, if the server is missing, import **one** agreed
   file once. If already present, skip that write. Check server grants for every participating token
   (including read access for each confirming employee); review server-only access and retry keys.
   On the owner machine run:

   ```
   python -m relay --pg-conninfo-file owner.conninfo project preflight --reuse TENANT P /secure/a.bundle /secure/b.bundle
   ```

   This read-only check requires enforced grants, identical logs and every file grant mode and retry
   key/value present on the server. Server extras are reported as left-only against each file.
   Neither prefix direction qualifies. On refusal, keep originals and resolve with the owners; do
   not automatically resume, grant access or merge. On success, skip import. Configure every home
   on each root for the same server and tenant with its own token. Confirm on each stopped laptop
   with **its own unchanged file** as above. A clean laptop without a local log needs no push.
   Confirm checks heads and folds, not all the data compared here. If anything moved, stop and
   start again with fresh exports. Verify both clients see the same project before restarting.

   If a laptop fails before shared work resumes, keep everyone stopped. Either finish confirmation
   or, for a coordinated rollback before new writes, remove company.json from every home and restore
   each renamed log from that root's recorded .pushed file (including company if confirmed). Never
   overwrite an existing log. Check the destination is absent first, use `mv -n`, and verify the move. Keep the server copy offline and review grants before retrying.
   After new writes use step 6 and the company export below instead; old backups lack those writes.

   `project import TENANT P FILE --by LABEL [--resume]` reads the bundle first and refuses one for another project
   before anything is made. It makes P if it is missing, closed exactly as `project add` does: a project that was still
   open on the computer (no grant yet) arrives closed, and only the grants the bundle carries let tokens in. Then, in
   one transaction, it loads entries as written, source bytes, grants with their original `by` and idempotency keys,
   checks the fold, and writes one `import` audit row with the bundle's sha256 and the computer. A log that already
   has entries is refused; `--resume` continues after the server's head when every entry already here equals the
   bundle's. `--confirm` renames the computer's file to `memory.sqlite3.pushed-<head>-<utc>` (kept); it prints the
   rollback. Push every project before `roster company push --confirm`, which refuses while one is unpushed. The
   bundle holds the project's text: delete it once `--confirm` says so.
6. To carry a project back to a single computer (storage P5b: a late rollback, Satchel, or leaving the server):
   ```
   python -m relay --pg-conninfo-file owner.conninfo project export TENANT P --out /secure/dir/P.bundle
   synthetics --home H project pull P --from /secure/dir/P.bundle            # every home out of company mode
   ```
   `project export` writes P's log in the format of the computer's own push: entries as written, source bytes with
   the server's redactions applied (a redacted text is not in the file), grants with their original `by`, keys. The
   file is new, 0600 and refused inside a git work tree or over an existing file; an empty log is refused. It is a
   read: nothing is written on the server. `project pull` loads it into an empty local log. Delete the bundle after.

Each employee's home opts in with its own `company.json` (engine docs: `synthetics/remoteproject.py`), using the
same relay token it already holds; the tenant and the employee come from that token only. The routes are the
engine's contract: `GET /v1/project`, `GET /v1/project/<p>` and its `/state`, `/entries`, `/get`, `/search`,
`/quote`; `POST /v1/project/<p>/append`; `POST /v1/runs/start|renew|end` (a session's run lease, 120 s, by the
database's clock). They share the token check, the clock check and the rate bucket with the mail routes; a body
is JSON of at most 512 KiB. `relay_app` can add to a project's log but never rewrite or erase it; grants, revokes
and redaction are the owner's. A database that cannot serve a call answers `503 project_store_unavailable`, whether
it fails at the token check or inside the project call (the engine's client reports `project_unreachable`); the
driver's message, which can name the host and login, stays out of the answer. Not yet: the heads route and board
wake, the employees' local mirror. Push and pull of a single-box project: items 5 and 6 above.

### The company log (storage P4b1)
The company's people, delegations and policies live in the tenant's reserved project `company`
(`GET /v1/company`, `/v1/company/state`, `/v1/company/entries`, `POST /v1/company/append`; the list route's
`heads` carries `company`). Every token of the tenant reads it. A token writes it only as a session: a run it
registered with `/v1/runs/start`, the company write grant, and itself as the author. The owner's writes are these
commands, with the owner file:
- `company add TENANT` once; then `company grant TENANT EMPLOYEE read|write`, `company revoke`, `company show`.
- `company append TENANT FILE --by LABEL`: FILE is a JSON list of entries `[{kind, body}]` (person, alias,
  retire, retract, policy, delegation children), written as `operator:LABEL`.
- `company append-root TENANT FILE --by LABEL`: a root delegation. Make FILE on the computer that holds the human
  message it cites: `synthetics --home H authority delegate ... --export FILE`, which checks the sources there and
  records `verified_on`. The relay records `verified_on` as the owner's assertion and does not re-check it. The
  owner_setup preset and a session's `worker.defaults` policy are refused here: a company has no single owner
  computer, and the relay can't see a computer's workers.
- `company vouch TENANT P EMPLOYEE --by LABEL [--note TEXT]`, `company unvouch TENANT P EMPLOYEE --by LABEL`,
  `company vouches TENANT` (storage P4c): the owner's grant that EMPLOYEE's authenticated captures claiming role
  human, sent through its token's ingest route in project P, count as human sources. Each is a company-log entry
  (`vouch`, or a `retract` of it) written as `operator:LABEL`, plus an audit row (`vouch_on` / `vouch_off`) in the
  same transaction. The stamp is fixed at ingest: unvouching stops future stamps, and `redact` removes past sources.
  See the README's trust paragraph before granting one.
A home is refused company mode while its computer's own `company/memory.sqlite3` holds entries. The owner carries
that log here once (storage P4d), with every worker on that computer stopped:
```
synthetics --home H roster company push --out /secure/dir/company.bundle                       # on the computer
python -m relay --pg-conninfo-file owner.conninfo company import TENANT /secure/dir/company.bundle --by LABEL
synthetics --home H roster company push --confirm /secure/dir/company.bundle                   # company.json in place
```
- `company import TENANT FILE --by LABEL [--resume]` loads the bundle into the tenant's empty company log in one
  transaction: entries as written, grants with their original `by`, idempotency keys. It writes one `import` audit
  row with the bundle's sha256, the computer, and the roots whose `verified_on` is that computer's assertion (roots
  written before P4b1; the push re-checked their sources there). A log that already has entries is refused;
  `--resume` continues after the server's head when every entry already here equals the bundle's.
- `--confirm` checks that the server, the bundle and the computer's log have the same head and that the mirror's fold
  equals the bundle's, then renames `company/memory.sqlite3` to `memory.sqlite3.pushed-<head>-<utc>` (kept). A local
  write since the push refuses: push again, then `company import ... --resume`. The bundle holds people and policy
  data: delete it once `--confirm` says so.
- Rollback: rename the `.pushed-*` file back to `company/memory.sqlite3` and remove the home's `company.json`.
  After writes on the server, bring the log back instead (storage P5b): `company export TENANT --out FILE` (owner
  file; same rules as `project export`), then `synthetics --home H roster company pull --from FILE` with every home
  out of company mode.
`relay_app` can add to the log (that is how sessions write). Since engine migration 2 (storage P4c, `project
migrate` reports schema version 2) the database refuses it an entry authored `operator:*`, so owner entries come
only from the owner login. Since engine migration 3 (storage P5c, issue #255; schema version 3) relay_app can no
longer make a project, write the project's settings (`meta`, such as the grants flag) or write an audit row other
than an append's own; `project add` and `project import` need the owner file. The server still writes captures'
`via` and `vouched_by` stamps as relay_app: guard the relay copies' login as you guard the owner file.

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

The kills use test hooks, `RELAY_TEST_PAUSE_AFTER_PICKUP`, `RELAY_TEST_PAUSE_AFTER_SEND` and (PA1 below)
`RELAY_TEST_PAUSE_AFTER_PROJECT_APPEND` (each names a marker file). `serve` refuses to start with any of them set
unless `--insecure-dev` is given, and `make_app` never reads them. Never set them on a real relay.

### Acceptance PA1: project memory, two hosts, one copy killed twice (storage P6)
`scripts/acceptance_projects.py` checks storage P0 §8 with real `serve` copies and real Synthetics homes:

    RELAY_TEST_PG_BIN=/path/to/postgres/bin SYNTHETIC_SRC=/path/to/synthetic-checkout \
        python3 scripts/acceptance_projects.py [--appends 200] [--company-appends 5] [--report FILE] [--logdir DIR]

`SYNTHETIC_SRC` must be a clean git checkout of noteling/synthetic at the `PROJECTS_PIN` commit; the report records
its commit and tree, where the engine was imported from, and the relay HEAD (run from a relay checkout to record
it). Everything runs in one new scratch directory: a private cluster, 2 copies, and two host roots A and B with two
real homes each (company.json and a token file per home). It removes every `SYNTHETICS_*` variable first and
refuses to start if a root or home would be outside the scratch directory or inside any `.synthetics` directory, so
no live home is touched. The owner sets up with this CLI (project `pa1`, a write grant each, the company log with
the four people) and appends people to the company log during the run. Four employee processes, two per host,
each in a real session run with its run lease, make `--appends` operations through the engine's tool path (posts,
lessons, team asks; the next employee claims and answers each ask), through random copies; a call with no answer
goes again with the same key through the other copy. The claim is sent exactly as the engine's `asks.claim` sends it,
with no key: a retried claim is a second claim row (it renews the claim), so claims are judged by each ask's final
state (claimed and answered once by its member) and the report counts asks with more than one claim row (`--pace`, default 0.25 s: the mean pause between one
employee's operations). Twice, once the log is a third (then two thirds) of the way, copy 2 is restarted with the
hook armed, gets every keyed call until it fires (claims go to copy 1 meanwhile), is SIGKILLed right after that project append commits, and restarts
plain. Then: one drain per home, a post from host A mentioning an employee on host B, every run
ended, and one host-B token revoked. It prints a JSON report and `PA1 PASS` or `PA1 FAIL` (exit 0 only on pass);
the report lists each check, the appends per copy, host, employee and kind, and each kill's in-flight key with
both its answers. `tests/test_p6_acceptance.py` runs it at 4 x 20 when `RELAY_TEST_PG_BIN` and `SYNTHETIC_SRC`
are set; use `--keep` to keep the scratch homes for a look.
