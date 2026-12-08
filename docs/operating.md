# Operating synthetics-relay (R2)

Design: P0-r3.1 (sha256 `f0f5af648613a6f39ba39f1e4aad33f90485bddfe96ab788680d858fe19b01de`). v1 trust model: the
relay operator is trusted; TLS protects bodies in transit and bodies are deleted on ack, reject or expiry (T2 is an
accepted v1 risk; signatures and end-to-end encryption are v2).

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
All take `--data DIR` first (in the container: `docker exec <c> python -m relay --data /data ...`).

| Command | What it does |
|---|---|
| `tenant add NAME` | new tenant; prints its id |
| `tenant list` | id, name, created, and when disabled |
| `tenant disable ID` | every token of the tenant stops at once; its mail stays until it expires |
| `tenant export-metadata ID FILE` | NDJSON of routes, envelope metadata (ids, sender, recipient, kind, state, payload sha256, times, recipient event id, error) and questions; **never a body**. New FILE only, mode 0600 |
| `tenant delete ID --confirm ID` | removes the tenant's rows (routes, mail, questions, counters) and its tokens; irreversible |
| `token issue ID relay EMPLOYEE --host LABEL` | token for one employee on one computer; printed once, only its sha256 is stored |
| `token list ID` | token ids, employee, host, times; never the token |
| `token revoke` | reads the token from stdin (never on the command line) |
| `route add ID FROM TO [--both]` | allow FROM to send to TO (employee IDs). No route, no delivery |
| `route remove ID FROM TO` | one direction |
| `route list ID` | the tenant's routes |
| `sweep` | expire unacked mail older than 7 days (body deleted); purge metadata 30 days after it was done |
| `migrate` | create or upgrade the database schema and print its version (opening the file also does this) |
| `serve [--public-url URL] [--host H --port P] [--insecure-dev]` | the HTTP API; https public URL required |

## Tokens
- Hand a new token to the employee's host owner through a private channel and do not keep a copy. It is shown
  once; if it is lost, issue another and revoke the old one.
- Revoke: `printf '%s\n' "$TOKEN" | docker exec -i <c> python -m relay --data /data token revoke` from a shell
  whose history you control, or paste it into the command's stdin. No command takes a token as an argument, so
  a token never shows in a process list.
- One token per (employee, host). Revoking one host's token leaves the employee's other hosts working.

## Expiry
`serve` does not sweep by itself. Run `sweep` at least daily (host cron or the platform's scheduler, e.g.
`docker exec <c> python -m relay --data /data sweep`); until it runs, unacked bodies older than 7 days stay on disk.

## Upgrades
The schema is versioned (`schema_migrations`: version, name, sha256 of its statements, time applied). On this
single-box backend the relay applies missing migrations when it opens the file, one transaction each; `migrate`
does the same and prints the version. A database that records a migration this relay does not have (a newer relay
wrote it), or a different one under the same number, is refused and nothing is changed.

A data directory with the layout from before the single file (`control.sqlite3` and `tenants/<id>.sqlite3`) and
no `relay.sqlite3` is refused by every command, so a relay never starts empty over old mail. Copying that layout is
`relay migrate-legacy` (a later slice).

## Backups and exports
- `/data` holds message bodies that are not yet acked. Back it up only if losing in-flight mail matters more than
  keeping bodies off backup media; a restored backup can re-deliver mail that was already acked (the home dedups
  it by message id).
- `tenant export-metadata` is the export to hand out (audits, a tenant leaving). It has no body column.

## Deleting a tenant
Disable it first (`tenant disable ID`) so its hosts stop, export its metadata if needed, then
`tenant delete ID --confirm ID`. The tenant's rows and tokens are deleted in one transaction, and the WAL is
checkpointed after it. `secure_delete` zeroes deleted rows in the database file, including bodies not yet acked;
copies the filesystem or a backup made earlier are not reached. Use encrypted storage for the data volume if that
matters.
