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
`requirements.txt`. The container runs as uid 10001 and writes only `/data` (`control.sqlite3`,
`tenants/<id>.sqlite3`, both mode 0600).

## Operator commands
All take `--data DIR` first (in the container: `docker exec <c> python -m relay --data /data ...`).

| Command | What it does |
|---|---|
| `tenant add NAME` | new tenant; prints its id |
| `tenant list` | id, name, created, and when disabled |
| `tenant disable ID` | every token of the tenant stops at once; its mail stays until it expires |
| `tenant export-metadata ID FILE` | NDJSON of routes, envelope metadata (ids, sender, recipient, kind, state, payload sha256, times, recipient event id, error) and questions; **never a body**. New FILE only, mode 0600 |
| `tenant delete ID --confirm ID` | removes the tenant's file (routes, mail, questions) and its tokens; irreversible |
| `token issue ID relay EMPLOYEE --host LABEL` | token for one employee on one computer; printed once, only its sha256 is stored |
| `token list ID` | token ids, employee, host, times; never the token |
| `token revoke` | reads the token from stdin (never on the command line) |
| `route add ID FROM TO [--both]` | allow FROM to send to TO (employee IDs). No route, no delivery |
| `route remove ID FROM TO` | one direction |
| `route list ID` | the tenant's routes |
| `sweep` | expire unacked mail older than 7 days (body deleted); purge metadata 30 days after it was done |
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
A tenant file is upgraded in place the first time this version opens it (no separate step). Files from before PR #4
get the `answers_envelope` column, filled in for answers still waiting so that acking them still closes their question.

## Backups and exports
- `/data` holds message bodies that are not yet acked. Back it up only if losing in-flight mail matters more than
  keeping bodies off backup media; a restored backup can re-deliver mail that was already acked (the home dedups
  it by message id).
- `tenant export-metadata` is the export to hand out (audits, a tenant leaving). It has no body column.

## Deleting a tenant
Disable it first (`tenant disable ID`) so its hosts stop, export its metadata if needed, then
`tenant delete ID --confirm ID`. The tenant file and its `-wal`/`-shm` files are removed and its tokens deleted.
The files are unlinked, not overwritten: `secure_delete` covers row deletes only, so unacked bodies still in the
file stay on disk until the filesystem reuses those blocks. Use encrypted storage for the data volume if that matters.
