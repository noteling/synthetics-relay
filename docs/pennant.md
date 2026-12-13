# Pennant relay transport (v1)

One trust boundary per tenant: one Slack workspace, one trusted hub and any
number of employee laptops. This is **transport only**. It does not connect
to Slack. Do not distribute Slack secrets to laptops or put them in the queue.
The hub must enforce workspace, employee, channel, user and thread policy
before sending inbound events or posting replies. Mail routes and project
grants are independent; neither grants access to Pennant.

Upgrade the relay to schema 3 first (back up, stop old copies, run owner
migrate on Postgres, start matching copies; SQLite upgrades on open).
Using the [operator CLI](operating.md), issue:

* Once, on behalf of the trusted hub: `token issue ID pennant-hub hub --host LABEL`.
  The literal **hub** distinguishes this tenant-wide credential. It can
  deliver events to any employee and read all outbound posts.
* Per laptop employee: `token issue ID pennant EMPLOYEE --host LABEL`.
  This reads events and submits replies only for that employee. LABEL is
  for revocation, not isolation: two credentials for one employee see the
  same queue. Run only one connector per employee.

ID is the relay tenant ID. Protect the single printed secret like a password;
transfer privately. Token list appends the Pennant role. Revoke by listed ID
before replacing a lost credential. Revoking does not erase the queue or
withdraw an already issued permit. Tenant disable stops new authenticated calls.

## HTTPS contract

POST one UTF-8 JSON object (unique keys, string values, Content-Length,
maximum 65536 bytes) with Authorization: Bearer TOKEN. Hub uses
`/v1/pennant/hub`; laptop uses `/v1/pennant/employee`. No tenant field.
The hub writes inbound and reads outbound; a laptop does the reverse.
**Hub only:** include an extra `employee` field (canonical employee ID)
on every request except poll. Reuse the same item ID (1–128 ASCII
letters, digits or . _ : -) and exact nonempty text body (no NUL) on retry.

| Request | 200 response |
|---|---|
| `{"op":"put","item":"x","body":"hello"}` | writer: `{"state":"pending"}` or existing state for identical replay |
| `{"op":"status","item":"x"}` | writer: state, null if unknown |
| `{"op":"poll"}` | reader: `{"items":[{"employee":"…","item":"x","body":"hello"}]}`, up to four pending in sequence order |
| `{"op":"claim","item":"x","employee":"…"}` | hub only: `{"permit":true}` once |
| `{"op":"finish","item":"x","result":"delivered"}` | reader: final state, delivered or rejected; repeatable with same result |

Persist and deduplicate inbound by tenant, employee and item before finish.
Poll is replayable. For outbound **never post without a fresh successful
claim**. Claim commits uncertain before returning; losing the response
cannot yield a second permit. Do not auto-retry the Slack post. Finish
only on a definitive outcome; leave ambiguous posts uncertain for human
reconciliation. Recover outstanding finishes from local durable records.
Even malformed outbound content requires claim before rejecting.

400 malformed; 401 invalid or revoked; 403 wrong role; 409 conflicting
content or transition (never a permit); 413 oversized. Back off on 429
(rate or pending cap, default 1000 per employee per direction) and 503.
The relay operator can read pending text. Claim or inbound finish clears
the stored body, not backups or prior database pages. Pending items do not
expire. Item IDs, body digests and state persist for deduplication until
tenant deletion; mail sweep, retention and metadata export do not cover
these queues. Monitor disk use and drain pending queues before retirement.

Final delivered and rejected rows are not pruned: allow space for one
record per item for the tenant's lifetime. A hub can address any valid
employee ID within its tenant, even without a corresponding employee token.
Check the mapping before use: uncollected items stay pending up to the cap.
