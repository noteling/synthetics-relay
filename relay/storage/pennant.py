"""One tenant's Pennant queue. Inbound pickup is replayable (the employee
deduplicates events). Never replay a permit for a non-idempotent Slack post:
commit uncertain BEFORE returning the permit, even if the response gets lost.
"""
import hashlib


class Full(Exception):
    pass


def schema(sequence):
    return (
        "CREATE TABLE pennant (seq " + sequence + " PRIMARY KEY, tenant_id TEXT NOT NULL REFERENCES tenants(id), "
        "direction TEXT NOT NULL CHECK(direction IN ('in','out')), employee TEXT NOT NULL, item TEXT NOT NULL, "
        "digest TEXT NOT NULL, body TEXT, state TEXT NOT NULL DEFAULT 'pending' "
        "CHECK(state IN ('pending','uncertain','delivered','rejected')), UNIQUE(tenant_id,direction,employee,item))",
        "CREATE INDEX pennant_in ON pennant (tenant_id,direction,state,employee,seq)",
        "CREATE INDEX pennant_out ON pennant (tenant_id,direction,state,seq)",
    )


class Queue:
    def __init__(self, tenant, transaction):
        self.tenant = tenant
        self._transaction = transaction

    _key = " WHERE tenant_id=? AND direction=? AND employee=? AND item=?"

    def put(self, direction, employee, item, body, cap=1000):
        """Body is canonical text. Keep only its fingerprint after consumption."""
        digest = hashlib.sha256(body.encode()).hexdigest()
        key = self.tenant, direction, employee, item
        with self._transaction((direction, employee)) as run:
            inserted = run("INSERT INTO pennant (tenant_id,direction,employee,item,digest,body) "
                "VALUES (?,?,?,?,?,?) ON CONFLICT (tenant_id,direction,employee,item) DO NOTHING",
                key + (digest, body)).rowcount
            if inserted:
                pending = run("SELECT count(*) FROM pennant WHERE tenant_id=? AND direction=? "
                              "AND employee=? AND state='pending'", key[:3]).fetchone()[0]
                if pending > cap:
                    raise Full  # rollback only new items; retries work even when full
            stored, state = run("SELECT digest,state FROM pennant" + self._key, key).fetchone()
            if stored != digest:
                raise ValueError("item already used for different content")
            return state

    def status(self, direction, employee, item):
        with self._transaction() as run:
            row = run("SELECT state FROM pennant" + self._key, (self.tenant, direction, employee, item)).fetchone()
            return row[0] if row else None

    def poll(self, direction, employee=None, limit=10):
        if direction not in ("in", "out") or (direction == "in") != (employee is not None):
            raise ValueError("inbound requires an employee; outbound is hub only")
        sql = "SELECT employee,item,body FROM pennant WHERE tenant_id=? AND direction=? AND state='pending'"
        args = self.tenant, direction
        if employee is not None:
            sql += " AND employee=?"
            args += (employee,)
        with self._transaction() as run:
            return run(sql + " ORDER BY seq LIMIT ?", args + (limit,)).fetchall()

    def claim(self, employee, item):
        with self._transaction() as run:
            return run("UPDATE pennant SET state='uncertain',body=NULL" + self._key + " AND state='pending'",
                       (self.tenant, "out", employee, item)).rowcount == 1

    def finish(self, direction, employee, item, result):
        if result not in ("delivered", "rejected"):
            raise ValueError("invalid outcome")
        previous = "uncertain" if direction == "out" else "pending"
        with self._transaction() as run:
            return run("UPDATE pennant SET state=?,body=NULL" + self._key + " AND state IN (?,?)",
                       (result, self.tenant, direction, employee, item, previous, result)).rowcount == 1
