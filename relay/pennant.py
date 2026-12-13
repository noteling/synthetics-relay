"""Pennant v1: opaque text between a single tenant hub and its laptops."""
import json
import re

from .tenancy import EMPLOYEE_RE

ITEM = re.compile("[a-zA-Z0-9._:-]{1,128}")
MAX_REQUEST = 65536


class Conflict(Exception):
    pass


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def handle(scope, raw, cap):
    try:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    except RecursionError:
        raise ValueError from None
    if not isinstance(data, dict) or not all(isinstance(x, str) for x in data.values()):
        raise ValueError

    # Only the hub can address another employee. Writers see status;
    # readers poll and finish, with a one-shot permit before a Slack post.
    hub = scope.token["kind"] == "pennant-hub"
    write, read = ("in", "out") if hub else ("out", "in")
    op = data.pop("op", "")
    q = scope.store.pennant()
    if op == "poll" and not data:
        rows = q.poll(read, None if hub else scope.token["label"], limit=4)
        return {"items": [dict(employee=e, item=i, body=b) for e, i, b in rows]}

    employee = data.pop("employee", "") if hub else scope.token["label"]
    item = data.pop("item", "")
    if not EMPLOYEE_RE.fullmatch(employee) or not ITEM.fullmatch(item):
        raise ValueError
    if op == "put" and set(data) == {"body"}:
        body = data["body"]
        if not body or "\x00" in body:
            raise ValueError
        body.encode("utf-8")  # reject lone surrogates before storage
        try:
            return {"state": q.put(write, employee, item, body, cap)}
        except ValueError:
            raise Conflict from None
    if op == "status" and not data:
        return {"state": q.status(write, employee, item)}
    if op == "claim" and hub and not data:
        if not q.claim(employee, item):
            raise Conflict
        return {"permit": True}
    if op == "finish" and set(data) == {"result"}:
        if not q.finish(read, employee, item, data["result"]):
            raise Conflict
        return {"state": data["result"]}
    raise ValueError
