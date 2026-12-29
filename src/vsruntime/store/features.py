"""Store methods for tags, budgets, approvals, sessions and continuing as new.

These are mixed into ``SqlStore``. Like the rest of the store, every public
method is one transaction, and anything that must happen exactly once with a
journal entry (opening an approval, adding to a session, adding tags, counting
tokens) is written in the same transaction as the entry, by ``put_entry``.
"""
from __future__ import annotations

import calendar
import json
import time
import uuid
from typing import Any

from ..errors import Conflict, NotAllowed, NotFound

_TERMINAL_SQL = "('completed','failed','cancelled','killed')"
_PERIODS = ("hour", "day", "week", "month", "total")


def _dumps(value: Any) -> str | None:
    return None if value is None else json.dumps(value, separators=(",", ":"))


def _loads(text: str | None) -> Any:
    return None if text is None else json.loads(text)


def period_start(period: str, now: float) -> float:
    """When the budget period that contains ``now`` began (UTC)."""
    if period == "total":
        return 0.0
    if period == "hour":
        return now - now % 3600
    day = now - now % 86400
    if period == "day":
        return day
    if period == "week":
        return day - time.gmtime(now).tm_wday * 86400          # a week starts on Monday
    if period == "month":
        t = time.gmtime(now)
        return float(calendar.timegm((t.tm_year, t.tm_mon, 1, 0, 0, 0)))
    raise ValueError(f"period is one of {', '.join(_PERIODS)}")


def check_tags(tags: Any) -> dict:
    """Tags are a small flat mapping of names to short texts."""
    if tags is None:
        return {}
    if not isinstance(tags, dict):
        raise ValueError("tags are a mapping of names to values")
    if len(tags) > 20:
        raise ValueError("an invocation takes at most 20 tags")
    out = {}
    for name, value in tags.items():
        if not isinstance(name, str) or not 1 <= len(name) <= 40 or not all(c.isalnum() or c in "_.-" for c in name):
            raise ValueError(f"bad tag name {name!r}: 1 to 40 letters, digits, '_', '.' or '-'")
        if isinstance(value, bool) or not isinstance(value, (str, int, float)):
            raise ValueError(f"tag '{name}' must be a text or a number")
        value = str(value)
        if not 1 <= len(value) <= 200:
            raise ValueError(f"tag '{name}' must be 1 to 200 characters")
        out[name] = value
    return out


class Features:
    # ------------------------------------------------------------------ tags

    def _index_tags(self, t, inv_id: str, tags: dict) -> None:
        for name, value in tags.items():
            t.x("INSERT INTO vsrt_tags (invocation_id, name, value) VALUES (?,?,?) "
                "ON CONFLICT (invocation_id, name) DO UPDATE SET value=excluded.value", (inv_id, name, value))

    def _set_tags(self, t, inv_id: str, tags: dict) -> dict:
        rows = t.q("SELECT tags FROM vsrt_invocations WHERE id=?", (inv_id,))
        if not rows:
            raise NotFound(inv_id)
        merged = {**(_loads(rows[0]["tags"]) or {}), **tags}
        if len(merged) > 20:
            raise ValueError("an invocation takes at most 20 tags")
        t.x("UPDATE vsrt_invocations SET tags=? WHERE id=?", (_dumps(merged), inv_id))
        self._index_tags(t, inv_id, tags)
        return merged

    def set_tags(self, inv_id: str, tags: dict) -> dict:
        """Add or change tags on an invocation, ended ones included."""
        tags = check_tags(tags)
        with self._tx() as t:
            self._lock(t, inv_id)
            return self._set_tags(t, inv_id, tags)

    def remove_tags(self, inv_id: str, names: list[str]) -> dict:
        with self._tx() as t:
            rows = t.q("SELECT tags FROM vsrt_invocations WHERE id=?", (inv_id,))
            if not rows:
                raise NotFound(inv_id)
            kept = {k: v for k, v in (_loads(rows[0]["tags"]) or {}).items() if k not in names}
            t.x("UPDATE vsrt_invocations SET tags=? WHERE id=?", (_dumps(kept or None), inv_id))
            for n in names:
                t.x("DELETE FROM vsrt_tags WHERE invocation_id=? AND name=?", (inv_id, n))
            return kept

    def tag_names(self, namespaces: list[str] | None = None, limit: int = 200) -> list[dict]:
        """Tag names in use, with how many invocations carry each."""
        where, params = "", []
        if namespaces is not None:
            if not namespaces:
                return []
            where = f" JOIN vsrt_invocations i ON i.id=g.invocation_id WHERE i.namespace IN ({','.join('?' * len(namespaces))})"
            params = list(namespaces)
        with self._tx() as t:
            return t.q(f"SELECT g.name AS name, COUNT(*) AS n FROM vsrt_tags g{where} GROUP BY g.name "
                       f"ORDER BY n DESC, g.name LIMIT ?", (*params, limit))

    def tag_values(self, name: str, namespaces: list[str] | None = None, limit: int = 100) -> list[dict]:
        where, params = "g.name=?", [name]
        if namespaces is not None:
            if not namespaces:
                return []
            where += f" AND i.namespace IN ({','.join('?' * len(namespaces))})"
            params += list(namespaces)
        with self._tx() as t:
            return t.q(f"SELECT g.value AS value, COUNT(*) AS n FROM vsrt_tags g JOIN vsrt_invocations i "
                       f"ON i.id=g.invocation_id WHERE {where} GROUP BY g.value ORDER BY n DESC, g.value LIMIT ?",
                       (*params, limit))

    # --------------------------------------------------------------- budgets

    def set_budget(self, scope: str, period: str, max_tokens: int | None, max_cost: float | None) -> None:
        if period not in _PERIODS:
            raise ValueError(f"period is one of {', '.join(_PERIODS)}")
        if max_tokens is None and max_cost is None:
            raise ValueError("give a limit on tokens, on cost, or both")
        with self._tx() as t:
            t.x("INSERT INTO vsrt_budgets (scope, period, max_tokens, max_cost) VALUES (?,?,?,?) "
                "ON CONFLICT (scope) DO UPDATE SET period=excluded.period, max_tokens=excluded.max_tokens, "
                "max_cost=excluded.max_cost", (scope, period, max_tokens, max_cost))

    def remove_budget(self, scope: str) -> bool:
        with self._tx() as t:
            return bool(t.x("DELETE FROM vsrt_budgets WHERE scope=?", (scope,)))

    def budgets(self) -> list[dict]:
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_budgets ORDER BY scope")
            now = time.time()
            for r in rows:
                r["used"] = self._used(t, r["scope"], r["period"], now)
            return rows

    @staticmethod
    def _used(t, scope: str, period: str, now: float) -> dict:
        row = t.q("SELECT COALESCE(SUM(tokens_in),0) AS tokens_in, COALESCE(SUM(tokens_out),0) AS tokens_out, "
                  "COALESCE(SUM(cost),0) AS cost FROM vsrt_usage WHERE scope=? AND window_start>=?",
                  (scope, period_start(period, now)))[0]
        return {"tokens_in": int(row["tokens_in"]), "tokens_out": int(row["tokens_out"]), "cost": float(row["cost"])}

    def usage(self, scope: str | None = None, since: float | None = None, namespaces: list[str] | None = None) -> list[dict]:
        """What was used, by scope and by hour."""
        where, params = [], []
        if scope is not None:
            where.append("scope=?")
            params.append(scope)
        if since is not None:
            where.append("window_start>=?")
            params.append(since)
        if namespaces is not None:
            if not namespaces:
                return []
            where.append(f"scope IN ({','.join('?' * len(namespaces))})")
            params += [f"namespace:{n}" for n in namespaces]
        sql = "SELECT * FROM vsrt_usage" + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY scope, window_start"
        with self._tx() as t:
            return t.q(sql, params)

    def _scopes_of(self, t, row: dict) -> list[str]:
        scopes = [f"namespace:{row.get('namespace') or 'default'}"]
        scopes += [r["scope"] for r in t.q("SELECT scope FROM vsrt_inv_scopes WHERE invocation_id=?", (row["id"],))
                   if r["scope"] not in scopes]
        return scopes

    def _budget_reason(self, t, row: dict, now: float) -> str | None:
        """Why this invocation may not go on spending, or None."""
        fresh = t.q("SELECT tokens_in, tokens_out, cost, budget FROM vsrt_invocations WHERE id=?", (row["id"],))[0]
        own = _loads(fresh["budget"]) or {}
        tokens = fresh["tokens_in"] + fresh["tokens_out"]
        if own.get("tokens") is not None and tokens >= own["tokens"]:
            return f"this invocation's budget is spent: {tokens:,} of {int(own['tokens']):,} tokens"
        if own.get("cost") is not None and fresh["cost"] >= own["cost"]:
            return f"this invocation's budget is spent: {fresh['cost']:.4f} of {own['cost']:.4f}"
        budgets = {r["scope"]: r for r in t.q("SELECT * FROM vsrt_budgets")}
        if not budgets:
            return None
        for scope in self._scopes_of(t, row):
            lim = self._limit_for(scope, budgets)
            if lim is None:
                continue
            used = self._used(t, scope, lim["period"], now)
            spent = used["tokens_in"] + used["tokens_out"]
            when = "in total" if lim["period"] == "total" else f"this {lim['period']}"
            if lim["max_tokens"] is not None and spent >= lim["max_tokens"]:
                return f"the budget for {scope} is spent: {spent:,} of {int(lim['max_tokens']):,} tokens {when}"
            if lim["max_cost"] is not None and used["cost"] >= lim["max_cost"]:
                return f"the budget for {scope} is spent: {used['cost']:.4f} of {lim['max_cost']:.4f} {when}"
        return None

    def _add_usage(self, t, row: dict, usage: dict, now: float) -> str | None:
        """Count what a step used, against the invocation and the scopes it falls under."""
        tin, tout, cost = int(usage.get("in") or 0), int(usage.get("out") or 0), float(usage.get("cost") or 0)
        t.x("UPDATE vsrt_invocations SET tokens_in=tokens_in+?, tokens_out=tokens_out+?, cost=cost+? WHERE id=?",
            (tin, tout, cost, row["id"]))
        budgets = {r["scope"]: r for r in t.q("SELECT * FROM vsrt_budgets")}
        hour = now - now % 3600
        for i, scope in enumerate(self._scopes_of(t, row)):
            if i and self._limit_for(scope, budgets) is None:
                continue                  # the namespace is always counted; other scopes only under a budget
            t.x("INSERT INTO vsrt_usage (scope, window_start, tokens_in, tokens_out, cost) VALUES (?,?,?,?,?) "
                "ON CONFLICT (scope, window_start) DO UPDATE SET tokens_in=vsrt_usage.tokens_in+excluded.tokens_in, "
                "tokens_out=vsrt_usage.tokens_out+excluded.tokens_out, cost=vsrt_usage.cost+excluded.cost",
                (scope, hour, tin, tout, cost))
        return self._budget_reason(t, row, now)

    def budgets_exist(self) -> bool:
        with self._tx() as t:
            return bool(t.q("SELECT 1 AS one FROM vsrt_budgets LIMIT 1"))

    def budget_over(self, inv_id: str, now: float) -> str | None:
        """At the start of a run: has the invocation, or a scope it falls under, spent its budget?"""
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_invocations WHERE id=?", (inv_id,))
            if not rows:
                return None
            row = rows[0]
            if row["budget"] is None and not t.q("SELECT 1 AS one FROM vsrt_budgets LIMIT 1"):
                return None
            return self._budget_reason(t, row, now)

    def set_invocation_budget(self, inv_id: str, budget: dict | None) -> None:
        with self._tx() as t:
            if not t.x("UPDATE vsrt_invocations SET budget=? WHERE id=?", (_dumps(budget), inv_id)):
                raise NotFound(inv_id)

    # ------------------------------------------------------------- approvals

    def _open_approval(self, t, row: dict, idx: int, a: dict, now: float) -> None:
        approval_id = a["id"]
        levels = a.get("escalation") or []
        n = t.x(
            "INSERT INTO vsrt_approvals (id, invocation_id, idx, namespace, title, detail, assignees, status, level, "
            "signal, escalation, escalate_at, created_at, due_at) VALUES (?,?,?,?,?,?,?,'open',0,?,?,?,?,?) ON CONFLICT DO NOTHING",
            (approval_id, row["id"], idx, row.get("namespace") or "default", a["title"][:300], self._d(a.get("detail")),
             _dumps(a.get("assignees") or []), a["signal"], _dumps(levels or None),
             now + levels[0]["after"] if levels else None, now, a.get("due_at")))
        if n:
            self._alert(t, row, "approval", a["title"], now, detail={"approval": approval_id, "event": "requested"})

    def _approval(self, r: dict) -> dict:
        r["assignees"] = _loads(r["assignees"]) or []
        r["escalation"] = _loads(r.get("escalation")) or []
        r["detail"] = self._l(r.get("detail"))
        r["comment"] = self._l(r.get("comment"))
        r["history"] = _loads(r.get("history")) or []
        return r

    def approvals(self, *, status: str | None = "open", namespaces: list[str] | None = None,
                  identities: list[str] | None = None, invocation: str | None = None,
                  limit: int = 100, offset: int = 0) -> list[dict]:
        """Approvals, newest first. ``identities`` (a person's name and groups) keeps those
        that person may decide: assigned to one of them, or to nobody in particular."""
        where, params = [], []
        if status:
            where.append("status=?")
            params.append(status)
        if invocation:
            where.append("invocation_id=?")
            params.append(invocation)
        if namespaces is not None:
            if not namespaces:
                return []
            where.append(f"namespace IN ({','.join('?' * len(namespaces))})")
            params += list(namespaces)
        sql = "SELECT * FROM vsrt_approvals" + (" WHERE " + " AND ".join(where) if where else "") + " ORDER BY created_at DESC, id"
        with self._tx() as t:
            rows = [self._approval(r) for r in t.q(sql + " LIMIT ? OFFSET ?",
                                                    (*params, limit * (5 if identities is not None else 1), offset))]
        if identities is not None:
            ids = set(identities)
            rows = [r for r in rows if not r["assignees"] or ids & set(r["assignees"])]
        return rows[:limit]

    def get_approval(self, approval_id: str) -> dict | None:
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_approvals WHERE id=?", (approval_id,))
            return self._approval(rows[0]) if rows else None

    @staticmethod
    def _may(a: dict, identities: list[str] | None) -> bool:
        return identities is None or not a["assignees"] or bool(set(identities) & set(a["assignees"]))

    def decide_approval(self, approval_id: str, decision: str, by: str, comment: str | None, now: float, *,
                        identities: list[str] | None = None) -> dict:
        """Record a decision and wake the invocation that waits for it.

        ``identities`` are who the decider is (a name and its groups); left out,
        the check on who may decide is skipped, for trusted callers."""
        if decision not in ("approved", "rejected"):
            raise ValueError("a decision is 'approved' or 'rejected'")
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_approvals WHERE id=?", (approval_id,))
            if not rows:
                raise NotFound(approval_id)
            a = self._approval(rows[0])
            inv = self._lock(t, a["invocation_id"])
            if a["status"] != "open":
                raise Conflict(f"this approval was already {a['status']}" + (f" by {a['decided_by']}" if a["decided_by"] else ""))
            if not self._may(a, identities):
                raise NotAllowed(f"{by} is not one of those who may decide this")
            t.x("UPDATE vsrt_approvals SET status=?, decided_by=?, decided_at=?, comment=?, escalate_at=NULL WHERE id=?",
                (decision, by, now, self._d(comment), approval_id))
            if inv is not None:
                self._signal(t, inv["id"], a["signal"],
                             {"decision": decision, "approved": decision == "approved", "by": by, "comment": comment, "at": now},
                             None, now, sig_id=f"approval:{approval_id}", missing_ok=True)
            a.update(status=decision, decided_by=by, decided_at=now, comment=comment)
            return a

    def delegate_approval(self, approval_id: str, to: list[str], by: str, now: float, *,
                          identities: list[str] | None = None) -> dict:
        """Hand an open approval to someone else. The people it was with can no longer decide it."""
        if not to or not all(isinstance(x, str) and x for x in to):
            raise ValueError("say who to hand it to")
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_approvals WHERE id=?", (approval_id,))
            if not rows:
                raise NotFound(approval_id)
            a = self._approval(rows[0])
            inv = self._lock(t, a["invocation_id"])
            if a["status"] != "open":
                raise Conflict(f"this approval was already {a['status']}")
            if not self._may(a, identities):
                raise NotAllowed(f"{by} is not one of those who may hand this on")
            history = a["history"] + [{"at": now, "event": "delegated", "by": by, "from": a["assignees"], "to": list(to)}]
            t.x("UPDATE vsrt_approvals SET assignees=?, history=? WHERE id=?", (_dumps(list(to)), _dumps(history), approval_id))
            if inv is not None:
                self._alert(t, inv, "approval", a["title"], now,
                            detail={"approval": approval_id, "event": "delegated", "by": by, "to": list(to)})
            a.update(assignees=list(to), history=history)
            return a

    def escalate_due(self, now: float) -> list[dict]:
        """Move open approvals nobody has answered to the next level of their escalation."""
        out = []
        with self._tx() as t:
            rows = t.q(f"SELECT i.* FROM vsrt_approvals i WHERE i.status='open' AND i.escalate_at IS NOT NULL AND i.escalate_at<=? "
                       f"ORDER BY i.escalate_at LIMIT 50{self.claim_lock}", (now,))
            for r in rows:
                a = self._approval(r)
                level = a["level"]
                step = a["escalation"][level] if level < len(a["escalation"]) else None
                if step is None:
                    t.x("UPDATE vsrt_approvals SET escalate_at=NULL WHERE id=?", (a["id"],))
                    continue
                assignees = list(a["assignees"]) + [x for x in step["to"] if x not in a["assignees"]]
                nxt = a["escalation"][level + 1]["after"] if level + 1 < len(a["escalation"]) else None
                history = a["history"] + [{"at": now, "event": "escalated", "level": level + 1, "to": step["to"]}]
                t.x("UPDATE vsrt_approvals SET assignees=?, level=?, escalate_at=?, history=? WHERE id=?",
                    (_dumps(assignees), level + 1, None if nxt is None else now + nxt, _dumps(history), a["id"]))
                inv = t.q("SELECT * FROM vsrt_invocations WHERE id=?", (a["invocation_id"],))
                if inv:
                    self._alert(t, inv[0], "approval", a["title"], now,
                                detail={"approval": a["id"], "event": "escalated", "level": level + 1, "to": step["to"]})
                a.update(assignees=assignees, level=level + 1)
                out.append(a)
        return out

    def expire_approval(self, approval_id: str, now: float) -> bool:
        with self._tx() as t:
            return bool(t.x("UPDATE vsrt_approvals SET status='expired', decided_at=?, escalate_at=NULL "
                            "WHERE id=? AND status='open'", (now, approval_id)))

    def _close_approvals(self, t, inv_id: str, status: str, now: float) -> None:
        t.x("UPDATE vsrt_approvals SET status=?, decided_at=?, escalate_at=NULL WHERE invocation_id=? AND status='open'",
            (status, now, inv_id))

    # -------------------------------------------------------------- sessions

    def _session_apply(self, t, row: dict, s: dict, now: float) -> None:
        ns = row.get("namespace") or "default"
        sid = s["id"]
        t.x("INSERT INTO vsrt_sessions (namespace, id, summary, summary_upto, next_seq, retention, created_at, updated_at) "
            "VALUES (?,?,NULL,0,1,?,?,?) ON CONFLICT DO NOTHING", (ns, sid, s.get("retention"), now, now))
        cur = t.q("SELECT next_seq FROM vsrt_sessions WHERE namespace=? AND id=?", (ns, sid))[0]
        nxt = cur["next_seq"]
        for op in s["ops"]:
            if op[0] == "append":
                for m in op[1]:
                    t.x("INSERT INTO vsrt_session_msgs (namespace, session_id, seq, data, at) VALUES (?,?,?,?,?)",
                        (ns, sid, nxt, self._d(m), now))
                    nxt += 1
            elif op[0] == "compact":                  # fold everything up to a message into the summary
                upto, summary = int(op[1]), op[2]
                t.x("DELETE FROM vsrt_session_msgs WHERE namespace=? AND session_id=? AND seq<=?", (ns, sid, upto))
                t.x("UPDATE vsrt_sessions SET summary=?, summary_upto=? WHERE namespace=? AND id=?",
                    (self._d(summary), upto, ns, sid))
            elif op[0] == "retention":
                t.x("UPDATE vsrt_sessions SET retention=? WHERE namespace=? AND id=?", (op[1], ns, sid))
            elif op[0] == "clear":
                t.x("DELETE FROM vsrt_session_msgs WHERE namespace=? AND session_id=?", (ns, sid))
                t.x("UPDATE vsrt_sessions SET summary=NULL, summary_upto=0 WHERE namespace=? AND id=?", (ns, sid))
        t.x("UPDATE vsrt_sessions SET next_seq=?, updated_at=? WHERE namespace=? AND id=?", (nxt, now, ns, sid))

    def _session_read(self, t, ns: str, sid: str, limit: int | None) -> dict:
        rows = t.q("SELECT * FROM vsrt_sessions WHERE namespace=? AND id=?", (ns, sid))
        if not rows:
            return {"exists": False, "summary": None, "summary_upto": 0, "messages": [], "count": 0}
        s = rows[0]
        msgs = t.q("SELECT seq, data FROM vsrt_session_msgs WHERE namespace=? AND session_id=? ORDER BY seq DESC LIMIT ?",
                   (ns, sid, limit if limit else 100000))
        msgs.reverse()
        count = t.q("SELECT COUNT(*) AS n FROM vsrt_session_msgs WHERE namespace=? AND session_id=?", (ns, sid))[0]["n"]
        return {"exists": True, "summary": self._l(s["summary"]), "summary_upto": s["summary_upto"],
                "messages": [{"seq": m["seq"], "message": self._l(m["data"])} for m in msgs], "count": count,
                "retention": s["retention"], "updated_at": s["updated_at"], "created_at": s["created_at"]}

    def session_read_entry(self, inv_id: str, epoch: int, idx: int, sid: str, limit: int | None, now: float) -> tuple[dict, dict]:
        """Read a session and journal what was read, so a replay sees the same history."""
        with self._tx() as t:
            row = self._guard(t, inv_id, epoch)
            value = self._session_read(t, row.get("namespace") or "default", sid, limit)
            entry = self._put(t, inv_id, idx, "session_read", sid, "done", None, value, None, now)
            return entry, self._flags(row)

    def session_get(self, ns: str, sid: str, limit: int | None = None) -> dict:
        with self._tx() as t:
            return self._session_read(t, ns, sid, limit)

    def sessions(self, namespaces: list[str] | None = None, limit: int = 100, offset: int = 0) -> list[dict]:
        where, params = "", []
        if namespaces is not None:
            if not namespaces:
                return []
            where, params = f" WHERE namespace IN ({','.join('?' * len(namespaces))})", list(namespaces)
        with self._tx() as t:
            rows = t.q(f"SELECT s.namespace, s.id, s.retention, s.created_at, s.updated_at, "
                       f"(SELECT COUNT(*) FROM vsrt_session_msgs m WHERE m.namespace=s.namespace AND m.session_id=s.id) AS messages, "
                       f"(CASE WHEN s.summary IS NULL THEN 0 ELSE 1 END) AS summarised "
                       f"FROM vsrt_sessions s{where} ORDER BY s.updated_at DESC LIMIT ? OFFSET ?", (*params, limit, offset))
            return rows

    def session_write(self, ns: str, sid: str, ops: list, now: float) -> None:
        """Change a session from outside a handler."""
        with self._tx() as t:
            self._session_apply(t, {"namespace": ns}, {"id": sid, "ops": ops}, now)

    def erase_session(self, ns: str, sid: str) -> dict:
        with self._tx() as t:
            msgs = t.x("DELETE FROM vsrt_session_msgs WHERE namespace=? AND session_id=?", (ns, sid))
            n = t.x("DELETE FROM vsrt_sessions WHERE namespace=? AND id=?", (ns, sid))
            return {"sessions": n, "messages": msgs}

    def purge_sessions(self, now: float) -> int:
        with self._tx() as t:
            rows = t.q("SELECT namespace, id FROM vsrt_sessions WHERE retention IS NOT NULL AND updated_at + retention < ? LIMIT 200",
                       (now,))
            for r in rows:
                t.x("DELETE FROM vsrt_session_msgs WHERE namespace=? AND session_id=?", (r["namespace"], r["id"]))
                t.x("DELETE FROM vsrt_sessions WHERE namespace=? AND id=?", (r["namespace"], r["id"]))
            return len(rows)

    # ------------------------------------------------------- continue as new

    def continue_as_new(self, inv_id: str, epoch: int, new_input: Any, now: float) -> int:
        """Start the invocation again with a fresh journal and a new input, keeping its id, key, state,
        promises and any signals not yet consumed. Returns the new generation."""
        with self._tx() as t:
            row = self._guard(t, inv_id, epoch)
            t.x("DELETE FROM vsrt_journal WHERE invocation_id=?", (inv_id,))
            t.x("DELETE FROM vsrt_signals WHERE invocation_id=? AND consumed_idx IS NOT NULL", (inv_id,))
            self._close_approvals(t, inv_id, "cancelled", now)
            gen = int(row.get("generation") or 0) + 1
            t.x("UPDATE vsrt_invocations SET input=?, status='ready', next_run_at=?, wake_at=NULL, attempt=0, error=NULL, "
                "generation=?, lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE id=?",
                (self._d(new_input), now, gen, now, inv_id))
            return gen
