"""The durable store: invocations, their journals, signals, promises and state.

Every public method is one database transaction. The SQL is written once and
runs on SQLite and PostgreSQL; the two backends only supply connections and
their locking clauses.

Rules that keep several workers correct:

* A worker owns an invocation through a lease. Each claim raises the
  invocation's ``epoch``; every write names the epoch it was claimed with and
  is refused (``LeaseLost``) once another worker has taken over.
* A transaction that may park or wake an invocation locks that invocation's
  row first, so a wake-up can never fall between "nothing to wait for" and
  "parked".
* Where two invocations are locked in one transaction, the parent is locked
  before the child.
"""
from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from ..errors import Conflict, LeaseLost, NotFound
from .features import Features, check_tags

TERMINAL = ("completed", "failed", "cancelled", "killed")
_TERMINAL_SQL = "('completed','failed','cancelled','killed')"

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS vsrt_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS vsrt_invocations (
        id TEXT PRIMARY KEY,
        service TEXT NOT NULL,
        handler TEXT NOT NULL,
        obj_key TEXT,
        exclusive INTEGER NOT NULL DEFAULT 0,
        status TEXT NOT NULL,
        input TEXT,
        headers TEXT,
        result TEXT,
        error TEXT,
        idempotency_key TEXT,
        limits TEXT,
        parent_id TEXT,
        attempt INTEGER NOT NULL DEFAULT 0,
        epoch INTEGER NOT NULL DEFAULT 0,
        lease_owner TEXT,
        lease_expires_at DOUBLE PRECISION,
        order_at DOUBLE PRECISION NOT NULL,
        next_run_at DOUBLE PRECISION NOT NULL,
        wake_at DOUBLE PRECISION,
        cancel_requested INTEGER NOT NULL DEFAULT 0,
        pause_requested INTEGER NOT NULL DEFAULT 0,
        pause_reason TEXT,
        created_at DOUBLE PRECISION NOT NULL,
        updated_at DOUBLE PRECISION NOT NULL,
        completed_at DOUBLE PRECISION
    )""",
    """CREATE UNIQUE INDEX IF NOT EXISTS vsrt_inv_idem ON vsrt_invocations (service, handler, idempotency_key)
       WHERE idempotency_key IS NOT NULL""",
    """CREATE INDEX IF NOT EXISTS vsrt_inv_due ON vsrt_invocations (status, next_run_at)""",
    """CREATE INDEX IF NOT EXISTS vsrt_inv_parent ON vsrt_invocations (parent_id)""",
    """CREATE INDEX IF NOT EXISTS vsrt_inv_key ON vsrt_invocations (service, obj_key, order_at)""",
    """CREATE TABLE IF NOT EXISTS vsrt_journal (
        invocation_id TEXT NOT NULL,
        idx INTEGER NOT NULL,
        kind TEXT NOT NULL,
        name TEXT NOT NULL,
        status TEXT NOT NULL,
        data TEXT,
        value TEXT,
        error TEXT,
        created_at DOUBLE PRECISION NOT NULL,
        completed_at DOUBLE PRECISION,
        PRIMARY KEY (invocation_id, idx)
    )""",
    """CREATE TABLE IF NOT EXISTS vsrt_signals (
        id TEXT PRIMARY KEY,
        invocation_id TEXT NOT NULL,
        name TEXT NOT NULL,
        n INTEGER NOT NULL,
        payload TEXT,
        error TEXT,
        consumed_idx INTEGER,
        created_at DOUBLE PRECISION NOT NULL
    )""",
    """CREATE INDEX IF NOT EXISTS vsrt_sig_inv ON vsrt_signals (invocation_id, name, n)""",
    """CREATE TABLE IF NOT EXISTS vsrt_state (
        service TEXT NOT NULL,
        obj_key TEXT NOT NULL,
        name TEXT NOT NULL,
        value TEXT,
        PRIMARY KEY (service, obj_key, name)
    )""",
    """CREATE TABLE IF NOT EXISTS vsrt_inv_scopes (
        scope TEXT NOT NULL,
        invocation_id TEXT NOT NULL,
        PRIMARY KEY (scope, invocation_id)
    )""",
    """CREATE INDEX IF NOT EXISTS vsrt_scope_inv ON vsrt_inv_scopes (invocation_id)""",
    """CREATE TABLE IF NOT EXISTS vsrt_limits (
        scope TEXT PRIMARY KEY,
        max_concurrent INTEGER,
        rate_count INTEGER,
        rate_seconds DOUBLE PRECISION
    )""",
    """CREATE TABLE IF NOT EXISTS vsrt_limit_starts (scope TEXT NOT NULL, at DOUBLE PRECISION NOT NULL)""",
    """CREATE INDEX IF NOT EXISTS vsrt_limit_starts_at ON vsrt_limit_starts (scope, at)""",
    """CREATE TABLE IF NOT EXISTS vsrt_promises (
        service TEXT NOT NULL,
        obj_key TEXT NOT NULL,
        name TEXT NOT NULL,
        value TEXT,
        error TEXT,
        resolver TEXT,
        created_at DOUBLE PRECISION NOT NULL,
        PRIMARY KEY (service, obj_key, name)
    )""",
]

# Changes to the tables since the first release, in order. A database is brought
# up to date under a lock the first time a runtime opens it; each number is
# applied once.
_DUE = ("(CASE i.status WHEN 'ready' THEN i.next_run_at WHEN 'suspended' THEN i.wake_at "
        "WHEN 'running' THEN i.lease_expires_at END)")
MIGRATIONS: dict[int, list[str]] = {
    2: [
        "ALTER TABLE vsrt_invocations ADD COLUMN handler_version TEXT",
        "DROP INDEX IF EXISTS vsrt_inv_due",
        # Only work that can come due is indexed, by the time it comes due, so
        # finding it costs the same however many invocations have ended or are parked for good.
        "CREATE INDEX IF NOT EXISTS vsrt_inv_claim ON vsrt_invocations "
        "((CASE status WHEN 'ready' THEN next_run_at WHEN 'suspended' THEN wake_at "
        "WHEN 'running' THEN lease_expires_at END), id) WHERE status IN ('ready','suspended','running')",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_owner ON vsrt_invocations (lease_owner) WHERE status='running'",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_recent ON vsrt_invocations (created_at)",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_status ON vsrt_invocations (status, created_at)",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_ended ON vsrt_invocations (completed_at) WHERE completed_at IS NOT NULL",
        """CREATE TABLE IF NOT EXISTS vsrt_audit (
            id TEXT PRIMARY KEY,
            at DOUBLE PRECISION NOT NULL,
            actor TEXT NOT NULL,
            role TEXT,
            action TEXT NOT NULL,
            target TEXT,
            detail TEXT
        )""",
        "CREATE INDEX IF NOT EXISTS vsrt_audit_at ON vsrt_audit (at)",
        "CREATE INDEX IF NOT EXISTS vsrt_audit_target ON vsrt_audit (target, at)",
    ],
    3: [
        "ALTER TABLE vsrt_invocations ADD COLUMN namespace TEXT NOT NULL DEFAULT 'default'",
        "ALTER TABLE vsrt_invocations ADD COLUMN retention DOUBLE PRECISION",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_ns ON vsrt_invocations (namespace, created_at)",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_ns_status ON vsrt_invocations (namespace, status, created_at)",
        "CREATE INDEX IF NOT EXISTS vsrt_inv_purge ON vsrt_invocations ((completed_at + retention)) "
        "WHERE completed_at IS NOT NULL AND retention IS NOT NULL",
        "ALTER TABLE vsrt_audit ADD COLUMN namespace TEXT",
        """CREATE TABLE IF NOT EXISTS vsrt_schedules (
            namespace TEXT NOT NULL,
            name TEXT NOT NULL,
            service TEXT NOT NULL,
            handler TEXT NOT NULL,
            obj_key TEXT,
            input TEXT,
            cron TEXT,
            every DOUBLE PRECISION,
            tz TEXT,
            overlap TEXT NOT NULL DEFAULT 'allow',
            limits TEXT,
            paused INTEGER NOT NULL DEFAULT 0,
            next_at DOUBLE PRECISION NOT NULL,
            last_at DOUBLE PRECISION,
            last_id TEXT,
            created_at DOUBLE PRECISION NOT NULL,
            updated_at DOUBLE PRECISION NOT NULL,
            PRIMARY KEY (namespace, name)
        )""",
        "CREATE INDEX IF NOT EXISTS vsrt_sched_due ON vsrt_schedules (next_at) WHERE paused=0",
        """CREATE TABLE IF NOT EXISTS vsrt_alerts (
            id TEXT PRIMARY KEY,
            at DOUBLE PRECISION NOT NULL,
            kind TEXT NOT NULL,
            invocation_id TEXT NOT NULL,
            namespace TEXT NOT NULL,
            service TEXT NOT NULL,
            handler TEXT NOT NULL,
            reason TEXT,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_try DOUBLE PRECISION NOT NULL,
            sent_to TEXT,
            sent_at DOUBLE PRECISION
        )""",
        "CREATE INDEX IF NOT EXISTS vsrt_alerts_due ON vsrt_alerts (next_try) WHERE sent_at IS NULL",
        """CREATE TABLE IF NOT EXISTS vsrt_stream (
            invocation_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            at DOUBLE PRECISION NOT NULL,
            step TEXT,
            attempt INTEGER NOT NULL DEFAULT 0,
            data TEXT,
            PRIMARY KEY (invocation_id, seq)
        )""",
        """CREATE TABLE IF NOT EXISTS vsrt_remote_handlers (
            service TEXT NOT NULL,
            handler TEXT NOT NULL,
            spec TEXT NOT NULL,
            updated_at DOUBLE PRECISION NOT NULL,
            PRIMARY KEY (service, handler)
        )""",
    ],
    4: [
        "ALTER TABLE vsrt_invocations ADD COLUMN tags TEXT",
        "ALTER TABLE vsrt_invocations ADD COLUMN generation INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE vsrt_invocations ADD COLUMN budget TEXT",
        "ALTER TABLE vsrt_invocations ADD COLUMN tokens_in BIGINT NOT NULL DEFAULT 0",
        "ALTER TABLE vsrt_invocations ADD COLUMN tokens_out BIGINT NOT NULL DEFAULT 0",
        "ALTER TABLE vsrt_invocations ADD COLUMN cost DOUBLE PRECISION NOT NULL DEFAULT 0",
        "ALTER TABLE vsrt_alerts ADD COLUMN detail TEXT",
        """CREATE TABLE IF NOT EXISTS vsrt_tags (
            invocation_id TEXT NOT NULL,
            name TEXT NOT NULL,
            value TEXT NOT NULL,
            PRIMARY KEY (invocation_id, name)
        )""",
        "CREATE INDEX IF NOT EXISTS vsrt_tags_find ON vsrt_tags (name, value)",
        """CREATE TABLE IF NOT EXISTS vsrt_approvals (
            id TEXT PRIMARY KEY,
            invocation_id TEXT NOT NULL,
            idx INTEGER NOT NULL,
            namespace TEXT NOT NULL,
            title TEXT NOT NULL,
            detail TEXT,
            assignees TEXT,
            status TEXT NOT NULL,
            level INTEGER NOT NULL DEFAULT 0,
            signal TEXT NOT NULL,
            escalation TEXT,
            escalate_at DOUBLE PRECISION,
            history TEXT,
            created_at DOUBLE PRECISION NOT NULL,
            due_at DOUBLE PRECISION,
            decided_at DOUBLE PRECISION,
            decided_by TEXT,
            comment TEXT
        )""",
        "CREATE INDEX IF NOT EXISTS vsrt_appr_open ON vsrt_approvals (status, namespace, created_at)",
        "CREATE INDEX IF NOT EXISTS vsrt_appr_inv ON vsrt_approvals (invocation_id)",
        "CREATE INDEX IF NOT EXISTS vsrt_appr_due ON vsrt_approvals (escalate_at) WHERE status='open' AND escalate_at IS NOT NULL",
        """CREATE TABLE IF NOT EXISTS vsrt_sessions (
            namespace TEXT NOT NULL,
            id TEXT NOT NULL,
            summary TEXT,
            summary_upto INTEGER NOT NULL DEFAULT 0,
            next_seq INTEGER NOT NULL DEFAULT 1,
            retention DOUBLE PRECISION,
            created_at DOUBLE PRECISION NOT NULL,
            updated_at DOUBLE PRECISION NOT NULL,
            PRIMARY KEY (namespace, id)
        )""",
        """CREATE TABLE IF NOT EXISTS vsrt_session_msgs (
            namespace TEXT NOT NULL,
            session_id TEXT NOT NULL,
            seq INTEGER NOT NULL,
            data TEXT,
            at DOUBLE PRECISION NOT NULL,
            PRIMARY KEY (namespace, session_id, seq)
        )""",
        """CREATE TABLE IF NOT EXISTS vsrt_budgets (
            scope TEXT PRIMARY KEY,
            period TEXT NOT NULL,
            max_tokens BIGINT,
            max_cost DOUBLE PRECISION
        )""",
        """CREATE TABLE IF NOT EXISTS vsrt_usage (
            scope TEXT NOT NULL,
            window_start DOUBLE PRECISION NOT NULL,
            tokens_in BIGINT NOT NULL DEFAULT 0,
            tokens_out BIGINT NOT NULL DEFAULT 0,
            cost DOUBLE PRECISION NOT NULL DEFAULT 0,
            PRIMARY KEY (scope, window_start)
        )""",
    ],
}
SCHEMA_VERSION = max(MIGRATIONS)

_SEALED_INV = ("input", "result", "error")
_PLAIN_INV = ("headers", "limits", "tags", "budget")
_JSON_ENTRY = ("data", "value", "error")
SEALED = "enc:"


def _dumps(value: Any) -> str | None:
    return None if value is None else json.dumps(value, separators=(",", ":"))


def _loads(text: str | None) -> Any:
    return None if text is None else json.loads(text)


class Tx:
    """One open transaction."""

    def __init__(self, cur, convert):
        self._cur = cur
        self._convert = convert

    def q(self, sql: str, params: tuple | list = ()) -> list[dict]:
        self._cur.execute(self._convert(sql), tuple(params))
        return [dict(r) for r in self._cur.fetchall()]

    def x(self, sql: str, params: tuple | list = ()) -> int:
        self._cur.execute(self._convert(sql), tuple(params))
        return self._cur.rowcount


class SqlStore(Features):
    # Clause that locks the selected rows (empty where the whole database is locked).
    for_update = ""
    # Clause for the claim query: lock the rows, skip those another worker holds.
    claim_lock = ""

    @contextmanager
    def _tx(self) -> Iterator[Tx]:  # pragma: no cover - backends implement
        raise NotImplementedError
        yield

    def _schema_lock(self, t: Tx) -> None:
        """Stop two processes creating the tables at the same moment."""

    def _key_lock(self, t: Tx, service: str, key: str) -> None:
        """Let one transaction at a time work on a (service, key), or on a limit scope."""

    def close(self) -> None:
        pass

    # What is stored as a payload (inputs, results, errors, journal entries,
    # signals, state, promises, stream events, schedule inputs) passes through
    # ``codec`` when one is set: see ``vsruntime.crypto``. Names, keys, times
    # and statuses are stored as they are, because the store searches by them.
    codec = None

    def _d(self, value: Any) -> str | None:
        text = _dumps(value)
        return text if text is None or self.codec is None else self.codec.seal(text)

    def _l(self, text: str | None) -> Any:
        if text is None:
            return None
        if text.startswith(SEALED):
            if self.codec is None:
                raise RuntimeError("this database holds encrypted values; give the runtime its encryption keys")
            text = self.codec.open(text)
        return json.loads(text)

    def _inv(self, row: dict) -> dict:
        for k in _SEALED_INV:
            row[k] = self._l(row.get(k))
        for k in _PLAIN_INV:
            row[k] = _loads(row.get(k))
        return row

    def _entry(self, row: dict) -> dict:
        for k in _JSON_ENTRY:
            row[k] = self._l(row.get(k))
        return row

    # ------------------------------------------------------------------ setup

    def init(self) -> None:
        with self._tx() as t:
            self._schema_lock(t)
            for stmt in SCHEMA:
                t.x(stmt)
            rows = t.q("SELECT v FROM vsrt_meta WHERE k='schema_version'")
            if not rows:
                t.x("INSERT INTO vsrt_meta (k, v) VALUES ('schema_version', '1')")
            have = int(rows[0]["v"]) if rows else 1
            if have > SCHEMA_VERSION:
                raise RuntimeError(f"this database was made by a newer version of the runtime "
                                   f"(schema {have}; this code knows {SCHEMA_VERSION}); upgrade the package")
            for number in sorted(n for n in MIGRATIONS if n > have):
                for stmt in MIGRATIONS[number]:
                    t.x(stmt)
                t.x("UPDATE vsrt_meta SET v=? WHERE k='schema_version'", (str(number),))

    def schema_version(self) -> int:
        with self._tx() as t:
            return int(t.q("SELECT v FROM vsrt_meta WHERE k='schema_version'")[0]["v"])

    # --------------------------------------------------------------- helpers

    def _lock(self, t: Tx, inv_id: str) -> dict | None:
        rows = t.q(f"SELECT * FROM vsrt_invocations WHERE id=?{self.for_update}", (inv_id,))
        return rows[0] if rows else None

    def _guard(self, t: Tx, inv_id: str, epoch: int) -> dict:
        row = self._lock(t, inv_id)
        if row is None or row["epoch"] != epoch or row["status"] != "running":
            raise LeaseLost(inv_id)
        return row

    @staticmethod
    def _flags(row: dict) -> dict:
        return {"cancel": bool(row["cancel_requested"]), "pause": bool(row["pause_requested"])}

    def _insert(self, t: Tx, inv: dict, now: float) -> tuple[str, bool]:
        idem = inv.get("idempotency_key")
        if idem is not None:
            rows = t.q(
                "SELECT id FROM vsrt_invocations WHERE service=? AND handler=? AND idempotency_key=?",
                (inv["service"], inv["handler"], idem),
            )
            if rows:
                return rows[0]["id"], False
        run_at = inv.get("run_at") or now
        n = t.x(
            """INSERT INTO vsrt_invocations
               (id, service, handler, obj_key, exclusive, status, input, headers, idempotency_key, limits,
                parent_id, order_at, next_run_at, created_at, updated_at, handler_version, namespace, retention,
                tags, budget)
               VALUES (?,?,?,?,?,'ready',?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
            (
                inv["id"], inv["service"], inv["handler"], inv.get("obj_key"), int(bool(inv.get("exclusive"))),
                self._d(inv.get("input")), _dumps(inv.get("headers")), idem, _dumps(inv.get("limits") or None),
                inv.get("parent_id"), run_at, run_at, now, now, inv.get("version"),
                inv.get("namespace") or "default", inv.get("retention"),
                _dumps(check_tags(inv.get("tags")) or None), _dumps(inv.get("budget")),
            ),
        )
        if n:
            if inv.get("tags"):
                self._index_tags(t, inv["id"], check_tags(inv["tags"]))
            for scope in inv.get("limits") or ():
                t.x("INSERT INTO vsrt_inv_scopes (scope, invocation_id) VALUES (?,?) ON CONFLICT DO NOTHING",
                    (scope, inv["id"]))
            return inv["id"], True
        if t.q("SELECT id FROM vsrt_invocations WHERE id=?", (inv["id"],)):
            return inv["id"], False
        rows = t.q(
            "SELECT id FROM vsrt_invocations WHERE service=? AND handler=? AND idempotency_key=?",
            (inv["service"], inv["handler"], idem),
        )
        if rows:
            return rows[0]["id"], False
        raise Conflict(f"could not create invocation {inv['id']}")

    def _put(self, t: Tx, inv_id: str, idx: int, kind: str, name: str, status: str,
             data: Any, value: Any, error: Any, now: float) -> dict:
        done_at = None if status == "pending" else now
        t.x(
            """INSERT INTO vsrt_journal (invocation_id, idx, kind, name, status, data, value, error, created_at, completed_at)
               VALUES (?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT (invocation_id, idx) DO UPDATE SET
                 status=excluded.status, data=excluded.data, value=excluded.value,
                 error=excluded.error, completed_at=excluded.completed_at""",
            (inv_id, idx, kind, name, status, self._d(data), self._d(value), self._d(error), now, done_at),
        )
        return {"invocation_id": inv_id, "idx": idx, "kind": kind, "name": name, "status": status,
                "data": data, "value": value, "error": error}

    def _wake(self, t: Tx, inv_id: str, now: float) -> None:
        t.x(
            "UPDATE vsrt_invocations SET status='ready', next_run_at=?, wake_at=NULL, updated_at=? "
            "WHERE id=? AND status='suspended'",
            (now, now, inv_id),
        )

    # ---------------------------------------------------------------- submit

    def submit(self, inv: dict, now: float) -> tuple[str, bool]:
        with self._tx() as t:
            return self._insert(t, inv, now)

    # ----------------------------------------------------------------- claim

    def claim(self, worker_id: str, now: float, lease: float, limit: int, *,
              services: list[str] | None = None, namespaces: list[str] | None = None) -> list[dict]:
        """Take up to ``limit`` invocations that are due.

        Due means: ready and its time has come, parked and its timer has come,
        or running under a lease that ran out (its worker died). A handler that
        needs sole use of its key is due only when it is the oldest unfinished
        such invocation for that key, which gives one writer per key, in order.
        ``services`` and ``namespaces`` narrow it to what this worker runs.
        """
        if limit <= 0 or services == [] or namespaces == []:
            return []
        only, only_params = "", []
        for col, vals in (("service", services), ("namespace", namespaces)):
            if vals is not None:
                only += f" AND i.{col} IN ({','.join('?' * len(vals))})"
                only_params += list(vals)
        out: list[dict] = []
        with self._tx() as t:
            limits = {r["scope"]: r for r in t.q("SELECT * FROM vsrt_limits")}
            if limits:
                window = max((r["rate_seconds"] or 0) for r in limits.values())
                t.x("DELETE FROM vsrt_limit_starts WHERE at<?", (now - window,))
            fetch = limit * 3 + 10 if limits else limit
            full: set[str] = set()       # scopes with no room for another running invocation
            spent: set[str] = set()      # scopes that have used up their starts for now
            seen: dict = {}
            for _ in range(4):
                extra, params = only, [now, *only_params]
                if full:
                    extra += (" AND (i.status='running' OR NOT EXISTS (SELECT 1 FROM vsrt_inv_scopes s "
                              f"WHERE s.invocation_id=i.id AND s.scope IN ({','.join('?' * len(full))})))")
                    params += sorted(full)
                if spent:
                    extra += (" AND (i.epoch>0 OR NOT EXISTS (SELECT 1 FROM vsrt_inv_scopes s "
                              f"WHERE s.invocation_id=i.id AND s.scope IN ({','.join('?' * len(spent))})))")
                    params += sorted(spent)
                rows = t.q(
                    f"""SELECT i.* FROM vsrt_invocations i
                        WHERE i.status IN ('ready','suspended','running') AND {_DUE}<=?
                          AND (i.exclusive=0 OR NOT EXISTS (
                                SELECT 1 FROM vsrt_invocations o
                                WHERE o.service=i.service AND o.obj_key=i.obj_key AND o.exclusive=1
                                  AND o.status NOT IN {_TERMINAL_SQL}
                                  AND (o.order_at<i.order_at OR (o.order_at=i.order_at AND o.id<i.id)))){extra}
                        ORDER BY {_DUE}, i.id LIMIT ?{self.claim_lock}""",
                    (*params, fetch),
                )
                blocked = False
                for r in rows:
                    if len(out) >= limit:
                        break
                    scopes = _loads(r["limits"]) or []
                    if limits and scopes and not self._admit(t, r, scopes, limits, now, seen, full, spent):
                        blocked = True
                        continue
                    crashed = 1 if r["status"] == "running" else 0
                    t.x(
                        "UPDATE vsrt_invocations SET status='running', lease_owner=?, lease_expires_at=?, "
                        "epoch=epoch+1, attempt=attempt+?, wake_at=NULL, updated_at=? WHERE id=?",
                        (worker_id, now + lease, crashed, now, r["id"]),
                    )
                    r["epoch"] += 1
                    r["attempt"] += crashed
                    r["status"] = "running"
                    out.append(self._inv(r))
                if len(out) >= limit or len(rows) < fetch or not blocked:
                    break
        return out

    @staticmethod
    def _limit_for(scope: str, limits: dict) -> dict | None:
        """The limit for a scope: its own, else the longest matching 'prefix*'."""
        if scope in limits:
            return limits[scope]
        best = None
        for name, row in limits.items():
            if name.endswith("*") and scope.startswith(name[:-1]) and (best is None or len(name) > len(best["scope"])):
                best = row
        return best

    def _admit(self, t: Tx, row: dict, scopes: list, limits: dict, now: float, seen: dict,
               full: set, spent: set) -> bool:
        """Is there room under every limit this invocation falls under? If so, take the room."""
        first_start = row["epoch"] == 0
        already_running = row["status"] == "running"
        checks = []
        for scope in sorted(set(scopes)):
            lim = self._limit_for(scope, limits)
            if lim is None:
                continue
            if scope not in seen:
                self._key_lock(t, "limit", scope)
                running = t.q(
                    "SELECT COUNT(*) AS n FROM vsrt_inv_scopes s JOIN vsrt_invocations i ON i.id=s.invocation_id "
                    "WHERE s.scope=? AND i.status='running'", (scope,))[0]["n"]
                starts = 0
                if lim["rate_count"] is not None:
                    starts = t.q("SELECT COUNT(*) AS n FROM vsrt_limit_starts WHERE scope=? AND at>?",
                                 (scope, now - lim["rate_seconds"]))[0]["n"]
                seen[scope] = [running, starts]
            running, starts = seen[scope]
            if lim["max_concurrent"] is not None and not already_running and running >= lim["max_concurrent"]:
                full.add(scope)
                return False
            if lim["rate_count"] is not None and first_start and starts >= lim["rate_count"]:
                spent.add(scope)
                return False
            checks.append((scope, lim))
        for scope, lim in checks:
            if not already_running:
                seen[scope][0] += 1
            if first_start and lim["rate_count"] is not None:
                seen[scope][1] += 1
                t.x("INSERT INTO vsrt_limit_starts (scope, at) VALUES (?,?)", (scope, now))
        return True

    def heartbeat(self, inv_id: str, epoch: int, now: float, lease: float) -> dict:
        with self._tx() as t:
            n = t.x(
                "UPDATE vsrt_invocations SET lease_expires_at=? WHERE id=? AND epoch=? AND status='running'",
                (now + lease, inv_id, epoch),
            )
            if not n:
                raise LeaseLost(inv_id)
            row = t.q("SELECT cancel_requested, pause_requested FROM vsrt_invocations WHERE id=?", (inv_id,))[0]
            return self._flags(row)

    def heartbeat_all(self, worker_id: str, now: float, lease: float) -> dict:
        """Extend every lease this worker holds, in one transaction.

        Returns ``{invocation id: (epoch, flags)}`` for what it still holds; an
        invocation missing from it, or with another epoch, has been taken over.
        """
        with self._tx() as t:
            t.x("UPDATE vsrt_invocations SET lease_expires_at=? WHERE lease_owner=? AND status='running'",
                (now + lease, worker_id))
            rows = t.q("SELECT id, epoch, cancel_requested, pause_requested FROM vsrt_invocations "
                       "WHERE lease_owner=? AND status='running'", (worker_id,))
            return {r["id"]: (r["epoch"], self._flags(r)) for r in rows}

    def pin_version(self, inv_id: str, epoch: int, version: str) -> None:
        """Move an invocation that has not started onto another version of its handler."""
        with self._tx() as t:
            self._guard(t, inv_id, epoch)
            t.x("UPDATE vsrt_invocations SET handler_version=? WHERE id=?", (version, inv_id))

    # --------------------------------------------------------------- journal

    def journal(self, inv_id: str) -> list[dict]:
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_journal WHERE invocation_id=? ORDER BY idx", (inv_id,))
            return [self._entry(r) for r in rows]

    def put_entry(self, inv_id: str, epoch: int, idx: int, kind: str, name: str, status: str, now: float, *,
                  data: Any = None, value: Any = None, error: Any = None,
                  state_ops: list | None = None, child: dict | None = None,
                  signal: dict | None = None, tags: dict | None = None, approval: dict | None = None,
                  session: dict | None = None, usage: dict | None = None) -> tuple[dict, dict]:
        """Write one journal entry, with whatever must happen in the same transaction.

        ``state_ops`` change the key's state; ``child`` creates another
        invocation; ``signal`` delivers a signal to another invocation. Because
        they commit with the entry, each happens exactly once. So do ``tags``,
        an ``approval`` to open, a ``session`` change and the ``usage`` (tokens
        and cost) the step spent; the flags returned say, under ``budget``,
        why the invocation must stop spending, if it must.
        """
        with self._tx() as t:
            row = self._guard(t, inv_id, epoch)
            if child is not None:
                child_id, created = self._insert(t, child, now)
                if kind == "send":
                    value = {"id": child_id}
                else:
                    # "owned" says this invocation created the child, so the
                    # child will wake it when it ends.
                    data = dict(data or {}, child_id=child_id, owned=created)
            for op in state_ops or ():
                if op[0] == "set":
                    t.x(
                        "INSERT INTO vsrt_state (service, obj_key, name, value) VALUES (?,?,?,?) "
                        "ON CONFLICT (service, obj_key, name) DO UPDATE SET value=excluded.value",
                        (row["service"], row["obj_key"], op[1], self._d(op[2])),
                    )
                elif op[0] == "delete":
                    t.x("DELETE FROM vsrt_state WHERE service=? AND obj_key=? AND name=?",
                        (row["service"], row["obj_key"], op[1]))
                elif op[0] == "clear":
                    t.x("DELETE FROM vsrt_state WHERE service=? AND obj_key=?", (row["service"], row["obj_key"]))
            entry = self._put(t, inv_id, idx, kind, name, status, data, value, error, now)
            if signal is not None:
                self._signal(t, signal["to"], signal["name"], signal.get("payload"), signal.get("error"),
                             now, f"{inv_id}:{idx}", missing_ok=True)
            if tags:
                self._set_tags(t, inv_id, check_tags(tags))
            if approval is not None:
                self._open_approval(t, row, idx, approval, now)
            if session is not None:
                self._session_apply(t, row, session, now)
            flags = self._flags(row)
            if usage:
                flags["budget"] = self._add_usage(t, row, usage, now)
            return entry, flags

    def state_read(self, inv_id: str, epoch: int, idx: int, name: str | None, now: float) -> tuple[dict, dict]:
        """Read one state value (or, with no name, the list of names) and journal what was read."""
        with self._tx() as t:
            row = self._guard(t, inv_id, epoch)
            if name is None:
                rows = t.q("SELECT name FROM vsrt_state WHERE service=? AND obj_key=? ORDER BY name",
                           (row["service"], row["obj_key"]))
                value = {"names": [r["name"] for r in rows]}
                entry = self._put(t, inv_id, idx, "state_keys", "", "done", None, value, None, now)
            else:
                rows = t.q("SELECT value FROM vsrt_state WHERE service=? AND obj_key=? AND name=?",
                           (row["service"], row["obj_key"], name))
                value = {"found": bool(rows), "value": self._l(rows[0]["value"]) if rows else None}
                entry = self._put(t, inv_id, idx, "state_get", name, "done", None, value, None, now)
            return entry, self._flags(row)

    # ---------------------------------------------------- settling the waits

    def try_signal(self, inv_id: str, epoch: int, idx: int, name: str, data: Any, now: float) -> dict | None:
        """Give the oldest waiting signal of this name to journal entry ``idx``."""
        with self._tx() as t:
            self._guard(t, inv_id, epoch)
            rows = t.q(
                "SELECT * FROM vsrt_signals WHERE invocation_id=? AND name=? AND consumed_idx IS NULL "
                "ORDER BY n LIMIT 1",
                (inv_id, name),
            )
            if not rows:
                return None
            sig = rows[0]
            t.x("UPDATE vsrt_signals SET consumed_idx=? WHERE id=?", (idx, sig["id"]))
            value = {"payload": self._l(sig["payload"]), "error": self._l(sig["error"])}
            return self._put(t, inv_id, idx, "signal", name, "done", data, value, None, now)

    def try_child(self, inv_id: str, epoch: int, idx: int, kind: str, name: str, data: dict, now: float) -> dict | None:
        """Settle a wait on another invocation if that invocation has ended."""
        with self._tx() as t:
            self._guard(t, inv_id, epoch)
            rows = t.q("SELECT status, result, error FROM vsrt_invocations WHERE id=?", (data["child_id"],))
            if not rows:
                value = {"status": "missing", "result": None, "error": None}
            elif rows[0]["status"] in TERMINAL:
                value = {"status": rows[0]["status"], "result": self._l(rows[0]["result"]),
                         "error": self._l(rows[0]["error"])}
            else:
                return None
            return self._put(t, inv_id, idx, kind, name, "done", data, value, None, now)

    def try_promise(self, inv_id: str, epoch: int, idx: int, name: str, now: float) -> dict | None:
        with self._tx() as t:
            row = self._guard(t, inv_id, epoch)
            rows = t.q("SELECT value, error FROM vsrt_promises WHERE service=? AND obj_key=? AND name=?",
                       (row["service"], row["obj_key"], name))
            if not rows:
                return None
            value = {"value": self._l(rows[0]["value"]), "error": self._l(rows[0]["error"])}
            return self._put(t, inv_id, idx, "promise", name, "done", None, value, None, now)

    def suspend(self, inv_id: str, epoch: int, wake_at: float | None, now: float, *,
                signals: list[str] = (), children: list[str] = (), promises: list[str] = (),
                key: tuple[str, str] | None = None) -> bool:
        """Park the invocation unless something it waits for has already arrived.

        Returns False when it must not park: the caller looks again at once.
        """
        with self._tx() as t:
            if promises and key:
                self._key_lock(t, *key)
            self._guard(t, inv_id, epoch)
            if signals:
                marks = ",".join("?" * len(signals))
                if t.q(
                    f"SELECT 1 AS one FROM vsrt_signals WHERE invocation_id=? AND consumed_idx IS NULL "
                    f"AND name IN ({marks}) LIMIT 1",
                    (inv_id, *signals),
                ):
                    return False
            if children:
                marks = ",".join("?" * len(children))
                alive = t.q(
                    f"SELECT id FROM vsrt_invocations WHERE id IN ({marks}) AND status NOT IN {_TERMINAL_SQL}",
                    tuple(children),
                )
                if len(alive) < len(set(children)):
                    return False
            if promises and key:
                marks = ",".join("?" * len(promises))
                if t.q(
                    f"SELECT 1 AS one FROM vsrt_promises WHERE service=? AND obj_key=? AND name IN ({marks}) LIMIT 1",
                    (*key, *promises),
                ):
                    return False
            t.x(
                "UPDATE vsrt_invocations SET status='suspended', wake_at=?, lease_owner=NULL, "
                "lease_expires_at=NULL, updated_at=? WHERE id=?",
                (wake_at, now, inv_id),
            )
            return True

    # ------------------------------------------------- end of one execution

    def requeue(self, inv_id: str, epoch: int, run_at: float, now: float, *,
                failed: bool = False, error: Any = None) -> None:
        with self._tx() as t:
            self._guard(t, inv_id, epoch)
            t.x(
                "UPDATE vsrt_invocations SET status='ready', next_run_at=?, lease_owner=NULL, lease_expires_at=NULL, "
                "attempt=attempt+?, error=COALESCE(?, error), updated_at=? WHERE id=?",
                (run_at, 1 if failed else 0, self._d(error), now, inv_id),
            )

    def _alert(self, t: Tx, row: dict, kind: str, reason: str | None, now: float, detail: Any = None) -> None:
        """Note that an invocation needs attention. Written with the change itself, sent later."""
        t.x("INSERT INTO vsrt_alerts (id, at, kind, invocation_id, namespace, service, handler, reason, next_try, detail) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            (uuid.uuid4().hex, now, kind, row["id"], row.get("namespace") or "default", row["service"],
             row["handler"], (reason or "")[:500], now, _dumps(detail)))

    def pause_running(self, inv_id: str, epoch: int, reason: str, now: float, *, alert: bool = True) -> None:
        with self._tx() as t:
            row = self._guard(t, inv_id, epoch)
            if alert:
                self._alert(t, row, "paused", reason, now)
            t.x(
                "UPDATE vsrt_invocations SET status='paused', pause_requested=0, pause_reason=?, "
                "lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE id=?",
                (reason, now, inv_id),
            )

    def finish(self, inv_id: str, epoch: int, status: str, result: Any, error: Any, now: float,
               parent_id: str | None = None, events: tuple | list = ()) -> None:
        """End the invocation. ``events`` are the kinds of ending some sink wants to be told about."""
        with self._tx() as t:
            if parent_id:
                self._lock(t, parent_id)
            row = self._guard(t, inv_id, epoch)
            self._close_approvals(t, inv_id, "cancelled", now)
            if status == "failed":
                self._alert(t, row, "failed", (error or {}).get("code") or "failed", now)
            elif status in events:
                self._alert(t, row, status, None, now)
            t.x(
                "UPDATE vsrt_invocations SET status=?, result=?, error=?, lease_owner=NULL, lease_expires_at=NULL, "
                "completed_at=?, updated_at=? WHERE id=?",
                (status, self._d(result), self._d(error), now, now, inv_id),
            )
            if parent_id:
                self._wake(t, parent_id, now)

    # ------------------------------------------------------ outside signals

    def _signal(self, t: Tx, inv_id: str, name: str, payload: Any, error: Any, now: float,
                sig_id: str | None = None, missing_ok: bool = False) -> bool:
        row = self._lock(t, inv_id)
        if row is None:
            if missing_ok:
                return False
            raise NotFound(inv_id)
        if row["status"] in TERMINAL:
            return False
        n = t.q("SELECT COALESCE(MAX(n), 0) + 1 AS n FROM vsrt_signals WHERE invocation_id=?", (inv_id,))[0]["n"]
        t.x(
            "INSERT INTO vsrt_signals (id, invocation_id, name, n, payload, error, created_at) "
            "VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
            (sig_id or uuid.uuid4().hex, inv_id, name, n, self._d(payload), self._d(error), now),
        )
        self._wake(t, inv_id, now)
        return True

    def signal(self, inv_id: str, name: str, payload: Any, error: Any, now: float, sig_id: str | None = None) -> bool:
        """Deliver a signal. Kept until the invocation asks for it. False if the invocation has ended."""
        with self._tx() as t:
            return self._signal(t, inv_id, name, payload, error, now, sig_id)

    def resolve_promise(self, service: str, key: str, name: str, value: Any, error: Any, now: float,
                        resolver: str | None = None) -> bool:
        """Settle a workflow promise. The first answer wins; False if it was already settled by someone else."""
        with self._tx() as t:
            self._key_lock(t, service, key)
            rows = t.q("SELECT resolver FROM vsrt_promises WHERE service=? AND obj_key=? AND name=?",
                       (service, key, name))
            if rows:
                return resolver is not None and rows[0]["resolver"] == resolver
            t.x(
                "INSERT INTO vsrt_promises (service, obj_key, name, value, error, resolver, created_at) "
                "VALUES (?,?,?,?,?,?,?)",
                (service, key, name, self._d(value), self._d(error), resolver, now),
            )
            t.x(
                "UPDATE vsrt_invocations SET status='ready', next_run_at=?, wake_at=NULL, updated_at=? "
                "WHERE service=? AND obj_key=? AND status='suspended'",
                (now, now, service, key),
            )
            return True

    def peek_promise(self, service: str, key: str, name: str) -> dict | None:
        with self._tx() as t:
            rows = t.q("SELECT value, error FROM vsrt_promises WHERE service=? AND obj_key=? AND name=?",
                       (service, key, name))
            return {"value": self._l(rows[0]["value"]), "error": self._l(rows[0]["error"])} if rows else None

    # ------------------------------------------------------ operator actions

    def _children(self, t: Tx, inv_id: str) -> list[str]:
        rows = t.q(
            f"SELECT id FROM vsrt_invocations WHERE parent_id=? AND status NOT IN {_TERMINAL_SQL} ORDER BY id",
            (inv_id,),
        )
        return [r["id"] for r in rows]

    def _cancel(self, t: Tx, inv_id: str, now: float) -> bool:
        row = self._lock(t, inv_id)
        if row is None:
            raise NotFound(inv_id)
        if row["status"] in TERMINAL:
            return False
        status = "ready" if row["status"] in ("suspended", "paused") else row["status"]
        t.x(
            "UPDATE vsrt_invocations SET cancel_requested=1, status=?, wake_at=NULL, pause_requested=0, "
            "next_run_at=CASE WHEN ?='ready' THEN ? ELSE next_run_at END, updated_at=? WHERE id=?",
            (status, status, now, now, inv_id),
        )
        for child in self._children(t, inv_id):
            self._cancel(t, child, now)
        return True

    def request_cancel(self, inv_id: str, now: float) -> bool:
        """Ask the invocation, and what it called, to stop. The handler sees
        ``Cancelled`` at its next durable operation and may undo its work."""
        with self._tx() as t:
            return self._cancel(t, inv_id, now)

    def _kill(self, t: Tx, inv_id: str, now: float, parent_locked: bool = False) -> bool:
        if not parent_locked:
            rows = t.q("SELECT parent_id FROM vsrt_invocations WHERE id=?", (inv_id,))
            if not rows:
                raise NotFound(inv_id)
            if rows[0]["parent_id"]:
                self._lock(t, rows[0]["parent_id"])
        row = self._lock(t, inv_id)
        if row is None or row["status"] in TERMINAL:
            return False
        self._close_approvals(t, inv_id, "cancelled", now)
        t.x(
            "UPDATE vsrt_invocations SET status='killed', epoch=epoch+1, lease_owner=NULL, lease_expires_at=NULL, "
            "wake_at=NULL, error=?, completed_at=?, updated_at=? WHERE id=?",
            (self._d({"code": "killed", "message": "killed by an operator", "data": None}), now, now, inv_id),
        )
        if row["parent_id"]:
            self._wake(t, row["parent_id"], now)
        for child in self._children(t, inv_id):
            self._kill(t, child, now, parent_locked=True)
        return True

    def kill(self, inv_id: str, now: float) -> bool:
        """End the invocation, and what it called, at once. No handler code runs again."""
        with self._tx() as t:
            return self._kill(t, inv_id, now)

    def request_pause(self, inv_id: str, reason: str, now: float) -> str:
        with self._tx() as t:
            row = self._lock(t, inv_id)
            if row is None:
                raise NotFound(inv_id)
            if row["status"] in TERMINAL:
                raise Conflict(f"invocation {inv_id} has ended ({row['status']})")
            if row["status"] == "running":
                t.x("UPDATE vsrt_invocations SET pause_requested=1, pause_reason=?, updated_at=? WHERE id=?",
                    (reason, now, inv_id))
                return "pausing"
            t.x("UPDATE vsrt_invocations SET status='paused', pause_reason=?, wake_at=NULL, updated_at=? WHERE id=?",
                (reason, now, inv_id))
            return "paused"

    def resume(self, inv_id: str, now: float) -> None:
        with self._tx() as t:
            row = self._lock(t, inv_id)
            if row is None:
                raise NotFound(inv_id)
            if row["status"] == "paused":
                t.x(
                    "UPDATE vsrt_invocations SET status='ready', next_run_at=?, pause_requested=0, "
                    "pause_reason=NULL, attempt=0, updated_at=? WHERE id=?",
                    (now, now, inv_id),
                )
            elif row["pause_requested"]:
                t.x("UPDATE vsrt_invocations SET pause_requested=0, pause_reason=NULL, updated_at=? WHERE id=?",
                    (now, inv_id))
            else:
                raise Conflict(f"invocation {inv_id} is not paused ({row['status']})")

    def resolve_step(self, inv_id: str, idx: int, action: str, value: Any, message: str, now: float,
                     memo: str | None = None) -> None:
        """Decide an at-most-once step whose outcome is unknown.

        ``complete`` records ``value`` as its result, ``fail`` records a
        failure the handler can catch, ``retry`` lets the step run again.
        With ``memo``, the decision is about that one part inside the step,
        and the step then runs again around it.
        """
        if action not in ("complete", "fail", "retry"):
            raise ValueError("action must be complete, fail or retry")
        with self._tx() as t:
            row = self._lock(t, inv_id)
            if row is None:
                raise NotFound(inv_id)
            if row["status"] != "paused":
                raise Conflict(f"invocation {inv_id} is not paused ({row['status']})")
            rows = t.q("SELECT * FROM vsrt_journal WHERE invocation_id=? AND idx=?", (inv_id, idx))
            if not rows or rows[0]["kind"] != "step" or rows[0]["status"] != "pending":
                raise Conflict(f"entry {idx} of {inv_id} is not a step waiting for a decision")
            e = self._entry(rows[0])
            data = dict(e["data"] or {})
            if memo is not None:
                started = list(data.get("memo_started") or ())
                if memo not in started:
                    raise Conflict(f"'{memo}' in entry {idx} of {inv_id} is not waiting for a decision")
                started.remove(memo)
                data["memo_started"] = started
                if action != "retry":
                    data["memo"] = dict(data.get("memo") or {})
                    data["memo"][memo] = {"value": value} if action == "complete" else {"error": {
                        "code": "step_failed", "message": message or f"'{memo}' marked as failed", "data": None}}
                self._put(t, inv_id, idx, "step", e["name"], "pending", data, None, None, now)
            elif action == "complete":
                self._put(t, inv_id, idx, "step", e["name"], "done", data, value, None, now)
            elif action == "fail":
                err = {"code": "step_failed", "message": message or f"step '{e['name']}' marked as failed", "data": None}
                self._put(t, inv_id, idx, "step", e["name"], "failed", data, None, err, now)
            else:
                data["started"] = False
                data["memo_started"] = []
                self._put(t, inv_id, idx, "step", e["name"], "pending", data, None, None, now)
            t.x(
                "UPDATE vsrt_invocations SET status='ready', next_run_at=?, pause_requested=0, pause_reason=NULL, "
                "updated_at=? WHERE id=?",
                (now, now, inv_id),
            )

    # ------------------------------------------------------------- reading

    def get(self, inv_id: str) -> dict | None:
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_invocations WHERE id=?", (inv_id,))
            return self._inv(rows[0]) if rows else None

    def list(self, *, status: str | None = None, service: str | None = None, key: str | None = None,
             parent: str | None = None, namespaces: list[str] | None = None, handler: str | None = None,
             tags: dict | None = None, q: str | None = None,
             limit: int = 100, offset: int = 0) -> list[dict]:
        """Invocations, newest first. ``tags`` keeps those carrying every one of the tags given
        (a value of ``None`` or ``"*"`` means any value); ``q`` looks for a text in the id, key,
        handler and tag values."""
        where, params = [], []
        for name, value in (tags or {}).items():
            if value is None or value == "*":
                where.append("id IN (SELECT invocation_id FROM vsrt_tags WHERE name=?)")
                params.append(name)
            else:
                where.append("id IN (SELECT invocation_id FROM vsrt_tags WHERE name=? AND value=?)")
                params += [name, str(value)]
        if q:
            like = "%" + q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            where.append("(id LIKE ? ESCAPE '\\' OR obj_key LIKE ? ESCAPE '\\' OR handler LIKE ? ESCAPE '\\' OR service LIKE ? ESCAPE '\\' "
                         "OR id IN (SELECT invocation_id FROM vsrt_tags WHERE value LIKE ? ESCAPE '\\'))")
            params += [like] * 5
        if namespaces is not None:
            if not namespaces:
                return []
            where.append(f"namespace IN ({','.join('?' * len(namespaces))})")
            params += list(namespaces)
        if handler is not None:
            where.append("handler=?")
            params.append(handler)
        for col, val in (("status", status), ("service", service), ("obj_key", key), ("parent_id", parent)):
            if val is not None:
                where.append(f"{col}=?")
                params.append(val)
        sql = "SELECT * FROM vsrt_invocations"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC, id LIMIT ? OFFSET ?"
        with self._tx() as t:
            return [self._inv(r) for r in t.q(sql, (*params, limit, offset))]

    def counts(self, namespaces: list[str] | None = None) -> dict:
        if namespaces == []:
            return {}
        where, params = "", []
        if namespaces is not None:
            where, params = f" WHERE namespace IN ({','.join('?' * len(namespaces))})", list(namespaces)
        with self._tx() as t:
            rows = t.q(f"SELECT status, COUNT(*) AS n FROM vsrt_invocations{where} GROUP BY status", params)
            return {r["status"]: r["n"] for r in rows}

    def due_count(self, now: float, namespaces: list[str] | None = None) -> int:
        """How many invocations are waiting for a worker right now (not delayed, not parked)."""
        if namespaces == []:
            return 0
        where, params = "", [now]
        if namespaces is not None:
            where, params = f" AND namespace IN ({','.join('?' * len(namespaces))})", [now, *namespaces]
        with self._tx() as t:
            return t.q(f"SELECT COUNT(*) AS n FROM vsrt_invocations WHERE status='ready' AND next_run_at<=?{where}",
                       params)[0]["n"]

    def namespaces(self) -> list[str]:
        with self._tx() as t:
            return [r["namespace"] for r in t.q("SELECT DISTINCT namespace FROM vsrt_invocations ORDER BY namespace")]

    def get_state(self, service: str, key: str) -> dict:
        with self._tx() as t:
            rows = t.q("SELECT name, value FROM vsrt_state WHERE service=? AND obj_key=? ORDER BY name",
                       (service, key))
            return {r["name"]: self._l(r["value"]) for r in rows}

    def audit(self, actor: str, role: str | None, action: str, target: str | None, detail: Any, now: float,
              namespace: str | None = None) -> None:
        with self._tx() as t:
            t.x("INSERT INTO vsrt_audit (id, at, actor, role, action, target, detail, namespace) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (uuid.uuid4().hex, now, actor, role, action, target, _dumps(detail), namespace))

    def audit_log(self, *, target: str | None = None, actor: str | None = None,
                  namespaces: list[str] | None = None, limit: int = 100, offset: int = 0) -> list[dict]:
        where, params = [], []
        if namespaces is not None:
            if not namespaces:
                return []
            where.append(f"namespace IN ({','.join('?' * len(namespaces))})")
            params += list(namespaces)
        for col, val in (("target", target), ("actor", actor)):
            if val is not None:
                where.append(f"{col}=?")
                params.append(val)
        sql = "SELECT * FROM vsrt_audit" + (" WHERE " + " AND ".join(where) if where else "")
        with self._tx() as t:
            rows = t.q(sql + " ORDER BY at DESC, id LIMIT ? OFFSET ?", (*params, limit, offset))
        for r in rows:
            r["detail"] = _loads(r["detail"])
        return rows

    def set_limit(self, scope: str, max_concurrent: int | None, rate_count: int | None,
                  rate_seconds: float | None) -> None:
        with self._tx() as t:
            t.x(
                "INSERT INTO vsrt_limits (scope, max_concurrent, rate_count, rate_seconds) VALUES (?,?,?,?) "
                "ON CONFLICT (scope) DO UPDATE SET max_concurrent=excluded.max_concurrent, "
                "rate_count=excluded.rate_count, rate_seconds=excluded.rate_seconds",
                (scope, max_concurrent, rate_count, rate_seconds),
            )

    def remove_limit(self, scope: str) -> bool:
        with self._tx() as t:
            return bool(t.x("DELETE FROM vsrt_limits WHERE scope=?", (scope,)))

    def limits(self) -> list[dict]:
        with self._tx() as t:
            return t.q("SELECT * FROM vsrt_limits ORDER BY scope")

    def scope_usage(self, scope: str) -> dict:
        """How many invocations in a scope are running and how many are waiting to run."""
        with self._tx() as t:
            rows = t.q(
                "SELECT i.status AS status, COUNT(*) AS n FROM vsrt_inv_scopes s JOIN vsrt_invocations i "
                "ON i.id=s.invocation_id WHERE s.scope=? GROUP BY i.status", (scope,))
            by = {r["status"]: r["n"] for r in rows}
            return {"running": by.get("running", 0), "waiting": by.get("ready", 0),
                    "parked": by.get("suspended", 0) + by.get("paused", 0)}

    def _delete(self, t: Tx, ids: list[str]) -> int:
        marks = ",".join("?" * len(ids))
        for table_ in ("vsrt_journal", "vsrt_signals", "vsrt_inv_scopes", "vsrt_stream", "vsrt_tags", "vsrt_approvals"):
            t.x(f"DELETE FROM {table_} WHERE invocation_id IN ({marks})", ids)
        return t.x(f"DELETE FROM vsrt_invocations WHERE id IN ({marks})", ids)

    def _purge(self, where: str, params: tuple, once: bool = False) -> int:
        total = 0
        while True:        # in batches, so a large clean-up never holds one long transaction
            with self._tx() as t:
                ids = [r["id"] for r in t.q(f"SELECT id FROM vsrt_invocations WHERE {where} LIMIT 500", params)]
                if ids:
                    total += self._delete(t, ids)
            if once or len(ids) < 500:
                return total

    def purge(self, before: float, namespaces: list[str] | None = None) -> int:
        """Remove ended invocations that finished before ``before``, with their
        journals, signals and stream events. Key state and promises are kept."""
        where, params = "completed_at IS NOT NULL AND completed_at<?", [before]
        if namespaces is not None:
            if not namespaces:
                return 0
            where += f" AND namespace IN ({','.join('?' * len(namespaces))})"
            params += list(namespaces)
        return self._purge(where, tuple(params))

    def purge_due(self, now: float) -> int:
        """Remove one batch of ended invocations whose own retention time has passed."""
        self.purge_sessions(now)
        return self._purge("completed_at IS NOT NULL AND retention IS NOT NULL AND completed_at + retention < ?",
                           (now,), once=True)

    def erase(self, service: str, key: str) -> dict:
        """Remove everything kept for one key: its ended invocations with their
        journals, its state and its promises. Refused while an invocation for
        the key is still going."""
        with self._tx() as t:
            self._key_lock(t, service, key)
            alive = t.q(f"SELECT COUNT(*) AS n FROM vsrt_invocations WHERE service=? AND obj_key=? "
                        f"AND status NOT IN {_TERMINAL_SQL}", (service, key))[0]["n"]
            if alive:
                raise Conflict(f"{alive} invocation(s) for this key have not ended; cancel or kill them first")
            ids = [r["id"] for r in t.q("SELECT id FROM vsrt_invocations WHERE service=? AND obj_key=?",
                                        (service, key))]
            for start in range(0, len(ids), 500):
                self._delete(t, ids[start:start + 500])
            state = t.x("DELETE FROM vsrt_state WHERE service=? AND obj_key=?", (service, key))
            promises = t.x("DELETE FROM vsrt_promises WHERE service=? AND obj_key=?", (service, key))
            return {"invocations": len(ids), "state": state, "promises": promises}

    def purge_audit(self, before: float) -> int:
        with self._tx() as t:
            return t.x("DELETE FROM vsrt_audit WHERE at<?", (before,))

    # ------------------------------------------------------------------ meta

    def meta_get(self, k: str) -> str | None:
        with self._tx() as t:
            rows = t.q("SELECT v FROM vsrt_meta WHERE k=?", (k,))
            return rows[0]["v"] if rows else None

    def meta_prefix(self, prefix: str) -> dict:
        with self._tx() as t:
            return {r["k"]: r["v"] for r in t.q("SELECT k, v FROM vsrt_meta WHERE k LIKE ?", (prefix + "%",))}

    def meta_put(self, k: str, v: str) -> bool:
        """Store a value under a name unless the name is taken. True if it was stored."""
        with self._tx() as t:
            return bool(t.x("INSERT INTO vsrt_meta (k, v) VALUES (?,?) ON CONFLICT DO NOTHING", (k, v)))

    # ------------------------------------------------------------- schedules

    def put_schedule(self, row: dict, now: float) -> bool:
        """Create a schedule or change it. Its next time is kept unless its timing changed. True if new."""
        with self._tx() as t:
            old = t.q(f"SELECT * FROM vsrt_schedules WHERE namespace=? AND name=?{self.for_update}",
                      (row["namespace"], row["name"]))
            vals = (row["service"], row["handler"], row.get("obj_key"), self._d(row.get("input")), row.get("cron"),
                    row.get("every"), row.get("tz"), row.get("overlap") or "allow", _dumps(row.get("limits") or None))
            if not old:
                t.x("INSERT INTO vsrt_schedules (namespace, name, service, handler, obj_key, input, cron, every, tz, "
                    "overlap, limits, next_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (row["namespace"], row["name"], *vals, row["next_at"], now, now))
                return True
            o = old[0]
            same = (o["cron"], o["every"], o["tz"]) == (row.get("cron"), row.get("every"), row.get("tz"))
            t.x("UPDATE vsrt_schedules SET service=?, handler=?, obj_key=?, input=?, cron=?, every=?, tz=?, overlap=?, "
                "limits=?, next_at=?, updated_at=? WHERE namespace=? AND name=?",
                (*vals, o["next_at"] if same else row["next_at"], now, row["namespace"], row["name"]))
            return False

    def _schedule(self, r: dict) -> dict:
        r["input"] = self._l(r["input"])
        r["limits"] = _loads(r["limits"])
        r["paused"] = bool(r["paused"])
        return r

    def schedules(self, namespaces: list[str] | None = None) -> list[dict]:
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_schedules ORDER BY namespace, name")
        return [self._schedule(r) for r in rows if namespaces is None or r["namespace"] in namespaces]

    def delete_schedule(self, namespace: str, name: str) -> bool:
        with self._tx() as t:
            return bool(t.x("DELETE FROM vsrt_schedules WHERE namespace=? AND name=?", (namespace, name)))

    def pause_schedule(self, namespace: str, name: str, paused: bool, next_at: float | None, now: float) -> bool:
        with self._tx() as t:
            return bool(t.x(
                "UPDATE vsrt_schedules SET paused=?, next_at=COALESCE(?, next_at), updated_at=? "
                "WHERE namespace=? AND name=?", (int(paused), next_at, now, namespace, name)))

    def fire_schedules(self, now: float, plan) -> list[str]:
        """Start what is due. ``plan(schedule)`` gives ``(invocation, next time)``,
        or None if this process does not know the handler. The invocation and
        the schedule's next time are written together, and the invocation's
        idempotency key names the time it was due, so each time fires once."""
        started: list[str] = []
        with self._tx() as t:
            rows = t.q(f"SELECT i.* FROM vsrt_schedules i WHERE i.paused=0 AND i.next_at<=? "
                       f"ORDER BY i.next_at LIMIT 20{self.claim_lock}", (now,))
            for r in rows:
                planned = plan(self._schedule(dict(r)))
                if planned is None:
                    continue
                inv, next_at = planned
                busy = False
                if r["overlap"] == "skip" and r["last_id"]:
                    last = t.q("SELECT status FROM vsrt_invocations WHERE id=?", (r["last_id"],))
                    busy = bool(last) and last[0]["status"] not in TERMINAL
                last_id = r["last_id"]
                if not busy:
                    last_id, created = self._insert(t, inv, now)
                    if created:
                        started.append(last_id)
                t.x("UPDATE vsrt_schedules SET next_at=?, last_at=?, last_id=?, updated_at=? "
                    "WHERE namespace=? AND name=?",
                    (next_at, r["last_at"] if busy else r["next_at"], last_id, now, r["namespace"], r["name"]))
        return started

    # ---------------------------------------------------------------- alerts

    def claim_alerts(self, now: float, limit: int = 20, give_up_after: int = 8) -> list[dict]:
        """Take alerts that are due to be sent. Each is hidden for a while, longer after each failure."""
        with self._tx() as t:
            rows = t.q(f"SELECT i.* FROM vsrt_alerts i WHERE i.sent_at IS NULL AND i.next_try<=? AND i.attempts<? "
                       f"ORDER BY i.next_try LIMIT ?{self.claim_lock}", (now, give_up_after, limit))
            for r in rows:
                t.x("UPDATE vsrt_alerts SET attempts=attempts+1, next_try=? WHERE id=?",
                    (now + min(3600.0, 30.0 * 2 ** r["attempts"]), r["id"]))
            for r in rows:
                r["sent_to"] = _loads(r["sent_to"]) or []
                r["detail"] = _loads(r.get("detail"))
            return rows

    def alert_sent(self, alert_id: str, sent_to: list[str], done: bool, now: float) -> None:
        """Note which addresses have had this alert, so one that failed is tried again by itself."""
        with self._tx() as t:
            t.x("UPDATE vsrt_alerts SET sent_to=?, sent_at=? WHERE id=?", (_dumps(sent_to), now if done else None, alert_id))

    def alerts(self, *, namespaces: list[str] | None = None, limit: int = 100) -> list[dict]:
        with self._tx() as t:
            rows = t.q("SELECT * FROM vsrt_alerts ORDER BY at DESC LIMIT ?", (limit * 5,))
        for r in rows:
            r["detail"] = _loads(r.get("detail"))
        return [r for r in rows if namespaces is None or r["namespace"] in namespaces][:limit]

    def prune_alerts(self, before: float) -> int:
        with self._tx() as t:
            return t.x("DELETE FROM vsrt_alerts WHERE at<?", (before,))

    # --------------------------------------------------------------- streams

    def stream_write(self, inv_id: str, epoch: int, items: list[dict], now: float) -> None:
        """Append events to an invocation's stream. Only the worker that holds it may write."""
        with self._tx() as t:
            self._guard(t, inv_id, epoch)
            seq = t.q("SELECT COALESCE(MAX(seq), 0) AS n FROM vsrt_stream WHERE invocation_id=?", (inv_id,))[0]["n"]
            for item in items:
                seq += 1
                t.x("INSERT INTO vsrt_stream (invocation_id, seq, at, step, attempt, data) VALUES (?,?,?,?,?,?)",
                    (inv_id, seq, now, item.get("step"), item.get("attempt") or 0, self._d(item.get("data"))))

    def stream_read(self, inv_id: str, after: int = 0, limit: int = 500) -> tuple[list[dict], str | None]:
        """Events after ``after``, and the invocation's status (None if it does not exist)."""
        with self._tx() as t:
            inv = t.q("SELECT status FROM vsrt_invocations WHERE id=?", (inv_id,))
            rows = t.q("SELECT seq, at, step, attempt, data FROM vsrt_stream WHERE invocation_id=? AND seq>? "
                       "ORDER BY seq LIMIT ?", (inv_id, after, limit))
        for r in rows:
            r["data"] = self._l(r["data"])
        return rows, (inv[0]["status"] if inv else None)

    # ------------------------------------------- handlers in other languages

    def register_remote(self, specs: list[dict], now: float) -> None:
        with self._tx() as t:
            for spec in specs:
                t.x("INSERT INTO vsrt_remote_handlers (service, handler, spec, updated_at) VALUES (?,?,?,?) "
                    "ON CONFLICT (service, handler) DO UPDATE SET spec=excluded.spec, updated_at=excluded.updated_at",
                    (spec["service"], spec["handler"], _dumps(spec), now))

    def remote_handlers(self) -> list[dict]:
        with self._tx() as t:
            return [_loads(r["spec"]) for r in t.q("SELECT spec FROM vsrt_remote_handlers ORDER BY service, handler")]
