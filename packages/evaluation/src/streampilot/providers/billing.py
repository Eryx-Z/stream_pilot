"""Exact USD arithmetic and a process-shared, crash-conservative reservation ledger."""

import asyncio
import json
import re
import sqlite3
import time
from collections.abc import Callable
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, localcontext
from pathlib import Path
from threading import Event
from time import sleep

from streampilot.core.journal import digest, encode, uid
from streampilot.execution.semantic import ProviderError

CONTEXT = 1_050_000
LONG_INPUT = 272_000


def usd(value: Decimal) -> str:
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def amount(value: str, *, rate: bool = False) -> str:
    """Fixed precision declarations. No binary floats, NaN or exponent expansion."""
    places = 8 if rate else 15
    if (
        type(value) not in (str, Decimal, int)
        or not re.fullmatch(rf"[0-9]{{1,9}}(?:\.[0-9]{{1,{places}}})?", str(value))
        or (rate and not Decimal(value))
    ):
        raise ValueError("预算须为非负十进制数，单价须为已冻结的正数")
    return usd(Decimal(value))


@dataclass(frozen=True)
class Rates:
    """Standard, non-regional USD per million text tokens."""

    version: str
    input_usd: str
    cached_usd: str
    output_usd: str

    def __post_init__(self):
        if (
            not isinstance(self.version, str)
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,31}", self.version)
            or "sk-" in self.version.lower()
        ):
            raise ValueError("计费版本须为短公开标识")
        for name in ("input_usd", "cached_usd", "output_usd"):
            object.__setattr__(self, name, amount(getattr(self, name), rate=True))

    def ceiling(self, max_output: int) -> Decimal:
        # Reserve for the full input window at long-context rates. Intentionally
        # overestimate even though the output also occupies context.
        with localcontext() as ctx:
            ctx.prec = 64
            input_rate = max(Decimal(self.input_usd), Decimal(self.cached_usd))
            return (
                2 * CONTEXT * input_rate
                + Decimal("1.5") * max_output * Decimal(self.output_usd)
            ) / 1_000_000

    def charge(self, tokens: dict) -> Decimal:
        inputs, cached, outputs = (
            tokens[k] for k in ("input_tokens", "cached_tokens", "output_tokens")
        )
        with localcontext() as ctx:
            ctx.prec = 64
            base = (inputs - cached) * Decimal(self.input_usd) + cached * Decimal(
                self.cached_usd
            )
            # Reasoning is already included in output_tokens.
            generated = outputs * Decimal(self.output_usd)
            if inputs > LONG_INPUT:
                base *= 2
                generated *= Decimal("1.5")
            return (base + generated) / 1_000_000


@contextmanager
def _transaction(path: Path):
    try:
        if path.resolve() != path.absolute() or path.is_symlink():
            raise ProviderError("REQUEST_DENIED")
        with closing(sqlite3.connect(path, timeout=5)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db
    except (OSError, sqlite3.Error, ArithmeticError):
        raise ProviderError("REQUEST_DENIED") from None


def check_price(profile: dict, now_ns: int | None = None) -> None:
    if profile["provider"] == "openai-responses":
        at = time.time_ns() if now_ns is None else now_ns
        today = datetime.fromtimestamp(at // 1_000_000_000, UTC).date()
        if profile["price_version"] != today.isoformat():
            raise ProviderError("PRICE_UNKNOWN")


@dataclass(frozen=True)
class Permit:
    """Ephemeral authority. Only the public id and an irreversible proof persist."""

    ledger: "Ledger"
    id: str
    scope: str
    secret: str = field(repr=False)

    def proof(self) -> str:
        return digest([self.id, self.scope, self.secret, self.ledger.profile])


@dataclass(frozen=True)
class _Claim:
    """Only the winning transport receives this fresh settlement secret."""

    id: str
    secret: str = field(default_factory=uid, repr=False)

    def proof(self) -> str:
        return digest(["transport", self.id, self.secret])


def _cleanup(action: Callable[[], None]) -> None:
    # Lock contention can outlast a failed claim. Never reset the ledger or
    # recycle uncertain holds when the file remains unavailable.
    for pause in (0, 0.05, 0.2):
        if pause:
            sleep(pause)
        try:
            action()
            return
        except ProviderError as exc:
            if exc.code != "REQUEST_DENIED":
                return


async def cleanup(
    action: Callable[[], None], *, deadline: asyncio.Timeout | None = None
) -> None:
    """Allow normal cleanup to finish, without blocking a deadline on a file lock."""
    future = asyncio.get_running_loop().run_in_executor(None, _cleanup, action)
    future.add_done_callback(
        lambda done: None if done.cancelled() else done.exception()
    )
    if deadline is None or not deadline.expired():
        await asyncio.wait([future], timeout=0.025)


async def acquire[T](
    action: Callable[[Event], T],
    abort: Callable[[T], None],
    *,
    deadline: asyncio.Timeout | None = None,
) -> T:
    """Cover cancellation on either side of a worker's transaction commit."""
    stopped = Event()
    granted: T | None = None

    def run() -> T:
        nonlocal granted
        ticket = action(stopped)
        granted = ticket
        if stopped.is_set():
            _cleanup(lambda: abort(ticket))
        return ticket

    try:
        return await asyncio.to_thread(run)
    except asyncio.CancelledError:
        stopped.set()
        if granted is not None:
            await cleanup(lambda: abort(granted), deadline=deadline)
        raise


@dataclass(frozen=True, init=False)
class Ledger:
    path: Path
    _config: str = field(repr=False)

    def __init__(self, path: Path, profile: dict):
        object.__setattr__(self, "path", path)
        object.__setattr__(self, "_config", encode(profile))

    @property
    def profile(self) -> dict:
        # Do not retain, or publish a reference to, caller-owned nested mappings.
        return json.loads(self._config)

    @contextmanager
    def _open(self, *, create: bool = False):
        p = self.profile
        if p["ledger_hash"] != digest(str(self.path.absolute())):
            raise ProviderError("PROFILE_MISMATCH")
        with _transaction(self.path) as db:
            identity = digest(p)
            schema = dict(
                db.execute(
                    "SELECT name,type FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                )
            )
            if not schema and create:
                db.execute(
                    "CREATE TABLE settings (id INTEGER PRIMARY KEY, profile TEXT NOT NULL)"
                )
                db.execute("""CREATE TABLE reservations (
                    id TEXT PRIMARY KEY, scope TEXT NOT NULL, created_ns INTEGER NOT NULL,
                    wire_hash TEXT NOT NULL, reserved_usd TEXT NOT NULL,
                    actual_usd TEXT, state TEXT NOT NULL, body_sha256 TEXT NOT NULL,
                    proof TEXT NOT NULL, claimed INTEGER NOT NULL DEFAULT 0, sent_ns INTEGER)""")
                db.execute("INSERT INTO settings VALUES (1,?)", (identity,))
            elif schema != {"settings": "table", "reservations": "table"}:
                raise ProviderError("REQUEST_DENIED")
            if db.execute("SELECT id,profile FROM settings").fetchall() != [
                (1, identity)
            ]:
                raise ProviderError("PROFILE_MISMATCH")
            yield db

    def _window(self, db: sqlite3.Connection, now: int, *, current: str = "") -> None:
        check_price(self.profile, now)
        (recent,) = db.execute(
            """SELECT COUNT(*) FROM reservations WHERE id<>?
               AND (sent_ns>? OR (sent_ns IS NULL AND state='pending'))""",
            (current, now - 60_000_000_000),
        ).fetchone()
        if recent >= self.profile["requests_per_minute"]:
            raise ProviderError("RATE_LIMIT")

    def reserve(
        self, scope: str, wire: str, body_sha256: str, cancelled: Event | None = None
    ) -> Permit:
        """Commit before connecting. Abandoned requests keep their full hold."""
        p = self.profile
        ceiling = Decimal(p["max_request_usd"])
        with self._open(create=True) as db, localcontext() as ctx:
            ctx.prec = 64
            suite = task = Decimal(0)
            for owner, cap, actual, state, claimed, sent in db.execute(
                "SELECT scope,reserved_usd,actual_usd,state,claimed,sent_ns FROM reservations"
            ):
                if (
                    cap != p["max_request_usd"]
                    or claimed not in (0, 1, 2)
                    or sent is not None
                    and (not claimed or type(sent) is not int)
                    or not (
                        state == "pending"
                        and actual is None
                        or state == "unknown"
                        and actual is None
                        and sent is not None
                        or state == "billed"
                        and actual is not None
                        and sent is not None
                        and Decimal(actual) > 0
                        or state == "unsent"
                        and actual == "0"
                        and sent is None
                    )
                ):
                    raise ProviderError("REQUEST_DENIED")
                used = Decimal(actual if actual is not None else cap)
                if not 0 <= used <= ceiling:
                    raise ProviderError("BUDGET_EXHAUSTED")
                suite += used
                if owner == scope:
                    task += used
            if task + ceiling > Decimal(p["max_paid_usd"]) or suite + ceiling > Decimal(
                p["suite_max_paid_usd"]
            ):
                raise ProviderError("BUDGET_EXHAUSTED")
            now = time.time_ns()
            self._window(db, now)
            if cancelled is not None and cancelled.is_set():
                raise ProviderError("REQUEST_DENIED")
            token = Permit(self, uid(), scope, uid())
            db.execute(
                """INSERT INTO reservations
                    (id,scope,created_ns,wire_hash,reserved_usd,state,body_sha256,proof)
                    VALUES (?,?,?,?,?,'pending',?,?)""",
                (
                    token.id,
                    scope,
                    now,
                    wire,
                    p["max_request_usd"],
                    body_sha256,
                    token.proof(),
                ),
            )
            return token

    def claim(
        self,
        token: Permit,
        profile: dict,
        scope: str,
        wire: str,
        body_sha256: str,
        cancelled: Event | None = None,
    ) -> _Claim:
        """Atomically transfer sole authorization from the applicant to the sender."""
        if (
            type(token) is not Permit
            or token.ledger is not self
            or token.scope != scope
            or self._config != encode(profile)
        ):
            raise ProviderError("REQUEST_DENIED")
        owner = _Claim(token.id)
        with self._open() as db:
            if cancelled is not None and cancelled.is_set():
                raise ProviderError("REQUEST_DENIED")
            changed = db.execute(
                """UPDATE reservations SET claimed=1,proof=?
                   WHERE id=? AND proof=? AND scope=? AND wire_hash=? AND body_sha256=?
                   AND state='pending' AND claimed=0 AND sent_ns IS NULL""",
                (owner.proof(), token.id, token.proof(), scope, wire, body_sha256),
            )
            if changed.rowcount != 1:
                raise ProviderError("REQUEST_DENIED")
        return owner

    def dispatch(self, owner: _Claim) -> None:
        """Verify once before handoff. A pending request still occupies a rate slot."""
        if type(owner) is not _Claim:
            raise ProviderError("REQUEST_DENIED")
        with self._open() as db:
            changed = db.execute(
                """UPDATE reservations SET claimed=2 WHERE id=? AND proof=?
                   AND state='pending' AND claimed=1 AND sent_ns IS NULL""",
                (owner.id, owner.proof()),
            )
            if changed.rowcount != 1:
                raise ProviderError("REQUEST_DENIED")
            self._window(db, time.time_ns(), current=owner.id)

    def sent(self, owner: _Claim) -> None:
        """Use the HTTP body completion time or later, never pre-handoff time."""
        if type(owner) is not _Claim:
            raise ProviderError("REQUEST_DENIED")
        with self._open() as db:
            changed = db.execute(
                """UPDATE reservations SET sent_ns=? WHERE id=? AND proof=?
                   AND state='pending' AND claimed=2 AND sent_ns IS NULL""",
                (time.time_ns(), owner.id, owner.proof()),
            )
            if changed.rowcount != 1:
                raise ProviderError("REQUEST_DENIED")

    def settle(
        self, owner: _Claim, cost: str | None, *, handed_off: bool = True
    ) -> None:
        if type(owner) is not _Claim or type(handed_off) is not bool:
            raise ProviderError("REQUEST_DENIED")
        with self._open() as db:
            row = db.execute(
                """SELECT claimed,sent_ns FROM reservations
                   WHERE id=? AND proof=? AND state='pending' AND claimed IN (1,2)""",
                (owner.id, owner.proof()),
            ).fetchone()
            if not row:
                raise ProviderError("REQUEST_DENIED")
            stage, sent = row
            if not handed_off:
                if sent is not None or cost is not None:
                    raise ProviderError("REQUEST_DENIED")
                state, cost = "unsent", "0"
            else:
                if stage != 2:
                    raise ProviderError("REQUEST_DENIED")
                if sent is None:
                    # Handoff began but the connection failed before completion.
                    sent = time.time_ns()
                if cost is None:
                    state = "unknown"
                elif Decimal(cost) > 0:
                    state = "billed"
                else:
                    raise ProviderError("REQUEST_DENIED")
            db.execute(
                "UPDATE reservations SET state=?,actual_usd=?,sent_ns=? WHERE id=?",
                (state, cost, sent, owner.id),
            )

    def cancel(self, token: Permit) -> None:
        """An applicant can withdraw only a reservation that nobody has claimed."""
        if type(token) is not Permit or token.ledger is not self:
            raise ProviderError("REQUEST_DENIED")
        self._release(token.id, token.proof(), 0)

    def abandon(self, owner: _Claim) -> None:
        if type(owner) is not _Claim:
            raise ProviderError("REQUEST_DENIED")
        self._release(owner.id, owner.proof(), 1)

    def _release(self, identity: str, proof: str, stage: int) -> None:
        with self._open() as db:
            db.execute(
                """UPDATE reservations SET state='unsent',actual_usd='0'
                   WHERE id=? AND proof=? AND claimed=? AND state='pending' AND sent_ns IS NULL""",
                (identity, proof, stage),
            )
