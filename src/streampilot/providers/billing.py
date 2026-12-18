"""Exact USD arithmetic and a process-shared, crash-conservative reservation ledger."""

import re
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from decimal import Decimal, localcontext
from pathlib import Path
from threading import Event

from streampilot.core.journal import digest, uid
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


@dataclass(frozen=True)
class Ledger:
    path: Path
    profile: dict

    def reserve(self, scope: str, wire: str, cancelled: Event | None = None) -> str:
        """Commit before sending. Concurrent and abandoned requests keep their full hold."""
        p = self.profile
        ceiling = Decimal(p["max_request_usd"])
        with _transaction(self.path) as db, localcontext() as ctx:
            ctx.prec = 64
            identity = digest(p)
            # Initialize only an empty file. Never silently repair a broken
            # ledger by replacing its history or repurposing another database.
            schema = dict(
                db.execute(
                    "SELECT name,type FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                )
            )
            if not schema:
                db.execute(
                    "CREATE TABLE settings (id INTEGER PRIMARY KEY, profile TEXT NOT NULL)"
                )
                db.execute("""CREATE TABLE reservations (
                    id TEXT PRIMARY KEY, scope TEXT NOT NULL, created_ns INTEGER NOT NULL,
                    wire_hash TEXT NOT NULL, reserved_usd TEXT NOT NULL,
                    actual_usd TEXT, state TEXT NOT NULL)""")
                db.execute("INSERT INTO settings VALUES (1,?)", (identity,))
            elif schema != {"settings": "table", "reservations": "table"}:
                raise ProviderError("REQUEST_DENIED")
            if db.execute("SELECT id,profile FROM settings").fetchall() != [
                (1, identity)
            ]:
                raise ProviderError("PROFILE_MISMATCH")
            now = time.time_ns()
            recent = 0
            suite = task = Decimal(0)
            for owner, at, cap, actual, state in db.execute(
                "SELECT scope,created_ns,reserved_usd,actual_usd,state FROM reservations"
            ):
                if (
                    type(at) is not int
                    or cap != p["max_request_usd"]
                    or not (
                        state in ("pending", "unknown")
                        and actual is None
                        or state == "billed"
                        and actual is not None
                        or state == "unsent"
                        and actual == "0"
                    )
                ):
                    raise ProviderError("REQUEST_DENIED")
                used = Decimal(actual if actual is not None else cap)
                if not 0 <= used <= ceiling:
                    raise ProviderError("BUDGET_EXHAUSTED")
                suite += used
                if owner == scope:
                    task += used
                if at > now - 60_000_000_000:
                    recent += 1
            if task + ceiling > Decimal(p["max_paid_usd"]) or suite + ceiling > Decimal(
                p["suite_max_paid_usd"]
            ):
                raise ProviderError("BUDGET_EXHAUSTED")
            if recent >= p["requests_per_minute"]:
                raise ProviderError("RATE_LIMIT")
            if cancelled is not None and cancelled.is_set():
                raise ProviderError("REQUEST_DENIED")
            receipt = uid()
            db.execute(
                "INSERT INTO reservations VALUES (?,?,?,?,?,NULL,'pending')",
                (receipt, scope, now, wire, p["max_request_usd"]),
            )
            return receipt

    def settle(self, receipt: str, sent: bool, cost: str | None) -> None:
        state = "unsent" if not sent else "unknown" if cost is None else "billed"
        with _transaction(self.path) as db:
            changed = db.execute(
                "UPDATE reservations SET state=?,actual_usd=? WHERE id=? AND state='pending'",
                (state, cost, receipt),
            )
            if changed.rowcount != 1:
                raise ProviderError("REQUEST_DENIED")
