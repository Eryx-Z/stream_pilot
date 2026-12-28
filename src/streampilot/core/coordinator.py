"""One application-authorized write per run, with durable reconciliation."""

import json
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Self

from streampilot.execution.contracts import Contract, trusted_contracts
from streampilot.execution.operations import Readback

from . import actions, conflicts, control, effects
from .journal import Journal, encode


class Coordinator:
    def __init__(
        self,
        root: Path,
        *,
        contracts: Iterable[Contract] = (),
        clock: Callable[[], int] = time.monotonic_ns,
        clock_id: str | None = None,
        checkpoint: Callable[[str], None] | None = None,
    ):
        """Trust these additional receipt contracts for this instance, including recovery."""
        self._j = Journal(
            Path(root),
            clock,
            clock_id,
            checkpoint,
            control.recover,
            trusted_contracts(contracts),
        )

    def close(self) -> None:
        self._j.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def register_write(self, request: dict, prepare: Callable[[str], dict]) -> str:
        """Seal the first approval and preserve its precondition on replay."""
        return control.register(self._j, request, prepare)

    def submit(self, run_id: str, command: dict) -> dict:
        return control.submit(self._j, run_id, command)

    def events(self, run_id: str, after_seq: int = 0) -> list[dict]:
        return self._j.events(run_id, after_seq)

    def run_ids(self) -> list[str]:
        """Include legacy runs so a caller can locate pending writes."""
        with self._j.gate() as j:
            return [
                row[0] for row in j.db.execute("SELECT run_id FROM runs ORDER BY rowid")
            ]

    def snapshot(self, run_id: str) -> dict:
        with self._j.gate() as j:
            run = j.run(run_id)
            row = j.db.execute(
                "SELECT operation FROM write_authorizations WHERE run_id=?", (run_id,)
            ).fetchone()
            operations = effects.operations(j, run)
            return {
                "run_id": run_id,
                "status": run["status"],
                "epoch": run["epoch"],
                "seq": run["seq"],
                "dispatch_frozen": not row or not actions.active(j, run),
                "authorization": json.loads(row[0]) if row else None,
                "conflicts": conflicts.pending(j, run),
                "operations": operations,
                "pending_writes": effects.pending(operations),
            }

    def has_pending_writes(self) -> bool:
        """The final dispatch check also enforces this fence under the serial gate."""
        with self._j.gate() as j:
            return effects.any_pending(j)

    def claim_write(self, run_id: str, *, ttl_ns: int) -> dict:
        """Bind a fresh dedicated write run to a single session, with no retry."""
        if type(ttl_ns) is not int or ttl_ns <= 0:
            raise ValueError("positive write lifetime required")
        deadline = self._j.clock() + ttl_ns
        with self._j.edit(run_id) as (j, run):
            return actions.claim_write(j, run, deadline)

    def write_confirmed(self, permit: dict, attempt_id: str) -> bool:
        """Require an applied operation from this exact attempt and active epoch."""
        with self._j.gate() as j:
            run = j.run(permit["run_id"])
            return (
                actions.active(j, run)
                and j.db.execute(
                    """SELECT 1 FROM operations JOIN write_authorizations USING(run_id)
                   WHERE run_id=? AND permit=? AND attempt_id=? AND confirmed_epoch=?
                   AND state='APPLIED' AND confirmed_commit IS NOT NULL""",
                    (run["run_id"], encode(permit), attempt_id, run["epoch"]),
                ).fetchone()
                is not None
            )

    def dispatch(self, permit: dict, handoff: Callable[[dict], object]) -> dict:
        return actions.dispatch(self._j, permit, handoff)

    def reconcile(
        self,
        run_id: str,
        operation_id: str,
        service: Readback,
        *,
        signal_id: str | None = None,
        recovery_attempt_id: str | None = None,
    ) -> dict:
        """Check delivery. Explicit recovery only reads the named pending attempt."""
        return effects.reconcile(
            self._j,
            run_id,
            operation_id,
            service,
            signal_id=signal_id,
            recovery_attempt_id=recovery_attempt_id,
        )

    async def reconcile_async(
        self,
        run_id: str,
        operation_id: str,
        service: Readback,
        *,
        signal_id: str | None = None,
        recovery_attempt_id: str | None = None,
    ) -> dict:
        """As reconcile, with service reads off the event loop."""
        return await effects.reconcile_async(
            self._j,
            run_id,
            operation_id,
            service,
            signal_id=signal_id,
            recovery_attempt_id=recovery_attempt_id,
        )
