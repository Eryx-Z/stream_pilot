"""Shared upstream delay-one clock for controlled experiments only."""

import json


class Clock:
    """One outstanding call. A normal submission also releases its predecessor."""

    def __init__(self, pool, tagged):
        from executerProcess import executerProcess

        self.process = executerProcess(1, 1)
        self.pool = pool
        self.tagged = tagged
        self.pending = None
        self.sent = []

    def tick(self, sent=None):
        from constants.baseClass import ToolResponseStatus

        old = self.pending
        feedback = []
        if sent is None:
            if old is None:
                raise ValueError("no pending call")
            (completed,) = self.process.graph_collector.update_tasks().nodes
            self.pending = None
        else:
            results = self.process.process_ExecuteFunc(sent).responses
            if (
                len(results) != 1 + int(old is not None)
                or results[-1].status != ToolResponseStatus.WAIT
            ):
                raise ValueError("unexpected simulator delay")
            completed = results[0] if old else None
            self.sent.append(sent)
            self.pending = sent
            if self.tagged:
                feedback.append(
                    {
                        "role": "tool",
                        "call_id": len(self.sent),
                        "task": sent.id,
                        "function name": sent.func,
                        "status": "pending",
                    }
                )
            else:
                feedback.append(
                    {
                        "role": "tool",
                        "content": '{"wait": "The current function is being executed."}',
                    }
                )
        if old is not None:
            if (completed.id_mark, completed.func_mark) != (old.id_mark, old.func_mark):
                raise ValueError("receipt mismatch")
            response = self.pool.execute_func(old.id, [old.func])
            result = {
                "role": "tool",
                "id": old.id,
                "function name": old.func,
                "response": str(response[0]) if response else "",
            }
            if self.tagged:
                result["call_id"] = len(self.sent) - int(sent is not None)
            feedback.append(result)
        return ",".join(json.dumps(f, ensure_ascii=False) for f in feedback)
