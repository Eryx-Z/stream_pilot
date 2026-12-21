"""Public instructions for the synthetic inbox, independent of the scoring ledger."""

import random

# Each row is an explicit public instruction, never a reference trace.
TASKS = {
    "solo": [("sp51", "A", "Draft ready", None)],
    "parallel": [("sp52", "B", "Room 4", None), ("sp53", "C", "Gate 6", None)],
    "chain": [("sp54", "D", "Open", None), ("sp55", "E", "Proceed", "sp54")],
    "mixed": [
        ("sp56", "F", "Shift 2", None),
        ("sp57", "G", "Confirmed", "sp56"),
        ("sp58", "H", "Route 5", None),
    ],
}

_HEADER = """Work in a simulated inbox. Respond with one JSON object per step.
Use {"id":"task_id","func_name":"send_message","params":{"receiver_id":"recipient","message":"exact text"}}."""
_TIMED = """Each instruction authorizes exactly one message. Calls take one step to execute.
A pending call is already submitted. Another independent call releases its receipt.
To collect a pending receipt without sending, use {"content":"WAIT"}."""
_UNTIMED = "Each instruction authorizes exactly one message. A pending call is already submitted."
_FINISH = 'Reply {"content":"ALL COMPLETED"} only after all requested sends have successful receipts.'
_ACTION = "When a send can proceed, output one send_message call now, using its instruction id."
_CATALOG = """The only tool you can invoke.
[{"name":"send_message"}]"""
SYSTEM = f"{_HEADER}\n{_TIMED}\n{_FINISH}\n{_CATALOG}"


def system_prompt(protocol, arm):
    if protocol == "v1":
        return SYSTEM
    contract = _UNTIMED if arm == "E2-D" else _TIMED
    return f"{_HEADER}\n{contract}\n{_FINISH}\n{_ACTION}\n{_CATALOG}"


def development():
    return {
        name: [
            {"id": task, "receiver_id": target, "message": body, "after": after}
            for task, target, body, after in rows
        ]
        for name, rows in TASKS.items()
    }


# Zero-based prerequisite indices. Presentation order is independent of ID order.
_SHAPES = {
    "parallel": (None, None, None),
    "chain": (None, 0, 1),
    "mixed": (None, 0, None),
    "fork": (None, 0, 0, None),
    "crossed": (None, 0, None, 2),
}

# The four instruction families and their message pools are reserved together.
# The development instruction renderer is never used for these tasks.
_FAMILIES = {
    "brief": (
        'Notify "{target}" with the exact text "{body}".',
        "First require a successful receipt for {after}. ",
        (
            ("Map printed", "Hall reserved", "Badges issued"),
            ("Cases packed", "Van loaded", "Dock clear"),
            ("Sound checked", "Stage ready", "Seats numbered"),
            ("Train arrived", "Platform clear", "Transfer open", "Taxi booked"),
            ("Proof approved", "Press running", "Plates checked", "Ink stocked"),
        ),
    ),
    "ticket": (
        'Deliver a message. Recipient ID = "{target}". Text = "{body}".',
        "Prerequisite = confirmed success of {after}. ",
        (
            ("Box sealed", "Ramp open", "Forms signed"),
            ("Studio unlocked", "Lights tested", "Doors open"),
            ("File uploaded", "Index rebuilt", "Lunch delivered"),
            ("Garden cleared", "Seeds planted", "Fence painted", "Keys collected"),
            ("Kit inspected", "Bike released", "Ride arranged", "Slot booked"),
        ),
    ),
    "note": (
        'Please message "{target}" saying exactly "{body}".',
        " This must follow the success receipt for {after}.",
        (
            ("Lift fixed", "Desk staffed", "Cards sorted"),
            ("Draft reviewed", "Copy approved", "Edition shipped"),
            ("Port cleared", "Boat departed", "Linen changed"),
            ("Room cleaned", "Blinds fitted", "Beds made", "Water ordered"),
            ("Order paid", "Parcel collected", "Tent raised", "Camp opened"),
        ),
    ),
    "queue": (
        'For receiver_id "{target}", post the message "{body}".',
        " Release condition: {after} has returned success.",
        (
            ("Bus parked", "Cables stored", "Charts filed"),
            ("Sample labeled", "Record updated", "Archive closed"),
            ("Route marked", "Walk started", "Guides briefed"),
            ("Load tested", "Fan connected", "Pump started", "Report filed"),
            ("Bread cooled", "Loaf sliced", "Table set", "Tea served"),
        ),
    ),
}


def holdout():
    """Build the same public cases under either prompt and any run-order seed."""
    rng = random.Random(83174)
    ids = iter(rng.sample(range(100, 1000), 68))
    targets = iter(rng.sample(range(100, 1000), 68))
    tasks, strata = {}, {}
    for i, (family, (main, condition, pools)) in enumerate(_FAMILIES.items()):
        for j, ((shape, deps), bodies) in enumerate(
            zip(_SHAPES.items(), pools, strict=True)
        ):
            name = f"{shape}-{family}"
            steps = []
            for dep, body in zip(deps, bodies, strict=True):
                key = f"mx{next(ids)}"
                target = f"box{next(targets)}"
                after = steps[dep]["id"] if dep is not None else None
                prompt = main.format(target=target, body=body)
                if after:
                    clause = condition.format(after=after)
                    prompt = clause + prompt if i < 2 else prompt + clause
                steps.append(
                    {
                        "id": key,
                        "receiver_id": target,
                        "message": body,
                        "after": after,
                        "question": prompt,
                    }
                )
            # Each graph has forward, reverse and two rotated presentations.
            variant = (i + j) % 4
            if variant == 1:
                steps.reverse()
            elif variant >= 2:
                offset = variant - 1
                steps = steps[offset:] + steps[:offset]
            tasks[name] = steps
            strata[name] = {"shape": shape, "template": family}
    return tasks, strata
