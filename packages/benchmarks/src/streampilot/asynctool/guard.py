"""Write effects, receipt errors and duplicate submissions in AsyncTool."""

import json

# Repeating an event can create an additional record even after unrelated
# changes. Unknown tools and lookups are not classified by their name prefix.
_EVENTS = {
    "add_contact",
    "book_flight",
    "comment",
    "contact_customer_support",
    "create_ticket",
    "fillFuelTank",
    "fund_account",
    "make_transaction",
    "mention",
    "place_order",
    "post_tweet",
    "purchase_insurance",
    "register_credit_card",
    "send_message",
}


def failed(response: str) -> bool:
    """Only an explicit failure permits retrying a possibly committed event."""
    try:
        value = json.loads(response)
    except ValueError:
        return response.lstrip().startswith("Error during execution:")
    if not isinstance(value, dict):
        return False
    return bool(value.get("error")) or any(
        (key == "success" or key == "status" or key.endswith("_status"))
        and (status is False or str(status).lower() in {"failed", "rejected", "error"})
        for key, status in value.items()
    )


# A changed setting, a reverse operation, or a change of working directory
# can make a previously seen action necessary again.
_STATE = (
    {"setHeadlights"},
    {"adjustClimateControl"},
    {"set_navigation"},
    {"setCruiseControl"},
    {"startEngine"},
    {"activateParkingBrake"},
    {"pressBrakePedal", "releaseBrakePedal"},
    {"follow_user", "unfollow_user"},
    {"retweet"},
    {"set_budget_limit"},
    {"cancel_order"},
    {"cancel_booking"},
    {"delete_message"},
    {"edit_ticket", "close_ticket", "resolve_ticket"},
    {"add_to_watchlist", "remove_stock_from_watchlist"},
    {"cd", "echo", "touch", "mkdir", "cp", "mv", "rm", "rmdir"},
)
_SETTING = {name: group for group in _STATE for name in group if name != "cd"}


def duplicate(action: dict, history: list[dict]) -> bool:
    name = action["func_name"]
    if name in _EVENTS:
        return action in history
    if name == "echo" and not action["params"].get("file_name"):
        return False
    if name in _SETTING:
        for previous in reversed(history):
            if previous["func_name"] in _SETTING[name]:
                return previous == action
    return False
