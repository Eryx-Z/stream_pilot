"""Build offline events for the Responses wire protocol."""


def call(key="a", **fields):
    return {
        "type": "function_call",
        "id": "fc_" + key,
        "call_id": key,
        "name": "lookup",
        "arguments": '{"key":"Ω"}',
    } | fields


def message(*chunks, **fields):
    return {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": chunk} for chunk in chunks],
    } | fields


def done(item, index=0):
    return {"type": "response.output_item.done", "output_index": index, "item": item}


def completed(*items, **fields):
    return {
        "type": "response.completed",
        "response": {"status": "completed", "output": list(items)} | fields,
    }
