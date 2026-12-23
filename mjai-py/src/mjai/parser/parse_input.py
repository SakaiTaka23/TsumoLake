import json

from pydantic import TypeAdapter

from ..types.events import Event

_adapter: TypeAdapter[Event] = TypeAdapter(Event)


def parse_mjson_lines(text: str) -> list[Event]:
    events: list[Event] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        data = json.loads(line)
        events.append(_adapter.validate_python(data))
    return events
