"""JSON checked in a time its size bounds, whoever wrote it: the items of a
kind (depot.kinds) and the bodies of the web app's requests.

    bounded(value)   why value is refused before any schema reads it: nested
                     deeper than DEPTH, or a list or an object of more than
                     ENTRIES entries; None when it is within both
    Validator        the JSON Schema validator (Draft 2020-12), whose
                     uniqueItems compares items by their JSON text, so a list
                     takes a time in proportion to its size

A regular expression or an alternative of a schema may still take long on a
value made for that. So the web app runs every check in a process that it
stops at a time limit, and the depot runs none while it holds the write lock.
"""

import json

from jsonschema import Draft202012Validator, ValidationError, validators

DEPTH = 100  # lists and objects one inside the other
ENTRIES = 1_000_000  # entries of one list or one object


def bounded(value) -> str | None:
    level, depth = [value], 0
    while level := [one for one in level if isinstance(one, (list, dict))]:
        depth += 1
        if depth > DEPTH:
            return f"it holds more than {DEPTH} lists and objects one inside the other"
        if any(len(one) > ENTRIES for one in level):
            return f"it holds a list or an object of more than {ENTRIES:,} entries"
        level = [inner for one in level for inner in (one.values() if isinstance(one, dict) else one)]
    return None


def _compared(value):
    """value with every number that is whole written as an integer: JSON Schema says that 1.0 is 1."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, list):
        return [_compared(one) for one in value]
    if isinstance(value, dict):
        return {name: _compared(one) for name, one in value.items()}
    return value


def _unique(validator, wanted, instance, schema):
    if not wanted or not isinstance(instance, list):
        return
    seen = set()
    for at, one in enumerate(instance):
        text = json.dumps(_compared(one), sort_keys=True)  # a text, whose hash nobody outside this process can aim at
        if text in seen:
            yield ValidationError(f"the item {at} is in the list already")
            return
        seen.add(text)


Validator = validators.extend(Draft202012Validator, {"uniqueItems": _unique})
