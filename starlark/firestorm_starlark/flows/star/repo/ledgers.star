"""Readers and merge rules for repository ledgers. Pure Starlark: no effects, nothing to log.

A reader turns a ledger file's content, as read at one commit, into its rows: a list with one
key per occurrence. A key is a string, or a value the host writes as sorted-key JSON.
"""

def _rows(text):
    headers, entries = [], {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            headers.append(line)
            continue
        count, _, key = line.partition(" ")
        if (not key or key[0] in " \t" or not count.isdigit() or count.startswith("0") or
            len(count) > 9 or key in entries):
            return None
        entries[key] = int(count)
    return struct(headers = headers, entries = entries)

def merge_sinbin(base, left, right):
    """Merge two tighten-only edits of a REMOVE-ONLY sinbin ledger, or None when only judgment can.

    Both sides must keep the base's comments and may only lower or drop counts. Each surviving
    key keeps the lower count, in the base's order.
    """
    original, a, b = _rows(base), _rows(left), _rows(right)
    if original == None or a == None or b == None:
        return None
    if original.headers != a.headers or original.headers != b.headers:
        return None
    if not [line for line in original.headers if "REMOVE-ONLY" in line]:
        return None
    for side in (a, b):
        for key, count in side.entries.items():
            if count > original.entries.get(key, 0):
                return None
    rows = []
    for key in original.entries:
        count = min(a.entries.get(key, 0), b.entries.get(key, 0))
        if count:
            rows.append("%d %s" % (count, key))
    return "\n".join(original.headers + rows) + "\n"

def sinbin(text, strip_source = True):
    """A sinbin ledger's rows: each key repeated by its count. With `strip_source`, the key loses
    its leading `<producer file> :: ` segment, leaving what the producer names."""
    rows = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        count, _, key = line.partition(" ")
        if strip_source and " :: " in key:
            key = key.split(" :: ", 1)[1]
        rows.extend([key] * int(count))
    return rows

def lines(text):
    """One row per line that is neither blank nor a comment."""
    return [line.strip() for line in text.splitlines() if line.strip() and not line.strip().startswith("#")]

def table(content, array, fields, separator = " :: "):
    """One row per entry of the array of tables `array` (TOML `[[array]]`, or a JSON list), keyed
    by `fields` joined with `separator`."""
    return [separator.join([str(entry[field]) for field in fields]) for entry in content.get(array, [])]

def entries(content, path, where = None, key = "name"):
    """One row per entry of the mapping at the dotted `path`. `where` keeps entries whose fields
    equal the given values. `key` is "name" for the entry's name, or "pair" for [name, entry]."""
    mapping = content
    for part in path.split("."):
        mapping = mapping[part]
    rows = []
    for name, entry in mapping.items():
        if where and any([entry.get(field) != value for field, value in where.items()]):
            continue
        rows.append(name if key == "name" else [name, entry])
    return rows
