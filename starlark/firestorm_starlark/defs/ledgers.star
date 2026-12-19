"""Readers for repository ledgers. Pure Starlark: no effects, nothing to log.

A reader turns a ledger file's content, as read at one commit, into its rows: a list with one
key per occurrence. A key is a string, or a value the host writes as sorted-key JSON.
"""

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
