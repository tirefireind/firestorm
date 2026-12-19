load("//projects/firestorm/starlark/testing:tests/helper.star", "record_with_number")
load("@firestorm//defs:review.star", "review_key")

DEFAULTS = {"number": 41}

def next_review_key(pr):
    return review_key(record_with_number(pr.number + 1, pr.head))
