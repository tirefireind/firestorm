def review_key(pr):
    return "%d@%s" % (pr.number, pr.head)

def review_supersedes(pr):
    return str(pr.number)
