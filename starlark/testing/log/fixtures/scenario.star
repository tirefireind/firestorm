def key(item):
    return str(item.number)

def scenario(ctx):
    subject = ctx.event["subject"]
    inspect = ctx.actions.spawn_actor(
        "inspect",
        ctx.attr.actor,
        inputs = {"subject": subject},
        deadline = duration.minutes(2),
    )
    metadata = ctx.actions.spawn_actor(
        "metadata",
        ctx.attr.actor,
        inputs = {"subject": subject},
        deadline = duration.minutes(1),
    )
    evidence, details = ctx.actions.await_all([inspect, metadata])
    if not ctx.event.get("verify") or ctx.event["now"] < 105:
        ctx.actions.done({"checked": False})
        return

    check = ctx.actions.spawn_actor(
        "verify",
        ctx.attr.actor,
        inputs = {
            "subject": evidence["result"],
            "tag": details["result"],
            "fixture": ctx.resources.fixture,
        },
        deadline = duration.minutes(3),
    )
    [answer] = ctx.actions.await_all([check])
    ctx.item.post(
        {"checked": answer["result"], "at": ctx.event["now"]},
        publish = ctx.event.get("publish", False),
    )
