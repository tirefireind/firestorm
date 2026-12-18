"""An alternate panel policy for replaying the same inputs without a forge post."""

load("//projects/firestorm/defs:review.star", "fold_reports", "select_novelty", "select_reviewers")


def record_only(ctx):
    change = select_novelty(ctx.event)
    profiles = select_reviewers(ctx.attr.workflow_options.reviewers, change["novelty"])
    futures = [
        ctx.actions.spawn_actor(
            profile.name, profile.actor, deadline = duration.hours(2),
            inputs = {"patch": change["patch"], "novelty": change["novelty"], "instructions": profile.instructions},
        )
        for profile in profiles
    ]
    reports = ctx.actions.await_all(futures)
    ctx.item.post(fold_reports(profiles, reports, change), publish = False, max_body_chars = 59000)
