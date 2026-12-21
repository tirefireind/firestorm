"""Exercise the public findings namespace with Starlark-owned policy slots."""

load("@firestorm//defs:findings.star", "default_scorer", "findings")


def recon(current, prior, similarities = None, round_number = None, unchanged = None):
    return findings.reconcile_prior(current, prior, similarities, round_number = round_number, unchanged_lines = unchanged)


def recon_embeddings(current, prior, embeddings, similarities = None):
    return findings.reconcile_prior(current, prior, similarities, embeddings = embeddings)


def _strict(composite, ctx):
    return struct(
        scorer_id = "strict",
        score = 0.9,
        policy_severity = "P1",
        blocking = ctx["block"],
        factors = {"configured": True},
        rationale = "Selected by the repository's policy.",
    )


def _invalid(composite, ctx):
    return struct(scorer_id = "invalid", score = 2, policy_severity = "P1", blocking = True, factors = {}, rationale = "Invalid score.")


def score(composites, mode):
    if mode == "strict":
        return findings.score_composites(composites, {"block": True}, scorer = _strict, shadow_scorers = [default_scorer])
    if mode == "duplicate":
        return findings.score_composites(composites, {"block": True}, shadow_scorers = [_strict, _strict])
    if mode == "invalid":
        return findings.score_composites(composites, {}, scorer = _invalid)
    return findings.score_composites(composites, {"block": True}, shadow_scorers = [_strict])
