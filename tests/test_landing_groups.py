"""The landing group model is persisted host state, independent of review and delivery."""

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

import pytest

from firestorm.landing_groups import LandingGroup, LandingGroups, LandingTarget
from firestorm.plugins.forgejo import PullRequest, parse_pull
from firestorm.store import Store

FORGE = "https://git.example.org"
REPO = "owner/repo"
REF = "owner/integration"
TARGET = LandingTarget(FORGE, REPO, REF)


def pull(number: int, *, repo: str = REPO, ref: str = REF) -> PullRequest:
    # PR numbers are allocated by the base repository even for a PR from a fork.
    return parse_pull({"number": number, "base": {"repo": {"full_name": repo}, "ref": ref}})


@pytest.fixture
def groups(tmp_path: Path) -> Iterator[LandingGroups]:
    store = Store(tmp_path / "web.sqlite3")
    try:
        yield store.landing_groups
    finally:
        store.db.close()


def test_explicit_group_assembles_then_seals(groups: LandingGroups) -> None:
    group = groups.create(TARGET)
    assert (group.target, group.members, group.state, group.land_when_ready, group.sealed_at) == (
        TARGET,
        (),
        "assembling",
        False,
        None,
    )
    with pytest.raises(ValueError, match="empty"):
        groups.seal(group.id)
    assert groups.get(group.id) == group

    assert groups.add_member(group.id, forge=FORGE, pull=pull(3)).members == (3,)
    assert groups.add_member(group.id, forge=FORGE, pull=pull(1)).members == (1, 3)
    assert groups.add_member(group.id, forge=FORGE, pull=pull(3)).members == (1, 3)
    assert groups.remove_member(group.id, 3).members == (1,)
    assert groups.for_pull(forge=FORGE, repo=REPO, pr_number=3) is None
    assert groups.add_member(group.id, forge=FORGE, pull=pull(2)).members == (1, 2)

    enabled = groups.set_land_when_ready(group.id, True)
    assert enabled.state == "assembling"
    assert enabled.land_when_ready
    sealed = groups.seal(group.id)
    assert sealed.state == "sealed"
    assert sealed.sealed_at is not None
    assert sealed.members == (1, 2)
    assert groups.seal(group.id) == sealed
    with pytest.raises(ValueError, match="sealed"):
        groups.add_member(group.id, forge=FORGE, pull=pull(3))
    with pytest.raises(ValueError, match="sealed"):
        groups.remove_member(group.id, 1)
    assert groups.get(group.id) == sealed
    assert groups.set_land_when_ready(group.id, False) == replace(sealed, land_when_ready=False)


def test_singleton_default_is_durable_idempotent_and_does_not_override_explicit_membership(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    first = Store(path)
    try:
        groups = first.landing_groups
        assert groups.for_pull(forge=FORGE, repo=REPO, pr_number=4) is None
        singleton = groups.ensure_singleton(forge=FORGE, pull=pull(4))
        assert (singleton.target, singleton.state, singleton.members, singleton.land_when_ready) == (
            TARGET,
            "sealed",
            (4,),
            True,
        )
        assert singleton.sealed_at is not None
        paused = groups.set_land_when_ready(singleton.id, False)
        explicit = groups.create(TARGET)
        explicit = groups.add_member(explicit.id, forge=FORGE, pull=pull(5))
    finally:
        first.db.close()

    reopened = Store(path, migrate=False)
    try:
        groups = reopened.landing_groups
        assert groups.for_pull(forge=FORGE, repo=REPO, pr_number=4) == paused
        assert groups.ensure_singleton(forge=FORGE + "/", pull=pull(4)) == paused
        assert groups.ensure_singleton(forge=FORGE, pull=pull(5)) == explicit
        with pytest.raises(ValueError, match="does not match"):
            groups.ensure_singleton(forge=FORGE, pull=pull(4, ref="other/branch"))
        assert groups.get(singleton.id) == paused
    finally:
        reopened.db.close()


def test_member_identity_is_forge_and_base_repo_scoped_but_target_must_match(groups: LandingGroups) -> None:
    group = groups.create(TARGET)
    member = replace(pull(7), head_repo="contributor/fork")
    claimed = groups.add_member(group.id, forge=FORGE, pull=member)
    other = groups.create(TARGET)
    with pytest.raises(ValueError, match="already belongs"):
        groups.add_member(other.id, forge=FORGE, pull=member)

    other_forge = "https://another.example.org"
    other_repo = "owner/other"
    for forge, mismatched in [(other_forge, member), (FORGE, pull(7, repo=other_repo)), (FORGE, pull(7, ref="trunk"))]:
        with pytest.raises(ValueError, match="does not match"):
            groups.add_member(other.id, forge=forge, pull=mismatched)
    assert groups.get(other.id) == other
    assert groups.for_pull(forge=FORGE, repo=REPO, pr_number=7) == claimed
    assert groups.ensure_singleton(forge=other_forge, pull=member).id != group.id
    assert groups.ensure_singleton(forge=FORGE, pull=pull(7, repo=other_repo)).id != group.id
    groups.remove_member(group.id, 7)
    assert groups.add_member(other.id, forge=FORGE, pull=member).members == (7,)


def test_registration_does_not_materialize_a_group(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    try:
        store.register_bundle_job("owner", "Owner", "forgejo:owner/repo", project=REPO, forge=FORGE)
        owned = replace(pull(9), head_repo=REPO, head_ref="owner/work")
        assert store.register_pr_ownership(f"{FORGE}/{REPO}", owned, "owner") == "owner"
        store.observe_owned_pr(f"{FORGE}/{REPO}", owned)
        assert store.landing_groups.for_pull(forge=FORGE, repo=REPO, pr_number=9) is None
        assert store.landing_groups.ensure_singleton(forge=FORGE, pull=owned).members == (9,)
    finally:
        store.db.close()


def test_concurrent_default_requests_resolve_to_one_sealed_group(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    Store(path).db.close()
    ready = Barrier(2, timeout=10)

    def ensure() -> LandingGroup:
        store = Store(path, migrate=False)
        try:
            ready.wait()
            return store.landing_groups.ensure_singleton(forge=FORGE, pull=pull(8))
        finally:
            store.db.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        requests = [pool.submit(ensure) for _ in range(2)]
        first, second = (request.result(timeout=15) for request in requests)
    assert first == second
    assert first.state == "sealed"
    assert first.members == (8,)
