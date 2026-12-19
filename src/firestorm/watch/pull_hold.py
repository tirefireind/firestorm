"""A follow-up's opt-in, Forgejo-visible hold, backed by the activation's resource audit."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass

from firestorm.plugins.forgejo import Forgejo, ForgejoError, PullRequest


@dataclass(frozen=True)
class VisiblePullHold:
    label_id: int
    after: int
    login: str

    @classmethod
    def acquire(
        cls,
        forge: Forgejo,
        pr: PullRequest,
        label: str,
        login: str,
        record: Callable[[str], None],
    ) -> None:
        label_id = forge.label_id(label)
        after = max((event[0] for event in forge.label_events(pr.number, label_id)), default=0)
        live = forge.pull(pr.number)
        if label in live.labels:
            raise ForgejoError(f"#{pr.number} already has the {label!r} hold")
        if (
            live.state != "open"
            or live.merged
            or live.wip
            or live.author != login
            or (live.head_repo, live.head_ref, live.head_sha) != (pr.head_repo, pr.head_ref, pr.head_sha)
            or (live.base_repo, live.base_ref, live.base_sha) != (pr.base_repo, pr.base_ref, pr.base_sha)
        ):
            raise ForgejoError(f"#{pr.number} changed before acquiring its {label!r} hold")
        hold = cls(label_id, after, login)
        # Write the baseline before the POST: a lost reply or process crash must not lose the
        # information needed to tell our addition from a pre-existing or replacement hold.
        record(json.dumps(asdict(hold)))
        forge.add_label(pr.number, label_id)
        if label not in forge.pull(pr.number).labels or not hold.owns(forge, pr.number):
            raise ForgejoError(f"could not confirm ownership of the {label!r} hold on #{pr.number}")

    def owns(self, forge: Forgejo, number: int) -> bool:
        # Do not infer ownership from label presence or even the last actor alone. Any intervening
        # remove/re-add (including one by the same account) invalidates this activation's lease.
        new = [event for event in forge.label_events(number, self.label_id) if event[0] > self.after]
        return len(new) == 1 and new[0][1:] == (self.login, True)

    def release(self, forge: Forgejo, number: int) -> None:
        if self.owns(forge, number):
            forge.remove_label(number, self.label_id)
