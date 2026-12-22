"""Installed host-only efficacy audit contract, also read by the Pi tool.

Field metadata describes the tool, not the queued payload validator. The host
still checks the activation on admission and the configured tier on apply.
"""

import json
from dataclasses import dataclass
from pathlib import Path

_CONTRACT = json.loads((Path(__file__).resolve().parents[3] / "pi" / "audit_operations.json").read_text())
# Both the queue discriminator and reply key must survive a restart unchanged.
AUDIT_NAMESPACE = _CONTRACT["queue_namespace"]
_QUEUE_PREFIX = AUDIT_NAMESPACE + "."
_TIERS = {authority: index for index, authority in enumerate(_CONTRACT["authorities"])}
ADVISE = _CONTRACT["authorities"][0]
REPORT_FINDING = "report_finding"
SEVERITIES = tuple(_CONTRACT["operations"][REPORT_FINDING]["fields"]["severity"]["enum"])


@dataclass(frozen=True)
class AuditOperation:
    minimum_tier: int
    prompt_line: str

    def allows(self, authority: str) -> bool:
        return _TIERS.get(authority, -1) >= self.minimum_tier


AUDIT_OPERATIONS = {
    action: AuditOperation(
        minimum_tier=_TIERS[spec["minimum_authority"]],
        prompt_line=f"- `{action}` {{{', '.join(spec['fields'])}}}: {spec['prompt_description']}",
    )
    for action, spec in _CONTRACT["operations"].items()
}


def encode_audit_action(action: str) -> str:
    # Non-string JSON values get the same refusal as unknown action IDs.
    if not isinstance(action, str) or action not in AUDIT_OPERATIONS:
        raise ValueError(f"the {AUDIT_NAMESPACE}'s actions are {', '.join(AUDIT_OPERATIONS)}")
    return _QUEUE_PREFIX + action


def decode_audit_action(queued: str) -> str | None:
    """Keep unknown prefixed rows on the audit route so apply refuses and replies."""
    return queued.removeprefix(_QUEUE_PREFIX) if queued.startswith(_QUEUE_PREFIX) else None


def audit_operation_help(authority: str) -> str:
    # The old prompt always showed the finding action, even for an unrecognized
    # tier. This is display only; apply refuses every action at an unknown tier.
    tier = authority if authority in _TIERS else ADVISE
    return "\n".join(op.prompt_line for op in AUDIT_OPERATIONS.values() if op.allows(tier))
