"""The native plugins shipped by the host. Bundles cannot register Python code."""

from firestorm.plugins import agent, chit, forgejo, git, ledger, midden
from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin, PluginRegistry

# The bound watch owns these local journal and assignment operations. The
# signatures describe what a rule requests; there is no unbound executor.
_WATCH = NativePlugin(
    "watch",
    effects={
        "follow_offer_restack": Effect(EffectSignature(("pull", "head", "base"), "offer", "schedule_restack")),
        "follow_restack": Effect(EffectSignature(("pull", "head", "base"), "restack", "schedule_restack")),
        "follow_current": Effect(EffectSignature(("pull", "head", "base"), "settlement", "record_restack")),
        "follow_escalate": Effect(EffectSignature(("pull", "head", "base"), "settlement", "record_restack")),
        "follow_record_merge": Effect(EffectSignature(("pull", "merge_commit"), "record", "write_watch_state")),
        "follow_link": Effect(EffectSignature(("pull", "assignment"), "assignment", "write_watch_state")),
        "follow_close_tasks": Effect(EffectSignature(("pull", "assignments"), "settlement", "close_owned_assignments")),
        "follow_record_signature": Effect(EffectSignature(("pull", "signature"), "record", "write_watch_state")),
        "follow_notify": Effect(EffectSignature(("event", "ambient"), "event_receipt", "notify_watch")),
    },
)

PLUGINS = PluginRegistry((agent.PLUGIN, chit.PLUGIN, forgejo.PLUGIN, git.PLUGIN, ledger.PLUGIN, midden.PLUGIN, _WATCH))
