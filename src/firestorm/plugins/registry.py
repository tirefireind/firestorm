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
        "repair_enqueue": Effect(
            EffectSignature(("publication", "pull", "owner", "head", "prompt"), "route", "route_owner_repair")
        ),
        "repair_consult_owner": Effect(
            EffectSignature(("pull", "owner", "head", "reason"), "consultation", "consult_repair_owner")
        ),
        "repair_route_conflict": Effect(
            EffectSignature(("pull", "owner", "head", "base", "selection"), "route", "route_owner_repair")
        ),
        "repair_resume": Effect(
            EffectSignature(("pull", "owner", "head", "resumption"), "route", "route_owner_repair")
        ),
        "repair_discard_resumption": Effect(
            EffectSignature(("pull", "resumption"), "settlement", "write_repair_state")
        ),
        "repair_finish_validation": Effect(
            EffectSignature(("publication", "pull", "validated_base"), "route", "write_repair_state")
        ),
        "repair_open_circuit": Effect(
            EffectSignature(("pull", "owner", "head", "attempts", "limit"), "consultation", "consult_repair_owner")
        ),
        "repair_inspect": Effect(
            EffectSignature(("publisher", "pull", "receiver"), "pickup_observation", "inspect_repair")
        ),
        "repair_defer": Effect(
            EffectSignature(("message", "repair_slot"), "queued_repair", "write_repair_state", "repair_slot")
        ),
        "repair_send": Effect(
            EffectSignature(
                ("message", "receiver", "pull", "head", "base"),
                "transport_receipt",
                "send_repair_message",
                "repair_message",
            )
        ),
        "repair_settle": Effect(
            EffectSignature(("message", "transport_receipt"), "settlement", "write_repair_state", "repair_message")
        ),
        "repair_retry": Effect(
            EffectSignature(
                ("message", "transport_receipt", "attempts", "limit"),
                "queued_repair",
                "write_repair_state",
                "repair_message",
            )
        ),
        "repair_select_offer": Effect(
            EffectSignature(("owner", "authorized_offers"), "selection", "route_owner_repair")
        ),
        "repair_reopen_owner": Effect(EffectSignature(("offer", "owner"), "lifecycle_receipt", "wake_repair_owner")),
        "repair_wake_owner": Effect(
            EffectSignature(("offer", "owner", "receiver"), "lifecycle_receipt", "wake_repair_owner")
        ),
        "repair_start": Effect(
            EffectSignature(
                ("offer", "owner", "receiver", "head", "base"), "queued_message", "route_owner_repair", "repair_slot"
            )
        ),
        "repair_escalate_offer": Effect(
            EffectSignature(("offer", "owner", "receiver", "reason"), "consultation", "consult_repair_owner")
        ),
        "ingress_trigger_watch": Effect(EffectSignature(("watch", "retry"), "watch_hint", "queue_ingress_hint")),
        "ingress_wake_pr_owner": Effect(
            EffectSignature(("watch", "event_kind", "pr"), "watch_hint", "queue_ingress_hint")
        ),
    },
)

PLUGINS = PluginRegistry((agent.PLUGIN, chit.PLUGIN, forgejo.PLUGIN, git.PLUGIN, ledger.PLUGIN, midden.PLUGIN, _WATCH))
