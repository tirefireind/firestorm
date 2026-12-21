"""The native plugins shipped by the host. Bundles cannot register Python code."""

from firestorm.plugins import agent, chit, forgejo, git, ledger, midden
from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin, PluginRegistry

# The bound watch owns these local journal and assignment operations. The
# signatures describe what a rule requests; there is no unbound executor.
_WATCH = NativePlugin(
    "watch",
    effects={
        "follow_offer_restack": Effect(EffectSignature(("pull", "head", "base"), "offer", "schedule_restack")),
        # Mend handoffs describe intent, not authority to start work or write to the forge.
        "mend_observe_repairs": Effect(EffectSignature(("span",), "repair_observations", "read_pulls")),
        "mend_offer_repair": Effect(EffectSignature(("span",), "offer", "schedule_repair")),
        "mend_offer_follow_up": Effect(EffectSignature(("span", "pull", "head"), "offer", "schedule_repair")),
        "mend_inspect_ci": Effect(EffectSignature(("pull", "head", "runs"), "ci_observation", "read_failed_ci")),
        "mend_rerun_ci": Effect(EffectSignature(("pull", "head", "runs"), "ci_rerun_receipt", "rerun_failed_ci")),
        "mend_reobserve_turn": Effect(EffectSignature(("pull", "head", "ci_rerun_receipt"), "mend_turn", "read_pulls")),
        "mend_start_follow_up": Effect(
            EffectSignature(("span", "pull", "head", "base", "visible_hold"), "activation", "start_repair")
        ),
        "mend_start_restack": Effect(EffectSignature(("pull", "head", "base"), "activation", "schedule_restack")),
        "mend_close_follow_up": Effect(EffectSignature(("activation", "pull", "head"), "settlement", "close_repair")),
        # The review reactor can request these operations only on the bound watch's
        # observations. The service still checks the live fences and owns execution.
        "review_take_triggers": Effect(
            EffectSignature(("selected", "dropped"), "pull_hints", "consume_review_triggers")
        ),
        "review_sweep": Effect(EffectSignature(("reason", "pull_hints"), "pull_observations", "schedule_review_sweep")),
        # Sweep requests are bound to one exact observed pull pair or queue.
        "review_before_review": Effect(
            EffectSignature(("pull", "head", "base"), "integration_receipt", "authorize_review_integration")
        ),
        "review_probe_restack": Effect(
            EffectSignature(("pull", "head", "base", "tips"), "restack_observation", "observe_restack")
        ),
        "review_probe_git": Effect(EffectSignature(("pull", "head", "base"), "git_observation", "observe_git")),
        "review_observe_turn": Effect(
            EffectSignature(("pull", "head", "base", "effects"), "review_evidence", "observe_review_turn")
        ),
        "review_select_offers": Effect(
            EffectSignature(("candidates", "selection"), "offer_batch", "offer_review_requests")
        ),
        "review_collect": Effect(EffectSignature(("running_reviews",), "settlements", "collect_reviews")),
        "review_fire_wakes": Effect(EffectSignature(("watch", "now"), "wake_receipts", "fire_agent_wakes")),
        "review_release": Effect(EffectSignature(("held_review",), "settlement", "release_held_review")),
        "review_retire": Effect(EffectSignature(("case", "inactive_reason"), "settlement", "retire_review")),
        "review_deliver": Effect(EffectSignature(("case", "report"), "settlement", "deliver_review")),
        "review_expire": Effect(EffectSignature(("case", "deadline"), "settlement", "expire_review")),
        "review_inspect_runner": Effect(EffectSignature(("activation",), "runner_observation", "inspect_runner")),
        "review_abandon_missing": Effect(EffectSignature(("case",), "settlement", "abandon_review")),
        "review_abandon_budget": Effect(EffectSignature(("case",), "settlement", "abandon_review")),
        "review_abandon_settled": Effect(EffectSignature(("case",), "settlement", "abandon_review")),
        "review_restart": Effect(EffectSignature(("activation", "runner"), "activation", "restart_runner")),
        "review_continue": Effect(EffectSignature(("activation", "sequence"), "message_receipt", "nudge_runner")),
        "refresh_queue": Effect(EffectSignature(("working_ref", "working_head", "trusted_head"), "record", "write_watch_state")),
        "refresh_settle": Effect(EffectSignature(("working_ref", "observation"), "settlement", "write_watch_state")),
        "refresh_landed": Effect(EffectSignature(("working_ref", "observed_head"), "settlement", "write_watch_state")),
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

_DOCS = NativePlugin(
    "docs",
    effects={
        "docs_put": Effect(
            EffectSignature(("collection", "documents"), "document_receipt", "write_storm_documents"),
            starlark="""    def docs_put_many(key, collection, documents):
        return host_effect(key, "docs_put", dict(collection = collection, documents = documents))

    def docs_put(key, collection, doc_id, doc, partition_key = "", sort_key = "", schema_ver = 1, expires_at = None):
        return docs_put_many(key, collection, [dict(
            doc_id = doc_id, doc = doc, partition_key = partition_key, sort_key = sort_key,
            schema_ver = schema_ver, expires_at = expires_at,
        )])
""",
        ),
        "docs_get": Effect(
            EffectSignature(("collection", "doc_id"), "document_receipt", "read_storm_documents"),
            starlark="""    def docs_get(key, collection, doc_id):
        return host_effect(key, "docs_get", dict(collection = collection, doc_id = doc_id))
""",
        ),
        "docs_query": Effect(
            EffectSignature(
                (
                    "collection",
                    "partition_key",
                    "sort_prefix",
                    "sort_gt",
                    "sort_gte",
                    "sort_lt",
                    "sort_lte",
                    "where",
                    "limit",
                ),
                "document_receipt",
                "read_storm_documents",
            ),
            starlark="""    def docs_query(
        key, collection, partition_key = None, sort_prefix = None, sort_gt = None, sort_gte = None,
        sort_lt = None, sort_lte = None, where = {}, limit = 256,
    ):
        return host_effect(key, "docs_query", dict(
            collection = collection, partition_key = partition_key, sort_prefix = sort_prefix, sort_gt = sort_gt,
            sort_gte = sort_gte, sort_lt = sort_lt, sort_lte = sort_lte, where = where, limit = limit,
        ))
""",
        ),
        "docs_patch": Effect(
            EffectSignature(
                ("collection", "doc_id", "patch", "expected_rev"),
                "document_receipt",
                "write_storm_documents",
            ),
            starlark="""    def docs_patch(key, collection, doc_id, patch, expected_rev = None):
        return host_effect(key, "docs_patch", dict(
            collection = collection, doc_id = doc_id, patch = patch, expected_rev = expected_rev,
        ))
""",
        ),
    },
)

_EMBEDDINGS = NativePlugin(
    "embeddings",
    effects={
        "embed": Effect(
            EffectSignature(("texts", "profile"), "embedding_receipt", "compute_embeddings"),
            starlark="""    def embed(key, texts, profile = "default"):
        return host_effect(key, "embed", dict(texts = texts, profile = profile))
""",
        ),
    },
)

PLUGINS = PluginRegistry(
    (
        agent.PLUGIN,
        chit.PLUGIN,
        forgejo.PLUGIN,
        git.PLUGIN,
        ledger.PLUGIN,
        midden.PLUGIN,
        _WATCH,
        _DOCS,
        _EMBEDDINGS,
    )
)
