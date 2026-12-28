# Host policy, loaded from the installed Firestorm release, not a project checkout.
# Presets describe capabilities; only the trusted class table below selects one.
# Bridge grants preserve access for live sessions even if their installed tool list has changed.
_coordinator = {
    "tools": [
      "read",
      "grep",
      "find",
      "ls",
      "codemode",
      "firestorm_log",
      "firestorm_look",
      "firestorm_supervise",
      "firestorm_bundles",
      "firestorm_consult",
      "firestorm_directions",
      "checkpoint",
      "rewind"
    ],
    "filesystem": "host_read_only",
    "scope": "coordination",
    "lifecycle": "conversation",
    "grants": [
      "consult",
      "withdraw_consultation",
      "source_credentials",
      "actor_environment",
      "ledger",
      "codemode",
      "ci_diagnostics",
      "directions",
      "wake",
      "notify",
      "supervise",
      "tune",
      "look",
      "bundles",
      "unsandboxed",
      "unsandboxed_shell",
      "text_only",
      "action_manifest",
      "consume_action_manifest",
      "system_prompt",
      "readable_mounts",
      "stable_head",
      "project_topics",
      "continue_session"
    ],
}

_reviewer = {
    "tools": [
      "read",
      "bash",
      "grep",
      "find",
      "ls",
      "codemode",
      "firestorm_log",
      "firestorm_submit_review",
      "firestorm_directions",
      "checkpoint",
      "rewind",
      "ast_grep"
    ],
    "filesystem": "source_read_only",
    "scope": "job",
    "lifecycle": "task",
    "grants": [
      "consult",
      "withdraw_consultation",
      "source_credentials",
      "actor_environment",
      "codemode",
      "ci_diagnostics",
      "directions",
      "wake",
      "notify",
      "review_result",
      "system_prompt"
    ],
    "default_elapsed_seconds": 3600,
}

_worker = {
    "tools": [
      "read",
      "bash",
      "edit",
      "write",
      "grep",
      "find",
      "ls",
      "codemode",
      "firestorm_log",
      "firestorm_submit_repair",
      "firestorm_directions",
      "checkpoint",
      "rewind",
      "ast_grep",
      "ast_edit",
      "lsp"
    ],
    "filesystem": "source_writable",
    "scope": "job",
    "lifecycle": "task",
    "grants": [
      "withdraw_consultation",
      "source_credentials",
      "actor_environment",
      "ledger",
      "codemode",
      "ci_diagnostics",
      "directions",
      "wake",
      "repair_result",
      "worker_checks",
      "explicit_skills",
      "readable_mounts",
      "checkout_credentials",
      "continue_session"
    ],
    "default_linear_git": True,
}

_researcher = {
    "tools": [
      "read",
      "grep",
      "find",
      "ls"
    ],
    "filesystem": "host_read_only",
    "scope": "local",
    "lifecycle": "task",
    "grants": [
      "consult",
      "withdraw_consultation",
    ],
}

# The bridge and queue check this grant on the authenticated session, not the launch.
_audit_report_grant = "watchdog_report"

_auditor = {
    "tools": [
      "read",
      "grep",
      "find",
      "ls",
      "firestorm_log",
      "firestorm_look",
      "firestorm_watchdog"
    ],
    "filesystem": "host_read_only",
    "scope": "job",
    "lifecycle": "task",
    "grants": [
      "consult",
      "withdraw_consultation",
      "actor_environment",
      _audit_report_grant,
      "look",
      "readable_mounts"
    ],
}

_operator = {
    "tools": [
      "read",
      "bash",
      "edit",
      "write",
      "grep",
      "find",
      "ls",
      "codemode",
      "firestorm_log",
      "firestorm_look",
      "firestorm_supervise",
      "firestorm_bundles",
      "firestorm_consult",
      "firestorm_directions",
      "checkpoint",
      "rewind",
      "ast_grep",
      "ast_edit",
      "lsp"
    ],
    "filesystem": "source_writable",
    "scope": "conversation",
    "lifecycle": "conversation",
    "grants": [
      "consult",
      "withdraw_consultation",
      "source_credentials",
      "actor_environment",
      "ledger",
      "conversation_ledger",
      "codemode",
      "ci_diagnostics",
      "directions",
      "wake",
      "notify",
      "supervise",
      "look",
      "bundles",
      "unsandboxed",
      "action_manifest",
      "system_prompt",
      "readable_mounts",
      "checkout_credentials",
      "implementation_secrets",
      "continue_session"
    ],
}

# Rooms use a separate runner-only policy and never the job bridge.
_room_reader = {
    "tools": [
      "read",
      "grep",
      "find",
      "ls"
    ],
    "filesystem": "room_read_only",
    "scope": "room",
    "lifecycle": "task",
    "grants": [
      "system_prompt"
    ],
}

_room_writer = {
    "tools": [
      "read",
      "grep",
      "find",
      "ls",
      "edit",
      "write"
    ],
    "filesystem": "room_writable",
    "scope": "room",
    "lifecycle": "task",
    "grants": [
      "system_prompt"
    ],
}

# Admission is independent of grants, labels and actor declarations. The job
# surfaces retain the legacy class sets for console, saved personas and owner questions.
_job = ["runner", "console", "persona", "owner_question"]
_source = _job + ["source"]
# Room turns select a class by filesystem among the profiles admitted here.
_room = ["runner", "room"]

# Keep the persisted class strings and the runner CLI's choice order. Neutral
# preset names are not additional session classes.
_classes = {
    "critic": dict(_reviewer, label = "critic", admission = _source),
    "mender": dict(_worker, label = "mender", admission = _source),
    "supervisor": dict(_coordinator, label = "supervisor", admission = _source),
    "implementer": dict(_operator, label = "implementer", admission = _source),
    "watchdog": dict(_auditor, label = "watchdog", admission = _job),
    "search": dict(_researcher, label = "search", admission = _job),
    "tank-reader": dict(_room_reader, label = "tank-reader", admission = _room),
    "tank-writer": dict(_room_writer, label = "tank-writer", admission = _room),
}

# The mode keys are persisted and on the wire; capabilities still come from the
# authenticated session class. Mode admission can only narrow what that class can do.
_control_actions = [
    "send_storm_message",
    "steer_subgoals",
    "discard_plan_items",
    "create_storm",
    "start_conversation",
    "close_conversation",
    "retire_legacy_helper",
    "answer_consultation",
    "pause_storm",
    "resume_storm",
    "cancel_storm",
    "archive_storm",
    "steer_goal",
    "queue_plan_item",
]
_publication_actions = ["create_branch", "adopt_branch", "open_pull", "register_pr", "edit_pull", "close_pull"]

_conversation_modes = {
    "implementer": {
        "label": "Chat",
        "does": "Detached chat session on its own branch of this project: read, edit, run tests, and inspect or manage storms across Firestorm.",
        "tokens": 1,
        "interactive": True,
        "control": True,
        "bounded": True,
        "standalone_finish": True,
        "owns_worktree": True,
        "bundle_edits": True,
        "actions": _control_actions + _publication_actions,
    },
    "summit": {
        "label": "Apex (read-only)",
        "does": "Detached read-only Apex conversation that inspects and steers storms across Firestorm.",
        "director_only": True,
        "control": True,
        "opening_goal": "Respond to the director's messages in this Apex session.",
        "import_requires_control": True,
        "bundle_edits": True,
        "actions": _control_actions,
    },
    "investigate": {
        "label": "Investigate (read-only)",
        "does": "Detached read-only conversation over the checkout, CI, history and sessions; changes nothing.",
        "bounded": True,
        "subgoals": ["Investigate and report what you find; change nothing."],
    },
    "prime": {
        "label": "Drive a goal (a new storm)",
        "does": "Start a new autonomous storm from a Starlark prime template (from this project's Stormfile or an explicitly chosen global template).",
        "kind": "storm",
    },
    "text-only": {"text_only": True},
}

# Preserve each surface's choices and their order, even when two surfaces use
# the same launch implementation. The console API also has a hidden text mode.
_chat_modes = ["implementer", "summit", "investigate"]
_named_modes = _chat_modes + ["prime"]
_lifecycle = {
    "modes": _conversation_modes,
    "admission": {
        "console_menu": _named_modes,
        "launch": _named_modes + ["text-only"],
        "named_storm": _named_modes,
        "import": ["implementer", "investigate", "summit"],
        # Keep the Pi enum's own wire order; this does not grant launch authority.
        "action_start_conversation": ["implementer", "investigate", "summit", "prime"],
        "mcp_conversation": _chat_modes,
        "mcp_lifecycle": _named_modes,
    },
    "default_conversation": "implementer",
    "default_storm": "prime",
    "common_actions": ["set_title"],
    "control_actions": _control_actions + ["spawn_supervisor", "stop_supervisor"],
    # Display of legacy storm configs that have no separate conversation record.
    "legacy_storm_modes": {"interactive": "implementer", "control": "summit", "default": "prime"},
}

# Older saved charts and unbound sessions use these installed defaults. They
# describe the saved actor payload, not admission or capability grants.
_worker_fallback = {
    "template": "prompts/mender.md.j2",
    "provider": "openai",
    "model": "gpt-6.2-sol",
    "thinking": "high",
    "parameters": {},
    "budget": {"max_elapsed_seconds": 21600},
}
_fallback_actors = {
    "critic": {
        "template": "prompts/critic.md.j2",
        "provider": "openai",
        "model": "gpt-6.2-sol",
        "thinking": "high",
        "parameters": {},
        "budget": {"max_elapsed_seconds": 7200},
    },
    "mender": _worker_fallback,
    # Share defaults without aliasing the persisted class or its capabilities.
    "implementer": _worker_fallback,
    # A head lives as long as its goal: no elapsed budget.
    "supervisor": {
        "template": "prompts/prime.md.j2",
        "provider": "openai",
        "model": "gpt-6.3-astra",
        "thinking": "high",
        "parameters": {},
        "budget": {},
    },
}

# New native goals and conversations snapshot these defaults at creation. They
# do not select grants and do not override actors supplied by an applied template.
_coordinator_worker = {
    "template": "prompts/implementer.md.j2",
    "tool_timeouts": {"default": 1800, "bash": 3600},
}
_coordinator_creation = {
    "options": {
        "role": "supervisor",
        "every_seconds": 60,
        "slots": 4,
        "allocation": {"tokens": 4},
        "repair": {"max_pull_requests": 3, "burnin_days": 1, "max_open": 12},
        "follow_up": {"max_rounds": 5, "hold_label": "wip", "hold_hours": 12, "verdict_wait_hours": 4},
        "retry": {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 3, "nudges": 2},
    },
    "actors": {
        "supervisor": {
            "tool_timeouts": {"default": 120},
            "inputs": [
                "job", "title", "goal", "parent", "repo", "forge_url", "trusted_ref", "trusted_sha",
                "checkout", "readable", "branch_prefix", "login", "slots", "resumed", "state",
            ],
        },
        "mender": dict(_coordinator_worker, inputs = [
            "repo", "goal", "span", "label", "brief", "branch", "trusted_ref", "trusted_sha",
            "attempts", "login", "author_name", "author_email", "push_url", "hold_label",
            "branch_sha", "follow_up", "resumed", "wip",
        ]),
        "implementer": _coordinator_worker,
    },
}

# Assignment accounting is independent of session classes and grants. Keep the
# bucket keys and order stable for saved limits, usage reports and wake guidance.
_assignment = {
    "buckets": {
        "new_task": {"key": "implementer", "label": "implementer"},
        "pull_takeover": {"key": "finisher", "label": "finisher", "reservation_purpose": "taking over an existing pull request"},
        "child_coordinator": {"key": "supervisor", "label": "prime", "default_cap": 1},
    },
    "task_action": "spawn_task",
    "child_action": "spawn_supervisor",
    "last_token": "pull_takeover",
}


def host_policy():
    return {
        "model_tiers": ["classical", "fast", "workhorse", "apex"],
        # The namespace is a persisted principal, not a grant or a display label.
        "consultation_author": {"namespace": "apex", "label": "Apex"},
        # These classes group owner questions by decision scope rather than by session alone.
        # Membership and the plan limit are independent of admission and grants.
        "owner_question_plan_limits": {"supervisor": 1},
        # Display metadata for persisted sessions and conversations. These entries
        # do not define capabilities; even historical classes with no profile can appear here.
        "console": {
            "sessions": {
                "supervisor": {"label": "prime", "coordinates": True},
                "orchestrator": {"coordinates": True},
                "implementer": {"summary_label": "interactive implementer", "interactive": True},
                "critic": {"review_labels": True},
                "worker": {"links_task": True},
            },
            "event_feed": {
                # These classes keep their actor scope even on a rebase assignment.
                "fixed_actors": {"critic": "review"},
                "task_actors": {"rebase:": "rebase", "trusted-refresh:": "rebase"},
                "class_actors": {
                    "rebaser": "rebase",
                    "resolver": "rebase",
                    "mender": "mend",
                    "finisher": "mend",
                    "implementer": "mend",
                    "search": "watchdog",
                },
                # Source-specific compatibility scopes for dispatch facts, not
                # evidence that a session of either class actually ran.
                "source_aliases": {"review_alias": "critic", "repair_alias": "mender"},
            },
            "conversation_default": {"label": "Chat", "session_class": "supervisor"},
            "conversations": {
                "implementer": {"label": "Implementer", "session_class": "implementer"},
                "summit": {"label": "Apex"},
                "investigate": {"label": "Investigate"},
                "text-only": {"label": "Text-only"},
            },
        },
        "conversation_lifecycle": _lifecycle,
        # Launch selection and predicates over persisted class IDs are independent.
        # These entries neither admit a session nor grant an operation.
        "interactive_sessions": {
            "head_class": "implementer",
            "close_class": "implementer",
            "repair_receiver_class": "implementer",
            "checkout_history_class": "implementer",
        },
        # The launch CLIs default to a worker; direct RunnerHost callers have
        # historically defaulted to a read-only coordination checkout.
        "runner_default": "mender",
        "runner_host_default": "supervisor",
        "profiles": _classes,
        "audit_report_grant": _audit_report_grant,
        # Dispatch metadata only. The source authorizes waking an audit; the
        # authenticated session's grants and the source's authority govern its actions.
        "efficacy_audit": {
            "session_class": "watchdog",
            "fallback_class": "supervisor",
            "fallback_prompt": "watchdog.md.j2",
            "elapsed_seconds": 900,
        },
        "fallback_actors": _fallback_actors,
        "coordinator_creation": _coordinator_creation,
        "assignment": _assignment,
        # Minimum compute reserved per recovering lease, before its cost key is known.
        "scheduler_recovery_compute_floor": 1,
    }
