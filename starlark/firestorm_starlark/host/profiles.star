# Host policy, loaded from the installed Firestorm release, not a project checkout.
# Keys are session classes already stored by the dispatcher. Labels are display only.
# Bridge grants preserve access for live sessions even if their installed tool list has changed.
def host_policy():
    return {
      "model_tiers": ["classical", "fast", "workhorse", "apex"],
      # Display metadata for persisted sessions and conversations. These entries
      # do not define capabilities; even historical classes with no profile can appear here.
      "console": {
        "sessions": {
          "supervisor": {"label": "prime", "coordinates": True},
          "orchestrator": {"coordinates": True},
          "implementer": {"summary_label": "interactive implementer", "interactive": True},
        },
        "conversation_default": {"label": "Chat", "session_class": "supervisor"},
        "conversations": {
          "implementer": {"label": "Implementer", "session_class": "implementer"},
          "summit": {"label": "Apex"},
          "investigate": {"label": "Investigate"},
          "text-only": {"label": "Text-only"},
        },
      },
      "runner_default": "mender",
      # Profile order is also the order of the runner CLI choices. Admission is
      # independent of grants, display metadata and actor declarations.
      "profiles": {
        "critic": {
          "label": "critic",
          "admission": ["runner", "console"],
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
          "default_elapsed_seconds": 3600
        },
        "mender": {
          "label": "mender",
          "admission": ["runner", "console"],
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
          ]
        },
        "supervisor": {
          "label": "supervisor",
          "admission": ["runner", "console"],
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
          ]
        },
        "implementer": {
          "label": "implementer",
          "admission": ["runner", "console"],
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
          ]
        },
        "watchdog": {
          "label": "watchdog",
          "admission": ["runner", "console"],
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
            "watchdog_report",
            "look",
            "readable_mounts"
          ]
        },
        "search": {
          "label": "search",
          "admission": ["runner", "console"],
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
          ]
        },
        "tank-reader": {
          "label": "tank-reader",
          "admission": ["runner"],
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
          ]
        },
        "tank-writer": {
          "label": "tank-writer",
          "admission": ["runner"],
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
          ]
        }
      }
    }
