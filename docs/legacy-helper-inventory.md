# Read-only legacy helper inventory (2026-12-17 UTC)

These are observations, not an execution list. No conversations, workspaces, branches, consultations or receipts were changed.

| Conversation / inspected head | Evidence | Disposition |
| --- | --- | --- |
| Vapula `conv-vapula-2a2a` / `sve189-0-a7b217eba4-1` | Forge verified [#1157](https://git.tirefireind.us/arrdem/source/pulls/1157) merged at `bbe2d0eba`; final report at console event `4988960`, followed by the exit at `5035570`. The targeted session read showed hibernated, not merely settled. No consultation was returned; the open-PR listing had no match for either its conversation branch or #1157's source branch `arrdem/firestorm-apex-helper-finish`. | Candidate, **not cleared**: verify the starting Apex and refresh the head and blockers; its workspace was not accessible in this checkout, so local refs, dirty files and unpublished commits were not checked. |
| Shax `conv-shax-c066` / `svf78d-0-a7b217eba4-1` | The targeted session read still showed `running`; the [#1074 repair candidate](https://git.tirefireind.us/arrdem/source/commit/a5fdcc4b5aaa5c46ea2dc2b90b4e7c1f22d7cef2) is on `arrdem/1074-trunk-merge-shax-c066`, not a merged deliverable. No consultation was returned for this job. | Leave open; resolve the resume/recovery blocker and confirm the remaining #1074 handoff separately. |
| Amy `conv-amy-8cdd` / `svd64b-0-a7b217eba4-1` | The session still showed `running`. The validation report at event `4888578` says both test runs passed, but consultation `522068ae-bc9c-47a4-827d-4a2891b792ea` was still `discussing`. | Leave open; reconcile the consultation and any reply delivery separately. |
