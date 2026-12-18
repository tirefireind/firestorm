# Firestorm deployment snapshots

These are inputs to installed bundles, not test fixtures. Keep the
filenames: the module name is part of the manifest digest. The matching
Firestorm evaluator and packaged definitions matter too.

- [source-review.Stormfile](source-review.Stormfile) — `arrdem/source`,
  built with r204 (`358afe850`), manifest
  `sha256:fd73ed6b91b7899ef4a2ef0e1e1c36cb07a4749e13dad5f7fabed7904de234c1`.
  The standing reviewer handled review, repair, topic rebase and squash into
  `arrdem/firestorm-review`. That integration branch was deleted after #1074;
  this is the historical policy, **not** authority to land into trunk.
- [contact-light.Stormfile](contact-light.Stormfile) — `contact-light/source`,
  built with r208 (the tree of `942d4902b`), manifest
  `sha256:d7732bd8aab2a379c7af1f883b00d2269dd3c0b1b9077ba4187dd0690b11784b`.
  The standing reviewer and the `cl-prime` template are distinct. The
  `sv-ktf` invocation needs both `mend` and `rebase` attached; check the job's
  effective settings, not just its template. This baseline uses director
  landing. It is not evidence of autonomous trunk delivery.

- [source-working.Stormfile](source-working.Stormfile) — `arrdem/source`,
  built with r212 (`5867c774f`), manifest
  `sha256:b854fb1d30e6e1a3815f682ae138716c2092c02dcc95f26fb05b568d98ad355e`.
  The audit prime delegates delivery to the same standing watch that publishes
  review and readiness. Only `arrdem/sv-andromalius-97a5-review-logic` is a
  squash destination. Do not use the repository-default merge style or grant
  trunk access when adapting this to a different working branch.

Check each file individually with `firestorm-bundle check <file>`. All use
host credential references, not credential values. The Contact Light mounts
are specific to this installation. No snapshot auto-activates on checkout.
