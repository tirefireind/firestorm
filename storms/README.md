# Firestorm deployment snapshots

These are the inputs to two installed bundles, not test fixtures. Keep the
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

Check each file individually with `firestorm-bundle check <file>`. Both use
host credential references, not credential values. The Contact Light mounts
are specific to this installation. Neither snapshot auto-activates on checkout.
