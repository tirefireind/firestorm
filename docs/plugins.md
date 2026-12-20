# Native plugins

`firestorm.plugins.registry.PLUGINS` is the host's registry. Only installed Python
code registers plugins; a Stormfile cannot load a Python module or register an
executor. A plugin contributes three views of its boundary:

- **Starlark bindings** construct values for sources, actors, and resources.
  Coroutine effect constructors collect requests in a plan. None opens a
  network client, starts a process, or resolves a credential.
- **Effect signatures** describe inputs, results, and required grants, leases,
  and filesystem families. An analyzer can read the catalog without executing
  the rule or binding a client. A signature describes requirements; it grants
  nothing.
- **Host executors** operate on clients and resources bound by the host. The
  watch checks job scope and, for writes, the pertinent workspace lease or PR
  head before dispatch. The registry checks that host witness before invoking
  the executor. Existing pre-write observations, dry-run decisions, and
  effect receipts still apply.

The shipped plugins own Forgejo observations and review submission, Git
checkout, agent declarations and session launch, Midden flakes, sinbin ledger
entries, and the read-only Chit frontier. The watch still owns scheduling,
publication policy, and resource lifetimes; plugins do not decide when to take
an action.

## Agent authority

`firestorm_starlark/host/profiles.star` is packaged host policy, not a project
configuration file. It defines six neutral capability presets and an ordered
mapping from existing host-assigned session classes to presets, labels, and
admission surfaces. Preset names are not session classes. Tank sessions use
separate runner-only profiles. The activation manager and the runner enforce
the same tools, filesystem, scope, lifecycle, and grants. The web bridge checks
grants only after authenticating the activation and finding its live session. Bridge grants apply even to an already-running
process whose tool list still reflects older policy. The actor's name or display
label conveys no privilege. Profile grants are ceilings: the host still needs
the corresponding credentials, mounts, or live lease, and local-only and
text-only restrictions still apply.

Saved bundles retain their recorded IDs, manifests, and layers. The host's
saved-binding table resolves historical source and target selectors without
rewriting them. A compatibility selector chooses the handler for a known
source type; it does not grant access to the handler's credentials or resources.
