# Example storms

Two Stormfiles to start from. Both describe the same made-up repository,
`example/widget` on `forge.example.com`.

| File | What it runs |
| --- | --- |
| [review.Stormfile](review.Stormfile) | One review watch. An agent reviews each open pull request updated in the last two days (`active_within`) and posts the verdict as a forge review. Nothing is committed, rebased or merged. |
| [full.Stormfile](full.Stormfile) | Review, rebase, task and watchdog watches, coordinated by a `prime`. Start a storm from the prime with a goal: it splits the goal into tasks, and agents open pull requests, answer review and rebase them. The prime decides when each one merges. |

Start with `review.Stormfile`. Move to the full set once you trust its reviews.

## Adapting one

1. Copy it into your repository as `.firestorm/Stormfile` and set the project's
   Stormfile path to `.firestorm` in the console. Firestorm reads it from the
   trusted ref, so it takes effect once it is merged there.
2. Replace the `storm.repo` fields with your forge, repository, clone URL and
   protected branch. In the full set the repository is `FORGE_REPO`.
3. Create the forge accounts. The reviewer needs to post reviews. In the full
   set, the author also needs to push branches and open pull requests. Keep the
   two separate so no agent reviews its own work.
4. Put the tokens on the host under the names given to `storm.env_secret`, or
   switch to `storm.onepassword("op://vault/item/field")`. A bundle stores only
   the reference. Applying it fails if one doesn't resolve on the host, except
   the webhook secret, which the console reads when a delivery arrives.
5. Set each `storm.model` to a model your runners serve.
6. In the full set, point `DOCS` at a real directory or remove it, change
   `storm.skill` to a file in your repository, and add a Forgejo repository hook
   at `/api/webhooks/<owner>/<repo>/forgejo` on the console with the same
   secret.

Check a file before committing it:

```sh
bazel run //projects/firestorm:firestorm-bundle -- check "$PWD/.firestorm/Stormfile"
```

`check` evaluates the file without network access and without reading any
secret. It lists every problem and exits 1 if it finds any.

## Where the details are

- [docs/index.md](../docs/index.md): the full Firestorm documentation index.
- [docs/stormfile-guide.md](../docs/stormfile-guide.md): `Stormfile` layout, bundle evaluation, and dynamic parameters.
- [docs/rule-api.md](../docs/rule-api.md): Starlark constructors, rules, pull flows, and state machines.
- [docs/watches.md](../docs/watches.md): what each watch does on the forge,
  turns, holds and landing.
- [prompts](../src/firestorm/templates/prompts): the packaged templates that
  `storm.prompt` names. A file at the same path beside your Stormfile takes
  their place.
