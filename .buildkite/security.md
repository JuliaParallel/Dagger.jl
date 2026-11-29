# Approving GPU builds

Protected `master` is the only automatic Buildkite input. A fork PR targeting
`master` can run GPU CI before merge after an authorized maintainer reviews and
approves its current head commit. This relay handles fork PRs. For a PR from
the Dagger repository itself, use a maintainer-triggered Buildkite build of
the reviewed SHA or wait for the protected branch build.

The checked-in approval job is a no-op on a GitHub-hosted runner with empty
permissions. A fork can edit its copy of the workflow, so review workflow
changes before approving hosted CI as well.
The default-branch relay checks the originating workflow and requires the
triggering account to be a different person from both the original workflow
actor and the PR author. The account's numeric GitHub user ID must be in
`BUILDKITE_PR_APPROVER_IDS`, a space-separated list maintained by repository
admins. The pinned upstream relay also checks the account's current repository
permission and the PR's current head, blocks changes to `.github/` and
`.buildkite/`, and passes the approved SHA to Buildkite. The privileged
relay never checks out or executes PR code. Buildkite executes the approved
code, so review source, tests, build scripts, and dependency changes as well
as CI files.

## Setup and verification

1. Require reviews on `master` and keep bypass permissions limited. In
   **Settings → Actions → General**, require approval for all external fork PR
   workflows. Recheck the exact head SHA just before approving. If GitHub
   attributes the completed run to the original actor, use **Re-run all jobs**
   after reviewing that same SHA. Each new head requires a fresh review.
2. Apply [the provider settings](trusted-github-builds.json) to
   [Dagger's Buildkite pipeline](https://buildkite.com/julialang/dagger-dot-jl/settings)
   and any other Dagger pipeline that can reach the GPU queues. The settings
   filter GitHub webhook events before any checkout. Review separate
   triggers and restrict manual builds and rebuilds to trusted operators.
3. Configure the approver IDs using GitHub account records. Keep
   `BUILDKITE_PR_RELAY_ENABLED` unset until the credential boundary below
   is in place. For initial testing, set `BUILDKITE_PR_RELAY_PIPELINE` to an
   isolated scratch pipeline. With a limited token, verify a fork
   starts no build before approval, the approved build uses the reviewed
   SHA, a newer SHA needs fresh approval, and the author cannot approve
   their own PR. Verify that protected-path edits create no build, and
   that a same-repository feature branch creates no webhook build.

## Relay credential

The pinned upstream version takes a repository or organization Actions
secret. Any repository writer who can run a modified workflow can use a
repo-wide token to bypass the relay. Limit initial tests to a token and
pipeline with no access to the shared GPU fleet. Before production, put the
credential behind a protected-branch environment or a trusted external
broker. The upstream reusable workflow needs support for an environment
on its job to use an environment secret. Scope the Buildkite identity to
the relayed pipeline with `read_builds` and `write_builds`.

See [the upstream relay](https://github.com/maleadt/buildkite-pr-relay/tree/2c7d7b8465ef6a212be34e067268a1484e25168e)
and [GitHub's reusable workflow secret rules](https://docs.github.com/en/actions/how-tos/reuse-automations/reuse-workflows).
