# Contributing to JobLatch

Thanks for your interest in JobLatch. This document explains how to build, test and propose changes.
It is intentionally short; the behavioural contract is in [docs/architecture.md](docs/architecture.md)
and the release and versioning rules are in [docs/release.md](docs/release.md).

## Ground rules

- **Be a good forum citizen.** Treat others with respect in issues, discussions and reviews.
- **License.** JobLatch is Apache 2.0 ([LICENSE](LICENSE)). By opening a pull request you confirm
  you have the right to submit the change under that license, and you agree it will be distributed
  under it.
- **Security issues are not public.** See [Reporting a vulnerability](#reporting-a-vulnerability)
  below. Do not open a public issue or PR for a suspected vulnerability.

## Before you start work

- **Open an issue first** for anything beyond a small fix (typo, doc clarification, obvious bug).
  Describe the problem you want to solve and the shape of the change. Agreement on direction saves
  rework.
- **Check the roadmap and existing issues** so you do not duplicate work in progress.
- **Scope matches the goal.** Bug fixes do not need to carry refactors; features do not need to
  rename unrelated code. Keep diffs focused and reviewable.
- **Non-goals.** Exactly-once execution, ordering across workers, and cron/recurring jobs are
  explicitly out of scope ([README.md](README.md#guarantees)). Please do not propose them.

## Development environment

Requirements:

- **Java 21** (the project targets JDK 21).
- **Docker**, running. Integration tests start PostgreSQL through Testcontainers; the demo and
  local development use `docker-compose.yml`.
- **Maven**: use the wrapper (`./mvnw`) that ships with the repo. Do not require a system Maven.

First-time setup:

```bash
git clone https://github.com/Math3wsl3vi/joblatch.git
cd joblatch
cp .env.example .env         # then edit passwords in .env for the local Postgres
./mvnw verify                # all modules, ~1.5 minutes; starts Testcontainers
```

## Branches

- `main` — default branch; day-to-day integration target for pull requests.
- `prod` — the release branch. CI (`.github/workflows/build.yml`) runs on pushes and PRs to `prod`.
- `dev` — current working branch for in-flight changes.

Pull requests should target `main` unless the change is part of a release cut.

## Making a change

1. Fork the repo and create a topic branch from `main`:
   `git checkout -b fix/claimer-skip-locked-order`.
2. Keep commits small and self-contained; each commit should build and pass tests.
3. Follow the surrounding code's style. No reformatting of unrelated code.
4. Update tests alongside the code — new behaviour needs a test that would fail without it.
5. Update docs when the change affects the public contract. In particular:
   - **Java API** changes: update [docs/api.md](docs/api.md).
   - **Configuration** changes: update [docs/configuration.md](docs/configuration.md).
   - **Schema** changes: add a new migration (never edit a released one) and update
     [docs/schema.md](docs/schema.md). See the migration compatibility rules in
     [docs/release.md](docs/release.md#migration-compatibility-rules).
   - **Guarantees or failure behaviour**: update
     [docs/failure-recovery.md](docs/failure-recovery.md) and the Guarantees section of the README.
6. Add an entry under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md). Mark anything that breaks
   the public contract as **Breaking**.

## Testing expectations

- `./mvnw verify` must pass locally before you open a PR. This runs unit tests, integration tests
  against a real PostgreSQL in Testcontainers, and the multi-process crash tests under
  `joblatch-crash-test`.
- **Handlers and new code paths must be idempotent-safe** where at-least-once delivery applies.
  Tests that rely on "runs exactly once" are wrong by construction.
- **Do not mock PostgreSQL.** Correctness here depends on real `FOR UPDATE SKIP LOCKED`, LISTEN/NOTIFY,
  and transaction semantics; use Testcontainers like the existing tests.
- Benchmarks live in `joblatch-benchmarks`. Numbers from a laptop are informative but not decisive;
  describe your methodology if you cite results.

## Opening the pull request

Please include:

- **What** changed and **why**, in the PR description. Link the issue it closes.
- The output of `./mvnw verify` (or a note that CI will run it).
- A checklist of docs / CHANGELOG touched, if applicable.
- Any migration notes an operator would need (new tables require re-running
  `docs/sql/02-grant-privileges.sql`, which belongs in the changelog).

Reviews may ask for changes. That is normal; it is not a judgement of the work. Please avoid
force-pushing over review history until the review is ready to land — amended commits during review
make it hard to see what has changed between rounds.

## Commit messages

Follow the style already in `git log`: a short imperative subject line
("Add dead-letter requeue API"), optionally followed by a body that explains *why*. Reference issue
numbers in the body, not the subject. No trailers are required.

## Versioning

JobLatch follows [Semantic Versioning 2.0.0](https://semver.org). Before 1.0.0, MINOR versions may
contain breaking changes, each called out in the changelog. The full policy, including what counts
as the public contract (Java API, database schema, guarantees), is in
[docs/release.md](docs/release.md#semantic-versioning). When in doubt about whether a change is
breaking, ask in the issue or PR.

## Reporting a vulnerability

Please use **GitHub's private vulnerability reporting** on the repository (Security tab → *Report a
vulnerability*). Do not open a public issue, PR, or discussion for suspected vulnerabilities, and
do not include exploit payloads or credentials in the report. See [docs/security.md](docs/security.md)
for the security model the project is designed around (least-privilege roles, fencing, no payloads
in logs).

## Questions

For anything that is not a bug, a vulnerability or a concrete change proposal, open a GitHub
Discussion or a question-tagged issue. Please search first; the documentation in [docs/](docs/)
answers most "how does it work" questions.
