# Testing and CI

```bash
mvn test
```

There is also an integration/E2E profile:

```bash
mvn -Pe2e verify
```

Mutation tests (PIT, Maven profile `mutation`) run nightly in `.github/workflows/nightly-mutation.yml` for the production classes changed since the last successful **scheduled** run (manual runs never move that base; after a history rewrite the merge base counts; with no earlier run or no common commit: the last 24 hours). If its report has expired or was deleted, the run warns and goes on without the classes carried over. If GitHub cannot be asked, or an existing report cannot be downloaded, the run fails.

- Tests: those that name the class; above 40 of them only the ones in the same package or below plus `<Class>*Test` (if there is none of those, the first 40 by name); if none names it, the tests of its package. A class that no test executes is listed as `NOT TESTED` with a warning.
- Time: 45 minutes in total, 10 per class. What the total limit leaves out goes to `pending.txt` in the `mutation-reports` artifact and is taken first in the next run if this was a scheduled one; a class over its own limit is only reported.
- Result: surviving mutants are listed in the run summary (the first 100, all of them in the HTML reports) and do not fail the run. Tool errors do, including mutants PIT never finished (`NOT_STARTED`, `STARTED`). Mutants that crashed (`RUN_ERROR`, `MEMORY_ERROR`) only warn, unless no executed mutant of the class has a result.

Start it by hand with **Actions → Nightly mutation tests → Run workflow** (an optional `base` must be an ancestor commit), or locally with `python3 tool/nightly_mutation.py [--base <sha>] [--pending <file>] [--budget-minutes N]`; reports are written to `target/nightly-mutation/`.

Protocol/test notes live under [`docs/protocol/`](protocol/).

A test fork that runs longer than `surefire.timeout` (unit tests) or `failsafe.timeout` (E2E) seconds is killed and the build fails with `There was a timeout in the fork`. Surefire writes a thread dump of the killed fork to `target/surefire-reports/*.dump` (`target/failsafe-reports/` for E2E); CI prints these files when a test step fails.

## CI and the `latest` release

`.github/workflows/maven.yml` runs `build` and `e2e` side by side, then `publish`. `build` runs the unit tests once; the Sonar analysis reuses their results. How much `e2e` runs depends on the event:

- **Pull requests:** only the tests marked `@Tag("pr")`. To add one, tag the class or method. The job fails if none ran or one was skipped.
- **Push to `main`/`develop`, nightly (01:23 UTC) and manual runs:** the full E2E suite.

`publish` only runs on pushes to `main`/`develop` and only after both `build` and `e2e` passed, so the `latest` release is always a commit that passed the E2E suite. It rebuilds the jar, runs `FatJarCryptoProviderIT` against exactly that jar and uploads it.

If an E2E flake or a Maven Central error (e.g. HTTP 429) stops the run before `publish`:

- Open the workflow run in GitHub Actions and use **Re-run jobs → Re-run failed jobs**. GitHub re-runs the failed job and every job that depends on it (here `publish`, which was skipped), on the same commit; the jobs that already passed are not run again.
- The re-run publishes only if the run's commit is still the tip of its branch (`main`, or `develop` for a `develop` run). `publish` checks this with `git ls-remote` right before it touches the release; the `latest` tag is created on exactly that commit (`--target`).
- If a newer commit was pushed in the meantime, the re-run builds but skips the release (a notice in the job log names both commits, and the job stays green); the newer commit's own run publishes `latest`. So re-running an old run can never replace a newer release with an older jar.
- If the branch tip cannot be read (e.g. a GitHub outage), `publish` fails instead of publishing blindly; re-run it later.
- Do not remove `e2e` from `needs:` of `publish` to get a release out, and do not upload a locally built jar to `latest` by hand; re-running is enough (possible for 30 days after the run).
