# Plan: verification of plans and criteria in CI

Status: proposal against `main` at `b264b668`. The criteria are rows `VF-1` to `VF-27` of
[acceptance-criteria.md](./acceptance-criteria.md). `VF-1` to `VF-9` describe the check that #310
adds. Decisions `D1` to `D7` are proposals until the review.

## Goal

CI fails a pull request when the plans, the criteria and the code disagree in a way that a script
can see. A disagreement between two pull requests can still merge; the CI run on `main` then fails
(see [Not in this plan](#not-in-this-plan)).

- CUJ 1: As a reviewer, I should not have to check by hand that a criteria ID is new, that a test a
  row names exists, or that a line reference names a line that exists, so that my review time goes
  to behavior.
- CUJ 2: As an author, a check that fails should name the rule, the file and the line, so that I can
  fix it without a question to a maintainer.
- CUJ 3: As a maintainer, a row that says `met` should stay true: when its test is renamed, deleted
  or skipped, the next pull request should fail.

## Background

### What `main` has

- [AGENTS.md](../../../AGENTS.md), Workflow: criteria come before code, a test names the ID of its
  row, and a pull request lists its criteria under `## Criteria`. Nothing checks these rules.
- `hack/verify/layers.py` (`make verify-layers`) checks the layer boundaries.
  `hack/verify/dafny_drift.py` (`make verify-dafny-drift`) fails when code that a Dafny model
  describes changes and the fingerprint in `docs/plans/telemetry/verify/modelled-code.json` does
  not. `docs/metrics.md` is generated and CI compares it. All three run in the Go CI job.
- `make verify-docs` is `prettier --check`. It does not read the content of a plan.

### What #310 adds

`hack/verify/plans.py` (`make verify-plans`): a `plan.toml` for each plan, a rendered index, one
owner for each ID prefix and one row for each ID (`VF-1` to `VF-9`).

### Measured on `main` at `b264b668`

A script that reads the criteria rows gives these counts. The script is not in the repository; the
checks of this plan replace it.

| Measure                                                               | Count |
| --------------------------------------------------------------------- | ----- |
| Plan directories                                                      | 18    |
| Criteria rows                                                         | 844   |
| Criteria files whose tables are `ID`, `Criterion`, `Status`, `Tests`  | 12    |
| Criteria files with a variant (`Evidence`, `Notes`, or no `Tests`)    | 3     |
| Criteria files with another table (`telemetry`, `sandbox-fleet-site`) | 2     |
| Test names in criteria rows                                           | 2,048 |
| Test names on a `met` row that do not resolve to a test function      | 0     |
| `met` rows that name no test function                                 | 66    |
| `file:line` references in `docs/plans` and `docs`                     | 225   |
| `met` rows that name an `async def test_…` function                   | 173   |
| Files under `docs/plans` whose `Status:` line pins a commit           | 40    |

The 66 rows name a test file, a CI job or a manual run. The two other tables have no `Status` column
of the common form, thus the counts for `met` rows do not include them. The three table groups are
17 files, because `go-client-parity` has no `acceptance-criteria.md`. One row (`CA-21`) names its
tests with a wildcard, `test_ca21_*`; on `main` at `2909c2f9`, five rows do. Of the 40 `Status:`
lines, 22 are in a `README.md` or an `acceptance-criteria.md`, and 18 are in other files of a plan.

Of the 225 references, 64 give the full path of a tracked file (one names a line past the end of the
file), 37 give a path in another repository (Substrate), and 124 give a short name (`server.go:497`)
or the end of a path.

### Faults that reviews found by hand in December 2026

The checks catch some of these faults, and not all of them:

- Two pull requests used `FL-103` and `FL-104` for different criteria. `id-duplicate` (`VF-5`) fails
  the second pull request when CI runs on it after the first one merges. It does not see two open
  pull requests, and it does not stop the second one when its green run is older than the first
  merge.
- A merge commit reverted a row to an older text. No step catches this: the ID, the status word and
  the test names stay valid. Step 2 catches only a row that a merge removed or renumbered.
- Line references in plan documents pointed at lines that moved. This was the most frequent nit.
  Step 4 catches a file that is gone and a line past the end of its file. It does not catch a line
  that moved inside the file.
- A pull request merged rows with a prefix that its plan did not own (found by `make verify-plans`
  on the branch of #310). `prefix-unowned` (`VF-4`) catches this.

## Design

Seven checks. Each is a rule set of one script under `hack/verify`, with unit tests next to it, a
`make` target and a line in the Go CI job; steps 5 to 7 have jobs of their own (D6). Each uses the
standard library only. A violation names the rule, the file and the line.

| Step | Check                 | Script                     | Rows             | Reads                          |
| ---- | --------------------- | -------------------------- | ---------------- | ------------------------------ |
| 0    | Plan metadata and IDs | `hack/verify/plans.py`     | `VF-1` to `VF-9` | `docs/plans`                   |
| 1    | Evidence resolves     | `hack/verify/criteria.py`  | `VF-10`, `VF-11` | criteria rows, test files      |
| 2    | Cited IDs exist       | `hack/verify/criteria.py`  | `VF-12`          | test files                     |
| 3    | One table schema      | `hack/verify/criteria.py`  | `VF-13`, `VF-14` | criteria files                 |
| 4    | References resolve    | `hack/verify/citations.py` | `VF-15`, `VF-16` | `docs/plans`, `docs`           |
| 5    | Pull request body     | `hack/verify/pr_body.py`   | `VF-17`–`VF-20`  | the pull request event, `git`  |
| 6    | Tests of met rows ran | `hack/verify/ran.py`       | `VF-21`–`VF-23`  | test reports of the CI jobs    |
| 7    | Scope                 | `hack/verify/pr_body.py`   | `VF-24`–`VF-27`  | `plan.toml`, the changed files |

### Step 1: evidence resolves

A test name in the `Tests` cell of a `met` row must be a Go `func Test…` or `func Fuzz…`, a Python
`def test_…` or `async def test_…`, or a Dafny lemma in a tracked file. A name that ends with `*`
(`test_ca21_*`) stands for each test function whose name starts with the text before the `*`, and
one or more must exist. A `met` row must name a test, or carry a marker for evidence that is not a
test function (D2). A row that is not `met` can name tests that do not exist yet.

### Step 2: cited IDs exist

A test whose name or doc comment cites an ID (`TestAE24…`, `test_fl42_…`, `# RS-12`) must cite an ID
that has a row. This catches a row that a merge removed or renumbered.

### Step 3: one table schema

Each `acceptance-criteria.md` has tables with the columns `ID`, `Criterion`, `Status`, `Tests`. The
`Status` cell starts with a word from a fixed list (D1). `telemetry` and `sandbox-fleet-site`
convert in the pull request that turns the rule on; their IDs do not change. This step rewrites two
files that open pull requests also change, thus it goes in when few such pull requests are open.

### Step 4: references resolve

A reference `path:line` or `path:line-line` in a Markdown file under `docs` must name a tracked file
and lines inside it. A link target `](../path)` must exist. The path has one of these forms:

- The full path of a tracked file.
- A short name (`server.go:497`) or the end of a path. It stands for the last path before it in the
  document that ends with that text, or for the only tracked file whose path ends with it. A short
  name that fits neither fails.
- A path in another repository, with the name of the repository before it:
  `substrate:cmd/ateapi/main.go:667-688`. The script has the list of names. It does not read the
  other repository, thus it accepts each path and line there. A short name that stands for such a
  path is accepted too. An unknown repository name fails, thus a typing error does not turn the
  check off.

An address (`127.0.0.1:7777`, `collector.ns:4317`) is not a reference: no tracked file has its
extension. The pull request of this step adds the repository name to the paths of other repositories
that are in `docs`, and corrects the short names that fail. The check cannot tell that a line still
holds the code that the text describes; it removes the references that are plainly dead. A reference
to a symbol (`buildManifests`, `cmd/ate-env/manifest.go`) is more stable than a line; D4 decides if
new references must use that form.

### Step 5: pull request body

A job with no secrets reads the body, the labels and the base commit from the event payload. The
payload has only the number of changed files. Thus the job checks out the pull request with its
history (`fetch-depth: 0`) and reads the changed files and rows with `git diff` from the merge base.

The `## Criteria` section must exist. Each line is `<ID> <verb>` with a verb from `met`, `partial`,
`added`, `changed`, `removed`, or the section is `None: <reason>`. A line can start with `- `, can
have code quotes, and can have a note after the verb. Each ID must have a row at the head of the
pull request; an ID with `removed` must have one at the merge base only. An ID with `met`,
`partial`, `added` or `changed` must have its row changed in the diff.

The job runs on `opened`, `edited`, `synchronize`, `reopened`, `labeled` and `unlabeled`, thus an
edit of the body or a change of the label of step 7 runs it again. It works on a pull request from a
fork.

### Step 6: tests of met rows ran

Each CI job that runs tests writes a report of them:

| Job                                      | Tests                                       | Report                                        |
| ---------------------------------------- | ------------------------------------------- | --------------------------------------------- |
| Go                                       | Go tests and the seed inputs of `Fuzz…`     | `go test -json`                               |
| Go                                       | the `unittest` scripts `hack/verify/test_*` | one line for each test, from a shared runner  |
| Python, OpenHands, Harbor, E2B, Kind E2E | `pytest`                                    | JUnit XML                                     |
| Kind E2E                                 | the `check_…` functions of `hack/ci/e2e.py` | one line for each check                       |
| Dafny models                             | the lemmas                                  | the lemmas that `hack/verify/dafny.py` proved |

A job that needs them reads all the reports together. A test that a `met` row names must have passed
in one report or more and must not have failed in one. A test that a job ran again after a failure
has the result of its last run. Thus a test that one job skips and another job runs passes: the
Python job skips the E2E tests and the Kind E2E job runs them. A test that each job skips fails,
because nothing shows that the row is true. A test with parameters passes when one of its cases
passed and none failed, thus a case that needs a tool such as `openssl` can skip.

`VF-1` to `VF-9` name tests of `hack/verify/test_plans.py`, thus the check needs the report of the
`unittest` scripts from its first day. Evidence that runs on a schedule or by hand carries a marker
(D2).

### Step 7: scope

`plan.toml` gets `scope`: path patterns whose behavior the plan's criteria describe. A pull request
that changes a file under a scope and writes `None` fails, with the plan named. A maintainer can set
the label `no-criteria-change`; the job counts the uses. The step starts as a warning (D5), because
the patterns will be wrong at first.

## Rollout

One pull request for each step, in the order of the table, with one exception: step 3 goes in when
the open pull requests that touch `telemetry` and `sandbox-fleet-site` criteria are merged. Each
pull request marks its rows met and adds its target to the `make` line in `AGENTS.md`. A step that
fails on `main` when it is first run fixes `main` in the same pull request, or lists the rows it
exempts with a reason.

## Decisions

| ID  | Question                                             | Proposal                                                                                                                                                                                                                                                                                                                                     |
| --- | ---------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| D1  | The status words                                     | `open`, `PR`, `partial`, `met`, `not planned`. `deferred`, `follow-up`, `stretch` and `ongoing` map to `open` or `not planned`. `replaced` (`CA-41`), `folded` (`E2B-17`, `E2B-20`) and `out of scope` (`OH-5`) map to `not planned`, with the reason or the row that replaces it after the word: `not planned (replaced by CA-9, CA-10)`.   |
| D2  | Evidence that is not a test function                 | A marker in the `Tests` cell: `manual: <where the run or the review is recorded>`, `ci: <job name>`, `e2e: <check function>`, `docs: <path>` (`CA-55`) or `dafny: <model file>` (`FL-100`, `RS-47`). Step 1 accepts a marker, and the path of `docs:` and `dafny:` must be a tracked file. Step 6 reads the reports for `e2e:` and `dafny:`. |
| D3  | Format of metadata                                   | TOML, read with `tomllib`. Decided by #310. Front matter in `acceptance-criteria.md` needs a YAML parser, which the standard library does not have, and `go-client-parity` has no such file. `plan.toml` has only the metadata of the plan; the scripts read the criteria from the Markdown tables.                                          |
| D4  | Line references in new text                          | Permit them. Step 4 finds the dead ones. A rule against them needs a rewrite of 225 references.                                                                                                                                                                                                                                              |
| D5  | Warning period                                       | Steps 1 to 4 fail from the first day, because they pass on `main` when they merge. Steps 5 to 7 warn for two weeks.                                                                                                                                                                                                                          |
| D6  | Required check                                       | Steps 0 to 4 run in the Go job, which is required. Steps 5 and 7 are one new job and step 6 is another; add each to the ruleset after its warning period. A required check does not run again when `main` moves (see Not in this plan).                                                                                                      |
| D7  | A reviewer that is a model, run on each pull request | Not in this plan. The seven checks are deterministic.                                                                                                                                                                                                                                                                                        |

## Not in this plan

- A check that a criterion is true. The checks show that the evidence exists and ran.
- A check between two open pull requests. A duplicate ID fails on the second pull request when CI
  runs on it after the first one merges. The ruleset of `main` does not require an up-to-date
  branch, and `main` has no merge queue. Thus, when both have a green run against the same `main`
  and `git` finds no conflict, both can merge, and the CI run on `main` finds the duplicate. A merge
  queue (with `merge_group` in `.github/workflows/ci.yaml`) or strict status checks close this gap.
  Each is a change of the repository settings.
- New Dafny models. `make verify-dafny-drift` already covers the modelled code.
