# Plan: verification of plans and criteria in CI

Status: proposal against `main` at `b264b668`. The criteria are rows `VF-1` to `VF-27` of
[acceptance-criteria.md](./acceptance-criteria.md). `VF-1` to `VF-9` describe the check that #310
adds. Decisions `D1` to `D7` are proposals until the review.

## Goal

A pull request cannot merge when the plans, the criteria and the code disagree in a way that a
script can see.

- CUJ 1: As a reviewer, I should not have to check by hand that a criteria ID is new, that a test a
  row names exists, or that a line reference still points at the code, so that my review time goes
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
| Status lines that pin a commit (`main` at `<sha>`) under `docs/plans` | 24    |

The 66 rows name a test file, a CI job or a manual run. The two other tables have no `Status` column
of the common form, thus the counts for `met` rows do not include them.

### Faults that reviews found by hand in December 2026

- Two pull requests used `FL-103` and `FL-104` for different criteria.
- A merge commit reverted a row to an older text.
- Line references in plan documents pointed at lines that moved. This was the most frequent nit.
- A pull request merged rows with a prefix that its plan did not own (found by `make verify-plans`
  on the branch of #310).

## Design

Seven checks. Each is a rule set of one script under `hack/verify`, with unit tests next to it, a
`make` target and a line in the Go CI job. Each uses the standard library only. A violation names
the rule, the file and the line.

| Step | Check                 | Script                     | Rows             | Reads                          |
| ---- | --------------------- | -------------------------- | ---------------- | ------------------------------ |
| 0    | Plan metadata and IDs | `hack/verify/plans.py`     | `VF-1` to `VF-9` | `docs/plans`                   |
| 1    | Evidence resolves     | `hack/verify/criteria.py`  | `VF-10`, `VF-11` | criteria rows, test files      |
| 2    | Cited IDs exist       | `hack/verify/criteria.py`  | `VF-12`          | test files                     |
| 3    | One table schema      | `hack/verify/criteria.py`  | `VF-13`, `VF-14` | criteria files                 |
| 4    | References resolve    | `hack/verify/citations.py` | `VF-15`, `VF-16` | `docs/plans`, `docs`           |
| 5    | Pull request body     | `hack/verify/pr_body.py`   | `VF-17`–`VF-20`  | the pull request event         |
| 6    | Tests of met rows ran | `hack/verify/ran.py`       | `VF-21`–`VF-23`  | test reports of the CI jobs    |
| 7    | Scope                 | `hack/verify/pr_body.py`   | `VF-24`–`VF-27`  | `plan.toml`, the changed files |

### Step 1: evidence resolves

A test name in the `Tests` cell of a `met` row must be a Go `func Test…`, `func Fuzz…`, a Python
`def test_…` or a Dafny lemma in a tracked file. A `met` row must name one, or carry a marker for
evidence that is not a test function (D2). A row that is not `met` can name tests that do not exist
yet.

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
and lines inside it. A link target `](../path)` must exist. The check cannot tell that a line still
holds the code that the text describes; it removes the references that are plainly dead. A reference
to a symbol (`buildManifests`, `cmd/ate-env/manifest.go`) is more stable than a line; D4 decides if
new references must use that form.

### Step 5: pull request body

A job with no secrets reads the event payload: the body and the list of changed files. The
`## Criteria` section must exist. Each line is `<ID> <verb>` with a verb from `met`, `partial`,
`added`, `changed`, `removed`, or the section is `None: <reason>`. Each ID must have a row at the
head of the pull request. An ID with `met` must have its row changed in the diff. The job runs on
`opened`, `edited`, `synchronize` and `reopened`, thus an edit of the body runs it again. It works
on a pull request from a fork.

### Step 6: tests of met rows ran

The Go job writes `go test -json` and the Python jobs write a JUnit report. A job that needs both
reads them and fails when a test that a `met` row names did not run, was skipped or failed. A row
whose test runs only in the Kind E2E job or on a schedule carries a marker (D2), and the check reads
the report of that job when it ran.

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

| ID  | Question                                             | Proposal                                                                                                                            |
| --- | ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| D1  | The status words                                     | `open`, `PR`, `partial`, `met`, `not planned`. `deferred`, `follow-up`, `stretch` and `ongoing` map to `open` or `not planned`.     |
| D2  | Evidence that is not a test function                 | A marker in the `Tests` cell: `manual: <where the run is recorded>`, `ci: <job name>`, `e2e: <test name>`. Step 1 accepts a marker. |
| D3  | Format of metadata                                   | TOML, read with `tomllib`. Decided by #310.                                                                                         |
| D4  | Line references in new text                          | Permit them. Step 4 keeps them alive. A rule against them needs a rewrite of 225 references.                                        |
| D5  | Warning period                                       | Steps 1 to 4 fail from the first day, because they pass on `main` when they merge. Steps 5 to 7 warn for two weeks.                 |
| D6  | Required check                                       | The steps run in the Go job, which is required. Step 5 is a new job; add it to the ruleset after its warning period.                |
| D7  | A reviewer that is a model, run on each pull request | Not in this plan. The seven checks are deterministic.                                                                               |

## Not in this plan

- A check that a criterion is true. The checks show that the evidence exists and ran.
- A check between two open pull requests. A duplicate ID fails on the second pull request after the
  first one merges.
- New Dafny models. `make verify-dafny-drift` already covers the modelled code.
