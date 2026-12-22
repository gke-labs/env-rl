# Verification of plans and criteria in CI: acceptance criteria

Status: describes `main` at `b264b668`. `VF-1` to `VF-9` are met by #310. The other rows are open;
the pull request that meets a row adds its tests and marks it met. The plan is in
[README.md](./README.md).

## Scope

Scripts under `hack/verify` that read `docs/plans`, the test files and the pull request event, their
`make` targets, and the CI jobs that run them. Each script has unit tests that build a small tree,
and one test that runs the script on the repository. The rows say what fails; a tree that follows
the rules passes with exit code 0.

Status values: **open** (planned, no pull request), **PR** (an open pull request meets it), **met**
(on `main`, with the tests named).

## Plan metadata and IDs

| ID   | Criterion                                                                                                                                                                                                                                                                                                                                                                               | Status      | Tests                                                                                                                     |
| ---- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------- |
| VF-1 | `make verify-plans` fails with `plan-file` when a directory under `docs/plans` has no `plan.toml`, when its name has a character other than lower-case letters, digits and `-`, or when a file other than `README.md` is directly under `docs/plans`.                                                                                                                                   | met by #310 | `test_plan_file`, `test_plan_directory_name`                                                                              |
| VF-2 | It fails with `plan-invalid` when a `plan.toml` is not UTF-8, does not parse, lacks `title`, `owner` or `prefixes`, has another key, has a title that is empty, has a `\|` or has more than one line, has an owner that cannot be a GitHub login (more than 39 characters, `--`, or a `-` at an end), or has a prefix that is not 2 to 4 capitals and digits or is there twice.         | met by #310 | `test_plan_invalid`, `test_plan_invalid_owner_of_39_characters_passes`, `test_files_that_are_not_utf8`                    |
| VF-3 | It fails with `prefix-shared` when two plans own one prefix, and names both plans.                                                                                                                                                                                                                                                                                                      | met by #310 | `test_prefix_shared`                                                                                                      |
| VF-4 | It fails with `prefix-unowned` when a criteria row of a plan has a prefix that is not in the `prefixes` of its `plan.toml`, and with `prefix-unused` when an owned prefix has no row. A plan whose `plan.toml` is invalid, or whose criteria file cannot be read, gets neither message.                                                                                                 | met by #310 | `test_prefix_unowned`, `test_prefix_unused`, `test_plan_invalid_gives_no_prefix_messages`, `test_files_that_are_not_utf8` |
| VF-5 | It fails with `id-duplicate` when one criteria ID is in two rows, in one plan or in two, and names the plans.                                                                                                                                                                                                                                                                           | met by #310 | `test_id_duplicate_in_one_plan`, `test_one_id_in_two_plans`                                                               |
| VF-6 | A criteria row is a table row of `acceptance-criteria.md` whose first cell is one ID, plain or in code quotes. A row whose first cell starts like an ID and is not one (bold, a link, a suffix, a leading zero, lower case, a prefix of 1 or 5 characters) fails with `row-format` and its line number. A range (`AE-4 to AE-6`) and a word with a hyphen are not rows and do not fail. | met by #310 | `test_row_format`, `test_a_criteria_row_starts_with_an_id_cell`                                                           |
| VF-7 | It fails with `index-stale` when `docs/plans/README.md` is absent or differs by a byte from the rendered index. `hack/verify/plans.py --update` writes the index, and writes nothing when another rule fails.                                                                                                                                                                           | met by #310 | `test_index_stale`, `test_update_writes_the_index_and_check_passes`, `test_update_refuses_metadata_that_is_wrong`         |
| VF-8 | The index has one line for each plan with its link, title, owner and prefixes. A change to one `plan.toml` changes one line of the index. A new criteria row changes no line.                                                                                                                                                                                                           | met by #310 | `test_render`, `test_a_change_to_one_plan_changes_one_line`, `test_a_new_criteria_row_does_not_change_the_index`          |
| VF-9 | The repository passes `make verify-plans`, and the Go CI job runs the target.                                                                                                                                                                                                                                                                                                           | met by #310 | `test_the_repository_passes`                                                                                              |

## Evidence and cited IDs

| ID    | Criterion                                                                                                                                                                                                                                                                                      | Status | Tests |
| ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----- |
| VF-10 | `make verify-criteria` fails with `evidence-missing` when the `Tests` cell of a `met` row names a test that is not a Go `func Test…` or `func Fuzz…`, a Python `def test_…` or a Dafny lemma in a tracked file. The message names the row and the test. A row that is not `met` does not fail. | open   |       |
| VF-11 | It fails with `evidence-none` when a `met` row names no test and has no marker of decision `D2` (`manual:`, `ci:`, `e2e:`).                                                                                                                                                                    | open   |       |
| VF-12 | It fails with `id-unknown` when the name or the doc comment of a test cites a criteria ID that has no row. An ID-like text whose prefix no plan owns does not fail.                                                                                                                            | open   |       |

## One table schema

| ID    | Criterion                                                                                                                                                                                                                                      | Status | Tests |
| ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----- |
| VF-13 | `make verify-criteria` fails with `table-schema` when a table of an `acceptance-criteria.md` that has a criteria row does not have the columns `ID`, `Criterion`, `Status`, `Tests` in that order. A table with no criteria row does not fail. | open   |       |
| VF-14 | It fails with `status-unknown` when the `Status` cell of a criteria row does not start with a word of decision `D1`.                                                                                                                           | open   |       |

## References

| ID    | Criterion                                                                                                                                                                                                                                                                     | Status | Tests |
| ----- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----- |
| VF-15 | `make verify-citations` fails with `citation-file` when a Markdown file under `docs` has a reference `path:line` or a relative link whose path is not a tracked file or directory. A path in a fenced code block, a URL and a path with a placeholder (`<name>`) do not fail. | open   |       |
| VF-16 | It fails with `citation-line` when a reference `path:line` or `path:line-line` names a line past the end of the file, or a range whose end is before its start.                                                                                                               | open   |       |

## Pull request body

| ID    | Criterion                                                                                                                                                                                                                                    | Status | Tests |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----- |
| VF-17 | The pull request job fails with `criteria-section` when the body has no `## Criteria` section, or when the section is empty or holds only the template comment.                                                                              | open   |       |
| VF-18 | It fails with `criteria-line` when a line of the section is not `<ID> <verb>` with a verb from `met`, `partial`, `added`, `changed`, `removed`, and the section is not `None: <reason>` with a reason.                                       | open   |       |
| VF-19 | It fails with `id-unknown` when an ID of the section has no row at the head of the pull request. An ID with `removed` must have a row at the merge base and none at the head.                                                                | open   |       |
| VF-20 | It fails with `row-not-updated` when an ID with `met`, `partial`, `added` or `changed` has a row that the diff of the pull request does not change. The job reads the event payload and no secret, and it runs again on an edit of the body. | open   |       |

## Tests of met rows ran

| ID    | Criterion                                                                                                                                                                                                      | Status | Tests |
| ----- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----- |
| VF-21 | The Go CI job writes a `go test -json` report and each Python CI job writes a JUnit report, as artifacts of the run.                                                                                           | open   |       |
| VF-22 | A job after them fails with `test-not-run` when a test that a `met` row names is in no report, and with `test-not-passed` when a report has it as skipped or failed. The message names the row and the test.   | open   |       |
| VF-23 | A row with a marker `e2e:` is checked against the report of the Kind E2E job when that job ran in the same workflow run, and is not checked when it did not run. A row with `manual:` or `ci:` is not checked. | open   |       |

## Scope

| ID    | Criterion                                                                                                                                                                         | Status | Tests |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ----- |
| VF-24 | `plan.toml` accepts a key `scope`, a list of path patterns. `make verify-plans` fails with `plan-invalid` when a pattern matches no tracked file.                                 | open   |       |
| VF-25 | The pull request job reports `scope-touched` when the pull request changes a file under the scope of a plan and its `## Criteria` section is `None`. The message names the plans. | open   |       |
| VF-26 | With the label `no-criteria-change` on the pull request, `scope-touched` is not reported, and the job summary counts the label as a bypass.                                       | open   |       |
| VF-27 | For the warning period of decision `D5`, `scope-touched` and the rules of `VF-17` to `VF-20` are in the job summary and the job passes. After it, they fail the job.              | open   |       |
