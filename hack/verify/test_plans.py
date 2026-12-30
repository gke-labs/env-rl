#!/usr/bin/env python3
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests of hack/verify/plans.py: each rule passes a tree that follows it and
names a violation in one that does not. Standard library only, so the Go CI
job runs it without the Python test environment:

    python3 hack/verify/test_plans.py
"""

from __future__ import annotations

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import plans

API_TOML = 'title = "The API"\nowner = "a-login"\nprefixes = ["AE", "WF"]\n'
API_ROWS = """\
# Criteria

| ID   | Criterion | Status | Tests |
| ---- | --------- | ------ | ----- |
| AE-1 | one       | open   |       |
| AE-2 | two       | open   |       |

| ID     | Criterion | Status | Tests |
| ------ | --------- | ------ | ----- |
| `WF-1` | three     | open   |       |
"""
PARITY_TOML = 'title = "Parity"\nowner = "b"\nprefixes = []\n'


class Tree:
    """A repository root with docs/plans/api and docs/plans/parity, and the index."""

    def __init__(self, case: unittest.TestCase):
        tmp = tempfile.TemporaryDirectory()
        case.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.write("api/plan.toml", API_TOML)
        self.write("api/acceptance-criteria.md", API_ROWS)
        self.write("parity/plan.toml", PARITY_TOML)
        self.write("parity/README.md", "# Parity\n")
        self.update()

    def write(self, rel: str, text: str) -> None:
        path = self.root / plans.PLANS_DIR / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def update(self) -> None:
        loaded, _ = plans.load(self.root)
        self.write("README.md", plans.render(loaded))

    def check(self) -> list[str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            code = plans.main(["--root", str(self.root)])
        out = err.getvalue().splitlines()
        if code == 0:
            assert out == [], out
            return []
        assert out[-1] == f"{len(out) - 1} violations in docs/plans", out
        return out[:-1]


class Rules(unittest.TestCase):
    def test_a_tree_that_follows_the_rules_passes(self):
        self.assertEqual(Tree(self).check(), [])

    def test_plan_file(self):
        tree = Tree(self)
        tree.write("new/README.md", "# New\n")
        tree.write("loose.md", "# Loose\n")
        out = tree.check()
        self.assertEqual(len(out), 2, out)
        self.assertIn("plan-file: docs/plans/loose.md is not in a plan directory", out)
        self.assertIn("plan-file: docs/plans/new/ has no plan.toml", out)

    def test_plan_invalid(self):
        cases = {
            'title = "x"\nowner = "a"\n': "no 'prefixes'",
            'owner = "a"\nprefixes = []\n': "no 'title'",
            'title = "x"\nprefixes = []\n': "no 'owner'",
            'title = "x"\nowner = "a"\nprefixes = []\nstatus = "done"\n': "unknown key 'status'",
            'title = " "\nowner = "a"\nprefixes = []\n': "title must be one line",
            'title = "a | b"\nowner = "a"\nprefixes = []\n': "title must be one line",
            'title = """a\nb"""\nowner = "a"\nprefixes = []\n': "title must be one line",
            'title = "a\\rb"\nowner = "a"\nprefixes = []\n': "title must be one line",
            'title = "x"\nowner = "a--b"\nprefixes = []\n': "owner must be a GitHub login",
            'title = "x"\nowner = "a-"\nprefixes = []\n': "owner must be a GitHub login",
            f'title = "x"\nowner = "{"a" * 40}"\nprefixes = []\n': "owner must be a GitHub login",
            'title = "x"\nowner = "a"\nprefixes = ["ABCDE"]\n': "prefixes must be a list",
            'title = "x"\nowner = "a b"\nprefixes = []\n': "owner must be a GitHub login",
            'title = "x"\nowner = "@a"\nprefixes = []\n': "owner must be a GitHub login",
            'title = "x"\nowner = "a"\nprefixes = "AE"\n': "prefixes must be a list",
            'title = "x"\nowner = "a"\nprefixes = ["ae"]\n': "prefixes must be a list",
            'title = "x"\nowner = "a"\nprefixes = ["A"]\n': "prefixes must be a list",
            'title = "x"\nowner = "a"\nprefixes = ["AE", "AE"]\n': "a prefix is there twice",
            'title = "x\n': "plan-invalid: docs/plans/parity/plan.toml:",
        }
        for text, want in cases.items():
            with self.subTest(text=text):
                tree = Tree(self)
                tree.write("parity/plan.toml", text)
                out = tree.check()
                self.assertEqual(len(out), 1, out)
                self.assertTrue(out[0].startswith("plan-invalid: docs/plans/parity/plan.toml: "), out)
                self.assertIn(want, out[0])

    def test_plan_invalid_owner_of_39_characters_passes(self):
        tree = Tree(self)
        tree.write("parity/plan.toml", PARITY_TOML.replace('"b"', f'"{"a" * 39}"'))
        tree.update()
        self.assertEqual(tree.check(), [])

    def test_plan_invalid_gives_no_prefix_messages(self):
        tree = Tree(self)
        tree.write("api/plan.toml", 'title = "The API"\nowner = "a-login"\n')
        self.assertEqual(tree.check(), ["plan-invalid: docs/plans/api/plan.toml: no 'prefixes'"])
        tree.write("api/plan.toml", 'title = "The API\n')  # does not parse
        (v,) = tree.check()
        self.assertTrue(v.startswith("plan-invalid: docs/plans/api/plan.toml: "), v)

    def test_files_that_are_not_utf8(self):
        tree = Tree(self)
        (tree.root / plans.PLANS_DIR / "parity/plan.toml").write_bytes(b'title = "\xff"\n')
        (tree.root / plans.PLANS_DIR / "api/acceptance-criteria.md").write_bytes(b"| AE-1 | \xff |\n")
        self.assertEqual(
            sorted(tree.check()),
            [
                "plan-invalid: docs/plans/parity/plan.toml: the file is not UTF-8",
                "row-format: docs/plans/api/acceptance-criteria.md: the file is not UTF-8",
            ],
        )

    def test_plan_directory_name(self):
        for name in ("My Plan", "a|b", "-x", "A"):
            with self.subTest(name=name):
                tree = Tree(self)
                tree.write(f"{name}/plan.toml", PARITY_TOML)
                (v,) = tree.check()
                self.assertEqual(v, f"plan-file: docs/plans/{name}/ must have a name of lower-case letters, digits and '-'")

    def test_row_format(self):
        cases = [
            *("**AE-9**", "[AE-9](#ae-9)", "AE-9a", "AE-09", "ae-9", "ABCDE-9", "A-9", "AE-9.1", "AE-\u0661"),
            *("~~AE-9~~", "~~`AE-9`~~", "AE-9 (removed)", "AE-9, AE-10", "`AE-9`, `AE-10`", "AE-9 to 10", "\\*AE-9"),
            *('<a id="ae-9"></a>AE-9', '<a id="ae-9"></a> `AE-9`', "` AE-9 `", "AE\u20119", "AE\u20139", "AE\u22129"),
        ]
        for cell in cases:
            with self.subTest(cell=cell):
                tree = Tree(self)
                tree.write("api/acceptance-criteria.md", API_ROWS + f"| {cell} | x | open | |\n")
                out = tree.check()
                if cell == "AE-\u0661":  # not an ASCII digit: not ID-like, and not a row
                    self.assertEqual(out, [])
                    continue
                self.assertEqual(
                    out,
                    [f"row-format: docs/plans/api/acceptance-criteria.md:11: the first cell {cell!r} is not a plain criteria ID"],
                )

    def test_one_id_in_two_plans(self):
        tree = Tree(self)
        tree.write("parity/acceptance-criteria.md", "| AE-1 | again |\n")
        self.assertEqual(
            tree.check(),
            [
                (
                    "prefix-unowned: docs/plans/parity/acceptance-criteria.md has 1 AE- rows, "
                    "and AE is not in the prefixes of its plan.toml"
                ),
                "id-duplicate: AE-1 is in 2 rows (api, parity)",
            ],
        )

    def test_prefix_shared(self):
        tree = Tree(self)
        tree.write("parity/plan.toml", 'title = "Parity"\nowner = "b"\nprefixes = ["WF"]\n')
        tree.write("parity/acceptance-criteria.md", "| WF-9 | x |\n")
        self.assertEqual(tree.check(), ["prefix-shared: WF is a prefix of api, parity"])

    def test_prefix_unowned(self):
        tree = Tree(self)
        tree.write("api/acceptance-criteria.md", API_ROWS + "| TS-1 | four | open | |\n| TS-2 | five | open | |\n")
        (v,) = tree.check()
        self.assertIn("prefix-unowned: docs/plans/api/acceptance-criteria.md has 2 TS- rows", v)

    def test_prefix_unused(self):
        tree = Tree(self)
        tree.write("api/plan.toml", API_TOML.replace('"WF"', '"WF", "TS"'))
        self.assertEqual(tree.check(), ["prefix-unused: docs/plans/api/plan.toml owns TS, and no criteria row has it"])

    def test_id_duplicate_in_one_plan(self):
        tree = Tree(self)
        tree.write("api/acceptance-criteria.md", API_ROWS + "| AE-2 | again | open | |\n")
        self.assertEqual(tree.check(), ["id-duplicate: AE-2 is in 2 rows (api)"])

    def test_a_new_criteria_row_does_not_change_the_index(self):
        tree = Tree(self)
        tree.write("api/acceptance-criteria.md", API_ROWS + "| AE-3 | new | open | |\n")
        self.assertEqual(tree.check(), [])

    def test_index_stale(self):
        for change in ("title", "missing"):
            with self.subTest(change=change):
                tree = Tree(self)
                if change == "title":
                    tree.write("api/plan.toml", API_TOML.replace("The API", "The server"))
                else:
                    (tree.root / plans.PLANS_DIR / "README.md").unlink()
                (v,) = tree.check()
                self.assertTrue(v.startswith("index-stale: docs/plans/README.md"), v)
                tree.update()
                self.assertEqual(tree.check(), [])


class Rows(unittest.TestCase):
    def test_a_criteria_row_starts_with_an_id_cell(self):
        text = """\
| AE-1 | a |
| `E2B-12` | b |
|AC-3| c |
  | AE-10 | an indented row |
| AE-4 to AE-6 | a range is not a row |
| `AE-4` to `AE-6` | a range in code quotes |
| see AE-7 | text |
AE-9 | no table |
| Path | ate-env |
| pre-flight | a word with a hyphen |
| ~~old~~ | text with markup |
| gpt-4 model | a name with a number, then text |
"""
        self.assertEqual(plans.criteria_rows(text, "f"), (["AE-1", "E2B-12", "AC-3", "AE-10"], []))


class Index(unittest.TestCase):
    def test_render(self):
        loaded, bad = plans.load(Tree(self).root)
        self.assertEqual(bad, [])
        text = plans.render(loaded)
        self.assertTrue(text.startswith("# Plans\n\n"))
        self.assertIn(
            "\n\n"
            "| Plan | Title | Owner | Prefixes |\n"
            "| --- | --- | --- | --- |\n"
            "| [`api`](./api/) | The API | a-login | `AE`, `WF` |\n"
            "| [`parity`](./parity/) | Parity | b | none |\n",
            text,
        )
        self.assertTrue(text.endswith("| none |\n"))

    def test_a_change_to_one_plan_changes_one_line(self):
        tree = Tree(self)
        before = plans.render(plans.load(tree.root)[0]).splitlines()
        tree.write("parity/plan.toml", PARITY_TOML.replace("Parity", "A much longer title than any other"))
        after = plans.render(plans.load(tree.root)[0]).splitlines()
        self.assertEqual([i for i, (a, b) in enumerate(zip(before, after)) if a != b], [len(before) - 1])
        self.assertLessEqual(max(len(line) for line in plans.INDEX_INTRO.splitlines()), 100)


class Main(unittest.TestCase):
    def run_main(self, *argv: str) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            code = plans.main(list(argv))
        return code, err.getvalue()

    def test_update_writes_the_index_and_check_passes(self):
        tree = Tree(self)
        tree.write("api/plan.toml", API_TOML.replace("The API", "The server"))
        code, err = self.run_main("--root", str(tree.root))
        self.assertEqual(code, 1)
        self.assertIn("index-stale", err)
        self.assertIn("1 violations in docs/plans", err)
        self.assertEqual(self.run_main("--root", str(tree.root), "--update"), (0, ""))
        self.assertEqual(self.run_main("--root", str(tree.root)), (0, ""))

    def test_update_refuses_metadata_that_is_wrong(self):
        tree = Tree(self)
        before = (tree.root / plans.PLANS_DIR / "README.md").read_text()
        tree.write("api/plan.toml", API_TOML.replace('"AE", ', ""))
        code, err = self.run_main("--root", str(tree.root), "--update")
        self.assertEqual(code, 1)
        self.assertIn("prefix-unowned", err)
        self.assertEqual((tree.root / plans.PLANS_DIR / "README.md").read_text(), before)

    def test_the_repository_passes(self):
        self.assertEqual(self.run_main(), (0, ""))


if __name__ == "__main__":
    unittest.main()
