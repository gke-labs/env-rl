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

"""Verify the plan metadata under docs/plans and the index made from it.

Each directory docs/plans/<name>/ has a plan.toml:

    title = "ate-env-api: derived templates, guest wake, probes"
    owner = "a-github-login"
    prefixes = ["AE", "WF"]

`prefixes` are the criteria ID prefixes the plan owns. A criteria row is a
table row of docs/plans/<name>/acceptance-criteria.md whose first cell is an ID
(`AE-4`, `AC-15`, `E2B-9`).

The rules, each named in the message of a violation:

  plan-file       Each directory under docs/plans has a plan.toml and a name
                  of lower-case letters, digits and '-'. Nothing else is
                  directly under docs/plans but README.md.
  plan-invalid    plan.toml is UTF-8, parses, has exactly the keys above, a
                  title of one line with no '|', an owner that can be a GitHub
                  login, and prefixes of 2 to 4 capitals and digits.
  row-format      A table row of acceptance-criteria.md whose first cell looks
                  like an ID is a criteria row: the ID is plain or in code
                  quotes, with nothing else in the cell (no strikethrough, note
                  or second ID) and no leading zero. A range is not a row.
  prefix-shared   No two plans own the same prefix.
  prefix-unowned  The prefix of each criteria row is one its plan owns.
  prefix-unused   Each prefix a plan owns has at least one criteria row.
  id-duplicate    A criteria ID occurs in one row only.
  index-stale     docs/plans/README.md equals the index this script renders.
                  `hack/verify/plans.py --update` writes it. After a merge
                  conflict in the index, take either side and run that.

A plan whose plan.toml is invalid gets no prefix messages, and the index is
checked only when all other rules pass.

Standard library only; tomllib needs Python 3.11 or later.
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from collections import Counter
from pathlib import Path

PLANS_DIR = "docs/plans"
PLAN_FILE = "plan.toml"
CRITERIA_FILE = "acceptance-criteria.md"
INDEX_FILE = "README.md"

KEYS = {"title", "owner", "prefixes"}
PREFIX_RE = re.compile(r"[A-Z][A-Z0-9]{1,3}")
# The first cell of a criteria row: an ID, alone, with or without code quotes.
ROW_RE = re.compile(r"^\|\s*`?([A-Z][A-Z0-9]{1,3})-([1-9][0-9]*|0)`?\s*\|")
# What can come before an ID in a first cell: markup, a backslash, an HTML tag.
MARKUP_RE = re.compile(r"\A(?:[\s*_~`\[\\]|<[^>]*>)+")
# The hyphens and dashes that look like '-'.
DASHES = dict.fromkeys(map(ord, "\u2010\u2011\u2012\u2013\u2014\u2212"), "-")
# A first cell, with no markup before it, that is one ID-like word, or that is
# an ID with text after it. `AE-4 to AE-6` is a range and not a row.
ID_WORD_RE = re.compile(r"[A-Za-z][A-Za-z0-9]*-[0-9]+\S*")
ID_TEXT_RE = re.compile(r"[A-Z][A-Z0-9]{1,3}-[0-9]+(?![A-Za-z0-9])")
RANGE_RE = re.compile(r"`?[A-Z][A-Z0-9]{1,3}-[0-9]+`? to `?[A-Z][A-Z0-9]{1,3}-[0-9]+`?")
NAME_RE = re.compile(r"[a-z0-9][a-z0-9-]*")
# A GitHub login: at most 39 letters, digits and single '-', none at an end.
OWNER_RE = re.compile(r"(?!.*--)[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?")

INDEX_INTRO = """\
# Plans

One row for each plan directory. `hack/verify/plans.py` renders this file from the `plan.toml` of
each plan. Do not edit the file. After a change to a `plan.toml`, run
`hack/verify/plans.py --update`. `make verify-plans` fails when the file is stale. After a merge
conflict in this file, take either side and run the same command.

A new plan adds a directory with a `plan.toml`: a `title`, the GitHub login of the `owner`, and the
`prefixes` of its criteria IDs. A prefix belongs to one plan. [AGENTS.md](../../AGENTS.md) has the
rules for criteria.
"""

INDEX_HEADER = ("Plan", "Title", "Owner", "Prefixes")


class Plan:
    def __init__(self, name: str):
        self.name = name
        self.title = ""
        self.owner = ""
        self.prefixes: list[str] = []
        self.valid = True  # the plan.toml is valid and the criteria file was read
        self.ids: list[str] = []  # one entry for each criteria row, in file order


def looks_like_id(cell: str) -> bool:
    """Whether a first cell that is not a plain ID starts like one."""
    if RANGE_RE.fullmatch(cell):
        return False
    bare = MARKUP_RE.sub("", cell)
    bare = bare.translate(DASHES)
    return bool(ID_WORD_RE.fullmatch(bare) or ID_TEXT_RE.match(bare))


def criteria_rows(text: str, where: str) -> tuple[list[str], list[str]]:
    """The IDs of the criteria rows of one file and its row-format violations."""
    ids, out = [], []
    for number, line in enumerate(text.splitlines(), 1):
        line = line.lstrip()
        m = ROW_RE.match(line)
        if m:
            ids.append(f"{m.group(1)}-{m.group(2)}")
        elif line.startswith("|") and line.count("|") > 1 and looks_like_id(cell := line.split("|")[1].strip()):
            out.append(f"row-format: {where}:{number}: the first cell {cell!r} is not a plain criteria ID")
    return ids, out


def read(path: Path) -> str | None:
    """The text of a file, or None when it is not UTF-8."""
    try:
        return path.read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return None


def parse_plan(name: str, text: str) -> tuple[Plan, list[str]]:
    """The plan of one plan.toml and the plan-invalid violations in it."""
    plan = Plan(name)
    where = f"{PLANS_DIR}/{name}/{PLAN_FILE}"
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        plan.valid = False
        return plan, [f"plan-invalid: {where}: {e}"]
    out = []
    for key in sorted(set(data) - KEYS):
        out.append(f"plan-invalid: {where}: unknown key {key!r}")
    for key in sorted(KEYS - set(data)):
        out.append(f"plan-invalid: {where}: no {key!r}")
    title = data.get("title", "")
    if "title" in data and not (isinstance(title, str) and title.strip() and not set("|\n\r") & set(title)):
        out.append(f"plan-invalid: {where}: title must be one line of text with no '|'")
    else:
        plan.title = title.strip() if isinstance(title, str) else ""
    owner = data.get("owner", "")
    if "owner" in data and not (isinstance(owner, str) and OWNER_RE.fullmatch(owner)):
        out.append(f"plan-invalid: {where}: owner must be a GitHub login")
    else:
        plan.owner = owner if isinstance(owner, str) else ""
    prefixes = data.get("prefixes", [])
    if "prefixes" in data:
        if not isinstance(prefixes, list) or not all(isinstance(p, str) and PREFIX_RE.fullmatch(p) for p in prefixes):
            out.append(f"plan-invalid: {where}: prefixes must be a list such as [\"AE\", \"WF\"]")
        elif len(set(prefixes)) != len(prefixes):
            out.append(f"plan-invalid: {where}: a prefix is there twice")
        else:
            plan.prefixes = list(prefixes)
    plan.valid = not out
    return plan, out


def load(root: Path) -> tuple[list[Plan], list[str]]:
    """The plans under root, by name, and the violations of the rules of one file."""
    plans, out = [], []
    base = root / PLANS_DIR
    for entry in sorted(base.iterdir()):
        if entry.name.startswith("."):
            continue
        if not entry.is_dir():
            if entry.name != INDEX_FILE:
                out.append(f"plan-file: {PLANS_DIR}/{entry.name} is not in a plan directory")
            continue
        where = f"{PLANS_DIR}/{entry.name}"
        if not NAME_RE.fullmatch(entry.name):
            out.append(f"plan-file: {where}/ must have a name of lower-case letters, digits and '-'")
            continue
        plan_file = entry / PLAN_FILE
        if not plan_file.is_file():
            out.append(f"plan-file: {where}/ has no {PLAN_FILE}")
            continue
        text = read(plan_file)
        if text is None:
            plan, bad = Plan(entry.name), [f"plan-invalid: {where}/{PLAN_FILE}: the file is not UTF-8"]
            plan.valid = False
        else:
            plan, bad = parse_plan(entry.name, text)
        out += bad
        criteria = entry / CRITERIA_FILE
        if criteria.is_file():
            text = read(criteria)
            if text is None:
                out.append(f"row-format: {where}/{CRITERIA_FILE}: the file is not UTF-8")
                plan.valid = False  # its rows are not known, so no prefix messages
            else:
                plan.ids, bad = criteria_rows(text, f"{where}/{CRITERIA_FILE}")
                out += bad
        plans.append(plan)
    return plans, out


def check_prefixes(plans: list[Plan]) -> list[str]:
    out = []
    owners: dict[str, list[str]] = {}
    for plan in plans:
        for prefix in plan.prefixes:
            owners.setdefault(prefix, []).append(plan.name)
    for prefix, names in sorted(owners.items()):
        if len(names) > 1:
            out.append(f"prefix-shared: {prefix} is a prefix of {', '.join(names)}")
    for plan in plans:
        if not plan.valid:
            continue
        used = Counter(i.split("-")[0] for i in plan.ids)
        for prefix in sorted(set(used) - set(plan.prefixes)):
            out.append(
                f"prefix-unowned: {PLANS_DIR}/{plan.name}/{CRITERIA_FILE} has {used[prefix]} "
                f"{prefix}- rows, and {prefix} is not in the prefixes of its {PLAN_FILE}"
            )
        for prefix in plan.prefixes:
            if prefix not in used:
                out.append(f"prefix-unused: {PLANS_DIR}/{plan.name}/{PLAN_FILE} owns {prefix}, and no criteria row has it")
    return out


def check_ids(plans: list[Plan]) -> list[str]:
    seen: dict[str, list[str]] = {}
    for plan in plans:
        for i in plan.ids:
            seen.setdefault(i, []).append(plan.name)
    return [
        f"id-duplicate: {i} is in {len(names)} rows ({', '.join(sorted(set(names)))})"
        for i, names in sorted(seen.items())
        if len(names) > 1
    ]


def table(header: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    """A Markdown table with no padding, so that a change to one plan changes one line."""

    def line(cells) -> str:
        return "| " + " | ".join(cells) + " |"

    return "\n".join([line(header), line("---" for _ in header), *(line(r) for r in rows)]) + "\n"


def render(plans: list[Plan]) -> str:
    rows = [
        (
            f"[`{p.name}`](./{p.name}/)",
            p.title,
            p.owner,
            ", ".join(f"`{x}`" for x in p.prefixes) or "none",
        )
        for p in plans
    ]
    return f"{INDEX_INTRO}\n{table(INDEX_HEADER, rows)}"


def check_index(root: Path, plans: list[Plan]) -> list[str]:
    index = root / PLANS_DIR / INDEX_FILE
    if not index.is_file() or index.read_bytes() != render(plans).encode():
        return [f"index-stale: {PLANS_DIR}/{INDEX_FILE} is not the rendered index; run hack/verify/plans.py --update"]
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--update", action="store_true", help=f"write {PLANS_DIR}/{INDEX_FILE}")
    args = parser.parse_args(argv)
    plans, out = load(args.root)
    out += check_prefixes(plans) + check_ids(plans)
    if not out:  # an index of wrong metadata is not worth a second message
        if args.update:
            (args.root / PLANS_DIR / INDEX_FILE).write_text(render(plans), encoding="utf-8")
        out += check_index(args.root, plans)
    for v in out:
        print(v, file=sys.stderr)
    if out:
        print(f"{len(out)} violations in {PLANS_DIR}", file=sys.stderr)
        return 1
    print(f"plans: {len(plans)} plans, {sum(len(p.ids) for p in plans)} criteria, the index is current")
    return 0


if __name__ == "__main__":
    sys.exit(main())
