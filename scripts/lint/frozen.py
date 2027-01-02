#!/usr/bin/env python3
"""Fails if a branch uses a frozen workaround in more places than its base.

A frozen workaround is code that we want to remove and that new code must not
copy. Each one is an ast-grep rule in scripts/lint/frozen/. The rules in
scripts/lint/rules/ must match nothing. A rule here can match the code that
exists, but a branch must not add matches. When a branch removes matches, the
lower number is the limit for the next branch. No file holds the number.

To freeze a workaround, add a rule file with the name of the rule. Its
`message` says what to do instead.
Delete the file when nothing matches it.

The rules come from the base, so a branch cannot weaken a rule and use the
workaround too. `ast-grep-ignore` comments have no effect here.

Usage: scripts/lint/frozen.py --base <commit>
Compares the files of the working tree with the commit where the branch left
the base. To try a new rule, run `ast-grep scan --rule <file>`. Exits with 1 if
the branch adds matches, and with 2 if a rule does not work.
"""

import argparse
import collections
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile

LINT = "scripts/lint"
RULES = f"{LINT}/frozen"


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--base", required=True)
    args = parser.parse_args()
    root = pathlib.Path(git("rev-parse", "--show-toplevel").decode().strip())
    with tempfile.TemporaryDirectory() as work:
        base, head = pathlib.Path(work, "base"), pathlib.Path(work, "head")
        base.mkdir()
        commit = git("merge-base", args.base, "HEAD", cwd=root).decode().strip()
        archive = git("archive", "--format=tar", commit, "--", "*.rs", LINT, cwd=root)
        subprocess.run(["tar", "-x", "-C", base], input=archive, check=True)
        copy_working_tree(root, head)
        before = matches(base, base)
        after = matches(base, head)
        # The rules of the branch apply only after the merge, but a rule that
        # does not work must fail here. A rule without matches does not work:
        # for example, the code that it freezes has a new name.
        used = matches(root, head)
        for rule in (root / RULES).glob("*.yml"):
            if rule.stem not in used:
                print(f"frozen: no code matches the rule {rule.stem}. Correct or delete {rule.name}.")
                return 2
    failed = False
    for rule in sorted(after):
        added = len(after[rule]) - len(before[rule])
        if added > 0:
            failed = True
            report(rule, added, before[rule], after[rule])
    return 1 if failed else 0


def copy_working_tree(root, to):
    names = git("ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", "*.rs", cwd=root)
    for name in names.decode().split("\0"):
        # git also lists a file that the working tree deleted.
        if (root / name).is_file():
            (to / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / name, to / name)


def matches(rules_root, tree):
    """The matches in `tree` of each rule of `rules_root`, as (file, line, text of the line, message)."""
    found = collections.defaultdict(list)
    if not any((rules_root / RULES).glob("*.yml")):
        return found
    for path in tree.rglob("*.rs"):
        path.write_bytes(path.read_bytes().replace(b"ast-grep-ignore", b"ast-grep-no-ignore"))
    # JSON is also YAML.
    config = {"ruleDirs": [str(rules_root / RULES)], "utilDirs": [str(rules_root / LINT / "utils")]}
    (tree / "sgconfig.yml").write_text(json.dumps(config))
    scan = subprocess.run(
        ["ast-grep", "scan", "--config", "sgconfig.yml", "--json=stream"],
        cwd=tree,
        capture_output=True,
        text=True,
    )
    # 1 means that a rule with `severity: error` matches.
    if scan.returncode not in (0, 1) or (scan.returncode == 1 and not scan.stdout):
        print(f"frozen: ast-grep failed:\n{scan.stderr}", file=sys.stderr)
        sys.exit(2)
    # Not splitlines, which also splits at U+2028 in a matched line.
    for line in filter(None, scan.stdout.split("\n")):
        hit = json.loads(line)
        found[hit["ruleId"]].append(
            (hit["file"], hit["range"]["start"]["line"] + 1, hit["lines"].strip(), hit["message"])
        )
    return found


def report(rule_id, added, before, after):
    print(f"error[{rule_id}]: this branch adds {added} use(s) of a frozen workaround.")
    print(f"  {after[0][3]}")
    old = collections.Counter((file, text) for file, _, text, _ in before)
    for file, line, text, _ in after:
        if old[file, text] > 0:
            old[file, text] -= 1
        else:
            print(f"  {file}:{line}: {text}")
    print(f"  The rule is {RULES}/{rule_id}.yml. If this use is necessary, say why in the pull request.")
    print("  A maintainer can then add the label allow-frozen-workaround. An agent must not add it.")


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True).stdout


if __name__ == "__main__":
    sys.exit(main())
