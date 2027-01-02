#!/usr/bin/env python3
"""Fails if a branch uses a frozen workaround in more places than its base.

A frozen workaround is code that we want to remove and that new code must not
copy. Each one is an ast-grep rule in scripts/lint/frozen/. The rules in
scripts/lint/rules/ must match nothing. A rule here can match the code that
exists, but a branch must not add matches. When a branch removes matches, the
lower number is the limit for the next branch. No file holds the number.

To freeze a workaround, add a rule file. Its `message` says what to do instead.
Delete the file when nothing matches it.

The rules come from the base, so a branch cannot weaken a rule and use the
workaround too. `ast-grep-ignore` comments have no effect here.

Usage: scripts/lint/frozen.py --base <commit> [--head <commit>] [--rules <dir>]
  --head   default: the files of the working tree
  --rules  use these rules, not those of the base. For trying a new rule.
"""

import argparse
import collections
import json
import pathlib
import subprocess
import sys
import tempfile

RULES = "scripts/lint/frozen"


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--base", required=True)
    parser.add_argument("--head")
    parser.add_argument("--rules", type=pathlib.Path)
    args = parser.parse_args()
    root = pathlib.Path(git("rev-parse", "--show-toplevel").decode().strip())
    # The file names that git prints are relative to the root.
    with tempfile.TemporaryDirectory() as work:
        work = pathlib.Path(work)
        rules = args.rules.resolve() if args.rules else base_rules(root, args.base, work)
        if not any(rules.glob("*.yml")):
            return 0
        # A file that did not change has the same matches on both sides.
        files = changed_files(root, args.base, args.head)
        before = matches(rules, files, work / "before", lambda f: at_commit(root, args.base, f))
        after = matches(rules, files, work / "after", lambda f: at_head(root, args.head, f))
    failed = False
    for rule in sorted(after):
        added = len(after[rule]) - len(before[rule])
        if added <= 0:
            continue
        failed = True
        report(rule, added, before[rule], after[rule])
    return 1 if failed else 0


def base_rules(root, base, work):
    rules = work / "rules"
    rules.mkdir()
    for name in git("ls-tree", "--name-only", base, f"{RULES}/", cwd=root).decode().split():
        (rules / pathlib.Path(name).name).write_bytes(at_commit(root, base, name))
    return rules


def changed_files(root, base, head):
    args = ["diff", "--name-only", "--no-renames", "-z", base] + ([head] if head else [])
    names = git(*args, "--", "*.rs", cwd=root)
    if not head:
        names += git("ls-files", "--others", "--exclude-standard", "-z", "--", "*.rs", cwd=root)
    return [name.decode() for name in names.split(b"\0") if name]


def matches(rules, files, tree, read):
    """The matches of each rule in `files`, each as (file, line, text of the line)."""
    for name in files:
        content = read(name)
        if content is not None:
            path = tree / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content.replace(b"ast-grep-ignore", b"ast-grep-no-ignore"))
    tree.mkdir(exist_ok=True)
    (tree / "sgconfig.yml").write_text(f"ruleDirs: [{json.dumps(str(rules))}]\n")
    scan = subprocess.run(
        ["ast-grep", "scan", "--config", "sgconfig.yml", "--json=stream"],
        cwd=tree,
        capture_output=True,
        text=True,
    )
    # 1 means that a rule with `severity: error` matches.
    if scan.returncode not in (0, 1) or (scan.returncode == 1 and not scan.stdout):
        sys.exit(f"frozen: ast-grep failed:\n{scan.stderr}")
    found = collections.defaultdict(list)
    for line in scan.stdout.splitlines():
        hit = json.loads(line)
        found[hit["ruleId"], hit["message"]].append(
            (hit["file"], hit["range"]["start"]["line"] + 1, hit["lines"].strip())
        )
    return found


def at_head(root, head, name):
    if head:
        return at_commit(root, head, name)
    path = root / name
    return path.read_bytes() if path.is_file() else None


def at_commit(root, commit, name):
    show = subprocess.run(
        ["git", "show", f"{commit}:{name}"], cwd=root, capture_output=True
    )
    return show.stdout if show.returncode == 0 else None


def report(rule, added, before, after):
    (rule_id, message) = rule
    print(f"error[{rule_id}]: this branch adds {added} use(s) of a frozen workaround.")
    print(f"  {message}")
    old = collections.Counter((file, text) for file, _, text in before)
    for file, line, text in after:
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
