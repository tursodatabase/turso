#!/usr/bin/env bash
# Makes the ast-grep rules scripts/lint/rules/funnel-<id>.yml from the funnel
# marks in the source. A funnel is the one function that does a job, which
# other code must call instead of doing the job by hand.
#
# A funnel is marked with #[turso_macros::funnel(id, bans, scope)]. Its rule
# bans the `bans` patterns in the `scope` files, except in `mod tests` and in
# the funnel functions. To allow one expression, wrap it in
# turso_macros::funnel_bypass!(id = ..., reason = ..., <expr>): ast-grep does
# not parse macro arguments, so no rule sees it. scripts/lint/run.sh runs the
# rules.
#
# Usage: scripts/lint/gen-funnel-rules.sh [--check]
#   --check  do not write; exit 1 if the rules in scripts/lint/rules/ are not
#            the same as the marks in the source.
# Also exits 1 if a mark is not valid, for example a bypass of an unknown funnel.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

check=0
case "${1:-}" in
"") ;;
--check) check=1 ;;
*)
    echo "usage: $0 [--check]" >&2
    exit 2
    ;;
esac

if ! command -v ast-grep >/dev/null; then
    echo "gen-funnel-rules: ast-grep is not installed (npm install --global @ast-grep/cli)" >&2
    exit 2
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir "$work/rules"

find_marks() { # $1: regex on the text of an attribute or macro call
    ast-grep scan --json=compact --inline-rules "
id: find
language: rust
rule:
  any:
    - kind: attribute_item
      regex: '$1'
    - kind: macro_invocation
      regex: '$1'
" core postgres
}

find_marks '^#\[(turso_macros::)?funnel\(' >"$work/funnels.json"
find_marks '^(turso_macros::)?funnel_bypass!' >"$work/bypasses.json"

python3 -I - "$work" <<'EOF'
import json, re, sys

work = sys.argv[1]

def parse_args(text):
    """Parses `key = "str"` and `key = ["str", ...]` pairs of a funnel mark."""
    args, i = {}, 0
    def string(i):
        assert text[i] == '"'
        out, i = [], i + 1
        while text[i] != '"':
            if text[i] == "\\":
                i += 1
            out.append(text[i])
            i += 1
        return "".join(out), i + 1
    for m in re.finditer(r'\b(id|bans|scope|ignores|reason)\s*=\s*', text):
        if m.start() < i:
            continue
        key, i = m.group(1), m.end()
        if text[i] == '"':
            args[key], i = string(i)
        elif text[i] == "[":
            items, i = [], i + 1
            while True:
                while text[i] in " \t\r\n,":
                    i += 1
                if text[i] == "]":
                    break
                if text[i:i + 2] == "//":
                    i = text.index("\n", i)
                    continue
                s, i = string(i)
                items.append(s)
            args[key], i = items, i + 1
    return args

def to_yaml(value, indent=0):
    """Writes YAML. A JSON string is also a valid YAML string."""
    pad = "  " * indent
    if isinstance(value, dict):
        lines = []
        for k, v in value.items():
            if isinstance(v, (dict, list)) and v:
                lines.append(f"{pad}{k}:\n{to_yaml(v, indent + 1)}")
            else:
                lines.append(f"{pad}{k}: {json.dumps(v)}")
        return "\n".join(lines)
    lines = []
    for v in value:
        if isinstance(v, (dict, list)) and v:
            body = to_yaml(v, indent + 1).lstrip()
            lines.append(f"{pad}- {body}")
        else:
            lines.append(f"{pad}- {json.dumps(v)}")
    return "\n".join(lines)

def where(hit):
    return f"{hit['file']}:{hit['range']['start']['line'] + 1}"

def load(name):
    with open(f"{work}/{name}") as f:
        return json.load(f)

errors = []
defs, members = {}, set()
for hit in load("funnels.json"):
    args = parse_args(hit["text"])
    members.add(args["id"])
    if "bans" in args:
        if args["id"] in defs:
            errors.append(f"{where(hit)}: funnel {args['id']!r} has two definitions")
        # Only the file, not the line: an edit above the mark must not make the rule stale.
        defs[args["id"]] = (hit["file"], args)
for fid in sorted(members - defs.keys()):
    errors.append(f"funnel {fid!r} has no definition with `bans` and `scope`")
for hit in load("bypasses.json"):
    fid = parse_args(hit["text"]).get("id")
    if fid not in defs:
        errors.append(f"{where(hit)}: funnel_bypass names unknown funnel {fid!r}")

for fid, (at, args) in sorted(defs.items()):
    # The macro accepts only [a-z0-9-] in an id, so the id needs no escape.
    funnel_mark = r'^#\[(turso_macros::)?funnel\(\s*id\s*=\s*"' + fid + '"'
    rule = {
        "id": f"funnel-{fid}",
        "language": "rust",
        "severity": "error",
        "message": f"Call the funnel {fid!r} ({at}) instead, or wrap this expression in "
        f"turso_macros::funnel_bypass!(id = \"{fid}\", reason = \"...\", <expr>).",
        "files": args["scope"],
    }
    if args.get("ignores"):
        rule["ignores"] = args["ignores"]
    rule["rule"] = {"all": [
        {"any": [{"pattern": p} for p in args["bans"]]},
        {"not": {"inside": {"stopBy": "end", "kind": "mod_item",
                            "has": {"field": "name", "regex": "^tests$"}}}},
        {"not": {"inside": {
            "stopBy": "end",
            "kind": "function_item",
            # In tree-sitter, an attribute is a sibling before its item.
            "follows": {
                "stopBy": {"not": {"any": [{"kind": "attribute_item"}, {"kind": "line_comment"},
                                           {"kind": "block_comment"}]}},
                "kind": "attribute_item",
                "regex": funnel_mark,
            },
        }}},
    ]}
    with open(f"{work}/rules/funnel-{fid}.yml", "w") as f:
        f.write(f"# Generated by scripts/lint/gen-funnel-rules.sh from the funnel mark in {at}.\n")
        f.write("# Do not edit. Change the mark and run the script again.\n")
        f.write(to_yaml(rule) + "\n")

for e in errors:
    print(f"gen-funnel-rules: {e}", file=sys.stderr)
sys.exit(1 if errors else 0)
EOF

if ((check)); then
    stale=0
    names="$({
        ls "$work/rules"
        ls scripts/lint/rules | grep '^funnel-.*\.yml$' || true
    } | sort -u)"
    for name in $names; do
        if ! cmp -s "$work/rules/$name" "scripts/lint/rules/$name"; then
            echo "gen-funnel-rules: scripts/lint/rules/$name is not up to date" >&2
            stale=1
        fi
    done
    if ((stale)); then
        echo "gen-funnel-rules: run scripts/lint/gen-funnel-rules.sh and commit the result" >&2
        exit 1
    fi
else
    rm -f scripts/lint/rules/funnel-*.yml
    cp "$work"/rules/funnel-*.yml scripts/lint/rules/
fi
