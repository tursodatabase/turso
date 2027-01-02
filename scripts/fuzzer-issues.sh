#!/usr/bin/env bash
# Files one GitHub issue for each new failure of a differential fuzzer run.
#
# usage: scripts/fuzzer-issues.sh <output directory> <exit code> <log file> <command to reproduce>
#
# The fuzzer writes <output directory>/findings.json with one entry per
# distinct failure. The id of an entry (dfz-<10 hex digits>) names the
# shrunk script of the failure, so two runs that find the same bug
# give the same id. This script files an issue only for an id that has no
# issue yet:
#
# - An entry that is a known failure (testing/differential-oracle/known-failures)
#   gets no issue.
# - An id with an open issue gets no issue.
# - An id for which an earlier call in the same CI job filed an issue gets
#   no issue. The search of GitHub can miss an issue that is a few seconds
#   old, so the calls of one job share the file $FUZZER_ISSUES_FILED, which
#   has one line for each issue that the job filed. Without the variable,
#   the script keeps no such list.
# - An id whose issue was closed as "not planned" gets no issue: a person
#   decided that the difference is accepted.
# - An id whose issue was closed as completed gets a new issue: the bug is back.
# - An entry whose script contains the script of another entry of the run
#   (`contains` in findings.json) gets no issue: the issue of that entry
#   names it.
#
# The id of a failure that the fuzzer had no time to shrink names the
# statement of that run only, so the next run gives another id for the same
# bug. All such failures of a run go into one issue, without a search.
#
# The fuzzer exits with status 1 when it has a new failure. Another status
# is a timeout or a crash, and status 1 without a new failure is an error of
# the fuzzer itself. For these runs the script files one issue with the end
# of the log, also when the run saved failures before it stopped.
#
# These two kinds of issue have no id. With $FUZZER_ISSUES_FILED, a CI job
# files one issue for the failures without a shrunk script, and one for
# each exit code of a run that stopped: one hang that each seed of the job
# meets gives one issue. The artifact of the job has the files of each
# failed seed.
#
# With DRY_RUN=1 the script prints each issue and files nothing.

set -euo pipefail

output_dir=$1
exit_code=$2
log=$3
reproduce=$4

run_url="${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-}"
# GitHub refuses an issue body over 65536 characters and a title over 256.
max_body=60000
max_title=240

main() {
  local findings="$output_dir/findings.json"
  local count=0 new=0 index id contained
  if [ -s "$findings" ]; then
    count=$(jq length "$findings")
    new=$(jq '[.[] | select(.known == null)] | length' "$findings")
  fi
  if [ "$exit_code" -ne 1 ] || [ "$new" -eq 0 ]; then
    if filed_in_this_job "exit code $exit_code"; then
      echo "an earlier seed of this job filed the issue for a run that stopped with exit code $exit_code"
    else
      file_issue "differential fuzzer stopped with exit code $exit_code: $reproduce" "$(stopped_body)"
      record_filed "exit code $exit_code"
    fi
  fi

  local -a not_shrunk=()
  for ((index = 0; index < count; index++)); do
    id=$(jq -r ".[$index].id" "$findings")
    if [ "$(jq -r ".[$index].known" "$findings")" != null ]; then
      echo "$id is a known failure: $(jq -r ".[$index].known" "$findings")"
      continue
    fi
    if [ "$(jq -r ".[$index].shrunk" "$findings")" != complete ]; then
      not_shrunk+=("$index")
      continue
    fi
    # The script of this finding contains the script of another finding of
    # the run, so it shows that failure again. The issue of that failure
    # names it.
    contained=$(jq -r ".[$index].contains // [] | join(\", \")" "$findings")
    if [ -n "$contained" ]; then
      echo "$id is a result of $contained: it gets no issue of its own"
      continue
    fi
    if has_issue "$id"; then
      continue
    fi
    file_issue "$(title_of "$findings" "$index")" "$(body_of "$findings" "$index")"
    record_filed "$id"
  done
  if [ "${#not_shrunk[@]}" -gt 0 ]; then
    if filed_in_this_job "not shrunk"; then
      echo "an earlier seed of this job filed the issue for failures without a shrunk script: ${#not_shrunk[@]} more"
    else
      file_issue "differential fuzzer: ${#not_shrunk[@]} failure(s) without a shrunk script: $reproduce" \
        "$(not_shrunk_body "$findings" "${not_shrunk[@]}")"
      record_filed "not shrunk"
    fi
  fi
}

# The body of the issue for a run that stopped: the end of its log.
stopped_body() {
  printf 'Exit code %s in %s\n\n```\n%s\n```\n\nA job files this issue for its first seed that stops with this exit code. The log of the job shows the other seeds.\n\nLast 100 lines of output:\n\n````\n%s\n````\n' \
    "$exit_code" "$run_url" "$reproduce" "$(tail -n 100 "$log" | tail -c 50000)"
}

# The body of the issue for the failures that the fuzzer did not shrink:
# one line for each, and the script of the first.
not_shrunk_body() {
  local findings=$1 first=$2 index id
  shift
  {
    printf 'The fuzzer had no time to shrink these scripts to the end. Their ids name the statements of this run only, so an issue with another id can show the same bug.\n\n'
    for index in "$@"; do
      jq -r ".[$index] | \"- \\(.id): \\(.difference): \\(.statement | .[0:200])\"" "$findings"
    done
    id=$(jq -r ".[$first].id" "$findings")
    printf '\nThe script of %s:\n\n```sql\n%s\n```\n\n' "$id" "$(head -c 20000 "$output_dir/findings/$id.sql")"
    printf 'Found in %s with:\n\n```\n%s\n```\n\nThe other scripts are in the artifact of the run, in `<seed>/findings/<id>.sql`. A job files this issue for its first seed with such failures. The other seeds of the job can have more, in the same artifact.\n' \
      "$run_url" "$reproduce"
  } | head -c "$max_body"
}

# Whether the id needs no new issue. Prints the reason.
has_issue() {
  local id=$1 issues
  if filed_in_this_job "$id"; then
    echo "$id has an issue that an earlier seed of this job filed"
    return 0
  fi
  # A search that fails says nothing about the issues. Stop, so that the run
  # does not file an issue that exists. `set -e` does not apply here,
  # because the caller is the condition of an `if`.
  issues=$(gh issue list --label fuzzing --state all --limit 100 --search "\"$id\" in:title" \
    --json number,state,stateReason,title) || {
    echo "the search for an issue of $id failed: no issue is filed for it" >&2
    exit 1
  }
  # The search matches words, so check the title for the exact id.
  issues=$(jq --arg id "$id" '[.[] | select(.title | contains($id))]' <<<"$issues")
  local open not_planned
  open=$(jq -r '[.[] | select(.state == "OPEN")][0].number // empty' <<<"$issues")
  if [ -n "$open" ]; then
    echo "$id has the open issue #$open"
    return 0
  fi
  not_planned=$(jq -r '[.[] | select(.stateReason == "NOT_PLANNED")][0].number // empty' <<<"$issues")
  if [ -n "$not_planned" ]; then
    echo "$id is accepted: issue #$not_planned was closed as not planned"
    return 0
  fi
  return 1
}

title_of() {
  jq -r --argjson max "$max_title" \
    ".[$2] | \"differential fuzzer \(.id): \(.difference): \(.statement)\" | .[0:\$max]" "$1"
}

body_of() {
  local findings=$1 index=$2 id script results
  id=$(jq -r ".[$index].id" "$findings")
  script="$output_dir/findings/$id.sql"
  results=$(jq -r --arg id "$id" '[.[] | select((.contains // []) | index($id)) | .id] | join(", ")' "$findings")
  {
    printf 'The engines differ on the last statement of this script.\n\n```sql\n%s\n```\n\n' "$(head -c "$max_body" "$script")"
    if [ -n "$results" ]; then
      printf 'The run also found %s. Their scripts contain this one, so they have no issue of their own. They are in the artifact of the run, in `<seed>/findings/<id>.sql`.\n\n' "$results"
    fi
    printf 'Found in %s, in statement %s of:\n\n```\n%s\n```\n\n' \
      "$run_url" "$(jq -r ".[$index].origin.statement" "$findings")" "$reproduce"
    printf 'To run the script again: save it as `%s.sql`, then\n\n```\ncargo run -p differential-fuzzer --bin differential_fuzzer -- shrink %s.sql\n```\n' \
      "$id" "$id"
  } | head -c "$max_body"
}

# Whether an earlier call of this CI job filed the issue with this key. A
# key is the id of a failure, "not shrunk" or "exit code <n>".
filed_in_this_job() {
  [ -n "${FUZZER_ISSUES_FILED:-}" ] && grep -qxF "$1" "$FUZZER_ISSUES_FILED" 2>/dev/null
}

record_filed() {
  if [ -n "${FUZZER_ISSUES_FILED:-}" ]; then
    echo "$1" >>"$FUZZER_ISSUES_FILED"
  fi
}

file_issue() {
  local title=$1 body=$2
  if [ "${DRY_RUN:-0}" = 1 ]; then
    printf 'DRY RUN, would file:\n  title: %s\n  body:\n%s\n' "$title" "$(sed 's/^/    /' <<<"$body")"
    return
  fi
  gh issue create --label fuzzing --title "$title" --body "$body"
}

main
