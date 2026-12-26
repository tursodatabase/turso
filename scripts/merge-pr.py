#!/usr/bin/env python3
#
# Copyright 2024 the Turso authors. All rights reserved. MIT license.
#
# A script to merge a pull requests with a nice merge commit using GitHub CLI.
#
# Requirements:
# - GitHub CLI (`gh`) must be installed and authenticated
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import textwrap
import time


def run_command(command, capture_output=True):
    if capture_output:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
        output, error = process.communicate()
        return output.decode("utf-8").strip(), error.decode("utf-8").strip(), process.returncode
    else:
        return "", "", subprocess.call(command, shell=True)


def load_user_mapping(file_path=".github.json"):
    if os.path.exists(file_path):
        with open(file_path, "r") as f:
            return json.load(f)
    return {}


user_mapping = load_user_mapping()


def get_user_email(username):
    if username in user_mapping:
        return f"{user_mapping[username]['name']} <{user_mapping[username]['email']}>"

    user_data = get_user_data(username)
    if user_data is not None:
        name = user_data.get("name") or username
        email = user_data.get("email")
        if email:
            return f"{name} <{email}>"
        return f"{name} (@{username})"

    # Fallback to noreply address
    return f"{username} <{username}@users.noreply.github.com>"


def get_pr_info(pr_number):
    pr_data = gh_api_json(f"repos/{{owner}}/{{repo}}/pulls/{pr_number}")
    if pr_data is None:
        print(f"Error fetching PR #{pr_number}")
        sys.exit(1)

    try:
        reviews = gh_api_list(f"repos/{{owner}}/{{repo}}/pulls/{pr_number}/reviews")
    except RuntimeError as e:
        print(f"Error fetching the reviews of PR #{pr_number}: {e}")
        sys.exit(1)

    reviewed_by = []
    for review in reviews:
        # The user of a review is None when the GitHub account was deleted.
        if review["state"] == "APPROVED" and review.get("user"):
            reviewed_by.append(get_user_email(review["user"]["login"]))

    # Remove duplicates while preserving order
    reviewed_by = list(dict.fromkeys(reviewed_by))

    author = pr_data["user"]["login"]
    if pr_data["user"]["type"] == "Bot":
        # Older merge commits name a GitHub App as "app/<name>", as `gh pr view` does.
        author_name = "app/" + author.removesuffix("[bot]")
    else:
        user_data = get_user_data(author)
        author_name = (user_data and user_data.get("name")) or author
    return {
        "number": pr_data["number"],
        "title": pr_data["title"],
        "author": author,
        "author_name": author_name,
        "head": pr_data["head"]["ref"],
        "head_sha": pr_data["head"]["sha"],
        "body": (pr_data.get("body") or "").strip(),
        "reviewed_by": reviewed_by,
    }


def get_user_data(username):
    """Return the GitHub profile of the user, or a dict with only the name, or None."""
    user_data = gh_api_json(f"users/{username}")
    if user_data is not None:
        return user_data
    # A Claude Code session can only use the API paths of its repositories, so `users/` fails
    # there. The author name of the latest commit of the user in the repository is then the name.
    commits = gh_api_json(f"repos/{{owner}}/{{repo}}/commits?author={username}&per_page=1")
    if commits:
        return {"name": commits[0]["commit"]["author"]["name"]}
    return None


def gh_api_json(path):
    """Return the JSON of a GET request to the GitHub REST API, or None if the request fails."""
    output, _, returncode = run_command(f"gh api {shlex.quote(path)}")
    if returncode != 0:
        return None
    return json.loads(output)


def gh_api_list(path, key=None):
    """Return all the items of a paginated GitHub REST API list.

    `gh api --paginate` can stop after the first page, so this function requests each page.
    If `key` is given, the items are in this field of each page.
    """
    items = []
    page = 1
    separator = "&" if "?" in path else "?"
    while True:
        data = gh_api_json(f"{path}{separator}per_page=100&page={page}")
        if data is None:
            raise RuntimeError(f"GitHub API request failed: {path}")
        page_items = data[key] if key else data
        items.extend(page_items)
        if len(page_items) < 100:
            return items
        page += 1


def wrap_text(text, width=72):
    lines = text.split("\n")
    wrapped_lines = []
    paragraph = []
    in_code_block = False
    for line in lines:
        if line.strip().startswith("```"):
            wrapped_lines.extend(wrap_paragraph(paragraph, width))
            paragraph = []
            in_code_block = not in_code_block
            wrapped_lines.append(line)
        elif in_code_block:
            wrapped_lines.append(line)
        elif line.strip() == "":
            wrapped_lines.extend(wrap_paragraph(paragraph, width))
            paragraph = []
            # Markdown shows a sequence of blank lines as one paragraph break.
            if wrapped_lines and wrapped_lines[-1] != "":
                wrapped_lines.append("")
        elif is_issue_closing_line(line):
            # The PR template tells authors to put "Closes #XXXX" on a separate line.
            # Thus this line is not joined to the text before it or after it.
            wrapped_lines.extend(wrap_paragraph(paragraph, width))
            paragraph = []
            wrapped_lines.extend(wrap_paragraph([line], width))
        else:
            paragraph.append(line)
    wrapped_lines.extend(wrap_paragraph(paragraph, width))
    return "\n".join(wrapped_lines)


def wrap_paragraph(lines, width):
    if not lines:
        return []
    if any(is_markdown_block_line(line) for line in lines):
        wrapped = []
        for line in lines:
            wrapped.extend(textwrap.wrap(line, width=width) or [line])
        return wrapped
    return textwrap.wrap(" ".join(line.strip() for line in lines), width=width)


def is_markdown_block_line(line):
    return re.match(r"^(\s+|[-*+] |\d+[.)] |#|>|\|)", line) is not None


def is_issue_closing_line(line):
    """Return True if the line starts with a GitHub keyword that closes an issue, as in "Closes #123"."""
    keyword = r"(close[sd]?|fix(e[sd])?|resolve[sd]?):?"
    issue = r"(#|[\w.-]+/[\w.-]+#|https://github\.com/)"
    return re.match(keyword + r"\s+" + issue, line, re.IGNORECASE) is not None


def confirm_checks(head_sha):
    """Ask the user to confirm the merge if a check failed, is still running or is not known."""
    try:
        has_failing, has_pending = check_pr_status(head_sha)
    except RuntimeError as e:
        # The merge must not continue without a prompt when the check status is not known.
        warning_msg = f"Warning: Unable to get PR check status: {e}"
    else:
        if has_failing:
            warning_msg = "Warning: Some checks are failing"
        elif has_pending:
            warning_msg = "Warning: Some checks are still running"
        else:
            return

    print(warning_msg)
    if input("Do you want to proceed with the merge? (y/N): ").strip().lower() != "y":
        sys.exit(0)


def check_pr_status(head_sha):
    """Check the status of all checks for the head commit of a PR

    Returns a tuple of (has_failing, has_pending) indicating if there are
    any failing or pending checks respectively. Raises RuntimeError if a
    request to the GitHub API fails.
    """
    check_runs = gh_api_list(f"repos/{{owner}}/{{repo}}/commits/{head_sha}/check-runs", key="check_runs")
    statuses = gh_api_list(f"repos/{{owner}}/{{repo}}/commits/{head_sha}/status", key="statuses")

    # A check run that did not succeed, for example a cancelled run, is failing.
    # Only "success", "neutral" and "skipped" let the merge continue without a prompt.
    passing_conclusions = {"success", "neutral", "skipped"}
    has_failing = any(
        run["status"] == "completed" and run["conclusion"] not in passing_conclusions for run in check_runs
    ) or any(status["state"] in ("failure", "error") for status in statuses)
    has_pending = any(run["status"] != "completed" for run in check_runs) or any(
        status["state"] == "pending" for status in statuses
    )
    return has_failing, has_pending


def run_gh_api_json(cmd):
    output, error, _ = run_command(cmd)
    try:
        result = json.loads(output)
    except ValueError:
        result = None
    if not isinstance(result, dict) or "status" not in result:
        print(f"Error calling the asynchronous merge API: {error or output}")
        sys.exit(1)
    return result


def request_async_merge(pr_number: int, commit_message: str, commit_title: str):
    payload = json.dumps(
        {
            "merge_method": "merge",
            "commit_title": commit_title,
            "commit_message": commit_message,
        }
    )
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete_on_close=False) as temp_file:
        temp_file.write(payload)
        temp_file.close()
        path = shlex.quote(f"repos/{{owner}}/{{repo}}/pulls/{pr_number}/merge-async")
        cmd = f'gh api --method PUT {path} --input "{temp_file.name}"'
        return run_gh_api_json(cmd)


def get_async_merge_result(pr_number: int, uuid: str):
    path = shlex.quote(f"repos/{{owner}}/{{repo}}/pulls/{pr_number}/merge-async/{uuid}")
    cmd = f"gh api {path}"
    return run_gh_api_json(cmd)


def wait_for_async_merge(pr_number: int, result: dict, timeout_seconds: int) -> dict:
    deadline = time.monotonic() + timeout_seconds
    while result.get("status") == "pending":
        details = result.get("details") or {}
        uuid = details.get("uuid")
        if not uuid:
            print(f"Error merging PR: merge request is pending but has no UUID: {details.get('message', '')}")
            sys.exit(1)
        if time.monotonic() >= deadline:
            print(f"Timed out waiting for the merge to finish, check the PR on GitHub (merge request {uuid})")
            sys.exit(1)
        time.sleep(2)
        result = get_async_merge_result(pr_number, uuid)
    return result


def merge_remote(pr_number: int, head_sha: str, commit_message: str, commit_title: str, timeout_seconds: int = 300):
    confirm_checks(head_sha)

    print(f"\nMerging PR #{pr_number} with custom commit message...")
    result = request_async_merge(pr_number, commit_message, commit_title)
    result = wait_for_async_merge(pr_number, result, timeout_seconds)

    status = result.get("status")
    details = result.get("details") or {}
    message = details.get("message", "")

    if status == "merged":
        print(f"\nPull request #{pr_number} merged successfully!")
        sha = details.get("sha")
        if sha:
            print(f"Merge commit: {sha}")
        print(f"\nMerge commit message:\n{commit_title}\n\n{commit_message}")
        return
    if status == "enqueued":
        print(f"\nPull request #{pr_number} was added to the merge queue: {message}")
        return
    print(f"Error merging PR: {message or f'unexpected merge status {status!r}'}")
    sys.exit(1)


def merge_local(pr_number: int, head_sha: str, commit_message: str):
    confirm_checks(head_sha)

    current_branch, _, _ = run_command("git branch --show-current")

    print(f"Fetching PR #{pr_number}...")
    repo_data = gh_api_json("repos/{owner}/{repo}")
    if repo_data is None:
        print("Error fetching the repository URL")
        sys.exit(1)
    # GitHub keeps the head of each PR, also of a PR from a fork, at refs/pull/<number>/head.
    cmd = f"git fetch {shlex.quote(repo_data['clone_url'])} refs/pull/{pr_number}/head"
    _, error, returncode = run_command(cmd)
    if returncode != 0:
        print(f"Error fetching PR: {error}")
        sys.exit(1)

    cmd = "git checkout main"
    _, error, returncode = run_command(cmd)
    if returncode != 0:
        print(f"Error checking out main branch: {error}")
        sys.exit(1)

    with tempfile.NamedTemporaryFile(mode="w", delete=False) as temp_file:
        temp_file.write(commit_message)
        temp_file_path = temp_file.name

    try:
        # Merge the PR branch with the custom message
        # Using -F with the full message (title + body)
        cmd = f"git merge --no-ff {head_sha} -F {temp_file_path}"
        _, error, returncode = run_command(cmd)
        if returncode != 0:
            print(f"Error merging PR: {error}")
            # Try to go back to original branch
            run_command(f"git checkout {current_branch}")
            sys.exit(1)

        print("\nPull request merged successfully locally!")
        print(f"\nMerge commit message:\n{commit_message}")

    finally:
        # Clean up the temporary file
        os.unlink(temp_file_path)


def merge_pr(pr_number, use_api=True):
    """Merge a pull request with a formatted commit message"""
    check_gh_auth()

    print(f"Fetching PR #{pr_number}...")
    pr_info = get_pr_info(pr_number)
    print(f"PR found: '{pr_info['title']}' by {pr_info['author']}")

    commit_title = f"Merge '{pr_info['title']}' from {pr_info['author_name']}"
    body = pr_info["body"].replace("\r\n", "\n").replace("\r", "\n")
    commit_body = wrap_text(remove_pr_template(body).strip())

    commit_message_parts = [commit_title]
    if commit_body:
        commit_message_parts.append("")  # Empty line between title and body
        commit_message_parts.append(commit_body)
    if pr_info["reviewed_by"]:
        commit_message_parts.append("")  # Empty line before reviewed-by
        for approver in pr_info["reviewed_by"]:
            commit_message_parts.append(f"Reviewed-by: {approver}")
    commit_message_parts.append("")  # Empty line before Closes
    commit_message_parts.append(f"Closes #{pr_info['number']}")
    commit_message = "\n".join(commit_message_parts)

    if use_api:
        # For remote merge, we need to separate title from body
        commit_body_for_api = "\n".join(commit_message_parts[2:])
        merge_remote(pr_number, pr_info["head_sha"], commit_body_for_api, commit_title)
    else:
        merge_local(pr_number, pr_info["head_sha"], commit_message)


def remove_pr_template(body, template_path=".github/pull_request_template.md"):
    """Remove the unchanged parts of the PR template from the PR body."""
    # The template is one HTML comment, which GitHub does not show, and then the section
    # headings. To find all the HTML comments, a full Markdown parser is necessary. A pattern
    # that is not exact can remove text that GitHub shows, for example text in code. Thus
    # only text that is the same as the template is removed.
    try:
        with open(template_path, encoding="utf-8") as f:
            template = f.read().replace("\r\n", "\n").replace("\r", "\n").strip()
    except FileNotFoundError:
        return body
    # An author who writes nothing leaves the full template, with the empty sections.
    body = remove_first_copy(body, template)
    # An author who fills in the sections leaves only the comment.
    comment_end = template.find("-->")
    if template.startswith("<!--") and comment_end != -1:
        body = remove_first_copy(body, template[: comment_end + len("-->")])
    return body


def remove_first_copy(body, text):
    """Remove the first copy of the lines of `text` from the PR body."""
    if not text:
        return body
    # Some editors remove the spaces at the end of a line, so the comparison ignores them.
    text_lines = [line.rstrip() for line in text.split("\n")]
    body_lines = body.split("\n")
    for start in range(len(body_lines) - len(text_lines) + 1):
        end = start + len(text_lines)
        if [line.rstrip() for line in body_lines[start:end]] == text_lines:
            return "\n".join(body_lines[:start] + body_lines[end:])
    return body


def check_gh_auth():
    """Check if gh CLI is authenticated"""
    # `gh auth status` can report a valid token as invalid, for example when a proxy
    # adds the credentials. A request to the API shows if the token works. Some tokens
    # can only use the API paths of a repository, so the request reads the repository.
    _, _, returncode = run_command("gh api 'repos/{owner}/{repo}'")
    if returncode != 0:
        print("Error: GitHub CLI is not authenticated. Run 'gh auth login' first.")
        sys.exit(1)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Merge a pull request with a nice merge commit using GitHub CLI")
    parser.add_argument("pr_number", type=str, help="Pull request number to merge")
    parser.add_argument("--local", action="store_true", help="Use local git commands instead of GitHub API")
    args = parser.parse_args()
    if not re.match(r"^\d+$", args.pr_number):
        print("Error: PR number must be a positive integer")
        sys.exit(1)
    use_api = not args.local
    merge_pr(args.pr_number, use_api)
