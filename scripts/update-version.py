#!/usr/bin/env python3
"""
Script to update version in workspace Cargo manifests, package.json,
package-lock.json, gradle.properties, and Directory.Build.props files for the
Turso project. This script updates all occurrences of the version in the
workspace configuration, updates path dependency versions in member manifests,
updates the JavaScript and WebAssembly bindings package.json and
package-lock.json files, updates the Java bindings gradle.properties file,
updates the .NET bindings Directory.Build.props file, uses cargo update to
update Cargo.lock, creates a git commit, and adds a version tag.

Nothing leaves this machine: pushing the tag is what builds the release, and
the script ends by saying how to push the branch and the tag, and how to undo
the commit and the tag.

    scripts/update-version.py 0.9.0
"""

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

# Each directory in packages/turso-cli/npm is a platform package of the CLI.
# Read the directories from the tree: a platform that a list here did not
# name kept its old version, and the workflow that publishes the CLI to npm
# stopped at that package.
CLI_PLATFORM_PACKAGES = sorted(
    str(path.parent) for path in Path("packages/turso-cli/npm").glob("*/package.json")
)

# Define all npm package paths in one place
NPM_PACKAGES = [
    "bindings/javascript",
    "bindings/javascript/packages/common",
    "bindings/javascript/packages/native",
    "bindings/javascript/packages/wasm",
    "bindings/javascript/packages/wasm-common",
    "bindings/javascript/sync/packages/common",
    "bindings/javascript/sync/packages/native",
    "bindings/javascript/sync/packages/wasm",
    "bindings/react-native",
    "packages/turso-cli",
    *CLI_PLATFORM_PACKAGES,
]

NPM_WORKSPACE_PACKAGES = [
    "@tursodatabase/database-common",
    "@tursodatabase/database-wasm-common",
    "@tursodatabase/sync-common",
    *(
        json.loads(Path(package, "package.json").read_text())["name"]
        for package in CLI_PLATFORM_PACKAGES
    ),
]

NPM_WORKSPACES = [
    "bindings/javascript"
]

JAVA_GRADLE_PROPERTIES = "bindings/java/gradle.properties"
DOTNET_DIRECTORY_BUILD_PROPS = "bindings/dotnet/Directory.Build.props"


def iter_cargo_toml_files():
    """Yield all Cargo.toml manifests in the repo, excluding build output."""
    for path in sorted(Path(".").rglob("Cargo.toml")):
        if "target" in path.parts:
            continue
        yield path


def parse_args():
    parser = argparse.ArgumentParser(
        description="Set the version everywhere, commit it, and tag the commit",
        epilog=(
            "The commit and the tag stay on this machine. The script prints the "
            "commands that publish them, and the commands that undo them."
        ),
    )

    # Version argument
    parser.add_argument("version", help="The new version to set (e.g., 0.1.0)")

    args = parser.parse_args()
    validate_version(args.version)
    return args

def validate_version(version):
    pattern = r"^\d+\.\d+\.\d+(-[a-zA-Z0-9]+(\.[a-zA-Z0-9]+)*)?$"
    if version.startswith("v"):
        fail("version should not start with 'v' (e.g., use 0.6.0, not v0.6.0)")
    if not re.match(pattern, version):
        fail(
            f"invalid version format '{version}'\n"
            "Expected format: MAJOR.MINOR.PATCH[-pre.RELEASE] (e.g., 0.6.0, 0.6.0-pre.123)"
        )

def extract_current_version(content):
    """Extract the current version from Cargo.toml content."""
    match = re.search(r'workspace\.package\]\s*\nversion\s*=\s*"([^"]+)"', content)
    if not match:
        fail("could not find the version in [workspace.package] of Cargo.toml")
    return match.group(1)


def update_cargo_toml(new_version):
    """Update all version references in Cargo.toml to the new version."""
    try:
        cargo_path = Path("Cargo.toml")
        content = read_root_manifest()

        current_version = extract_current_version(content)

        pattern = r'(version\s*=\s*)"' + re.escape(current_version) + r'"'
        workspace = tomllib.loads(content)["workspace"]
        sections = re.split(r"(?m)^(\[[^\n]+\][ \t]*\n)", content)
        for index in range(1, len(sections), 2):
            section = sections[index].strip()
            body = sections[index + 1]
            if section == "[workspace.package]":
                body = re.sub(pattern, rf'\1"{new_version}"', body, count=1)
            elif section == "[workspace.dependencies]":
                for name, dependency in workspace["dependencies"].items():
                    if not isinstance(dependency, dict) or "path" not in dependency:
                        continue
                    entry_pattern = rf"(?m)^{re.escape(name)}\s*=\s*\{{[^}}]*\}}"
                    body = re.sub(
                        entry_pattern,
                        lambda match: re.sub(pattern, rf'\1"{new_version}"', match[0]),
                        body,
                    )
            sections[index + 1] = body
        updated_content = "".join(sections)

        cargo_path.write_text(updated_content)
        return True
    except Exception as e:
        print(f"Error updating Cargo.toml: {e}", file=sys.stderr)
        return False


def update_member_cargo_toml(current_version, new_version):
    """Update path dependency versions in member manifests to the new version."""
    root_path = Path("Cargo.toml")
    version_pattern = r'(version\s*=\s*)"' + re.escape(current_version) + r'"'

    for cargo_path in iter_cargo_toml_files():
        if cargo_path.resolve() == root_path.resolve():
            continue
        content = cargo_path.read_text()
        for name, _ in typed_path_dependencies(content):
            entry_pattern = rf"(?m)^{re.escape(name)}\s*=\s*\{{[^}}]*\}}"
            content = re.sub(
                entry_pattern,
                lambda match: re.sub(
                    version_pattern, rf'\1"{new_version}"', match[0]
                ),
                content,
            )
        remaining = [
            (name, version)
            for name, version in typed_path_dependencies(content)
            if version != new_version
        ]
        if remaining:
            # Return to main, which prints how to discard the changed files.
            print(
                f"Error: could not update path dependencies in {cargo_path}: {remaining}",
                file=sys.stderr,
            )
            return False
        cargo_path.write_text(content)
    return True


def typed_path_dependencies(manifest):
    """Yield (name, version) for dependencies declared with both a path and a version."""

    def walk(table):
        for name, value in table.items():
            if not isinstance(value, dict):
                continue
            if "path" in value and "version" in value:
                yield name, value["version"]
            else:
                yield from walk(value)

    data = tomllib.loads(manifest)
    for section in ("dependencies", "dev-dependencies", "build-dependencies", "target"):
        table = data.get(section)
        if isinstance(table, dict):
            yield from walk(table)


def update_package_json(dir_path, new_version):  # noqa: C901
    """Update version in package.json and package-lock.json files."""
    dir_path = Path(dir_path)

    # Update package.json
    try:
        package_path = dir_path / "package.json"
        if not package_path.exists():
            print(f"Error: {package_path} not found", file=sys.stderr)
            return False

        # Read and parse the package.json file
        with open(package_path, "r") as f:
            package_data = json.load(f)

        # Update version regardless of current value
        package_data["version"] = new_version
        if "dependencies" in package_data:
            for dependency in package_data["dependencies"].keys():
                if dependency not in NPM_WORKSPACE_PACKAGES:
                    continue
                package_data["dependencies"][dependency] = f"^{new_version}"
        if "optionalDependencies" in package_data:
            for dependency in package_data["optionalDependencies"].keys():
                if dependency not in NPM_WORKSPACE_PACKAGES:
                    continue
                package_data["optionalDependencies"][dependency] = new_version

        # Write updated package.json
        with open(package_path, "w") as f:
            json.dump(package_data, f, indent=2)
    except Exception as e:
        print(f"Error updating {package_path}: {e}", file=sys.stderr)
        return False

    # Update package-lock.json if it exists
    try:
        lock_path = dir_path / "package-lock.json"
        if not lock_path.exists():
            return True  # package.json was updated successfully

        # Read and parse the package-lock.json file
        with open(lock_path, "r") as f:
            lock_data = json.load(f)

        # Update version in multiple places in package-lock.json
        if "version" in lock_data:
            lock_data["version"] = new_version

        # Update version in packages section if it exists (npm >= 7)
        if "packages" in lock_data:
            if "" in lock_data["packages"]:  # Root package
                if "version" in lock_data["packages"][""]:
                    lock_data["packages"][""]["version"] = new_version

        # Update version in dependencies section if it exists (older npm)
        package_name = package_data.get("name", "")
        if "dependencies" in lock_data and package_name in lock_data["dependencies"]:
            if "version" in lock_data["dependencies"][package_name]:
                lock_data["dependencies"][package_name]["version"] = new_version

        # Write updated package-lock.json
        with open(lock_path, "w") as f:
            json.dump(lock_data, f, indent=2)

        return True
    except Exception as e:
        print(f"Error updating {lock_path}: {e}", file=sys.stderr)
        return False

def run_yarn_install(path):
    """Run yarn install to update yarn-lock.json"""
    try:
        print(f"Info: run yarn install at path {path}")
        subprocess.run(["yarn", "install"], check=True, cwd=path)
        return True
    except Exception as e:
        print(f"Error running yarn install in {path}: {e}", file=sys.stderr)
        return False

def update_all_packages(new_version):
    """Update all npm packages with the new version."""
    for package_path in NPM_PACKAGES:
        if not update_package_json(package_path, new_version):
            print(f"Error updating {package_path}", file=sys.stderr)
            return False
    for workspace_path in NPM_WORKSPACES:
        if not run_yarn_install(workspace_path):
            print(f"Error installing {workspace_path}", file=sys.stderr)
            return False
    return True


def update_gradle_properties(new_version):
    """Update version in gradle.properties file."""
    try:
        gradle_path = Path(JAVA_GRADLE_PROPERTIES)
        if not gradle_path.exists():
            print(f"Warning: {JAVA_GRADLE_PROPERTIES} not found, skipping Java version update")
            return False

        content = gradle_path.read_text()

        # Pattern to match projectVersion=x.y.z
        pattern = r"(projectVersion\s*=\s*)([^\s]+)"
        updated_content = re.sub(pattern, rf"\g<1>{new_version}", content)

        gradle_path.write_text(updated_content)
        print(f"Updated {JAVA_GRADLE_PROPERTIES} to version {new_version}")
        return True
    except Exception as e:
        print(f"Error updating gradle.properties: {e}")
        return False


def update_dotnet_props(new_version):
    """Update version in .NET Directory.Build.props file."""
    try:
        props_path = Path(DOTNET_DIRECTORY_BUILD_PROPS)
        if not props_path.exists():
            print(f"Warning: {DOTNET_DIRECTORY_BUILD_PROPS} not found, skipping .NET version update")
            return False

        content = props_path.read_text()
        pattern = r"(<Version>)([^<]+)(</Version>)"
        updated_content, substitutions = re.subn(
            pattern,
            rf"\g<1>{new_version}\g<3>",
            content,
            count=1,
        )
        if substitutions != 1:
            print(f"Error: could not find <Version> in {DOTNET_DIRECTORY_BUILD_PROPS}")
            return False

        props_path.write_text(updated_content)
        print(f"Updated {DOTNET_DIRECTORY_BUILD_PROPS} to version {new_version}")
        return True
    except Exception as e:
        print(f"Error updating Directory.Build.props: {e}")
        return False


def run_cargo_update():
    """Run cargo update to update the Cargo.lock file."""
    try:
        # Run cargo update showing its output with verbose flag
        print("Info: run cargo update")
        subprocess.run(["cargo", "update", "--workspace", "--verbose"], check=True)
        return True
    except Exception as e:
        print(f"Error running cargo update: {e}", file=sys.stderr)
        return False


def create_git_commit_and_tag(version):
    """Create a git commit with all changes and add a version tag."""
    tag_name = f"v{version}"
    commit_message = f"Turso {version}"
    head_before = git("rev-parse", "HEAD")
    try:
        # Add files that exist and have changes
        files_to_add = [str(path) for path in iter_cargo_toml_files()]
        files_to_add.append("Cargo.lock")

        # Add Java gradle.properties if it exists
        if os.path.exists(JAVA_GRADLE_PROPERTIES):
            files_to_add.append(JAVA_GRADLE_PROPERTIES)

        # Add .NET Directory.Build.props if it exists
        if os.path.exists(DOTNET_DIRECTORY_BUILD_PROPS):
            files_to_add.append(DOTNET_DIRECTORY_BUILD_PROPS)

        # Add all potential package.json and package-lock.json files
        for package_path in NPM_PACKAGES:
            package_json = f"{package_path}/package.json"
            package_lock = f"{package_path}/package-lock.json"
            yarn_lock = f"{package_path}/yarn.lock"

            if os.path.exists(package_json):
                files_to_add.append(package_json)
            if os.path.exists(package_lock):
                files_to_add.append(package_lock)
            if os.path.exists(yarn_lock):
                files_to_add.append(yarn_lock)

        # Add each file individually
        for file in files_to_add:
            subprocess.run(["git", "add", file], check=True)

        # Create commit
        subprocess.run(["git", "commit", "-m", commit_message], check=True)

        # Create tag
        subprocess.run(["git", "tag", "-a", tag_name, "-m", f"Version {version}"], check=True)

        return True
    except (KeyboardInterrupt, Exception) as e:
        # Ctrl-C while git waits, for example for a signature, must print
        # the same advice as any other failure of this step.
        error = e if isinstance(e, Exception) else "interrupted"
        print(f"Error in git operations: {error}", file=sys.stderr)
        print_git_failure_advice(head_before, commit_message, tag_name)
        return False


def print_git_failure_advice(head_before, commit_message, tag_name):
    """Say how to undo what is actually there: the tag step can fail after
    the commit is made, and the commit step can fail with files staged."""
    # Compare commit ids, not subjects: a hook can rewrite the subject, and
    # log.showSignature adds lines to the output of git log.
    if git("rev-parse", "HEAD") != head_before:
        undo = "git reset --hard HEAD~1"
        what = "the commit"
        if git("tag", "--list", tag_name):
            undo = f"git tag -d {tag_name} && {undo}"
            what = "the commit and the tag"
        print(
            f'Nothing was pushed. HEAD is the "{commit_message}" commit.\n'
            f"To undo {what}:\n\n"
            f"    {undo}\n",
            file=sys.stderr,
        )
    else:
        print(
            "Nothing was committed or tagged. The version changes are in\n"
            "the working tree, some staged. To discard them:\n\n"
            "    git reset --hard HEAD\n",
            file=sys.stderr,
        )


def main():
    # Show the script's own messages in order with the output of the commands
    # it runs, also when the output goes to a pipe or a file.
    sys.stdout.reconfigure(line_buffering=True)
    args = parse_args()
    new_version = args.version
    current_version = extract_current_version(read_root_manifest())
    branch = check_release_ready(new_version, current_version)

    print(f"Info: update Turso {current_version} -> {new_version} on branch {branch}")

    steps = [
        ("update Cargo.toml", lambda: update_cargo_toml(new_version)),
        (
            "update the member Cargo.toml files",
            lambda: update_member_cargo_toml(current_version, new_version),
        ),
        ("update the npm packages", lambda: update_all_packages(new_version)),
        ("update the Java version", lambda: update_gradle_properties(new_version)),
        ("update the .NET version", lambda: update_dotnet_props(new_version)),
        ("update Cargo.lock", run_cargo_update),
    ]
    for description, step in steps:
        # A step can also raise, for example on invalid TOML or Ctrl-C.
        # The advice below must appear for that failure too.
        try:
            ok = step()
        except KeyboardInterrupt:
            print("Error: interrupted", file=sys.stderr)
            ok = False
        except Exception as e:
            print(f"Error: {e}", file=sys.stderr)
            ok = False
        if not ok:
            print(
                "Nothing was committed or tagged. The working tree holds the\n"
                "changes the script made so far. To discard them:\n\n"
                "    git restore .\n",
                file=sys.stderr,
            )
            fail(f"could not {description}")

    # The git step reports its own recovery advice: it can fail after the
    # commit is made, when discarding the working tree would not undo it.
    if not create_git_commit_and_tag(new_version):
        fail("could not create the version commit and tag")

    print_next_steps(new_version, current_version, branch)


def read_root_manifest():
    """Return the text of the workspace manifest, or stop if it is not here."""
    cargo_path = Path("Cargo.toml")
    if not cargo_path.exists():
        fail("Cargo.toml not found; run this script from the repository root")
    return cargo_path.read_text()


def check_release_ready(new_version, current_version):
    """Stop before any file changes when the release cannot be made. Return the branch."""
    tag = f"v{new_version}"
    if new_version == current_version:
        fail(f"the version is already {new_version}")
    branch = git("branch", "--show-current")
    if not branch:
        fail("HEAD is detached; check out main or a release branch first")
    # Untracked files count too: the commit step would stage an untracked
    # Cargo.toml, and the printed undo command would then delete it. Ask for
    # them explicitly, because status.showUntrackedFiles can hide them.
    if git("status", "--porcelain", "--untracked-files=normal"):
        fail("the working tree has changes or untracked files; commit, stash or remove them first")
    if git("tag", "--list", tag):
        fail(f"tag {tag} already exists; delete it with 'git tag -d {tag}' if it is wrong")
    return branch


def print_next_steps(new_version, current_version, branch):
    """Say how to publish the commit and the tag, and how to undo them."""
    tag = f"v{new_version}"
    print(f"\nCommitted and tagged Turso {tag} ({current_version} -> {new_version}) on {branch}.")
    print(f"""Nothing has been pushed. To publish the release:

    git push --atomic origin {branch} {tag}

Pushing the tag starts the release workflow in CI, which builds the artifacts
and creates the GitHub release. Push the branch and the tag together with
--atomic: a tag that points to a commit the branch does not have would start
a release from the wrong commit.""")
    if branch == "main" and re.match(r"^\d+\.\d+\.0$", new_version):
        release_branch = "v" + ".".join(new_version.split(".")[:2])
        print(f"""
A release also needs a release branch, which receives the bug fixes of
{new_version.rsplit(".", 1)[0]}.x:

    git branch {release_branch} {tag}
    git push origin {release_branch}""")
    print(f"""
To undo the commit and the tag instead, as long as you have not pushed:

    git tag -d {tag} && git reset --hard HEAD~1

The "Release lifecycle" section of CONTRIBUTING.md describes which branch
each kind of release is tagged on.""")


def git(*args):
    """Run git and return its output without the surrounding whitespace."""
    result = subprocess.run(["git", *args], capture_output=True, text=True)
    if result.returncode != 0:
        fail(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def fail(message):
    """Stop with a message that says what went wrong."""
    print(f"update-version: {message}", file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    main()
