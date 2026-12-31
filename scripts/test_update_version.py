#!/usr/bin/env python3
"""Tests for update-version.py. Run from the repository root: python3 <thisfile>."""

import importlib.util
import json
import os
import shutil
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CLI = "packages/turso-cli"
NEW_VERSION = "99.0.0-pre.1"


def test_cli_packages_get_one_version():
    """The CLI package and each of its platform packages get the new version."""
    with tempfile.TemporaryDirectory() as tmp:
        shutil.copytree(REPO / CLI, Path(tmp, CLI))
        # The script reads its package list from the working directory.
        os.chdir(tmp)
        script = load_script()
        for package in script.NPM_PACKAGES:
            if package.startswith(CLI):
                assert script.update_package_json(package, NEW_VERSION), package

        platforms = sorted(Path(CLI, "npm").iterdir())
        assert platforms, "no platform packages found"
        names = set()
        for platform in platforms:
            manifest = json.loads((platform / "package.json").read_text())
            assert manifest["version"] == NEW_VERSION, (platform, manifest["version"])
            names.add(manifest["name"])
        optional = json.loads(Path(CLI, "package.json").read_text())["optionalDependencies"]
        assert set(optional) == names, (optional, names)
        for name, version in optional.items():
            assert version == NEW_VERSION, (name, version)


def load_script():
    """Import update-version.py, whose name is not a module name."""
    spec = importlib.util.spec_from_file_location(
        "update_version", REPO / "scripts" / "update-version.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


if __name__ == "__main__":
    test_cli_packages_get_one_version()
    print("ok")
