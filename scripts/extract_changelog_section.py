"""Extract a single version's section from CHANGELOG.md (Keep a Changelog
format) for use as a GitHub Release body. Used by the release workflow, not
part of the integration runtime."""
from __future__ import annotations

import re
import sys
from pathlib import Path


def extract(changelog_text: str, version: str) -> str:
    pattern = rf"^## \[{re.escape(version)}\].*?\n(.*?)(?=\n## \[|\Z)"
    match = re.search(pattern, changelog_text, re.DOTALL | re.MULTILINE)
    if not match:
        raise ValueError(f"No CHANGELOG.md section found for version {version}")
    return match.group(1).strip()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: extract_changelog_section.py <version>", file=sys.stderr)
        sys.exit(1)
    version = sys.argv[1]
    changelog = Path(__file__).parent.parent / "CHANGELOG.md"
    print(extract(changelog.read_text(encoding="utf-8"), version))
