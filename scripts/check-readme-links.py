#!/usr/bin/env python3
"""Checks README in-page anchors and links to files in this repository the way GitHub renders them.

Usage: python3 -I scripts/check-readme-links.py README.md README.zh-CN.md
Paths are relative to the repository root; exits non-zero when any link is broken.
"""
import pathlib
import re
import sys

# crates.io resolves relative links inside each crate, so README.md links files by full URL.
repository = re.compile(r"https://github\.com/clipslip-beat/ruza/(?:blob|raw|tree)/main/")
root = pathlib.Path(__file__).resolve().parent.parent


def slug(heading: str) -> str:
    value = heading.strip().lower()
    value = re.sub(r"[^\w\- ]", "", value)  # keeps letters (incl. CJK), digits, _, -, space
    return value.replace(" ", "-")


def check(readme: pathlib.Path) -> int:
    text = readme.read_text(encoding="utf-8")

    # Ignore fenced code blocks when collecting headings and links.
    lines, fenced = [], False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            fenced = not fenced
            continue
        if not fenced:
            lines.append(line)

    anchors, seen = set(), {}
    for line in lines:
        match = re.match(r"^(#{1,6})\s+(.*)$", line)
        if match:
            base = slug(match.group(2))
            count = seen.get(base, 0)
            anchors.add(base if count == 0 else f"{base}-{count}")
            seen[base] = count + 1

    problems = 0
    for line in lines:
        for target in re.findall(r"\]\(([^)\s]+)\)|src=\"([^\"]+)\"", line):
            target = repository.sub("", target[0] or target[1])
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            if target.startswith("#"):
                if target[1:] not in anchors:
                    print(f"missing anchor: {target}")
                    problems += 1
                continue
            path = target.split("#", 1)[0]
            if path and not (root / path).exists():
                print(f"missing file: {target}")
                problems += 1
    print(f"{readme.name}: {len(anchors)} headings, {problems} problems")
    return problems


if __name__ == "__main__":
    failures = sum(check(root / name) for name in sys.argv[1:])
    sys.exit(1 if failures else 0)
