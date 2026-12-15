"""Validate Markdown links and fenced Python and JSON examples."""

from __future__ import annotations

import argparse
import ast
import json
import re
from dataclasses import dataclass
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]
FENCE = re.compile(r"^\s*```([\w+-]*)\s*$")
LINK = re.compile(r"(?<!!)\[[^]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$")


@dataclass(frozen=True)
class Finding:
    """One documentation consistency error."""

    path: Path
    line: int
    message: str

    def __str__(self) -> str:
        return f"{self.path.relative_to(REPOSITORY)}:{self.line}: {self.message}"


def _markdown_files(targets: list[str]) -> list[Path]:
    files = []
    for target in targets:
        path = Path(target).resolve()
        if path.is_dir():
            files.extend(path.rglob("*.md"))
        elif path.suffix == ".md" and path.is_file():
            files.append(path)
    return sorted(set(files))


def _anchor(value: str) -> str:
    value = re.sub(r"[`*_]", "", value).strip().lower()
    value = re.sub(r"[^\w\- ]", "", value)
    return value.replace(" ", "-")


def _anchors(path: Path) -> set[str]:
    anchors = set()
    counts = {}
    fenced = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if FENCE.match(line):
            fenced = not fenced
        elif not fenced and (match := HEADING.match(line)):
            base = _anchor(match.group(1))
            count = counts.get(base, 0)
            anchors.add(base if count == 0 else f"{base}-{count}")
            counts[base] = count + 1
    return anchors


def _check_links(path: Path, lines: list[str]) -> list[Finding]:
    findings = []
    fenced = False
    for number, line in enumerate(lines, 1):
        if FENCE.match(line):
            fenced = not fenced
            continue
        if fenced:
            continue
        for match in LINK.finditer(line):
            target = match.group(1)
            if re.match(r"^[a-z]+:", target):
                continue
            file_part, _, fragment = target.partition("#")
            target_path = path if not file_part else (path.parent / file_part).resolve()
            if not target_path.exists():
                findings.append(Finding(path, number, f"link target does not exist: {target}"))
            elif fragment and target_path.suffix == ".md" and fragment not in _anchors(target_path):
                findings.append(Finding(path, number, f"link anchor does not exist: {target}"))
    return findings


def _check_fences(path: Path, lines: list[str]) -> list[Finding]:
    findings = []
    start = None
    language = ""
    content = []
    for number, line in enumerate(lines, 1):
        match = FENCE.match(line)
        if match and start is None:
            start = number
            language = match.group(1).lower()
            content = []
        elif match:
            text = "\n".join(content)
            try:
                if language in {"python", "py"}:
                    ast.parse(text)
                elif language == "json":
                    json.loads(text)
            except (SyntaxError, json.JSONDecodeError) as error:
                findings.append(Finding(path, start, f"invalid {language} fence: {error}"))
            start = None
        elif start is not None:
            content.append(line)
    if start is not None:
        findings.append(Finding(path, start, "unclosed code fence"))
    return findings


def main() -> int:
    """Check selected Markdown targets and return a process exit status."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("targets", nargs="*", default=[str(REPOSITORY / "docs")])
    arguments = parser.parse_args()
    files = _markdown_files(arguments.targets)
    findings = []
    for path in files:
        lines = path.read_text(encoding="utf-8").splitlines()
        findings.extend(_check_links(path, lines))
        findings.extend(_check_fences(path, lines))
    for finding in findings:
        print(finding)
    print(f"checked {len(files)} file(s): {len(findings)} error(s)")
    return bool(findings)


if __name__ == "__main__":
    raise SystemExit(main())
