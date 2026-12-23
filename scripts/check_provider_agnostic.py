#!/usr/bin/env python3
"""Static provider-agnosticism gate for suyori-worker-ffmpeg.

Verifies that production code, build files, and CI configuration contain zero
hardcoded upstream provider names, concrete source/storage plugin IDs,
third-party CDN domains, or legacy multi-CDN origin allowlist configs.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

SCAN_PATHS = [
    "src",
    "tests",
    "examples",
    "Dockerfile",
    "Cargo.toml",
    ".github",
]

SKIP_SUFFIXES = {".lock", ".png", ".jpg", ".ttf", ".otf", ".mkv", ".mp4", ".bin"}

FORBIDDEN_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (
        "hardcoded upstream metadata/tracker/indexer/subtitle/storage/source plugin identifier",
        re.compile(
            r"\b(?:anilist|anidb|myanimelist|simkl|trakt|tmdb|tvdb|prowlarr|torznab|newznab|"
            r"opensubtitles|aniskip|storage_local|source_http|source_nntp|"
            r"plugin-(?:storage|source|metadata|library|indexer|subtitles|intel)-[a-z0-9-]+)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "hardcoded third-party CDN or cloud-storage domain",
        re.compile(
            r"\b(?:amazonaws\.com|cloudfront\.net|cloudflarestorage\.com|akamaihd\.net|"
            r"fastly\.net|backblazeb2\.com|googleapis\.com|cdn\.[a-z0-9-]+\.[a-z]{2,})\b",
            re.IGNORECASE,
        ),
    ),
    (
        "shell invocation in Rust sources",
        re.compile(r'Command::new\(\s*"(?:sh|bash|/bin/sh|/bin/bash)"\s*\)'),
    ),
]


def iter_files() -> list[Path]:
    files: list[Path] = []
    for entry in SCAN_PATHS:
        target = ROOT / entry
        if not target.exists():
            continue
        if target.is_file():
            files.append(target)
            continue
        for path in sorted(target.rglob("*")):
            if path.is_file() and path.suffix.lower() not in SKIP_SUFFIXES:
                files.append(path)
    return files


def main() -> int:
    violations: list[str] = []
    self_path = Path(__file__).resolve()
    for path in iter_files():
        if path.resolve() == self_path:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        rel = path.relative_to(ROOT)
        for lineno, line in enumerate(text.splitlines(), start=1):
            for label, pattern in FORBIDDEN_PATTERNS:
                if pattern.search(line):
                    violations.append(f"{rel}:{lineno}: {label}: {line.strip()}")
    if violations:
        print("PROVIDER-AGNOSTICISM CHECK FAILED:", file=sys.stderr)
        for item in violations:
            print(f"  - {item}", file=sys.stderr)
        return 1
    print("PASS static provider-agnosticism check (0 violations)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
