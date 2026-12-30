#!/usr/bin/env python3
"""Read-only structural linter for the SEMOSS LLM Wiki OKF profile."""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote, urlsplit


FRONTMATTER_DELIMITER = "---"
RESERVED = {"index.md", "log.md"}
ARCHIVE_LOG = re.compile(r"^log-\d{4}\.md$")
ALLOWED_STATUS = {"draft", "stable", "deprecated"}
MARKDOWN_LINK = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
WIKILINK = re.compile(r"\[\[[^\]]+\]\]")
FOOTNOTE = re.compile(r"\[\^([A-Za-z0-9_.-]+)\]")
FOOTNOTE_DEFINITION = re.compile(r"(?m)^\[\^([A-Za-z0-9_.-]+)\]:")
INDEX_LINK = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+\.md(?:#[^)]*)?)\)")
KEBAB_PATH = re.compile(r"^[a-z0-9][a-z0-9-]*$")
PAGE_TYPES = ("concept", "project", "person", "system", "decision", "analysis", "source")
DEFAULT_FOLDERS = {"concepts", "analyses", "references"}
SCALAR_TIMESTAMP = re.compile(r"^(generated|updated)[ \t]*:[ \t]*(\S.*?)[ \t]*$", re.M)
INLINE_SOURCES = re.compile(r"^sources[ \t]*:[ \t]*(\S.*?)[ \t]*$", re.M)
SHA256 = re.compile(r"^[0-9a-fA-F]{64}$")


@dataclass(frozen=True)
class Issue:
    severity: str
    path: str
    message: str


@dataclass
class Document:
    path: Path
    rel: str
    text: str
    frontmatter: str | None
    body: str
    fields: dict[str, str]


def is_reserved(rel: str) -> bool:
    name = Path(rel).name
    return name in RESERVED or bool(ARCHIVE_LOG.fullmatch(name))


def split_frontmatter(text: str) -> tuple[str | None, str]:
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != FRONTMATTER_DELIMITER:
        return None, text
    for index in range(1, len(lines)):
        if lines[index].strip() == FRONTMATTER_DELIMITER:
            return "".join(lines[1:index]), "".join(lines[index + 1 :])
    return None, text


def scalar_fields(frontmatter: str | None) -> dict[str, str]:
    if frontmatter is None:
        return {}
    fields: dict[str, str] = {}
    for line in frontmatter.splitlines():
        if not line or line[0].isspace() or ":" not in line:
            continue
        key, value = line.split(":", 1)
        fields[key.strip()] = value.strip().strip('"\'')
    return fields


def load_documents(root: Path) -> list[Document]:
    documents: list[Document] = []
    for path in sorted(root.rglob("*.md")):
        text = path.read_text(encoding="utf-8")
        frontmatter, body = split_frontmatter(text)
        documents.append(
            Document(path, path.relative_to(root).as_posix(), text, frontmatter, body, scalar_fields(frontmatter))
        )
    return documents


def parse_timestamp(value: str) -> bool:
    candidate = value.strip().strip('"\'')
    if not candidate or not re.search(r"(?:Z|[+-]\d{2}:\d{2})$", candidate):
        return False
    try:
        datetime.fromisoformat(candidate.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def timestamp_values(frontmatter: str | None) -> list[tuple[str, str]]:
    if frontmatter is None:
        return []
    values: list[tuple[str, str]] = []
    for line in frontmatter.splitlines():
        match = re.match(r"\s*(stale_after|captured_at|at)\s*:\s*([^,\r\n#}\]]+)", line)
        if match:
            values.append((match.group(1), match.group(2).strip()))
    for match in re.finditer(r"\b(at|stale_after|captured_at)\s*:\s*([^,\r\n}\]]+)", frontmatter):
        pair = (match.group(1), match.group(2).strip())
        if pair not in values:
            values.append(pair)
    return values


def scalar_timestamps(frontmatter: str | None) -> list[tuple[str, str]]:
    """generated/updated written as one value (a bare date, say); the { by, at } form is read by timestamp_values."""
    if frontmatter is None:
        return []
    values = [(m.group(1), m.group(2)) for m in SCALAR_TIMESTAMP.finditer(frontmatter)]
    return [(key, value) for key, value in values if not value.startswith("{")]


def inline_sources(frontmatter: str | None) -> str | None:
    """A sources value on the same line (sources: [a, b]), which carries no resource; [] is fine."""
    if frontmatter is None:
        return None
    match = INLINE_SOURCES.search(frontmatter)
    if match is None or match.group(1) in {"[]", "null", "~"}:
        return None
    return match.group(1)


def source_entries(frontmatter: str | None) -> list[dict[str, str]]:
    if frontmatter is None:
        return []
    lines = frontmatter.splitlines()
    start = next((i for i, line in enumerate(lines) if re.match(r"^sources\s*:\s*$", line)), None)
    if start is None:
        return []
    entries: list[dict[str, str]] = []
    current: dict[str, str] | None = None
    for line in lines[start + 1 :]:
        if line and not line[0].isspace():
            break
        item = re.match(r"^\s*-\s*([A-Za-z_][\w-]*)\s*:\s*(.+?)\s*$", line)
        field = re.match(r"^\s+([A-Za-z_][\w-]*)\s*:\s*(.+?)\s*$", line)
        if item:
            if current is not None:
                entries.append(current)
            current = {item.group(1): item.group(2).strip().strip('"\'')}
        elif field and current is not None:
            current[field.group(1)] = field.group(2).strip().strip('"\'')
    if current is not None:
        entries.append(current)
    return entries


def resolve_local(root: Path, source: Path, target: str) -> Path | None:
    raw = target.strip().split(maxsplit=1)[0].strip("<>")
    parsed = urlsplit(raw)
    if parsed.scheme or raw.startswith("#"):
        return None
    path_text = unquote(parsed.path)
    if not path_text:
        return None
    candidate = root / path_text.lstrip("/") if path_text.startswith("/") else source.parent / path_text
    try:
        resolved = candidate.resolve()
        resolved.relative_to(root.resolve())
    except (OSError, ValueError):
        return Path("/__ESCAPES_WIKI_ROOT__")
    return resolved


def hash_target(doc: Document, root: Path) -> tuple[Path | None, bytes]:
    resource = doc.fields.get("resource", "")
    target = resolve_local(root, doc.path, resource) if resource else None
    if target is not None and target.exists() and target.suffix.lower() != ".md":
        return target, target.read_bytes()
    return None, doc.body.encode("utf-8")


def find_orphans(root: Path) -> list[str]:
    """Return compiled pages with no inbound links from other content pages (excluding index/log/sources)."""
    root = root.resolve()
    if not root.is_dir():
        return []
    documents = load_documents(root)
    inbound: set[str] = set()
    for doc in documents:
        if is_reserved(doc.rel):
            continue
        for target_text in MARKDOWN_LINK.findall(doc.body):
            target = resolve_local(root, doc.path, target_text)
            if target is not None and target.exists() and target != doc.path.resolve():
                try:
                    inbound.add(target.relative_to(root).as_posix())
                except ValueError:
                    pass
    orphans: list[str] = []
    for doc in documents:
        if is_reserved(doc.rel) or doc.rel == "schema.md" or doc.rel.startswith("references/sources/"):
            continue
        if doc.rel not in inbound:
            orphans.append(doc.rel)
    return orphans


def lint(root: Path) -> list[Issue]:
    root = root.resolve()
    issues: list[Issue] = []
    if not root.is_dir():
        return [Issue("ERROR", str(root), "wiki root does not exist or is not a directory")]

    documents = load_documents(root)
    by_rel = {doc.rel: doc for doc in documents}
    root_index = by_rel.get("index.md")
    if root_index is None:
        issues.append(Issue("ERROR", "index.md", "root index is missing"))
    elif root_index.fields.get("okf_version") != "0.2":
        issues.append(Issue("ERROR", "index.md", 'root index must declare okf_version: "0.2"'))
    if "log.md" not in by_rel:
        issues.append(Issue("ERROR", "log.md", "root log is missing"))

    concepts = [doc for doc in documents if not is_reserved(doc.rel)]
    for doc in concepts:
        if doc.frontmatter is None:
            issues.append(Issue("ERROR", doc.rel, "concept is missing YAML frontmatter"))
            continue
        if not doc.fields.get("type"):
            issues.append(Issue("ERROR", doc.rel, "concept frontmatter is missing required type"))
        kind = doc.fields.get("type", "")
        slug = kind.lower().replace(" ", "-")
        if kind and doc.rel != "schema.md":
            if slug not in PAGE_TYPES:
                issues.append(Issue("WARNING", doc.rel, f"type {kind!r} is not one of: {', '.join(PAGE_TYPES)}"))
            elif kind != slug:
                issues.append(Issue("WARNING", doc.rel, f"type {kind!r} should be lowercase: {slug!r}"))
        top = doc.rel.split("/", 1)[0] if "/" in doc.rel else ""
        if top and top not in DEFAULT_FOLDERS:
            issues.append(Issue("WARNING", doc.rel, f"folder {top}/ is an older layout; new pages go in concepts/ or analyses/"))
        status = doc.fields.get("status")
        if status and status not in ALLOWED_STATUS:
            issues.append(Issue("ERROR", doc.rel, f"invalid status {status!r}"))
        for key, value in timestamp_values(doc.frontmatter):
            if not parse_timestamp(value):
                issues.append(Issue("ERROR", doc.rel, f"{key} must be an ISO 8601 timestamp with UTC offset"))

        for key, value in scalar_timestamps(doc.frontmatter):
            if not parse_timestamp(value):
                issues.append(Issue("ERROR", doc.rel, f"{key} must be an ISO 8601 timestamp with UTC offset"))
        listed = inline_sources(doc.frontmatter)
        if listed is not None:
            issues.append(Issue("ERROR", doc.rel, "sources must be a block list of entries with a resource, not " + listed))

        entries = source_entries(doc.frontmatter)
        source_ids: set[str] = set()
        for entry in entries:
            resource = entry.get("resource")
            source_id = entry.get("id")
            if not resource:
                issues.append(Issue("ERROR", doc.rel, "each sources entry must contain resource"))
            else:
                target = resolve_local(root, doc.path, resource)
                if target is not None and not target.exists():
                    issues.append(Issue("ERROR", doc.rel, f"source resource does not exist: {resource}"))
            if source_id:
                if source_id in source_ids:
                    issues.append(Issue("ERROR", doc.rel, f"duplicate source id: {source_id}"))
                source_ids.add(source_id)

        cited = set(FOOTNOTE.findall(doc.body))
        defined = set(FOOTNOTE_DEFINITION.findall(doc.body))
        references = cited - defined
        for footnote_id in sorted(references):
            if footnote_id not in source_ids:
                issues.append(Issue("ERROR", doc.rel, f"footnote {footnote_id!r} has no matching sources[].id"))
            if footnote_id not in defined:
                issues.append(Issue("ERROR", doc.rel, f"footnote {footnote_id!r} has no definition"))
        for footnote_id in sorted(defined - source_ids):
            issues.append(Issue("ERROR", doc.rel, f"footnote definition {footnote_id!r} has no matching sources[].id"))

        digest = doc.fields.get("sha256")
        if digest:
            if not SHA256.fullmatch(digest):
                issues.append(Issue("ERROR", doc.rel, "sha256 must be 64 hexadecimal characters"))
            else:
                target, payload = hash_target(doc, root)
                actual = hashlib.sha256(payload).hexdigest()
                if actual.lower() != digest.lower():
                    label = target.relative_to(root).as_posix() if target else "Markdown body"
                    issues.append(Issue("ERROR", doc.rel, f"sha256 mismatch for {label}"))

    for doc in documents:
        if WIKILINK.search(doc.text):
            issues.append(Issue("ERROR", doc.rel, "Obsidian-style wikilink is not allowed; use Markdown links"))
        for target_text in MARKDOWN_LINK.findall(doc.body):
            target = resolve_local(root, doc.path, target_text)
            if target is not None and not target.exists():
                issues.append(Issue("ERROR", doc.rel, f"broken or escaping Markdown link: {target_text}"))

    if root_index is not None:
        indexed: set[str] = set()
        visited_indexes: set[str] = {"index.md"}
        queue: list[Document] = [root_index]
        while queue:
            idx_doc = queue.pop(0)
            for target_text in INDEX_LINK.findall(idx_doc.body):
                target = resolve_local(root, idx_doc.path, target_text)
                if target is not None and target.exists() and target.suffix.lower() == ".md":
                    rel = target.relative_to(root).as_posix()
                    indexed.add(rel)
                    if target.name == "index.md" and rel in by_rel and rel not in visited_indexes:
                        visited_indexes.add(rel)
                        queue.append(by_rel[rel])
        for doc in concepts:
            if doc.rel not in indexed and not doc.rel.startswith("references/sources/"):
                issues.append(Issue("ERROR", doc.rel, "concept is missing from the root index"))

    for path in root.rglob("*.md"):
        for component in path.relative_to(root).with_suffix("").parts:
            if component in {"index", "log"} or ARCHIVE_LOG.fullmatch(path.name):
                continue
            if not KEBAB_PATH.fullmatch(component):
                issues.append(Issue("WARNING", path.relative_to(root).as_posix(), "path is not lowercase kebab-case"))
                break
    return issues


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wiki_root", nargs="?", default="llm-wiki", type=Path)
    parser.add_argument("--orphans", action="store_true", help="Print compiled pages with zero inbound cross-links")
    args = parser.parse_args()
    wiki_root = args.wiki_root.resolve()
    issues = lint(wiki_root)
    for issue in issues:
        print(f"{issue.severity}: {issue.path}: {issue.message}")
    if args.orphans:
        for rel in find_orphans(wiki_root):
            print(f"ORPHAN: {rel}")
    errors = sum(issue.severity == "ERROR" for issue in issues)
    warnings = sum(issue.severity == "WARNING" for issue in issues)
    print(f"lint complete: {errors} error(s), {warnings} warning(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
