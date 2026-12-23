#!/usr/bin/env python3
"""Read-only structural linter for the SEMOSS LLM Wiki OKF profile."""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit


FRONTMATTER_DELIMITER = "---"
RESERVED = {"index.md", "log.md"}
ARCHIVE_LOG = re.compile(r"^log-\d{4}\.md$")
ARCHIVE_PREFIX = "_archive/"
MARKDOWN_LINK = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
WIKILINK = re.compile(r"\[\[[^\]]+\]\]")
FOOTNOTE = re.compile(r"\[\^([A-Za-z0-9_.-]+)\]")
FOOTNOTE_DEFINITION = re.compile(r"(?m)^\[\^([A-Za-z0-9_.-]+)\]:")
INDEX_LINK = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+\.md(?:#[^)]*)?)\)")
KEBAB_PATH = re.compile(r"^[a-z0-9][a-z0-9-]*$")
PAGE_TYPES = (
    "workstream",
    "reference",
    "decision",
    "analysis",
    "note",
    "concept",
    "project",
    "person",
    "system",
    "source",
)
DEFAULT_FOLDERS = {"concepts", "analyses", "references", "_archive"}
TEMPLATE_LINE_CAPS = {"workstream": 150, "reference": 150, "decision": 120, "analysis": 200, "note": 150}
COLD_PAGE_DAYS = 90
CUSTOM_TEMPLATE_LINE = re.compile(r"^\s*-\s*`([a-z0-9][a-z0-9-]*)`\s*(?:\(([^)]*)\))?\s*:\s*(.+?)\s*$")
SCHEMA_CAP_LINE = re.compile(r"Active page cap\s*:\s*(\d+)", re.IGNORECASE)
# Written into every schema.md while 40 was the default, so it is not a limit the owner chose.
OLD_DEFAULT_CAP_LINE = "- Active page cap: 40 compiled pages."
SCALAR_TIMESTAMP = re.compile(r"^(generated|updated)[ \t]*:[ \t]*(\S.*?)[ \t]*$", re.M)
INLINE_SOURCES = re.compile(r"^sources[ \t]*:[ \t]*(\S.*?)[ \t]*$", re.M)
SHA256 = re.compile(r"^[0-9a-fA-F]{64}$")
STOP_WORDS = {
    "a", "an", "the", "and", "or", "of", "to", "in", "on", "for", "with", "at",
    "by", "from", "is", "are", "was", "were", "notes", "note", "page", "summary",
    "overview", "update", "updates", "status", "doc", "docs", "project", "tracker",
}


def _parse_schema_overrides(root: Path) -> tuple[dict[str, tuple[str, int]], int | None]:
    """Read custom page types, folders, line caps, and optional active page cap from schema.md."""
    schema_path = root / "schema.md"
    if not schema_path.is_file():
        return {}, None
    try:
        text = schema_path.read_text(encoding="utf-8")
    except OSError:
        return {}, None
    custom: dict[str, tuple[str, int]] = {}
    cap_override: int | None = None
    m_cap = SCHEMA_CAP_LINE.search(text.replace(OLD_DEFAULT_CAP_LINE, ""))
    if m_cap:
        try:
            cap_override = max(5, int(m_cap.group(1)))
        except ValueError:
            cap_override = None
    in_custom = False
    for line in text.splitlines():
        if re.match(r"^##\s+Custom Templates\s*$", line, re.IGNORECASE):
            in_custom = True
            continue
        if in_custom and line.startswith("## "):
            in_custom = False
            continue
        if not in_custom:
            continue
        m = CUSTOM_TEMPLATE_LINE.match(line)
        if not m:
            continue
        kind = m.group(1).strip().lower()
        meta = (m.group(2) or "").strip()
        folder = "concepts"
        max_lines = 150
        if meta:
            m_folder = re.search(r"`?([a-z0-9][a-z0-9-]*)/`?", meta)
            if m_folder and m_folder.group(1) not in {"_archive", "references"}:
                folder = m_folder.group(1)
            m_lines = re.search(r"max\s+(\d+)\s+lines?", meta, re.IGNORECASE)
            if m_lines:
                max_lines = max(40, min(400, int(m_lines.group(1))))
        custom[kind] = (folder, max_lines)
    return custom, cap_override


def _max_active_pages(schema_cap: int | None = None) -> int | None:
    if schema_cap is not None:
        return schema_cap
    raw = os.environ.get("COLLAB_WIKI_MAX_PAGES", "").strip()
    if raw:
        try:
            return max(5, int(raw))
        except ValueError:
            pass
    return None


def _title_tokens(text: str) -> set[str]:
    words = re.findall(r"[a-z0-9]+", (text or "").lower())
    out: set[str] = set()
    for w in words:
        if (len(w) > 1 or w.isdigit()) and w not in STOP_WORDS:
            out.add(w[:-1] if len(w) > 3 and w.endswith("s") and not w.endswith("ss") else w)
    return out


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
        if (
            is_reserved(doc.rel)
            or doc.rel == "schema.md"
            or doc.rel.startswith("references/sources/")
            or doc.rel.startswith(ARCHIVE_PREFIX)
        ):
            continue
        if doc.rel not in inbound:
            orphans.append(doc.rel)
    return orphans


def _doc_timestamp(doc: Document) -> datetime | None:
    for _, val in timestamp_values(doc.frontmatter):
        cleaned = val.strip().strip('"\'')
        if parse_timestamp(cleaned):
            try:
                return datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
            except ValueError:
                pass
    try:
        return datetime.fromtimestamp(doc.path.stat().st_mtime, tz=timezone.utc)
    except OSError:
        return None


def find_cold_pages(root: Path, days: int = COLD_PAGE_DAYS) -> list[str]:
    """Return active compiled pages untouched for longer than `days` days."""
    root = root.resolve()
    if not root.is_dir():
        return []
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    cold: list[str] = []
    for doc in load_documents(root):
        if (
            is_reserved(doc.rel)
            or doc.rel == "schema.md"
            or doc.rel.startswith("references/sources/")
            or doc.rel.startswith(ARCHIVE_PREFIX)
        ):
            continue
        ts = _doc_timestamp(doc)
        if ts is not None and ts < cutoff:
            cold.append(doc.rel)
    return cold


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

    custom_templates, schema_cap = _parse_schema_overrides(root)
    allowed_types = set(PAGE_TYPES) | set(custom_templates.keys())
    allowed_folders = set(DEFAULT_FOLDERS) | {folder for folder, _ in custom_templates.values()}
    line_caps = dict(TEMPLATE_LINE_CAPS)
    for c_kind, (_, c_lines) in custom_templates.items():
        line_caps[c_kind] = c_lines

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
            if slug not in allowed_types:
                issues.append(
                    Issue("WARNING", doc.rel, f"type {kind!r} is not one of: {', '.join(sorted(allowed_types))}")
                )
            elif kind != slug:
                issues.append(Issue("WARNING", doc.rel, f"type {kind!r} should be lowercase: {slug!r}"))
        top = doc.rel.split("/", 1)[0] if "/" in doc.rel else ""
        if top and top not in allowed_folders:
            issues.append(
                Issue("WARNING", doc.rel, f"folder {top}/ is not declared in schema.md; new pages go in concepts/, analyses/, or a custom template folder")
            )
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
            if (
                doc.rel not in indexed
                and not doc.rel.startswith("references/sources/")
                and not doc.rel.startswith(ARCHIVE_PREFIX)
            ):
                issues.append(Issue("ERROR", doc.rel, "concept is missing from the root index"))

    # Semantic governance checks: active page cap, per-page line limits, near-duplicate titles
    active_concepts = [
        doc
        for doc in concepts
        if doc.rel != "schema.md"
        and not doc.rel.startswith("references/sources/")
        and not doc.rel.startswith(ARCHIVE_PREFIX)
    ]
    cap = _max_active_pages(schema_cap)
    if cap is not None and len(active_concepts) > cap:
        issues.append(
            Issue(
                "ERROR",
                "index.md",
                f"active page count ({len(active_concepts)}) exceeds cap ({cap}); archive or merge stale pages",
            )
        )
    elif cap is not None and len(active_concepts) >= int(cap * 0.8):
        issues.append(
            Issue(
                "WARNING",
                "index.md",
                f"active page count ({len(active_concepts)}) is approaching cap ({cap}); consider archiving cold pages",
            )
        )

    for doc in active_concepts:
        kind = doc.fields.get("type", "").strip().lower()
        line_cap = line_caps.get(kind, 200)
        line_count = len(doc.text.splitlines())
        if line_count > line_cap:
            issues.append(
                Issue(
                    "WARNING",
                    doc.rel,
                    f"page has {line_count} lines (aim for {line_cap} in a {kind or 'page'}); compact it or split it if it covers two subjects",
                )
            )

    seen_tokens: list[tuple[str, str, set[str]]] = []
    for doc in active_concepts:
        title = doc.fields.get("title") or Path(doc.rel).stem.replace("-", " ")
        toks = _title_tokens(title) | _title_tokens(Path(doc.rel).stem.replace("-", " "))
        if len(toks) >= 2:
            for other_rel, other_title, other_toks in seen_tokens:
                if len(other_toks) < 2:
                    continue
                overlap = len(toks & other_toks) / min(len(toks), len(other_toks))
                if overlap >= 0.6:
                    issues.append(
                        Issue(
                            "WARNING",
                            doc.rel,
                            f"near-duplicate of {other_rel} ({other_title!r}); consider merging instead of splitting",
                        )
                    )
                    break
            seen_tokens.append((doc.rel, title, toks))

    for path in root.rglob("*.md"):
        for component in path.relative_to(root).with_suffix("").parts:
            if component in {"index", "log", "_archive"} or ARCHIVE_LOG.fullmatch(path.name):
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
