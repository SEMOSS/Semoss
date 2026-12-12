"""USER-space file access for the SEMOSS LLM Wiki.

Agents usually run with ROOT set to the room folder, and BashCommand cannot use
absolute paths, so every wiki read and write goes through this module from
ExecutePythonCode. The wiki always lives at USER_ROOT/version/assets/llm-wiki,
which is the same folder a RunAgent(space='USER') run sees as ROOT/llm-wiki.

Load it from ExecutePythonCode:

    import importlib.util, os
    from smssutil import smss_get_runtime_var
    _root = smss_get_runtime_var("ROOT") or globals().get("ROOT")
    _user_root = smss_get_runtime_var("USER_ROOT") or globals().get("USER_ROOT")
    _p = os.path.join(_root, ".claude", "skills", "collaboration", "references", "wiki", "scripts", "wiki_fs.py")
    _s = importlib.util.spec_from_file_location("wiki_fs", _p)
    wiki_fs = importlib.util.module_from_spec(_s); _s.loader.exec_module(wiki_fs)
    wiki = wiki_fs.Wiki(_user_root)
"""

from __future__ import annotations

import hashlib
import importlib.util
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

WIKI_DIR = "llm-wiki"
SOURCES_DIR = "references/sources"
ARCHIVE_DIR = "_archive"
GENERATOR = "semoss-agent/llm-wiki"
LOG_TITLE = "# Wiki Log"
SLUG = re.compile(r"^[a-z0-9][a-z0-9-]*$")
LOG_DATE_HEADING = re.compile(r"^##\s+(\d{4}-\d{2}-\d{2})\s*$")
ARCHIVE_LOG = re.compile(r"^log-\d{4}\.md$")
SYSTEM_FILES = {"index.md", "log.md", "schema.md"}
DEFAULT_MAX_ACTIVE_PAGES = 40

# Default page templates (folder, canonical H2 headings, max line cap).
# Users can add or override templates in schema.md under `## Custom Templates`.
TEMPLATES: dict[str, dict] = {
    "workstream": {
        "folder": "concepts",
        "headings": ["Overview", "Key People & Sources", "Decisions", "Open Questions"],
        "max_lines": 150,
    },
    "reference": {
        "folder": "concepts",
        "headings": ["Summary", "Key Rules / Terms", "Sources"],
        "max_lines": 150,
    },
    "decision": {
        "folder": "analyses",
        "headings": ["Decision", "Context & Options", "Rationale", "Date & Owner"],
        "max_lines": 120,
    },
    "analysis": {
        "folder": "analyses",
        "headings": ["Takeaway", "Findings", "Comparison / Evidence"],
        "max_lines": 200,
    },
    # Last-resort fallback for one-off notes that don't fit a template; still enforces all caps & frontmatter.
    "note": {
        "folder": "concepts",
        "headings": [],
        "max_lines": 150,
    },
}

CUSTOM_TEMPLATE_LINE = re.compile(
    r"^\s*-\s*`([a-z0-9][a-z0-9-]*)`\s*(?:\(([^)]*)\))?\s*:\s*(.+?)\s*$"
)
SCHEMA_CAP_LINE = re.compile(r"Active page cap\s*:\s*(\d+)", re.IGNORECASE)
EMPTY_PLACEHOLDERS = {
    "_none recorded yet._",
    "none recorded yet.",
    "none recorded yet",
    "none recorded.",
    "none recorded",
    "none.",
    "none",
    "n/a",
    "- none",
    "- n/a",
}


def parse_schema_config(schema_text: str | None) -> tuple[dict[str, dict], int | None]:
    """Parse user-defined custom templates and optional active page cap from schema.md."""
    if not schema_text:
        return {}, None
    custom: dict[str, dict] = {}
    cap_override: int | None = None
    m_cap = SCHEMA_CAP_LINE.search(schema_text)
    if m_cap:
        try:
            cap_override = max(5, min(200, int(m_cap.group(1))))
        except ValueError:
            cap_override = None
    in_custom = False
    for line in schema_text.splitlines():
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
        headings_raw = m.group(3).strip()
        folder = "concepts"
        max_lines = 150
        if meta:
            m_folder = re.search(r"`?([a-z0-9][a-z0-9-]*)/`?", meta)
            if m_folder and m_folder.group(1) not in {"_archive", "references"}:
                folder = m_folder.group(1)
            m_lines = re.search(r"max\s+(\d+)\s+lines?", meta, re.IGNORECASE)
            if m_lines:
                max_lines = max(40, min(400, int(m_lines.group(1))))
        headings = [h.strip() for h in re.split(r"[,;|]", headings_raw) if h.strip()]
        custom[kind] = {"folder": folder, "headings": headings, "max_lines": max_lines}
    return custom, cap_override


def _is_empty_section(text: str) -> bool:
    norm = (text or "").strip().lower()
    return not norm or norm in EMPTY_PLACEHOLDERS

STOP_WORDS = {
    "a", "an", "the", "and", "or", "of", "to", "in", "on", "for", "with", "at",
    "by", "from", "is", "are", "was", "were", "notes", "note", "page", "summary",
    "overview", "update", "updates", "status", "doc", "docs", "project", "tracker",
}


def max_active_pages() -> int:
    raw = os.environ.get("COLLAB_WIKI_MAX_PAGES", "").strip()
    if raw:
        try:
            return max(5, int(raw))
        except ValueError:
            pass
    return DEFAULT_MAX_ACTIVE_PAGES


def _normalize_section_value(val) -> str:
    if val is None:
        return ""
    if isinstance(val, list):
        lines = []
        for item in val:
            s = str(item or "").strip()
            if not s:
                continue
            lines.append(s if s.startswith(("- ", "* ", "1.")) else "- " + s)
        return "\n".join(lines)
    return str(val).strip()


def _tokens(text: str) -> set[str]:
    words = re.findall(r"[a-z0-9]+", (text or "").lower())
    out = set()
    for w in words:
        if (len(w) > 1 or w.isdigit()) and w not in STOP_WORDS:
            out.add(w[:-1] if len(w) > 3 and w.endswith("s") and not w.endswith("ss") else w)
    return out


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _resolve_default_user_root() -> str | None:
    try:
        from smssutil import smss_get_runtime_var

        val = smss_get_runtime_var("USER_ROOT")
        if val:
            return str(val)
    except Exception:
        pass
    return os.environ.get("USER_ROOT") or None


def user_assets_folder(user_root: str) -> Path:
    """Resolve the user asset folder from USER_ROOT (app_root) or an assets path."""
    if not user_root:
        raise ValueError("USER_ROOT is empty; the run has no authenticated user asset space")
    base = Path(user_root).resolve()
    # USER_ROOT is normally app_root; accept version/assets too in case that changes
    if base.name == "assets" and base.parent.name == "version":
        candidate = base
    else:
        candidate = base / "version" / "assets"
    if not candidate.is_dir():
        raise FileNotFoundError("user asset folder not found: " + str(candidate))
    return candidate


class Wiki:
    def __init__(self, user_root: str | None = None):
        resolved = user_root if user_root else _resolve_default_user_root()
        self.assets = user_assets_folder(resolved)
        self.root = self.assets / WIKI_DIR

    # ---- paths ----

    def path(self, rel: str) -> Path:
        """Absolute path for a bundle-relative path; refuses anything outside the wiki."""
        rel = (rel or "").strip().lstrip("/")
        target = (self.root / rel).resolve()
        root = self.root.resolve()
        if target != root and root not in target.parents:
            raise ValueError("path escapes the wiki: " + rel)
        return target

    def _rel(self, p: Path) -> str:
        return p.resolve().relative_to(self.root.resolve()).as_posix()

    def _is_source(self, p: Path) -> bool:
        rel = self._rel(p)
        return rel == SOURCES_DIR or rel.startswith(SOURCES_DIR + "/")

    def _is_archived(self, rel: str) -> bool:
        return rel == ARCHIVE_DIR or rel.startswith(ARCHIVE_DIR + "/")

    def _is_active_compiled(self, rel: str) -> bool:
        if not rel.endswith(".md"):
            return False
        if rel in SYSTEM_FILES or ARCHIVE_LOG.match(rel):
            return False
        if rel.startswith(SOURCES_DIR + "/") or self._is_archived(rel):
            return False
        return True

    def templates(self) -> dict[str, dict]:
        """Return effective templates: built-in defaults merged with any custom types in schema.md."""
        merged = {k: dict(v) for k, v in TEMPLATES.items()}
        schema_path = self.root / "schema.md"
        if schema_path.is_file():
            try:
                custom, _ = parse_schema_config(schema_path.read_text(encoding="utf-8"))
                merged.update(custom)
            except OSError:
                pass
        return merged

    def effective_max_active_pages(self) -> int:
        schema_path = self.root / "schema.md"
        if schema_path.is_file():
            try:
                _, cap_override = parse_schema_config(schema_path.read_text(encoding="utf-8"))
                if cap_override is not None:
                    return cap_override
            except OSError:
                pass
        return max_active_pages()

    def define_template(
        self,
        page_type: str,
        headings: list[str],
        folder: str = "concepts",
        max_lines: int = 150,
    ) -> dict:
        """Register or update a custom page template in schema.md so create_from_template() and lint() honor it."""
        kind = (page_type or "").strip().lower()
        if not SLUG.match(kind) or kind in {"source"}:
            raise ValueError("custom page_type must be lowercase kebab-case: " + str(page_type))
        clean_folder = (folder or "concepts").strip().strip("/").lower()
        if not SLUG.match(clean_folder) or clean_folder in {"_archive", "references"}:
            raise ValueError("folder must be lowercase kebab-case (e.g. concepts, analyses, deals): " + str(folder))
        clean_headings = [str(h).strip() for h in (headings or []) if str(h).strip()]
        if not clean_headings:
            raise ValueError("headings must contain at least one section title")
        bounded_lines = max(40, min(400, int(max_lines)))
        schema_path = self.path("schema.md")
        if not schema_path.is_file():
            raise FileNotFoundError("schema.md not found; initialize the wiki first")
        entry = f"- `{kind}` (`{clean_folder}/`, max {bounded_lines} lines): " + ", ".join(clean_headings)
        lines = schema_path.read_text(encoding="utf-8").splitlines()
        heading_idx = next(
            (i for i, ln in enumerate(lines) if re.match(r"^##\s+Custom Templates\s*$", ln, re.IGNORECASE)),
            -1,
        )
        if heading_idx >= 0:
            end_idx = next((i for i in range(heading_idx + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
            replaced = False
            for i in range(heading_idx + 1, end_idx):
                m = CUSTOM_TEMPLATE_LINE.match(lines[i])
                if m and m.group(1).strip().lower() == kind:
                    lines[i] = entry
                    replaced = True
                    break
            if not replaced:
                # Replace placeholder bullet if present
                for i in range(heading_idx + 1, end_idx):
                    if lines[i].strip().lower().startswith("add user-defined templates"):
                        lines[i] = entry
                        replaced = True
                        break
            if not replaced:
                insert_at = end_idx
                while insert_at > heading_idx + 1 and not lines[insert_at - 1].strip():
                    insert_at -= 1
                lines.insert(insert_at, entry)
        else:
            lines.extend(["", "## Custom Templates", "", entry])
        schema_path.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")
        self.path(clean_folder).mkdir(parents=True, exist_ok=True)
        self.prepend_log(f"- **Schema**: Defined custom template `{kind}` (`{clean_folder}/`, max {bounded_lines} lines).")
        return {"type": kind, "folder": clean_folder, "headings": clean_headings, "max_lines": bounded_lines}

    def active_pages(self) -> list[str]:
        """Sorted active compiled Markdown pages (excluding system files, sources, and _archive/)."""
        return [rel for rel in self.list() if self._is_active_compiled(rel)]

    def find_collisions(self, title: str, slug: str = "", threshold: float = 0.6) -> list[dict]:
        """Find active pages whose slug or title overlaps with the proposed page."""
        query_tokens = _tokens(title) | _tokens((slug or "").replace("-", " "))
        if not query_tokens:
            return []
        matches = []
        for rel in self.active_pages():
            stem = Path(rel).stem
            existing_title = stem.replace("-", " ")
            try:
                text = self.read(rel)
                m = re.search(r"^title\s*:\s*(.+)$", text, re.M)
                if m:
                    existing_title = m.group(1).strip().strip("\"'")
            except OSError:
                pass
            existing_tokens = _tokens(existing_title) | _tokens(stem.replace("-", " "))
            if not existing_tokens:
                continue
            overlap = len(query_tokens & existing_tokens) / min(len(query_tokens), len(existing_tokens))
            if stem == slug or overlap >= threshold:
                matches.append({"path": rel, "title": existing_title, "overlap": round(overlap, 2)})
        matches.sort(key=lambda item: (-item["overlap"], item["path"]))
        return matches

    # ---- inspection ----

    def exists(self) -> bool:
        return (self.root / "index.md").is_file()

    def info(self) -> dict:
        return {"wiki_root": str(self.root), "exists": self.exists(), "user_assets": str(self.assets)}

    def orient(self, log_chars: int = 2000) -> dict:
        """One-call orientation: existence, active/archived pages, cap, templates, index, schema and newest log."""
        cap = self.effective_max_active_pages()
        if not self.exists():
            return {"exists": False, "pages": self.list() if self.root.exists() else [], "max_active_pages": cap}
        readable = lambda rel: self.read(rel) if self.path(rel).is_file() else None
        log = readable("log.md")
        active = self.active_pages()
        return {
            "exists": True,
            "pages": self.list(),
            "active_pages": active,
            "active_count": len(active),
            "max_active_pages": cap,
            "templates": self.templates(),
            "index": readable("index.md"),
            "schema": readable("schema.md"),
            "log": log[:log_chars] if log else None,
        }

    def read(self, rel: str) -> str:
        return self.path(rel).read_text(encoding="utf-8")

    def list(self, subdir: str = "") -> list:
        start = self.path(subdir)
        if not start.exists():
            return []
        return sorted(self._rel(p) for p in start.rglob("*") if p.is_file() and not p.name.startswith("."))

    def search(self, pattern: str, regex: bool = False, limit: int = 50) -> list:
        """Case-insensitive search over filenames and Markdown content."""
        rx = re.compile(pattern if regex else re.escape(pattern), re.IGNORECASE)
        hits = []
        for rel in self.list():
            if rx.search(rel):
                hits.append({"path": rel, "line": 0, "text": "(filename match)"})
            if not rel.endswith(".md"):
                continue
            for i, line in enumerate(self.read(rel).splitlines(), 1):
                if rx.search(line):
                    hits.append({"path": rel, "line": i, "text": line.strip()[:200]})
                    if len(hits) >= limit:
                        return hits
        return hits

    # ---- writes ----

    def write(self, rel: str, text: str, allow_over_cap: bool = False) -> str:
        """Create or replace a page. Existing source captures are immutable; active page cap applies to new pages."""
        p = self.path(rel)
        if p == self.root.resolve():
            raise ValueError("cannot write the wiki root itself")
        if p.exists() and self._is_source(p):
            raise PermissionError("source captures are immutable; capture a new version instead: " + rel)
        rel_norm = self._rel(p)
        if not p.exists() and not allow_over_cap and self._is_active_compiled(rel_norm):
            cap = self.effective_max_active_pages()
            active = self.active_pages()
            if len(active) >= cap:
                raise ValueError(
                    f"active page cap reached ({len(active)}/{cap}); update an existing page with patch_section() "
                    f"or archive an inactive page with archive_page() first"
                )
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
        return rel_norm

    def create_from_template(
        self,
        page_type: str,
        slug: str,
        title: str,
        description: str,
        sections: dict[str, str] | None = None,
        tags: list[str] | None = None,
        sources: list[dict] | None = None,
        force: bool = False,
    ) -> dict:
        """Create a new compiled page from a default or schema.md custom template (or fallback `note`).

        Enforces active page cap, line cap, frontmatter, and near-duplicate collision checks, and omits empty sections.
        """
        templates = self.templates()
        kind = (page_type or "").strip().lower()
        if kind not in templates:
            raise ValueError("page_type must be one of: " + ", ".join(sorted(templates)))
        if not SLUG.match(slug or ""):
            raise ValueError("slug must be lowercase kebab-case: " + str(slug))
        if not (title or "").strip():
            raise ValueError("title is required")
        tmpl = templates[kind]
        rel = f"{tmpl['folder']}/{slug}.md"
        if self.path(rel).exists():
            raise FileExistsError(f"page already exists: {rel}; use patch_section() to update it")
        if not force:
            collisions = self.find_collisions(title, slug)
            if collisions:
                top = collisions[0]
                raise ValueError(
                    f"near-duplicate page exists ({top['path']}: {top['title']}, overlap={top['overlap']}); "
                    f"update it with patch_section() or pass force=True"
                )
        cap = self.effective_max_active_pages()
        active = self.active_pages()
        if len(active) >= cap:
            raise ValueError(
                f"active page cap reached ({len(active)}/{cap}); archive an inactive page or patch an existing one"
            )
        now = _now()
        clean_tags = [re.sub(r"[^a-z0-9-]+", "-", str(t).strip().lower()).strip("-") for t in (tags or [kind])]
        clean_tags = [t for t in clean_tags if t] or [kind]
        front_lines = [
            "---",
            f"type: {kind}",
            "title: " + _yaml_str(title.strip()),
            "description: " + _yaml_str((description or title).strip()),
            "tags: [" + ", ".join(dict.fromkeys(clean_tags)) + "]",
        ]
        if sources:
            front_lines.append("sources:")
            for src in sources:
                sid = str(src.get("id") or "src-1").strip()
                res = str(src.get("resource") or "").strip()
                if not res:
                    continue
                front_lines.append(f"  - id: {sid}")
                front_lines.append("    resource: " + _yaml_str(res))
                if src.get("title"):
                    front_lines.append("    title: " + _yaml_str(str(src["title"])))
        else:
            front_lines.append("sources: []")
        front_lines.append(f"generated: {{ by: {GENERATOR}, at: {now} }}")
        front_lines.append("---")

        # Normalize caller sections, omit empty/placeholder sections, preserve template order then any custom headings
        ordered_sections: list[tuple[str, str]] = []
        raw_sections = sections or {}
        provided_by_lower: dict[str, tuple[str, str]] = {}
        for k, v in raw_sections.items():
            heading_name = str(k or "").strip().lstrip("#").strip()
            val = _normalize_section_value(v)
            if heading_name and not _is_empty_section(val):
                provided_by_lower[heading_name.lower()] = (heading_name, val)

        used_keys: set[str] = set()
        for heading in tmpl["headings"]:
            key = heading.lower()
            if key in provided_by_lower:
                ordered_sections.append((heading, provided_by_lower[key][1]))
                used_keys.add(key)
        for key, (orig_heading, val) in provided_by_lower.items():
            if key not in used_keys:
                ordered_sections.append((orig_heading, val))

        if not ordered_sections:
            raise ValueError(f"{kind} page requires at least one non-empty section")

        body_lines = ["", f"# {title.strip()}", ""]
        for heading, content in ordered_sections:
            body_lines.append(f"## {heading}")
            body_lines.append("")
            body_lines.append(content)
            body_lines.append("")
        full_text = "\n".join(front_lines + body_lines).rstrip() + "\n"
        line_count = len(full_text.splitlines())
        if line_count > tmpl["max_lines"]:
            raise ValueError(
                f"{kind} page exceeds max line cap ({line_count} > {tmpl['max_lines']} lines); keep sections concise"
            )
        self.write(rel, full_text)
        self._ensure_index_entry(rel, title.strip(), (description or "").strip())
        self.prepend_log(f"- **Create**: Added `{rel}` (`{kind}`): {title.strip()}")
        return {"path": rel, "type": kind, "lines": line_count, "max_lines": tmpl["max_lines"]}

    def patch_section(
        self,
        rel: str,
        heading: str,
        content: str,
        mode: str = "replace",
        log_entry: str | None = None,
    ) -> dict:
        """Surgically replace or append a single H2 section, preserving frontmatter, other sections, and footnotes."""
        p = self.path(rel)
        if not p.is_file():
            raise FileNotFoundError("wiki page not found: " + rel)
        if self._is_source(p):
            raise PermissionError("source captures are immutable: " + rel)
        if mode not in ("replace", "append"):
            raise ValueError("mode must be 'replace' or 'append'")
        target_heading = (heading or "").strip().lstrip("#").strip()
        if not target_heading:
            raise ValueError("heading is required")
        raw = p.read_text(encoding="utf-8")
        lines = raw.splitlines()
        # Separate frontmatter if present
        fm_end = -1
        if lines and lines[0].strip() == "---":
            for i in range(1, len(lines)):
                if lines[i].strip() == "---":
                    fm_end = i
                    break
        body_start = fm_end + 1 if fm_end >= 0 else 0
        # Locate target H2 heading
        sec_start = -1
        sec_end = len(lines)
        for i in range(body_start, len(lines)):
            m = re.match(r"^##\s+(.+?)\s*$", lines[i])
            if m:
                if sec_start < 0 and m.group(1).strip().lower() == target_heading.lower():
                    sec_start = i
                elif sec_start >= 0:
                    sec_end = i
                    break
        # Preserve trailing footnote definitions at the bottom of the file
        fn_start = sec_end
        if sec_start >= 0 and sec_end == len(lines):
            for i in range(sec_start + 1, len(lines)):
                if re.match(r"^\[\^[A-Za-z0-9_.-]+\]:", lines[i]):
                    fn_start = i
                    break
        new_block = [ln.rstrip() for ln in _normalize_section_value(content).splitlines()]
        if sec_start >= 0:
            if mode == "append":
                existing = lines[sec_start + 1 : fn_start]
                while existing and not existing[0].strip():
                    existing.pop(0)
                while existing and not existing[-1].strip():
                    existing.pop()
                if existing == ["_None recorded yet._"]:
                    existing = []
                merged = existing + ([""] if existing and new_block else []) + new_block
            else:
                merged = new_block
            replacement = [lines[sec_start], ""] + merged + [""]
            lines = lines[:sec_start] + replacement + lines[fn_start:]
        else:
            # Append new section before trailing footnotes
            insert_at = len(lines)
            for i in range(body_start, len(lines)):
                if re.match(r"^\[\^[A-Za-z0-9_.-]+\]:", lines[i]):
                    insert_at = i
                    break
            addition = ["", f"## {target_heading}", ""] + new_block + [""]
            lines = lines[:insert_at] + addition + lines[insert_at:]
        # Bump generated.at timestamp in frontmatter
        now = _now()
        if fm_end > 0:
            for i in range(1, fm_end):
                if re.match(r"^generated\s*:\s*\{", lines[i]):
                    lines[i] = re.sub(r"\bat\s*:\s*[^,}\r\n]+", "at: " + now, lines[i])
                    break
        updated_text = "\n".join(lines).rstrip() + "\n"
        # Enforce template line cap when type is a default or schema.md custom template
        m_type = re.search(r"^type\s*:\s*(\S+)", updated_text, re.M)
        kind = m_type.group(1).strip().lower() if m_type else ""
        templates = self.templates()
        if kind in templates:
            cap = templates[kind]["max_lines"]
            n_lines = len(updated_text.splitlines())
            if n_lines > cap:
                raise ValueError(
                    f"patch exceeds {kind} line cap ({n_lines} > {cap} lines); compact the section before saving"
                )
        p.write_text(updated_text, encoding="utf-8")
        rel_norm = self._rel(p)
        note = (log_entry or f"**Update**: Patched `## {target_heading}` in `{rel_norm}` ({mode}).").strip()
        self.prepend_log(note)
        return {"path": rel_norm, "heading": target_heading, "mode": mode, "lines": len(updated_text.splitlines())}

    def archive_page(self, rel: str, reason: str = "Archived inactive note") -> dict:
        """Move an active page into _archive/, remove it from index.md, and log the move."""
        p = self.path(rel)
        if not p.is_file():
            raise FileNotFoundError("wiki page not found: " + rel)
        rel_norm = self._rel(p)
        if rel_norm in SYSTEM_FILES or self._is_source(p) or self._is_archived(rel_norm):
            raise ValueError("cannot archive system, source, or already-archived page: " + rel_norm)
        dest_rel = f"{ARCHIVE_DIR}/{rel_norm}"
        dest = self.path(dest_rel)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(p), str(dest))
        self._remove_index_entry(rel_norm)
        self.prepend_log(f"- **Archive**: Moved `{rel_norm}` to `{dest_rel}` ({reason}).")
        return {"archived": True, "from": rel_norm, "to": dest_rel}

    def _ensure_index_entry(self, rel: str, title: str, summary: str) -> None:
        idx = self.path("index.md")
        if not idx.is_file():
            return
        raw = idx.read_text(encoding="utf-8")
        if f"(/{rel})" in raw or f"({rel})" in raw:
            return
        top = rel.split("/", 1)[0] if "/" in rel else ""
        if top == "analyses":
            heading = "## Analyses"
        elif top == "concepts" or not top:
            heading = "## Concepts"
        else:
            heading = "## " + top.replace("-", " ").title()
        entry = f"- [{title}](/{rel})" + (f" - {summary}" if summary else "")
        lines = raw.splitlines()
        if heading in lines:
            i = lines.index(heading) + 1
            while i < len(lines) and not lines[i].strip():
                i += 1
            if i < len(lines) and re.match(r"^No .+ pages have been added yet\.$", lines[i].strip()):
                lines[i] = entry
            else:
                while i < len(lines) and not lines[i].startswith("## "):
                    i += 1
                while i > lines.index(heading) + 1 and not lines[i - 1].strip():
                    i -= 1
                lines.insert(i, entry)
        else:
            lines.extend(["", heading, "", entry])
        idx.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")

    def _remove_index_entry(self, rel: str) -> None:
        idx = self.path("index.md")
        if not idx.is_file():
            return
        lines = idx.read_text(encoding="utf-8").splitlines()
        kept = [ln for ln in lines if f"(/{rel})" not in ln and f"({rel})" not in ln]
        idx.write_text("\n".join(kept).rstrip() + "\n", encoding="utf-8")

    def prepend_log(self, entry: str, date: str = None) -> str:
        """Add a bullet entry under today's heading, newest first."""
        date = date or _today()
        p = self.path("log.md")
        text = p.read_text(encoding="utf-8") if p.exists() else LOG_TITLE + "\n"
        entry = entry.strip()
        if not entry.startswith("- "):
            entry = "- " + entry
        heading = "## " + date
        lines = text.splitlines()
        if heading in lines:
            i = lines.index(heading) + 1
            while i < len(lines) and not lines[i].strip():
                i += 1
            lines[i:i] = [entry]
        else:
            # new date heading goes right under the title
            i = lines.index(LOG_TITLE) + 1 if LOG_TITLE in lines else 0
            lines[i:i] = ["", heading, "", entry]
        p.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")
        return "log.md"

    def rotate_log(self, keep_entries: int = 250, trigger_entries: int = 500) -> dict:
        """Archive older log sections into log-YYYY.md once top-level entries exceed trigger_entries."""
        p = self.path("log.md")
        if not p.is_file():
            return {"rotated": False, "entries": 0}
        lines = p.read_text(encoding="utf-8").splitlines()
        sections = []
        current = None
        for line in lines:
            m = LOG_DATE_HEADING.match(line)
            if m:
                current = {"date": m.group(1), "lines": [line], "entries": 0}
                sections.append(current)
            elif current is not None:
                current["lines"].append(line)
                if line.startswith("- "):
                    current["entries"] += 1
        total_entries = sum(s["entries"] for s in sections)
        if total_entries <= trigger_entries or len(sections) <= 1:
            return {"rotated": False, "entries": total_entries}

        kept, archived = [], []
        kept_count = 0
        for s in sections:
            if not archived and (kept_count < keep_entries or not kept):
                kept.append(s)
                kept_count += s["entries"]
            else:
                archived.append(s)
        if not archived:
            return {"rotated": False, "entries": total_entries}

        by_year = {}
        for s in archived:
            year = s["date"][:4]
            by_year.setdefault(year, []).append("\n".join(s["lines"]).strip())

        archive_files = []
        for year, blocks in sorted(by_year.items()):
            rel = f"log-{year}.md"
            arch_path = self.path(rel)
            existing = arch_path.read_text(encoding="utf-8").splitlines() if arch_path.is_file() else []
            body_lines = [ln for ln in existing if ln.strip() != f"# Wiki Log ({year})"]
            new_text = "\n\n".join([f"# Wiki Log ({year})"] + blocks + (["\n".join(body_lines).strip()] if body_lines else []))
            arch_path.write_text(new_text.rstrip() + "\n", encoding="utf-8")
            archive_files.append(rel)

        kept_text = "\n\n".join([LOG_TITLE] + ["\n".join(s["lines"]).strip() for s in kept])
        p.write_text(kept_text.rstrip() + "\n", encoding="utf-8")
        return {"rotated": True, "kept_entries": kept_count, "archived_files": archive_files}

    def capture_source(
        self,
        slug: str,
        title: str,
        resource: str,
        body: str,
        description: str = "Immutable capture of the source used by this wiki.",
    ) -> str:
        """Write a Markdown Source capture with its body SHA-256. Never overwrites."""
        if not SLUG.match(slug):
            raise ValueError("slug must be lowercase kebab-case: " + slug)
        p = self.path(SOURCES_DIR + "/" + slug + ".md")
        if p.exists():
            raise FileExistsError("source already captured; use a new slug: " + self._rel(p))
        body = body if body.endswith("\n") else body + "\n"
        now = _now()
        front = "\n".join([
            "---",
            "type: source",
            "title: " + _yaml_str(title),
            "description: " + _yaml_str(description),
            "resource: " + _yaml_str(resource),
            "captured_at: " + now,
            "sha256: " + hashlib.sha256(body.encode("utf-8")).hexdigest(),
            "generated: { by: " + GENERATOR + ", at: " + now + " }",
            "---",
            "",
        ])
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(front + body, encoding="utf-8")
        return self._rel(p)

    def capture_binary(self, src_path: str, slug: str, title: str, resource: str = None) -> list:
        """Copy a binary (e.g. a room upload under ROOT) into sources with a descriptor."""
        src = Path(src_path).resolve()
        if not src.is_file():
            raise FileNotFoundError(str(src))
        if not SLUG.match(slug):
            raise ValueError("slug must be lowercase kebab-case: " + slug)
        dest = self.path(SOURCES_DIR + "/" + slug + src.suffix.lower())
        desc = self.path(SOURCES_DIR + "/" + slug + ".md")
        if dest.exists() or desc.exists():
            raise FileExistsError("source already captured; use a new slug: " + slug)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)
        now = _now()
        front = "\n".join([
            "---",
            "type: source",
            "title: " + _yaml_str(title),
            "description: " + _yaml_str("Descriptor for the captured binary " + dest.name + "."),
            "resource: /" + self._rel(dest),
            "original: " + _yaml_str(resource or src.name),
            "captured_at: " + now,
            "sha256: " + hashlib.sha256(dest.read_bytes()).hexdigest(),
            "generated: { by: " + GENERATOR + ", at: " + now + " }",
            "---",
            "",
            "Binary capture of " + (resource or src.name) + ".",
            "",
        ])
        desc.write_text(front, encoding="utf-8")
        return [self._rel(dest), self._rel(desc)]

    def init(self, title: str, domain: str) -> list:
        """Create the bundle skeleton. Refuses when a wiki already exists."""
        if self.root.exists() and any(self.root.iterdir()):
            raise FileExistsError("wiki already exists at " + str(self.root) + "; never initialize over it")
        now = _now()
        for d in ("concepts", "analyses", SOURCES_DIR):
            self.path(d).mkdir(parents=True, exist_ok=True)
        self.write("schema.md", "\n".join([
            "---",
            "type: Wiki Schema",
            "title: Wiki Schema",
            "description: " + _yaml_str("Scope, page templates, budgets, and maintenance rules for " + title + "."),
            "tags: [governance]",
            "generated: { by: " + GENERATOR + ", at: " + now + " }",
            "---",
            "",
            "# Wiki Schema",
            "",
            "## Domain",
            "",
            domain.strip(),
            "",
            "## Templates & Folders",
            "",
            "- `concepts/` -> `workstream` (Overview, Key People & Sources, Decisions, Open Questions; max 150 lines) or `reference` (Summary, Key Rules / Terms, Sources; max 150 lines).",
            "- `analyses/` -> `decision` (Decision, Context & Options, Rationale, Date & Owner; max 120 lines) or `analysis` (Takeaway, Findings, Comparison / Evidence; max 200 lines).",
            "- Fallback: `note` (`concepts/`, max 150 lines) with custom headings only when no default or custom template fits.",
            "- `references/sources/` -> immutable source captures (`source`).",
            "- `_archive/` -> inactive pages older than 90 days moved out of `index.md`.",
            "",
            "## Custom Templates",
            "",
            "Add user-defined templates here (or via `wiki.define_template(...)`) as `- `<type>` (`<folder>/`, max <N> lines): Heading 1, Heading 2, ...`.",
            "",
            "## Governance",
            "",
            f"- Active page cap: {max_active_pages()} compiled pages.",
            "- Always prefer `wiki.create_from_template(...)` for new pages and `wiki.patch_section(...)` for updates instead of rewriting whole files.",
            "- Omit empty sections rather than writing placeholder filler.",
            "- Check `wiki.find_collisions(title, slug)` before creating a new page; patch existing pages rather than duplicating.",
            "- People bios, aliases, and agent behavior belong in the Working Context, Memory, and Instructions - not standalone pages here.",
            "",
            "## Naming",
            "",
            "Lowercase kebab-case filenames. Standard Markdown links rooted at `/`.",
            "",
        ]))
        self.write("index.md", "\n".join([
            "---",
            'okf_version: "0.2"',
            "llm_wiki_version: 2",
            "---",
            "",
            "# " + title,
            "",
            domain.strip(),
            "",
            "## Governance",
            "",
            "- [Wiki Schema](/schema.md) - Scope, page types, naming, and maintenance conventions.",
            "",
            "## Concepts",
            "",
            "No concept pages have been added yet.",
            "",
            "## Analyses",
            "",
            "No analysis pages have been added yet.",
            "",
        ]))
        self.write("log.md", LOG_TITLE + "\n")
        self.prepend_log("- **Initialization**: Created the wiki bundle.\n"
                         "  - Changed: `index.md`, `log.md`, `schema.md`")
        return ["index.md", "log.md", "schema.md", "concepts/", "analyses/", SOURCES_DIR + "/"]

    def import_bundle(self, src_dir: str) -> list:
        """Move a wiki that was mistakenly created elsewhere (e.g. ROOT/llm-wiki) into USER space."""
        src = Path(src_dir).resolve()
        if not (src / "index.md").is_file():
            raise FileNotFoundError("no wiki bundle at " + str(src))
        if src == self.root.resolve():
            raise ValueError("source is already the USER wiki")
        if self.root.exists() and any(self.root.iterdir()):
            raise FileExistsError("USER wiki already exists; merge by hand instead of importing")
        shutil.copytree(src, self.root, dirs_exist_ok=True)
        return self.list()

    # ---- lint ----

    def lint(self) -> dict:
        """Run the packaged read-only linter against the USER wiki."""
        spec = importlib.util.spec_from_file_location(
            "llm_wiki_lint", os.path.join(os.path.dirname(os.path.abspath(__file__)), "lint_wiki.py"))
        mod = importlib.util.module_from_spec(spec)
        # dataclasses resolve their module through sys.modules
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)
        issues = mod.lint(self.root)
        orphans = mod.find_orphans(self.root)
        cold_pages = mod.find_cold_pages(self.root) if hasattr(mod, "find_cold_pages") else []
        errors = [i for i in issues if i.severity == "ERROR"]
        return {
            "errors": len(errors),
            "warnings": len(issues) - len(errors),
            "orphans": orphans,
            "cold_pages": cold_pages,
            "active_pages": len(self.active_pages()),
            "max_active_pages": self.effective_max_active_pages(),
            "issues": [{"severity": i.severity, "path": i.path, "message": i.message} for i in issues],
        }


def _yaml_str(value: str) -> str:
    # quote only when plain YAML would misread the value
    value = str(value).replace("\n", " ").strip()
    if not value or re.search(r"[:#\[\]{},&*!|>'\"%@`]", value) or value[0] in "-?":
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return value
