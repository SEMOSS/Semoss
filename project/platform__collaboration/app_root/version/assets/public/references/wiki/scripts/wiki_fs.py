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
GENERATOR = "semoss-agent/llm-wiki"
LOG_TITLE = "# Wiki Log"
SLUG = re.compile(r"^[a-z0-9][a-z0-9-]*$")
LOG_DATE_HEADING = re.compile(r"^##\s+(\d{4}-\d{2}-\d{2})\s*$")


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

    # ---- inspection ----

    def exists(self) -> bool:
        return (self.root / "index.md").is_file()

    def info(self) -> dict:
        return {"wiki_root": str(self.root), "exists": self.exists(), "user_assets": str(self.assets)}

    def orient(self, log_chars: int = 2000) -> dict:
        """One-call orientation: existence, page list, index, schema and the newest log entries."""
        if not self.exists():
            return {"exists": False, "pages": self.list() if self.root.exists() else []}
        readable = lambda rel: self.read(rel) if self.path(rel).is_file() else None
        log = readable("log.md")
        return {
            "exists": True,
            "pages": self.list(),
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

    def write(self, rel: str, text: str) -> str:
        """Create or replace a page. Existing source captures are immutable."""
        p = self.path(rel)
        if p == self.root.resolve():
            raise ValueError("cannot write the wiki root itself")
        if p.exists() and self._is_source(p):
            raise PermissionError("source captures are immutable; capture a new version instead: " + rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
        return self._rel(p)

    def prepend_log(self, entry: str, date: str = None) -> str:
        """Add a bullet entry under today's heading, newest first."""
        date = date or _today()
        p = self.path("log.md")
        text = p.read_text(encoding="utf-8") if p.exists() else LOG_TITLE + "\n"
        entry = entry.strip()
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
            "type: Source",
            "title: " + _yaml_str(title),
            "description: " + _yaml_str(description),
            "resource: " + _yaml_str(resource),
            "captured_at: " + now,
            "sha256: " + hashlib.sha256(body.encode("utf-8")).hexdigest(),
            "generated: { by: " + GENERATOR + ", at: " + now + " }",
            "status: stable",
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
            "type: Source",
            "title: " + _yaml_str(title),
            "description: " + _yaml_str("Descriptor for the captured binary " + dest.name + "."),
            "resource: /" + self._rel(dest),
            "original: " + _yaml_str(resource or src.name),
            "captured_at: " + now,
            "sha256: " + hashlib.sha256(dest.read_bytes()).hexdigest(),
            "generated: { by: " + GENERATOR + ", at: " + now + " }",
            "status: stable",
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
            "description: " + _yaml_str("Scope, page types, naming, and maintenance conventions for " + title + "."),
            "tags: [governance]",
            "generated: { by: " + GENERATOR + ", at: " + now + " }",
            "status: draft",
            "---",
            "",
            "# Wiki Schema",
            "",
            "## Domain",
            "",
            domain.strip(),
            "",
            "## Page types",
            "",
            "- `concepts/` - durable topics, people, projects, and systems.",
            "- `analyses/` - synthesized answers, comparisons, and decisions worth keeping.",
            "- `references/sources/` - immutable source captures.",
            "",
            "## Types",
            "",
            "Set `type` in frontmatter, lowercase: concept, project, person, system, decision, analysis, or source.",
            "",
            "## Naming",
            "",
            "Lowercase kebab-case filenames. Standard Markdown links rooted at `/`.",
            "",
        ]))
        self.write("index.md", "\n".join([
            "---",
            'okf_version: "0.2"',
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
        errors = [i for i in issues if i.severity == "ERROR"]
        return {
            "errors": len(errors),
            "warnings": len(issues) - len(errors),
            "orphans": orphans,
            "issues": [{"severity": i.severity, "path": i.path, "message": i.message} for i in issues],
        }


def _yaml_str(value: str) -> str:
    # quote only when plain YAML would misread the value
    value = str(value).replace("\n", " ").strip()
    if not value or re.search(r"[:#\[\]{},&*!|>'\"%@`]", value) or value[0] in "-?":
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return value
