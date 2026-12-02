# SEMOSS LLM Wiki OKF Profile

This skill writes an Open Knowledge Format v0.2 bundle with a narrow profile for a private personal wiki.

## Paths

- Bundle root: `llm-wiki/`
- Concept IDs are bundle-relative paths without `.md`, such as `concepts/retrieval`.
- Filenames use lowercase kebab-case.
- `index.md`, `log.md`, and archived `log-YYYY.md` files are reserved navigation/history files, not concepts.
- Use standard Markdown links. Prefer bundle-relative links beginning with `/`, for example `[Retrieval](/concepts/retrieval.md)`.
- Do not use Obsidian-style `[[wikilinks]]`.

## Root index

The root `index.md` may contain only this frontmatter:

```yaml
---
okf_version: "0.2"
---
```

Group entries under headings. Each entry is a standard Markdown link followed by a short description. Every concept Markdown file must be reachable from the root index, directly or through a linked nested index.

## Concepts

Every Markdown file other than `index.md`, `log.md`, and `log-YYYY.md` is an OKF concept and starts with YAML frontmatter. `type` is required. Use this fuller form for maintained knowledge:

```yaml
---
type: Concept
title: Retrieval
description: How the wiki locates relevant compiled knowledge.
tags: [knowledge, retrieval]
sources:
  - id: source-karpathy-wiki
    resource: /references/sources/karpathy-llm-wiki.md
    title: Karpathy LLM Wiki
generated: { by: semoss-agent/llm-wiki, at: 2026-09-01T15:00:00Z }
status: draft
---
```

- `type` is lowercase: `concept`, `project`, `person`, `system`, `decision`, `analysis`, or `source`. Older pages may use `Concept`, `Analysis`, or `Source`; lint warns and they still work.
- `generated` and `updated` are ISO 8601 timestamps with a UTC offset, never a bare date. `sources` is a block list of entries with a `resource`, or `[]` for a page from the owner's own notes.
- Allowed lifecycle values are `draft`, `stable`, and `deprecated`.
- Agent-created or materially revised pages default to `draft`.
- `generated.by` identifies the producer, not a verifier.
- `verified` is optional and records only actual verification events. Never infer verification from fluent prose or successful file creation.
- `stale_after`, when present, is an ISO 8601 timestamp with an explicit UTC offset.
- Unknown frontmatter keys are allowed, but add them only when they serve a repeated retrieval or governance need.

## Provenance

Each `sources` entry must contain a fetchable or precisely identifiable `resource` (such as a `/references/sources/...` path or a durable Graph message URI like `https://graph.microsoft.com/v1.0/me/messages/<id>`). Give an entry a stable `id` when attributing claims in the body:

```markdown
Compiled knowledge is updated rather than rediscovered for every query.[^source-karpathy-wiki]

[^source-karpathy-wiki]: Karpathy LLM Wiki.
```

The footnote label must equal `sources[].id`. Do not cite a source that was not inspected, and do not use a raw source snippet as though it represented an entire document.

## Source captures

Captured text is stored as an OKF concept under `references/sources/`:

```yaml
---
type: Source
title: Source title
description: Immutable capture of the source used by this wiki.
resource: https://example.com/original
captured_at: 2026-09-01T15:00:00Z
sha256: BODY_SHA256
generated: { by: semoss-agent/llm-wiki, at: 2026-09-01T15:00:00Z }
status: stable
---

Exact captured source text begins here.
```

For a Markdown `Source`, `sha256` is calculated over the UTF-8 body after the closing frontmatter delimiter, including its bytes exactly as stored. For a binary source, its adjacent descriptor sets `resource` to the local binary path and `sha256` hashes that file. Once captured, source content is immutable; a changed upstream source becomes a newly named capture.

## Conversation-derived knowledge

Reusable user context may be represented without `sources` when no durable source exists. Label it in the body as user-provided context, retain `status: draft`, and do not invent a source URI, `verified` event, or objective confidence score.

## Log

`log.md` is newest first:

```markdown
# Wiki Log

## 2026-09-01

- **Ingest**: Added [Retrieval](/concepts/retrieval.md) from the captured source.
  - Changed: `references/sources/source.md`, `concepts/retrieval.md`, `index.md`, `log.md`
```

Use concise action labels such as `Initialization`, `Ingest`, `Update`, `Query`, `Curation`, `Lint`, and `Deprecation`.
