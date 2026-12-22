# unoserver

LibreOffice document conversion over HTTP, published as
`quay.io/semoss/unoserver`. SEMOSS sends it a file and gets the converted file
back. Only the SEMOSS server calls it; its address is never handed to Python or
to the browser.

## What SEMOSS converts with it

| Where | What happens |
|-------|--------------|
| Chat and agent attachments | A `.doc`, `.ppt`, `.xls` or `.rtf` file is converted when it is attached, into a `.docx`, `.pptx` or `.xlsx` beside it in the room with the same name, such as `report.doc` beside `report.docx`. The message refers to the converted file, so every model reads it like any Word, PowerPoint or Excel attachment. Both files stay in the room and sync to cloud storage with it. When the name is taken, the converted file gets the next copy number, such as `report (2).docx`. |
| Agent `ReadFile` tool | Reads `.doc`, `.ppt`, `.xls` and `.rtf` files as Markdown, through a short-lived converted copy in the working directory. |
| `ConvertFileUnoserver` reactor | Converts a file to the format asked for. |
| `JdocFileConvertHook` agent hook | After an agent run, converts the file named by the agent's `filePath` parameter to a PDF beside it in the room. |
| `InspectPptx` agent tool | Renders a deck to PDF before a vision model reviews it. |

Without `UNOSERVER` set, attachments in these formats are attached as they are.

```bash
docker compose -f semoss-unoserver.yml up -d
curl http://localhost:8082/health       # {"ok":true} once LibreOffice is up
docker compose -f semoss-unoserver.yml down
```

The image is published for `linux/amd64` and `linux/arm64`, so Docker runs the
native build for the machine, Apple Silicon included.

## API

| Method | Path | What it does |
|--------|------|--------------|
| `GET` | `/health` | `{"ok": true}` when LibreOffice answers, otherwise HTTP 503 |
| `POST` | `/convert?to=pdf` | multipart upload in the `file` field, returns the converted file |

## Pointing SEMOSS at it

SEMOSS reads `UNOSERVER` from RDF_Map.prop and falls back to an environment
variable of the same name. Conversion calls to this host are outside the request
lists, `BLACK_LIST_DOMAINS` and `WHITE_LIST_DOMAINS`, so a list that closes the
internal network leaves conversions running.

| Where SEMOSS runs | Setting |
|-------------------|---------|
| one of the SEMOSS compose files (already set) | `UNOSERVER: 'http://semoss-unoserver:8080'` |
| on your host | `UNOSERVER	http://localhost:8082` in RDF_Map.prop |

`UNOSERVER_TIMEOUT_SECONDS` (RDF_Map.prop or environment) bounds how long SEMOSS
waits for a health check or conversion response: default `600`, allowed `1` to
`1800`.

## Settings

Optional, set as an environment variable on the `unoserver` service:

| Variable | Default | What it does |
|----------|---------|--------------|
| `CONVERSION_TIMEOUT_SECONDS` | `600` | longest one conversion may run, 10 minutes; keep it at least as long as `UNOSERVER_TIMEOUT_SECONDS` |

## Limits and security

The compose file runs the container the way the Kubernetes manifest does: as
the image's non-root user (uid `1001`, group `0`), with every Linux capability
dropped, `no-new-privileges` set, a 1 GB memory limit (`mem_limit`) and 256 MB
of shared memory.

Conversions that arrive together run one after another, and `/health` keeps
answering while they wait. A conversion that runs past
`CONVERSION_TIMEOUT_SECONDS`, or needs more memory than the limit, fails with
HTTP 500; the container then starts LibreOffice again by itself and `/health`
returns HTTP 503 until it is back.
