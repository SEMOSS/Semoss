# node-builder

The SEMOSS build service, published as `quay.io/semoss/smss-node-builder`.
When a project is published (`BuildAndPublishApp`, and project restore), SEMOSS
zips the project's `assets/client` folder, posts it here, and unpacks the built
app it gets back into the project's `portals` folder.

```bash
docker compose -f semoss-node-builder.yml up -d
curl http://localhost:3000/health       # {"status":"ok","activeBuilds":0,"maxConcurrent":3}
docker compose -f semoss-node-builder.yml down
```

## API

| Method | Path | What it does |
|--------|------|--------------|
| `GET` | `/health` | build counts, always HTTP 200 |
| `GET` | `/ready` | HTTP 503 while every build slot is busy |
| `POST` | `/build?buildCmd=...` | zip upload in the multipart `source` field, runs the build and returns `portals.zip` |

## Build toolchain

Builds run on Node.js 24 and pnpm 11, the versions installed in the image, for
every project whatever its `packageManager` field names. npm and npx are also
available to project scripts. SEMOSS sends the build command
`pnpm install --no-frozen-lockfile && pnpm run build`.

pnpm 11 reads project settings, such as `overrides`, from `pnpm-workspace.yaml`.
SEMOSS uploads only the project's `assets/client` folder, so a project keeps
these settings in `assets/client/pnpm-workspace.yaml`. Overrides in the `pnpm`
field of `assets/client/package.json` apply too: the builder copies them into
`pnpm-workspace.yaml` before the install when that file sets none.

## Pointing SEMOSS at it

SEMOSS reads `NODE_SERVER_ENDPOINT` from RDF_Map.prop. In the SEMOSS image,
`runCS.sh` copies the `NODE_SERVER_ENDPOINT` environment variable into
RDF_Map.prop at startup. Build calls to this host are outside the request
lists, `BLACK_LIST_DOMAINS` and `WHITE_LIST_DOMAINS`, so a list that closes the
internal network leaves builds running.

| Where SEMOSS runs | Setting |
|-------------------|---------|
| one of the SEMOSS compose files (already set) | `NODE_SERVER_ENDPOINT: 'http://semoss-node-builder:3000'` |
| on your host | `NODE_SERVER_ENDPOINT	http://localhost:3000` in RDF_Map.prop |

## Settings

All optional, set as environment variables on the `node-builder` service:

| Variable | Default | What it does |
|----------|---------|--------------|
| `MAX_CONCURRENT_BUILDS` | `3` | builds that run at once; more get HTTP 503 |
| `BUILD_MEMORY_LIMIT_MB` | `1024` | node heap cap (`--max-old-space-size`) for each Node process in a build |
| `BUILD_TIMEOUT_MS` | `300000` | how long a build may run |
| `MEMORY_GUARD_PERCENT` | `90` | share of the container's memory limit at which the build using the most memory is stopped; `0` turns it off |
| `MAX_UPLOAD_MB` | `100` | largest accepted upload |
| `PORT` | `3000` | listen port inside the container |

## Limits and security

The compose file runs the container the way the Kubernetes manifest does: as
the image's non-root user (uid `1001`, group `0`), with every Linux capability
dropped, `no-new-privileges` set and a 4 GB memory limit (`mem_limit`).

Each build works in its own folder, with its own home folder, package store and
caches, and that folder is deleted when the build ends. When the builds running
together come close to the memory limit, the service stops the build using the
most memory and says so in that build's error; the other builds and the service
keep running. Raise `mem_limit` to build several large apps at once.
