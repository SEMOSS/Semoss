# Sandbox settings reference

Every `RDF_Map.prop` key that affects sandboxing, grouped by sandbox, with its default. For what the
sandboxes do and how to choose one, see [sandbox_configuration.md](sandbox_configuration.md),
[nono_sandbox.md](nono_sandbox.md) and [executor_sandbox.md](executor_sandbox.md).

The list and the defaults live in code in `prerna.util.sandbox.SandboxSettings`. The first time a jail
is used, the server logs the effective value of every key that applies to the active mode
(`Sandbox settings: ...`) and marks each one `(default)` or configured.

## Defaults

- A key that is missing or blank uses the **code default** in the tables below. "none" means the key
  has no value and the feature is off or uses a derived value (named in the Meaning column).
- The **image template** column is what `semoss-artifacts/x/RDF_Map.prop` ships. It matches the code
  default except where shown. Most importantly, the image turns jailing on (`CHROOT_ENABLE true`)
  while the code default is off.
- Booleans are `true` or `false` (anything that is not `true` is false).
- Keys renamed per sandbox keep working under their old name with a one-time deprecation warning:

| Old key | Now |
| --- | --- |
| `SANDBOX_IO_DIR` | `NAMESPACE_IO_DIR` (namespace) or `NONO_IO_DIR` (nono) |
| `SANDBOX_ALLOW_NETWORK` | `NAMESPACE_ALLOW_NETWORK` (namespace) or `NONO_ALLOW_ALL_NETWORK` (nono) |
| `SANDBOX_MODE=NSJAIL` | `SANDBOX_MODE=NAMESPACE` |

## Which keys each sandbox reads

`x` means the key is read in that mode, a dash means it is ignored. `CHROOT_ENABLE=false` means no
jail at all (the "generic" column): python runs as a child of Tomcat and only the keys marked there apply.

| Key | No jail | fakechroot | namespace | nono | OpenShell |
| --- | --- | --- | --- | --- | --- |
| `CHROOT_ENABLE`, `SANDBOX_MODE` | x | x | x | x | x |
| `SANDBOX_ENGINES` | - | x | - | x | - |
| `CHROOT_DIR` | - | x | x | x | x |
| `SANDBOX_PATH` | - | x | x | x | - |
| `ULIMIT_PROCESS` | x | x | x | x | - (use `OPENSHELL_MEMORY`) |
| `INSIGHT_CACHE_DIR` | x | x | x | see note | see note |
| `SANDBOX_ENV_ALLOWLIST` | - | - | x | x | - |
| `PY_SERVER_USER` | x | - | - | - | - |
| `CHROOT_SYMLINK_PATHS` | - | x | see note | see note | see note |
| `NAMESPACE_*` | - | - | x | - | - |
| `NONO_*` | - | - | - | x | - |
| `OPENSHELL_*` | - | - | - | - | x |
| `AGENT_SANDBOX_*` | agent CLI sandbox, independent of all of the above | | | | |

Note: the namespace, nono and OpenShell python workers do not link `CHROOT_SYMLINK_PATHS` or (nono,
OpenShell) `INSIGHT_CACHE_DIR` into their jail, but a Java worker in those modes still runs in a
fakechroot jail, which does.

`py/` under the SEMOSS home is never linked: each chroot gets a read-only copy of it. A
`CHROOT_SYMLINK_PATHS` entry that holds `py/` or the insight cache, such as the SEMOSS home or a
folder above it, is left out as a whole and logged as a warning; list the folders inside it that
are needed instead.

## Generic (every sandbox)

| Key | Default | Image template | Container env | Meaning |
| --- | --- | --- | --- | --- |
| `CHROOT_ENABLE` | `false` | `true` | `CHROOT_ENABLE` | Master switch. `false` disables every jail whatever `SANDBOX_MODE` says |
| `SANDBOX_MODE` | `FAKECHROOT` | `FAKECHROOT` | `SANDBOX_MODE` (or `CHROOT_SANDBOX_MODE`) | `FAKECHROOT`, `NAMESPACE` (alias `NSJAIL`), `NONO` or `OPENSHELL`. Any other value, including `OFF`, means `FAKECHROOT` and logs a warning |
| `SANDBOX_ENGINES` | `false` | not set | none | `true` also jails the python of each engine, see [Jailing engines](sandbox_configuration.md#jailing-engines). Fakechroot and nono only |
| `CHROOT_DIR` | none | `/opt/chroot` | `CHROOT_DIR` | Folder holding each user's chroot folder and the shared template. Required when `CHROOT_ENABLE` is true |
| `SANDBOX_PATH` | none | `/usr/lib/python/semossvenv/bin:/usr/local/bin:/usr/bin:/bin` | `SANDBOX_PATH` | Executable directories visible inside the jail |
| `ULIMIT_PROCESS` | none (no cap) | blank | `ULIMIT_PROCESS` | Virtual memory cap in KB (`ulimit -v`) for workers |
| `INSIGHT_CACHE_DIR` | none | `/opt/semosshome/InsightCache` | none | Insight scratch folder, linked into every chroot |
| `SANDBOX_ENV_ALLOWLIST` | none | blank | `SANDBOX_ENV_ALLOWLIST` | Extra server environment variable names passed to scrubbed namespace and nono children. `PATH`, `LANG`, `LANGUAGE`, `LC_ALL` and `TZ` are always passed |
| `PY_SERVER_USER` | none | blank | `PY_SERVER_USER` | OS user the python worker runs as (`sudo -u`) when no jail is on |

## fakechroot

| Key | Default | Image template | Container env | Meaning |
| --- | --- | --- | --- | --- |
| `CHROOT_SYMLINK_PATHS` | none | `/usr/lib/python` | `CHROOT_SYMLINK_PATHS` | Comma-separated absolute host paths linked into every chroot |

fakechroot has no network control: user code has the host's network.

## namespace

| Key | Default | Image template | Container env | Meaning |
| --- | --- | --- | --- | --- |
| `NAMESPACE_IO_DIR` | `${java.io.tmpdir}/semoss-sandbox` | `/tmp/semoss-sandbox` (as `SANDBOX_IO_DIR`) | `SANDBOX_IO_DIR` today | Short folder for the jail, io and control sockets (AF_UNIX paths max about 108 bytes) |
| `NAMESPACE_ALLOW_NETWORK` | `false` | not in template | none | `true` gives the jail the host network; `false` leaves it with none |
| `NAMESPACE_SCRUB_ENV` | `true` | `true` | `NAMESPACE_SCRUB_ENV` | `true` starts the python and node jails with only the kept environment variables; `false` passes the server's whole environment, secrets included |
| `NAMESPACE_EXEC_FALLBACK` | `fakechroot` | `fakechroot` | `NAMESPACE_EXEC_FALLBACK` | One-shot commands have no namespace jail: `fakechroot` runs them in the user's chroot, `refuse` fails them |

## nono

Requires the `nono` CLI (`>= 0.80.0`) on the server. Network precedence:
`NONO_ALLOW_ALL_NETWORK=true` allows everything and ignores the domain list; otherwise
`NONO_ALLOW_DOMAINS` limits egress to those hosts; if that is empty all network is blocked.

| Key | Default | Image template | Container env | Meaning |
| --- | --- | --- | --- | --- |
| `NONO_CLI` | `nono` | not in template | none | Path to the `nono` binary |
| `NONO_ROOT_DIR` | none: `<user chroot folder>/.nono-sandbox` | not in template | none | Base folder for per-user `rw/`, `ro/`, `tmp/`, `home/`, `io/`, `secrets/`. Keep it short (AF_UNIX limit, about 104 bytes on macOS). On macOS not under `/tmp` or `/private` |
| `NONO_IO_DIR` | none: `<NONO_ROOT_DIR>/<user>/io` | not in template | none | Short parent folder for per-worker io sockets |
| `NONO_ALLOW_ALL_NETWORK` | `false` | not in template | none | `true` is unrestricted outbound network (`--allow-net`) and `NONO_ALLOW_DOMAINS` is ignored |
| `NONO_ALLOW_DOMAINS` | none (network blocked) | not in template | none | Comma-separated hostnames reachable through nono's proxy while `NONO_ALLOW_ALL_NETWORK` is false |
| `NONO_SCRUB_ENV` | `true` | not in template | none | `true` starts workers and commands with only the kept environment variables |
| `NONO_READ_PATHS` | none | not in template | none | Extra comma-separated host paths granted read-only inside the jail, for example a `uv` or Homebrew python install behind a venv symlink |
| `NONO_PHANTOM_SECRETS` | `true` | not in template | none | `true` hands `SANDBOX_SECRETS` to code as phantom tokens swapped by nono's TLS proxy; `false` uses read-only `JailSecrets` files |
| `NONO_SECRET_PROXY` | `false` | not in template | none | `true` runs one standalone proxy per user, so a project with `SANDBOX_SECRETS` can load after the worker started. Needs `NONO_PHANTOM_SECRETS`, `NONO_ALLOW_DOMAINS`, Linux and Landlock ABI 4+ |

## OpenShell

| Key | Default | Image template | Container env | Meaning |
| --- | --- | --- | --- | --- |
| `OPENSHELL_CLI` | `openshell` | blank | `OPENSHELL_CLI` | Path to the CLI |
| `OPENSHELL_CLI_HOME` | none: the server's `HOME` | blank | `OPENSHELL_CLI_HOME` | `HOME` for CLI children; gateway registration and mTLS bundle live under it |
| `OPENSHELL_TEMPLATE` | none | blank | `OPENSHELL_TEMPLATE` | Workload template to create sandboxes from, instead of an image |
| `OPENSHELL_IMAGE` | `quay.io/semoss/semoss-sandbox:dev-3.14-cpu` | blank | `OPENSHELL_IMAGE` | Image a new sandbox starts from; ignored when a template is set |
| `OPENSHELL_POLICY` | none: bundled `sandbox-policy.yaml` | blank | `OPENSHELL_POLICY` | Policy template to render instead of the bundled one |
| `OPENSHELL_PYTHON_BINARY` | `/usr/lib/python/cpython/bin/python3.14` | blank | `OPENSHELL_PYTHON_BINARY` | Interpreter path the policy's egress rules name |
| `OPENSHELL_EGRESS` | `pypi.org:443, files.pythonhosted.org:443` | blank | `OPENSHELL_EGRESS` | Hosts sandboxed code may reach (`host[:port]` list, no wildcard); `none` for no egress |
| `OPENSHELL_CPU` | `2` | blank | `OPENSHELL_CPU` | CPU cap per sandbox (`2`, `500m`); `none` for no cap |
| `OPENSHELL_MEMORY` | `4Gi` | blank | `OPENSHELL_MEMORY` | Memory cap per sandbox; `none` for no cap |
| `OPENSHELL_WORKER_PORT` | `7100` | blank | `OPENSHELL_WORKER_PORT` | Port the worker listens on inside the sandbox |
| `OPENSHELL_LABEL` | `app=semoss-executor` | blank | `OPENSHELL_LABEL` | Label applied to every executor sandbox |
| `OPENSHELL_READY_TIMEOUT_SECONDS` | `180` | blank | `OPENSHELL_READY_TIMEOUT_SECONDS` | Cold-start budget |
| `OPENSHELL_KEEP_SANDBOX` | `false` | blank | `OPENSHELL_KEEP_SANDBOX` | `true` leaves sandboxes in place on teardown. Also read as a `-D` JVM property |
| `OPENSHELL_IDLE_EXIT_MINUTES` | `180` | blank | `OPENSHELL_IDLE_EXIT_MINUTES` | A user's worker exits after this long with no client; keep it above the session timeout |
| `OPENSHELL_WORKER_MAX_CLIENTS` | `16` | blank | `OPENSHELL_WORKER_MAX_CLIENTS` | Connections one user's worker serves at once |

`setOpenShell.sh` also reads `OPENSHELL_CLIENT_URL`, `OPENSHELL_CLIENT_NAME` (default `sandbox`) and
`OPENSHELL_CLIENT_CERT_DIR` (default `/mnt/openshell-mtls`) to register a remote gateway. Those are
container environment variables only, not `RDF_Map.prop` keys.

## Agent CLI sandbox

Wraps the Claude Code and Copilot CLIs. It is independent of the user-code sandboxes above.

| Key | Default | Image template | Container env | Meaning |
| --- | --- | --- | --- | --- |
| `AGENT_SANDBOX_ENABLE` | `false` | `false` | `AGENT_SANDBOX_ENABLE` | `true` wraps the CLIs in Landlock (Linux) or `sandbox-exec` (macOS) and refuses to start one when the sandbox is unavailable |
| `AGENT_SANDBOX_DEFAULT_READS` | none: built-in OS list | blank | `AGENT_SANDBOX_DEFAULT_READS` | Comma-separated paths the CLI may read |
| `AGENT_SANDBOX_LOOPBACK_NETWORK` | `true` | `true` | `AGENT_SANDBOX_LOOPBACK_NETWORK` | Allow the CLI to reach loopback (needed for MCP callbacks) |
| `AGENT_SANDBOX_BLOCK_READS` | none | blank | `AGENT_SANDBOX_BLOCK_READS` | Comma-separated paths blocked on top of the built-in block list |

## Per-project secrets

Not server settings. A project's own `.smss` declares `SANDBOX_SECRETS` and
`SANDBOX_SECRET_<NAME>`; see [executor_sandbox.md](executor_sandbox.md#app-secrets) and
[nono_sandbox.md](nono_sandbox.md#app-secrets-phantom-token-tls-proxy).

## Example blocks

Only the lines you change need to be in `RDF_Map.prop`; the rest use the defaults above.

```properties
# fakechroot
CHROOT_ENABLE	true
SANDBOX_MODE	FAKECHROOT
CHROOT_DIR	/opt/chroot
CHROOT_SYMLINK_PATHS	/usr/lib/python

# namespace
CHROOT_ENABLE	true
SANDBOX_MODE	NAMESPACE
CHROOT_DIR	/opt/chroot
NAMESPACE_IO_DIR	/tmp/semoss-sandbox
NAMESPACE_ALLOW_NETWORK	false
NAMESPACE_SCRUB_ENV	true
NAMESPACE_EXEC_FALLBACK	fakechroot

# nono (no network except the listed hosts)
CHROOT_ENABLE	true
SANDBOX_MODE	NONO
CHROOT_DIR	/opt/chroot
NONO_CLI	/usr/local/bin/nono
NONO_ALLOW_ALL_NETWORK	false
NONO_ALLOW_DOMAINS	pypi.org,files.pythonhosted.org
NONO_PHANTOM_SECRETS	true

# OpenShell
CHROOT_ENABLE	true
SANDBOX_MODE	OPENSHELL
CHROOT_DIR	/opt/chroot
OPENSHELL_EGRESS	pypi.org:443, files.pythonhosted.org:443
OPENSHELL_CPU	2
OPENSHELL_MEMORY	4Gi
```

For macOS, see [Running on macOS](nono_sandbox.md#running-on-macos).
