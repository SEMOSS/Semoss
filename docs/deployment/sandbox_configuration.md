# Sandbox configuration

Every setting that decides how user code is sandboxed, in one place. For a flat table of every key per
sandbox with its default, see [sandbox_settings_reference.md](sandbox_settings_reference.md). The list is defined in code by
`prerna.util.sandbox.SandboxSettings`; the first time a jail is used the server logs the effective
values for the active mode (`Sandbox settings: ...`), marking each as configured or default.

## How settings reach the server

All keys below are `RDF_Map.prop` properties, read live. A container environment variable only
changes one when a script in `semoss-artifacts` (`artifacts/scripts/set*.sh`) writes it into
`RDF_Map.prop` with `sed`. Most of those scripts only replace a line that already exists in the
template, so a key with no template line cannot be set from the environment; `setOpenShell.sh`
appends a missing key instead.

| Keys | Container environment | Script |
| --- | --- | --- |
| `CHROOT_ENABLE`, `CHROOT_DIR`, `CHROOT_SYMLINK_PATHS`, `SANDBOX_MODE`, `SANDBOX_PATH`, `SANDBOX_ENV_ALLOWLIST`, `NAMESPACE_SCRUB_ENV`, `NAMESPACE_EXEC_FALLBACK` | same name (`SANDBOX_MODE` also accepts `CHROOT_SANDBOX_MODE`) | `setChroot.sh` |
| `NAMESPACE_IO_DIR` | the old name `SANDBOX_IO_DIR` (still honoured with a deprecation warning) | `setChroot.sh` |
| `SANDBOX_ENGINES`, `NAMESPACE_ALLOW_NETWORK`, `INSIGHT_CACHE_DIR` | none yet: set them in `RDF_Map.prop` | - |
| `ULIMIT_PROCESS` | same name | `setUlimit.sh` |
| `PY_SERVER_USER` | same name | `setPy.sh` |
| `AGENT_SANDBOX_*` | see script | `setSandbox.sh` |
| `OPENSHELL_*` | same name; `OPENSHELL_CLIENT_URL`, `OPENSHELL_CLIENT_NAME` and `OPENSHELL_CLIENT_CERT_DIR` register a remote gateway and are not keys | `setOpenShell.sh` |
| `NONO_*` | none yet: set them in `RDF_Map.prop` | - |

## Which sandbox you get

Two keys decide. `CHROOT_ENABLE` says whether user python is jailed at all; `SANDBOX_MODE` says how.

| `CHROOT_ENABLE` | `SANDBOX_MODE` | Result |
| --- | --- | --- |
| `false` (default) | any | No jail. User python runs as a child of Tomcat. |
| `true` | unset, `FAKECHROOT`, or any other value | fakechroot jail |
| `true` | `NAMESPACE` (legacy `NSJAIL`) | namespace jail, `py/sandbox_launcher.py` |
| `true` | `NONO` | Landlock/Seatbelt process jail via `nono` CLI, see [nono_sandbox.md](nono_sandbox.md) |
| `true` | `OPENSHELL` | one OpenShell sandbox per user, see [executor_sandbox.md](executor_sandbox.md) |

`SANDBOX_MODE=OFF` and `SANDBOX_MODE=SECCOMP_ONLY` are not modes. They behave as `FAKECHROOT`, and
the server logs a warning. Only `CHROOT_ENABLE=false` turns jailing off.

## Jailing engines

The python of function, guardrail, vector database and model engines runs unjailed, as a child of
Tomcat, unless `SANDBOX_ENGINES=true`. It also needs `CHROOT_ENABLE=true` and `SANDBOX_MODE`
`FAKECHROOT` or `NONO`. The other modes have no engine jail: the server logs a warning and leaves
engines on the host. Restart the server after changing it, since a running engine keeps the process
it has.

Each engine gets a jail of its own under `CHROOT_DIR`, which is deleted when the engine closes. In it
the engine has:

- its own folder, to read and write
- a cache for what it downloads, such as Hugging Face models, in `engine-cache/<engine id>` in the
  SEMOSS home. It is deleted with the engine
- copies of the caller's files that a call names. A function or guardrail engine's changes are copied
  back
- the whole network. `NONO_ALLOW_DOMAINS` and `NONO_ALLOW_ALL_NETWORK` do not apply to engines

Check these before you turn it on:

- **Keys and cloud sign-in from the server's environment**, such as an AWS role, do not reach an
  engine. Put the keys in the engine's own settings. In nono, `SANDBOX_ENV_ALLOWLIST` can pass named
  variables; fakechroot has no such setting.
- **Models, key files and certificates elsewhere on the server** are not visible, and neither is the
  server account's Hugging Face cache. Each engine downloads its own copy, so a server without
  internet access cannot load models that way.
- **GPU**: the jail does not grant access to one.
- **Starting programs** from an engine's python is blocked in fakechroot, as it is for user python.
- fakechroot rewrites paths and is not a kernel boundary. Prefer nono for engines that run uploaded
  code.

## Settings

"Applies to" is `common` (every jail), one mode, or `agent` (the Claude Code and Copilot CLI
sandbox, which is separate from the user-code jail).

### Common

| Key | Default | Meaning |
| --- | --- | --- |
| `CHROOT_ENABLE` | `false` | Master switch for jailing user python, the agent bash tool and project-reactor file access |
| `SANDBOX_MODE` | `FAKECHROOT` | `FAKECHROOT`, `NAMESPACE` (alias `NSJAIL`), `NONO` or `OPENSHELL` |
| `SANDBOX_ENGINES` | `false` | `true` also jails the python of each engine, in `FAKECHROOT` and `NONO` only. See [Jailing engines](#jailing-engines) |
| `CHROOT_DIR` | none | Folder holding each user's chroot folder and the shared template. Required when `CHROOT_ENABLE` is true |
| `SANDBOX_PATH` | none | Executable directories visible inside the jail, separated by the OS path separator |
| `ULIMIT_PROCESS` | none | Virtual memory cap in KB (`ulimit -v`) for workers. Not used by `OPENSHELL`; see `OPENSHELL_MEMORY` |
| `INSIGHT_CACHE_DIR` | none | Insight scratch folder, linked into every chroot |
| `SANDBOX_ENV_ALLOWLIST` | none | Names of server environment variables passed to scrubbed jail children, comma-separated. `PATH`, `LANG`, `LANGUAGE`, `LC_ALL` and `TZ` are always passed |
| `PY_SERVER_USER` | none | OS user the unjailed python worker runs as (`sudo -u`). Ignored by the jails |

### fakechroot

| Key | Default | Meaning |
| --- | --- | --- |
| `CHROOT_SYMLINK_PATHS` | none | Comma-separated absolute host paths linked into every chroot |

### namespace

| Key | Default | Meaning |
| --- | --- | --- |
| `NAMESPACE_IO_DIR` | `${java.io.tmpdir}/semoss-sandbox` | Folder for the jail, io and control sockets. Keep it short: AF_UNIX paths are limited to about 108 bytes. Replaces `SANDBOX_IO_DIR`, still honoured with a deprecation warning |
| `NAMESPACE_ALLOW_NETWORK` | `false` | `true` gives the namespace jail the host network (the launcher skips the empty netns); `false` leaves it with no outbound network. Replaces `SANDBOX_ALLOW_NETWORK`, still honoured with a deprecation warning |
| `NAMESPACE_SCRUB_ENV` | `true` | `true` starts the python and node jails with only the kept environment variables; `false` passes the server's whole environment, secrets included |
| `NAMESPACE_EXEC_FALLBACK` | `fakechroot` | One-shot commands have no namespace jail: `fakechroot` runs them in the user's chroot, `refuse` fails them |

### nono

| Key | Default | Meaning |
| --- | --- | --- |
| `NONO_CLI` | `nono` | Path to the `nono` CLI binary (`>= 0.80.0`) |
| `NONO_ROOT_DIR` | `<userChrootFolder>/.nono-sandbox` | Base directory holding per-user `rw/`, `ro/`, `tmp/`, `home/`, `io/`, and host-only `secrets/`. Keep it short: the worker socket is `<root>/<user>-<uuid>/io/p_xxx/w.sock` and AF_UNIX paths max out at about 104 bytes on macOS. On macOS do not put it under `/tmp` or `/private` (nono refuses a state dir that overlaps its `/private` read grant); use a short path under the home directory |
| `NONO_ALLOW_DOMAINS` | none | Comma-separated hostnames reachable through `nono`'s egress proxy; used when `NONO_ALLOW_ALL_NETWORK` is false; empty blocks all network (`--block-net`) |
| `NONO_ALLOW_ALL_NETWORK` | `false` | `true` gives nono workers unrestricted outbound network (`--allow-net`) and `NONO_ALLOW_DOMAINS` is ignored. Replaces `SANDBOX_ALLOW_NETWORK`, still honoured with a deprecation warning. A project with `SANDBOX_SECRETS` and `NONO_PHANTOM_SECRETS=true` still limits its worker to the secret hosts |
| `NONO_IO_DIR` | `<NONO_ROOT_DIR>/<user>/io` | Optional short parent folder for per-worker io sockets. Replaces `SANDBOX_IO_DIR` for nono, still honoured with a deprecation warning |
| `NONO_SCRUB_ENV` | `true` | `true` scrubs Tomcat's environment down to `SandboxEnv` kept variables before launching `nono` |
| `NONO_READ_PATHS` | none | Extra comma-separated host paths granted read-only (`--read`) inside `nono`. Add the real interpreter directory when the worker python is a venv symlink (for example a `uv` python under `~/.local/share/uv/python`); nono grants the venv but not the target of its symlink |
| `NONO_PHANTOM_SECRETS` | `true` | `true` injects `SANDBOX_SECRETS` via `nono`'s TLS-intercepting proxy (phantom tokens only in Python); `false` falls back to read-only `JailSecrets` files |
| `NONO_SECRET_PROXY` | `false` | `true` (needs `NONO_PHANTOM_SECRETS` and `NONO_ALLOW_DOMAINS`, Linux, Landlock ABI 4+) runs one standalone `nono` proxy per user so a project with `SANDBOX_SECRETS` can be loaded after the Python worker started, without restarting it; see [nono_sandbox.md](nono_sandbox.md#projects-loaded-after-the-worker-started-nono_secret_proxy) |

### OpenShell

| Key | Default | Meaning |
| --- | --- | --- |
| `OPENSHELL_CLI` | `openshell` | Path to the CLI |
| `OPENSHELL_CLI_HOME` | inherited | `HOME` for CLI children; the gateway registration and mTLS bundle live under it |
| `OPENSHELL_TEMPLATE` | none | Workload template to create sandboxes from, instead of an image |
| `OPENSHELL_IMAGE` | `quay.io/semoss/semoss-sandbox:dev-3.14-cpu` | Image a new sandbox starts from; ignored when a template is set |
| `OPENSHELL_POLICY` | bundled `sandbox-policy.yaml` | Policy template to render instead of the bundled one |
| `OPENSHELL_PYTHON_BINARY` | `/usr/lib/python/cpython/bin/python3.14` | Interpreter path the policy's egress rules name |
| `OPENSHELL_EGRESS` | `pypi.org:443, files.pythonhosted.org:443` | Hosts sandboxed code may reach; `none` for no egress |
| `OPENSHELL_CPU` | `2` | CPU cap per sandbox (`2`, `500m`); `none` for no cap |
| `OPENSHELL_MEMORY` | `4Gi` | Memory cap per sandbox; `none` for no cap |
| `OPENSHELL_WORKER_PORT` | `7100` | Port the worker listens on inside the sandbox |
| `OPENSHELL_LABEL` | `app=semoss-executor` | Label applied to every executor sandbox |
| `OPENSHELL_READY_TIMEOUT_SECONDS` | `180` | Cold-start budget |
| `OPENSHELL_KEEP_SANDBOX` | `false` | `true` leaves sandboxes in place on teardown, for debugging. Also read as a `-D` JVM property |
| `OPENSHELL_IDLE_EXIT_MINUTES` | `180` | A user's worker exits after this long with no client; keep it above the session timeout |
| `OPENSHELL_WORKER_MAX_CLIENTS` | `16` | Connections one user's worker serves at once |

Per-project secrets are not server settings. They are `SANDBOX_SECRETS` and `SANDBOX_SECRET_<NAME>`
in the project's own `.smss`; see [executor_sandbox.md](executor_sandbox.md#app-secrets) and
[nono_sandbox.md](nono_sandbox.md#app-secrets-phantom-token-tls-proxy). They work in
every sandbox mode: OpenShell and `NONO` (with `NONO_PHANTOM_SECRETS=true`) broker them as
placeholders/phantom tokens via an outbound proxy, while the fakechroot and namespace jails
hand the code the values themselves. The shared sandbox registry uses the `REDIS_*` keys.

### Agent CLI sandbox

| Key | Default | Meaning |
| --- | --- | --- |
| `AGENT_SANDBOX_ENABLE` | `false` | `true` wraps the Claude Code and Copilot CLIs in Landlock (Linux) or `sandbox-exec` (macOS) |
| `AGENT_SANDBOX_DEFAULT_READS` | built-in OS list | Comma-separated paths the CLI may read |
| `AGENT_SANDBOX_LOOPBACK_NETWORK` | `true` | Allow the CLI to reach loopback |
| `AGENT_SANDBOX_BLOCK_READS` | none | Comma-separated paths blocked on top of the built-in block list |

## What each jail's child process gets in its environment

This is how it works today. Where the child inherits Tomcat's environment, any secret in it
(database passwords, cloud keys, `LOCAL_KEY`) is visible to code running there.

| Launch path | Child environment |
| --- | --- |
| fakechroot python worker | Scrubbed: `env -i` with only `PATH` from `SANDBOX_PATH`, and the worker clears the rest |
| fakechroot one-shot command | Scrubbed: only `HOME=/home/default`, `PATH`, and the `GIT_*` variables with the user's name and email and the setting that lets git work in the linked folders |
| namespace python worker | Scrubbed to the kept variables (`NAMESPACE_SCRUB_ENV`, default on), `PATH` from `SANDBOX_PATH` |
| namespace node worker | Scrubbed to the kept variables (`NAMESPACE_SCRUB_ENV`, default on) |
| nono python worker | Scrubbed to the kept variables (`NONO_SCRUB_ENV`, default on), `SANDBOX_PATH` prepended to `PATH`, `TMPDIR`/`HOME` pinned; project secrets arrive as 64-hex phantom tokens |
| nono one-shot command | Scrubbed to the kept variables (`NONO_SCRUB_ENV`, default on), `SANDBOX_PATH` prepended to `PATH`, `TMPDIR`/`HOME` pinned |
| OpenShell worker | Only what OpenShell sets, plus `PATH`; project secrets arrive as placeholders |
| unjailed python, node, java workers, one-shot commands | Inherited in full |
| agent CLI | The `SEMOSS_SANDBOX_*` variables are added; the `LD_*` and `DYLD_*` removal list is defined but not yet applied |

`SEMOSS_SANDBOX_*` variables (`TARGET_CLI`, `POLICY_FILE`, `BACKEND`, `PROFILE_FILE`, `JAVA_BIN`,
`CLASSPATH`) are set by the server for the agent CLI launcher and are not meant to be set by hand.
`SEMOSS_SYNC_IGNORE` and `SEMOSS_HOME` are read by the OpenShell write-back watcher inside the
sandbox image.

## For developers: ISandbox

Code that grants a folder, starts a worker or runs a command asks the user's sandbox and does not
check the mode: `user.getSandbox()` returns an `ISandbox` (`prerna.util.sandbox`). The mode is turned
into a backend in one place, `SandboxFactory`.

| | host | fakechroot | namespace | nono | OpenShell |
| --- | --- | --- | --- | --- | --- |
| Python worker | child of the server | fakechroot jail | namespace jail | `nono` jail (Landlock/Seatbelt) | OpenShell sandbox |
| Node worker | child of the server | child of the server | namespace jail | child of the server | child of the server |
| Java worker | child of the server | fakechroot jail | fakechroot jail | fakechroot jail | fakechroot jail |
| One-shot command | host shell | fakechroot | fakechroot (or refused, see `NAMESPACE_EXEC_FALLBACK`) | `nono run --silent` | `openshell sandbox exec` |
| Grant a folder or project | nothing to do | chroot symlink | live mount and symlink | deposit into `rw/` or `ro/` | upload |
| Revoke | no | yes | yes | yes (delete deposit) | no |

The rows where a backend runs a worker "the way it always has" (Node outside the namespace jail,
Java in every jail mode) are logged once at first use. A backend that was asked for never falls
back to a weaker one: an OpenShell sandbox that cannot be had fails the worker instead of starting
it on the server.

## Known gaps

- Node has no OpenShell or fakechroot jail, and the Java worker has no namespace or OpenShell jail.
- One-shot commands have no namespace jail.
- The agent CLI sandbox defines a list of environment variables to drop (`LD_PRELOAD`,
  `LD_LIBRARY_PATH`, `DYLD_*`) but the Python clients that launch the CLI do not apply it yet.
- `BashCommand` enabled by `AGENT_DEFAULT_TOOLS_ENABLE_BASH` alone runs on host bash.
- Shutdown and OpenShell write-back still live in `ClientProcessWrapper`, not in the sandbox.
