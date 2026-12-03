# nono sandbox (`SANDBOX_MODE=NONO`)

How user code runs when SEMOSS is configured with `CHROOT_ENABLE=true` and `SANDBOX_MODE=NONO`,
what the kernel enforces, how files sync between the host and the sandbox, and how project secrets
are injected without ever entering Python.

This is an opt-in backend alongside `FAKECHROOT`, `NAMESPACE`, and `OPENSHELL`. With any other
`SANDBOX_MODE`, none of this code runs.

## Why it exists

`NAMESPACE` requires Linux user namespaces (often disabled on managed Kubernetes or hardened hosts),
and `OPENSHELL` requires an external container gateway and two containers per user. `NONO` provides
a **kernel-enforced, in-container process jail** backed by the [`nono`](https://nono.sh) CLI:

- **Linux**: Landlock LSM (filesystem confinement) + seccomp-bpf (network lockdown / proxy enforcement).
- **macOS**: Apple Seatbelt (`sandbox-exec`).
- **No root, no `CAP_SYS_ADMIN`, no user namespaces, no sidecar daemon.** Works on EKS, AKS, GKE
  Standard, ECS, standard Docker containers, local Linux, and macOS.
- **Fail-closed**: if `nono` is missing or the worker fails to start, SEMOSS throws rather than
  falling back to an unjailed child process.

## Per-user workspace layout

Because Landlock rulesets are immutable once a process starts, `NonoSandbox` pre-grants a fixed set
of per-user directories under `<NONO_ROOT_DIR>/<user>` (default `<userChrootFolder>/.nono-sandbox`):

```text
<nonoRoot>/
├── rw/       # --allow (read+write): editable projects, rooms, insight scratch dirs
├── ro/       # --read  (read-only):  viewer-only projects (omits custom reactors/portals/.git)
├── tmp/      # --allow (read+write): pinned as TMPDIR so host /tmp is never widened
├── home/     # pinned as HOME (outside --allow so $HOME/.local/state/nono never overlaps rw/)
├── io/       # --allow-unix-socket-dir-bind: short AF_UNIX socket + console.txt
└── secrets/  # HOST-ONLY (0600 files + generated nono profile JSON; NEVER granted to nono)
```

Everything outside these paths and the system/venv read-only grants (e.g., `RDF_Map.prop`, other
users' workspaces, `secrets/`, host `/tmp`) returns `EACCES` from the kernel.

## Dynamic grants, revocation, and write-back

`NonoTransporter` implements `SandboxTransporter` for live mid-session grants without restarting
the persistent Python worker:

- **Grant (editor)**: copies the host directory/file into `rw/` and records the deposit.
- **Grant (viewer)**: copies into `ro/`, skipping `SymlinkHelper.isLeftOutOfCopy` folders (custom
  reactor source, compiled classes, portals, `.git`). Permission upgrades/downgrades automatically
  delete the opposite copy.
- **Revoke**: deletes the deposited copy from `rw/` and `ro/` immediately.
- **Path resolution**: `ISandbox.resolvePath(hostPath)` maps host paths (including not-yet-created
  subpaths under a deposited root) to their sandbox deposit path for `PyTranslator` (`ROOT`,
  `APP_ROOT`, `USER_ROOT`, `asset_paths`), `MCPUtility`, `PySourceReactor`, `LoadPyFromFileReactor`,
  and `PandasFrame`.
- **Host → sandbox refresh**: before `exec()`, `PyTranslator`, and `LoadPyFromFile`, any host file
  created or modified more recently than its sandbox copy (e.g., by `WriteFile`, `EditFile`,
  `PublishProject`, or `WriteObjectToFile`) is synced forward into the deposit.
- **Sandbox → host write-back**: after Python execution, worker shutdown, or `exec()`, files
  created or modified inside `rw/` (`sandboxMtime > hostMtime`) are copied back to the host.
  - Newer host files are **never** overwritten by older sandbox copies.
  - Symbolic links inside `rw/` and `__pycache__` directories are skipped so a sandboxed process
    cannot redirect write-back to an arbitrary host path.

## Network policy

Network access is **fail-closed (`--block-net`)** by default:

| Configuration | `nono` flag | Effect |
| --- | --- | --- |
| Default (neither set) | `--block-net` | All outbound sockets blocked by seccomp (`EPERM`) |
| `NONO_ALLOW_DOMAINS` set | `--allow-domain <host>` | Only listed hostnames reachable through `nono`'s proxy |
| `SANDBOX_ALLOW_NETWORK=true` | `--allow-net` | Unrestricted outbound network |
| Project has `SANDBOX_SECRETS` (`NONO_PHANTOM_SECRETS=true`) | `--profile <generated.json>` | TLS-intercepting proxy allowing declared secret hosts + `NONO_ALLOW_DOMAINS` |

## App secrets (phantom-token TLS proxy)

When `NONO_PHANTOM_SECRETS=true` (the default), project secrets declared via `SANDBOX_SECRETS` and
`SANDBOX_SECRET_<NAME>` in a project's `.smss` never enter the Python process:

1. `NonoSecrets` writes each real secret value to a host-only `0600` file under `<nonoRoot>/secrets/`
   (not granted to `nono` — kernel-blocked with `EACCES` inside the jail).
2. `NonoSecrets` generates a per-session `nono` profile JSON with `network.custom_credentials`
   pointing at the host-only file (`file://...`) and the declared upstream host(s).
3. `nono` starts its local TLS-intercepting proxy, injects an ephemeral CA (`SSL_CERT_FILE`,
   `REQUESTS_CA_BUNDLE`, `HTTPS_PROXY`), and exposes only a **64-hex phantom token** in the child
   environment.
4. `smss_secrets.secret("NAME")` returns the phantom token. Printing or logging it reveals only the
   random placeholder; when the process sends an HTTPS request to the declared host, `nono`'s proxy
   swaps the phantom token for the real secret outbound. Requests to undeclared hosts are refused.

`SANDBOX_SECRETS` entries remain backwards-compatible with OpenShell and also accept optional
injection fields (`inject_mode`: `header` | `query_param` | `basic_auth` | `url_path`,
`inject_header`, `credential_format`, `query_param_name`):

```properties
SANDBOX_SECRETS	[{"name":"OPENWEATHER_API_KEY","hosts":["api.openweathermap.org"],"inject_mode":"query_param","query_param_name":"appid"}]
SANDBOX_SECRET_OPENWEATHER_API_KEY	<real-key>
```

Setting `NONO_PHANTOM_SECRETS=false` falls back to read-only `JailSecrets` files (the same
file-based secret mechanism used by `FAKECHROOT` and `NAMESPACE`).

### Projects loaded after the worker started (`NONO_SECRET_PROXY`)

By default `nono run` fixes the credential routes and the egress allowlist when the worker starts, so
a project that declares `SANDBOX_SECRETS` and is loaded *after* the user's Python worker started can
never use them (the worker would have to be restarted, losing its state). Workers are per user and
long-lived, so this is easy to hit.

`NONO_SECRET_PROXY=true` (default `false`) removes that limit. It applies when
`NONO_PHANTOM_SECRETS=true`, `NONO_ALLOW_DOMAINS` is set, and the host is Linux; otherwise the
per-worker behavior above is used and a warning is logged once.

- SEMOSS runs **one standalone `nono proxy` per user**, outside the jail, on a fixed loopback port,
  with one persistent CA. The worker is jailed with `--block-net --allow-connect-port <port>`, so the
  proxy is the only TCP destination it can reach, and it trusts the CA through `SSL_CERT_FILE`,
  `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE` and `NODE_EXTRA_CA_CERTS`.
- When a project that declares secrets is loaded later, SEMOSS rewrites the proxy profile and
  restarts **only that user's proxy**, on the same port with the same CA and password. The worker
  process and its Python state are untouched. A swap takes tens of milliseconds, and a request in
  flight at that moment is dropped. A refresh that changes nothing restarts nothing.
- The same admission rules apply as without the proxy: public hostnames only (no IP literals,
  `localhost`, private or link-local addresses), and only hosts permitted by `NONO_ALLOW_DOMAINS`.
- The proxy injects the real value for requests to a route's host, whatever the code sends, so
  `smss_secrets.secret(name)` returns only the placeholder `nono-proxy-managed`. It reads
  `SEMOSS_NONO_SECRET_MAP`, a file SEMOSS keeps current, on every call, and waits up to 5 seconds
  for a project that was loaded a moment ago.
- Real values sit in `0600` files under the user's host-only `secrets/` directory, and the CA key
  under `secrets/ca/`; neither is granted to the worker. The proxy password is passed in the
  environment, not on the command line (other processes' command lines are readable in the jail).
  The worker's environment holds that password so it can use the proxy, which is intended. The proxy
  is stopped, and its files removed, when the user's last worker exits.

Requirements and limits:

- **Landlock ABI 4 or newer** (kernel 6.7+, with Landlock enabled) for the per-port network rule.
  Check a node with `uname -r`, `cat /sys/kernel/security/lsm` (must list `landlock`) and
  `nono setup --check-only`. Verify this on every node image you deploy to before turning it on.
- Egress is limited to `NONO_ALLOW_DOMAINS` plus the admitted secret hosts. `SANDBOX_ALLOW_NETWORK=true`
  without an allowlist cannot be confined to a proxy, so that case keeps the per-worker behavior.
- Only `header` and `query_param` injection are tested. The proxy overwrites a header the code sets
  itself. A host that echoes request headers back (a debugging endpoint) will show the real value to
  the code; declare only hosts you trust.
- If the proxy exits unexpectedly SEMOSS restarts it (up to three times); until then the worker has
  no network. Each active user costs one proxy process of roughly 16 MB.
- `nono` 0.80.0 and 0.82.0 behave the same for everything above.

## Configuration

Prerequisites: install `nono` (`>= 0.80.0`) on the server host/container (default binary `nono` on
`PATH`, or set `NONO_CLI`).

Example `RDF_Map.prop`:

```properties
CHROOT_ENABLE	true
SANDBOX_MODE	NONO
NONO_CLI	/usr/bin/nono
NONO_ALLOW_DOMAINS	api.openweathermap.org,pypi.org
NONO_SCRUB_ENV	true
NONO_PHANTOM_SECRETS	true
```

See [sandbox_configuration.md](sandbox_configuration.md#nono) for the full list of `NONO_*` keys.

## Security hardening

- **Worker UDS authentication**: Python workers receive `--allowed-client-pid <tomcatPid>` and
  verify connecting `AF_UNIX` peers via kernel `SO_PEERCRED` (Linux) / `LOCAL_PEERPID` (macOS),
  rejecting any other PID. In single-client user mode (`max_count=1`), the worker also unlinks
  `w.sock` immediately after Tomcat connects.
- **SSRF & admin network policy enforcement**: `NonoSecrets` rejects raw IP literals, `localhost`,
  `.local`/`.internal`/`.arpa` domains, and any host resolving to loopback, RFC1918, link-local
  (including `169.254.169.254` IMDS), CGNAT, or IPv6 ULA addresses. Project `SANDBOX_SECRETS`
  never override `--block-net` (`SANDBOX_ALLOW_NETWORK=false` with empty `NONO_ALLOW_DOMAINS`) and
  are restricted to the `NONO_ALLOW_DOMAINS` subset when configured.
- **Host `/tmp` isolation (Linux)**: Generated `nono` profiles exclude `system_write_linux` (so
  host `/tmp` is not writable) and re-allow only `/dev/null`, `/dev/zero`, `/dev/urandom`,
  `/dev/random`, and `/dev/tty`.
- **Fail-closed `exec()` & bounded output**: `NonoSandbox.exec()` refuses un-deposited host working
  directories, gates write-back through `ClientProcessWrapper.canWriteBack(...)`, caps buffered
  output in memory at 64 KB, and kills runaway output floods (e.g. `yes`) past 10 MB.
- **Symlink-safe transport**: `NonoTransporter` uses `SecureDirectoryStream` (`openat` +
  `O_NOFOLLOW`) on POSIX filesystems for both write-back and host refresh.
- **Secret file lifecycle**: Secret files and generated profiles are created atomically as `0600`
  and deleted when the worker exits or fails to start.

## Known limits

- **Phantom-secret profiles are allowlist-only**: When a project activates phantom-token secrets,
  `nono`'s TLS proxy runs in domain-allowlist mode (`NONO_ALLOW_DOMAINS` + validated secret hosts)
  even if `SANDBOX_ALLOW_NETWORK=true`.
- **Linux `AF_UNIX` & `/proc`**: Landlock does not yet mediate pathname `AF_UNIX` `connect(2)` or
  `/proc/*/cmdline`. Run SEMOSS as a dedicated unprivileged user (never in the `docker` group)
  with no host sockets mounted; in Kubernetes/ECS, prefer `hidepid=2` on `/proc` where available.
- **Mid-session secret-bearing project loads**: by default `nono`'s TLS proxy credential routes are
  loaded at worker start. If a user starts a Python worker *before* opening a project that declares
  `SANDBOX_SECRETS`, the worker must restart to pick up the new proxy route. Set
  `NONO_SECRET_PROXY=true` to avoid that (see above).
- **Java workers**: Java workers do not run under `nono` and fall back to `FakechrootSandbox`
  (logged once).
- **One-shot commands**: `NonoSandbox.exec()` runs `/bin/bash -c` directly under `nono run --silent`,
  prepending `SANDBOX_PATH` to `PATH` and syncing permitted user-space changes back to the host on
  exit.
