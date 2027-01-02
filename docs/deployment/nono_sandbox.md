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
- **Engine query results**: when jailed Python calls `DatabaseEngine(...).execQuery`, the engine
  worker writes the result JSON into the user's `<nonoRoot>/<user>/tmp/` (the one scratch folder the
  worker may read and delete) and hands that path to Python. The host insight folder is not visible
  to the jail.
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

| `NONO_ALLOW_ALL_NETWORK` | `NONO_ALLOW_DOMAINS` | `nono` flag | Effect |
| --- | --- | --- | --- |
| `true` | anything | `--allow-net` | All outbound network, always on. The domain list is ignored (a warning is logged) |
| `false` (default) | has hosts | `--allow-domain <host>` | Only those hostnames, through `nono`'s proxy |
| `false` (default) | empty | `--block-net` | No network (outbound sockets fail with `EPERM`) |

One exception: a project that declares `SANDBOX_SECRETS` while `NONO_PHANTOM_SECRETS=true` gets a
generated `--profile` instead. Its TLS-intercepting proxy only reaches the declared secret hosts, plus `NONO_ALLOW_DOMAINS` when
`NONO_ALLOW_ALL_NETWORK` is false. With `NONO_ALLOW_ALL_NETWORK=true` the domain list is ignored (also
for admitting secret hosts) and the worker is still limited to the declared hosts (a warning is logged). Set
`NONO_PHANTOM_SECRETS=false` to keep all network and still use secrets.

At worker start the log shows the effective policy, for example `nono network: only [pypi.org]
(NONO_ALLOW_DOMAINS)`. `NONO_ALLOW_ALL_NETWORK` replaces the old `SANDBOX_ALLOW_NETWORK`, which nono
still honours (with a deprecation warning) when the new key is unset.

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
- Egress is limited to `NONO_ALLOW_DOMAINS` plus the admitted secret hosts. `NONO_ALLOW_ALL_NETWORK=true`
  without an allowlist cannot be confined to a proxy, so that case keeps the per-worker behavior.
- Only `header` and `query_param` injection are tested. The proxy overwrites a header the code sets
  itself. A host that echoes request headers back (a debugging endpoint) will show the real value to
  the code; declare only hosts you trust.
- If the proxy exits unexpectedly SEMOSS restarts it (up to three times); until then the worker has
  no network. Each active user costs one proxy process of roughly 16 MB.
- `nono` 0.80.0 and 0.82.0 behave the same for everything above.

## Installing nono

SEMOSS needs `nono` `>= 0.80.0` on the machine or container that runs Tomcat.

**SEMOSS container images** (`docker/Dockerfile.*`) ship it at `/usr/local/bin/nono`: the latest release at
build time, or the one named by the `NONO_VERSION` build arg (for example
`--build-arg NONO_VERSION=v0.83.0`).

**macOS** (Homebrew):

```bash
brew install nono
```

**Linux**:

```bash
curl -fsSL https://nono.sh/install.sh | NONO_INSTALL_DIR=/usr/local/bin sh
```

The script downloads the latest release, verifies its SHA-256 checksum and installs the binary, asking for
`sudo` when the folder needs it. To pin a release, set `NONO_VERSION` next to `NONO_INSTALL_DIR` (for example
`NONO_VERSION=v0.83.0`).

**Linux x86_64 with glibc older than 2.34** (for example RHEL 8; check with `ldd --version`): install the
static build, which runs on any glibc version.

```bash
v=v0.83.0
f="nono-$v-x86_64-unknown-linux-musl.tar.gz"
url="https://github.com/nolabs-ai/nono/releases/download/$v"
cd "$(mktemp -d)" \
	&& curl -fsSLO "$url/$f" -O "$url/SHA256SUMS.txt" \
	&& grep " $f\$" SHA256SUMS.txt | sha256sum -c - \
	&& tar -xzf "$f" nono \
	&& sudo install -m 0755 nono /usr/local/bin/nono
```

Check the result, and where it was installed:

```bash
nono --version
command -v nono
```

SEMOSS runs `nono` from the `PATH` Tomcat was started with. If that `PATH` does not include the install
folder, set `NONO_CLI` to the full path that `command -v nono` prints.

On Linux the jail is Landlock, so the kernel (5.13 or newer) and the container's seccomp profile must allow
the `landlock_*` system calls. It is not available on GKE Autopilot.

## Configuration

Example `RDF_Map.prop` for **Linux** and the SEMOSS container images:

```properties
CHROOT_ENABLE	true
SANDBOX_MODE	NONO
NONO_CLI	/usr/local/bin/nono
NONO_ALLOW_DOMAINS	api.openweathermap.org,pypi.org
NONO_SCRUB_ENV	true
NONO_PHANTOM_SECRETS	true
```

Example `RDF_Map.prop` for **macOS** with nono installed by Homebrew:

```properties
CHROOT_ENABLE	true
SANDBOX_MODE	NONO
NONO_CLI	/opt/homebrew/bin/nono
NONO_ROOT_DIR	/Users/<you>/.n1
NONO_READ_PATHS	/Users/<you>/.local/share/uv/python
NONO_ALLOW_DOMAINS	api.openweathermap.org,pypi.org
NONO_SCRUB_ENV	true
NONO_PHANTOM_SECRETS	false
```

`/opt/homebrew` is the Homebrew folder on Apple silicon; on an Intel Mac, `NONO_CLI` is
`/usr/local/bin/nono`. [Running on macOS](#running-on-macos) explains the other macOS values.

See [sandbox_configuration.md](sandbox_configuration.md#nono) for the full list of `NONO_*` keys.

### Which settings matter

Only these keys affect `SANDBOX_MODE=NONO`. Everything else in `RDF_Map.prop` that mentions a
sandbox (`OPENSHELL_*`, `CHROOT_SRT_*`, `CHROOT_SANDBOX_MODE`, `CHROOT_SYMLINK_PATHS`,
`NAMESPACE_*`, `AGENT_SANDBOX_*`, `NATIVE_SANDBOX_*`) belongs to another mode, or to the Claude Code
and Copilot CLI sandbox, and is ignored here.

| Group | Keys | Notes |
| --- | --- | --- |
| Required | `CHROOT_ENABLE=true`, `SANDBOX_MODE=NONO`, `CHROOT_DIR`, `NONO_CLI` | `CHROOT_ENABLE` is the master switch |
| Host fixes | `NONO_ROOT_DIR`, `NONO_READ_PATHS`, `NONO_IO_DIR` (optional) | Needed on macOS and with venv-symlinked pythons; see below |
| Network | `NONO_ALLOW_ALL_NETWORK`, `NONO_ALLOW_DOMAINS` | Table in "Network policy" |
| Secrets | `NONO_PHANTOM_SECRETS`, `NONO_SECRET_PROXY` | Phantom tokens vs plain read-only file; the proxy key is Linux-only |
| Environment | `NONO_SCRUB_ENV`, `SANDBOX_ENV_ALLOWLIST`, `SANDBOX_PATH` | Which variables and executables the worker sees |

Settings are read from `RDF_Map.prop` when Tomcat starts, so restart after changing them.

### Running on macOS

On macOS the jail is Seatbelt. The macOS example above sets `NONO_READ_PATHS` and `NONO_ROOT_DIR` to meet
three requirements. When one is not met, the worker fails closed (`Unable to connect to user server`):

1. **Interpreter symlink.** If the worker python is a venv (for example `~/.globalvenv`) whose
   `bin/python3` links into a `uv` or Homebrew install, add that install directory to
   `NONO_READ_PATHS`. Find it with `readlink -f <venv>/bin/python3`.
2. **Short socket path.** Keep `NONO_ROOT_DIR` short. Otherwise the worker dies with
   `OSError: AF_UNIX path too long` (macOS limit is about 104 bytes, and the `<user>-<uuid>` folder
   alone is 46 characters).
3. **Not under `/private`.** `/tmp` resolves to `/private/tmp`. nono refuses to start with
   `Refusing to grant '/private' ... overlaps protected nono state root`. Use a short path under the
   home directory, for example `~/.n1`.

Secrets on macOS: `NONO_SECRET_PROXY` needs Landlock, so it is Linux-only. With the default
`NONO_PHANTOM_SECRETS=true`, open the project that declares `SANDBOX_SECRETS` before the user's first
Python call, or the worker never receives them. `NONO_PHANTOM_SECRETS=false` avoids that: the real
value is written to a read-only file when the project loads, so load order does not matter, at the
cost of the value being readable by user code and the declared `hosts` not being enforced. Pair it
with `NONO_ALLOW_DOMAINS` (or `NONO_ALLOW_ALL_NETWORK=true`) so the code can reach the host.

## Security hardening

- **Worker UDS authentication**: Python workers receive `--allowed-client-pid <tomcatPid>` and
  verify connecting `AF_UNIX` peers via kernel `SO_PEERCRED` (Linux) / `LOCAL_PEERPID` (macOS),
  rejecting any other PID. In single-client user mode (`max_count=1`), the worker also unlinks
  `w.sock` immediately after Tomcat connects.
- **SSRF & admin network policy enforcement**: `NonoSecrets` rejects raw IP literals, `localhost`,
  `.local`/`.internal`/`.arpa` domains, and any host resolving to loopback, RFC1918, link-local
  (including `169.254.169.254` IMDS), CGNAT, or IPv6 ULA addresses. Project `SANDBOX_SECRETS`
  never override `--block-net` (`NONO_ALLOW_ALL_NETWORK=false` with empty `NONO_ALLOW_DOMAINS`) and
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
  even if `NONO_ALLOW_ALL_NETWORK=true`.
- **Linux `AF_UNIX` & `/proc`**: Landlock does not yet mediate pathname `AF_UNIX` `connect(2)` or
  `/proc/*/cmdline`. Run SEMOSS as a dedicated unprivileged user (never in the `docker` group)
  with no host sockets mounted; in Kubernetes/ECS, prefer `hidepid=2` on `/proc` where available.
- **Mid-session secret-bearing project loads**: by default `nono`'s TLS proxy credential routes are
  loaded at worker start. If a user starts a Python worker *before* opening a project that declares
  `SANDBOX_SECRETS`, the worker must restart to pick up the new proxy route. Set
  `NONO_SECRET_PROXY=true` to avoid that (see above). On macOS the proxy is unavailable; load the
  project first or use `NONO_PHANTOM_SECRETS=false` (see "Running on macOS").
- **Engines**: an engine's python runs under `nono` only with `SANDBOX_ENGINES=true`; see
  [Jailing engines](sandbox_configuration.md#jailing-engines).
- **Java workers**: Java workers do not run under `nono` and fall back to `FakechrootSandbox`
  (logged once).
- **One-shot commands**: `NonoSandbox.exec()` runs `/bin/bash -c` directly under `nono run --silent`,
  prepending `SANDBOX_PATH` to `PATH` and syncing permitted user-space changes back to the host on
  exit.
