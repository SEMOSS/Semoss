# SEMOSS 5.4.0 / UBI 10.3 / Java 25 / Python 3.14 / BC FIPS template

This template assembles the **published SEMOSS 5.4.0 release**, including Monolith,
SemossWeb, and semosshome. It does not rebuild the Java/web release.
It applies two approved JDBC driver upgrades and one approved Python audio
compatibility patch, described below.
Source reference: [SEMOSS/Semoss v5.4.0](https://github.com/SEMOSS/Semoss/tree/v5.4.0),
commit `565b2c1825011304a93eabcb21cf2cd33135a42a`.

Per the deployment owner, SEMOSS 5.4 has been assessed by VA TRM and is undergoing
DoD assessment. This template does not dispute or independently verify that status.
The container's configuration and dependency changes below must remain visible
when comparing it with the assessed application baseline.

## Images and supply chain

| Component | Selection |
| --- | --- |
| Build stage and JDK source | `registry1.dso.mil/ironbank/opensource/maven/maven-openjdk-25:3.10.0` (Maven 3.10.0, Amazon Corretto 25.0.5.1) |
| Final OS | `registry1.dso.mil/ironbank/redhat/ubi/ubi10:10.3` |
| Python runtime donor | `registry1.dso.mil/ironbank/opensource/python:v3.14` (Python 3.14.10, UBI 10.3) |
| Tomcat | 9.0.119 (SEMOSS 5.4 uses `javax.servlet`, not Tomcat 10/11's Jakarta API) |
| BC FIPS | bc-fips 2.1.3, bctls-fips 2.1.24, bcpkix-fips 2.1.13, bcutil-fips 2.1.8 |

All three images have **digest-pinned defaults** in [Dockerfile](./Dockerfile).
The development GitHub build resolves fresh digests behind those same version
tags on every run and passes immutable references as build arguments. It does
not automatically move to newer version tags. Therefore the tested baseline
versions and catalog observations below are historical, not an assessment of
each newly resolved base. The final base
has moved from UBI 9.8 to UBI 10.2. The template retains the selected Maven
image's Corretto Java 25 JDK, dereferencing its external CA-store link, rather
than changing the OS and JDK source simultaneously. The build executes that
JDK and the FIPS crypto probe on the final UBI base.

The Python donor's `v3.14` tag was verified as **Compliant** in the authenticated
Iron Bank catalog (98.3% findings verified, 76% overall score at observation).
This is distinct from `v3.12`, which was Non-compliant, and from the Alpine
variant. Catalog status can change; re-check the approved digest at promotion.
The template copies only its interpreter, standard library, and libpython,
not the donor's complete filesystem or user environment. Native library
dependencies come from the final UBI repositories.

Maven is used only to resolve official release artifacts. It is **not copied into
the final image**. [artifacts.lock.json](./artifacts.lock.json) pins all eleven
application, Tomcat, FIPS, and JDBC payloads with SHA-256. A mismatch aborts before
extraction. Archive traversal and links are rejected. Ordinary BC JARs are removed,
and remaining Tomcat/application JARs are scanned for bundled BC classes, including
relocated copies. FIPS JARs themselves are never unpacked or rewritten.

The checksums were obtained from the upstream publishers and compared with
SEMOSS's FIPS recipe where available. They prevent later drift; they do not
independently establish publisher identity or prove absence of vulnerabilities.
Review them against your approved artifact inventory before promotion.

### Important scope and baseline changes

- Three standard BC 1.78.1 JARs are replaced by the system-classloader FIPS suite.
- Approved JDBC overlay: MariaDB 1.1.9 -> 3.5.11 and SQL Server
  11.2.4.jre11 -> 13.6.0.jre11. PostgreSQL 42.7.11 remains unchanged.
  Original/replacement hashes are recorded; duplicate or unexpected originals
  fail assembly. See [database integration requirements](./integrations/jdbc/README.md).
- **Snowflake is unavailable**: its 3.22.0 driver contains another BC implementation
  and is excluded with the owner's approval. Other discovered BC copies fail the
  build rather than being silently removed.
- **Java/web and Python CPU execution are enabled**, with all three SEMOSS
  application bundles. Python uses the native socket worker and a root-owned
  virtual environment at `/opt/semoss-python`; it does not require JEP.
  `USE_R=false` and `R_KILL_ON_STARTUP=false` remain in effect. R, JEP, browser
  binaries, and privileged/chroot sandbox execution are not provisioned.
- `NOTIFICATION_DATABASE_ENABLED=false`: the 5.4 home bundle does not include its
  notification database. Provision that database before enabling notifications.
- Native self-registration is disabled. Configure authentication and bootstrap
  the initial administrator on an isolated deployment before exposing it.
- Home paths are normalized for Linux; sessions expire after 15 minutes and use
  Secure/HttpOnly cookies. SameSite=Lax is the default; review SSO POST flows.
- HTTPS only, port 8443; TLS 1.2/1.3 with AES-GCM suites. No AJP, shutdown socket,
  manager, host-manager, examples, or default ROOT application.
- Application data is writable, but the JDK, Python environment, webapps, FIPS JARs, and Tomcat
  configuration are root-owned. Runtime UID/GID is `10001:10001`.

Every build records the artifact lock, removed dependencies, runtime flags, and
installed RPM inventory in `/opt/provenance`. Embedded private/shaded crypto
outside the `org.bouncycastle` namespace is not exhaustively detected by this
check; application cryptographic routing still needs review.

**`commons-configuration` 1.10** (CVE-2025-46392, MEDIUM, uncontrolled resource
consumption loading untrusted configurations) is no longer shipped. No fixed
release exists in the 1.x line at all - Apache's advisory says the 1.x line won't
be patched and recommends migrating to 2.x, which is a separate Maven coordinate
and Java package - so instead of waiting on a fix the jar was removed after
proving nothing needs it. `pom.xml` used to pin it explicitly (with all of its
own transitives excluded) solely because `org.janusgraph:janusgraph-core` and
`org.owasp.esapi:esapi` declare it. A bytecode scan of every jar in the built
image's `WEB-INF/lib` (every jar, class files searched for the
`org/apache/commons/configuration/` namespace, plus the dotted and string forms)
found exactly one real user: ESAPI's reference access-control policy loader
(`org.owasp.esapi.reference.accesscontrol.policyloader`, 4 classes), which
SEMOSS never calls - `Utility.java` is the only SEMOSS use of ESAPI and doesn't
touch its access controller. `janusgraph-core`'s own classes reference only
`commons-configuration2` (already shipped separately), so its declared 1.x
dependency is vestigial. The explicit pin is deleted and both parents now
exclude it; `mvn dependency:tree -Dincludes=commons-configuration` shows it
absent from the graph. Reassess if a new dependency, or a JanusGraph/ESAPI
upgrade, starts referencing the 1.x namespace - the symptom would be a
`NoClassDefFoundError` for `org.apache.commons.configuration.*` at runtime.

**`gremlin-shaded` 3.7.7** (pulled in transitively via `org.janusgraph:janusgraph-core`
and SEMOSS's own `gremlin-core`/`tinkergraph-gremlin`/`neo4j-gremlin` dependencies,
backing the real `TinkerEngine`/`GremlinInterpreter` graph engine) bundles
`jackson-databind`/`jackson-core` **2.18.9**, contributing the same 7 open
jackson findings as `databricks-jdbc` below (CVE-2026-83557/89425/91776/89407/
19032/91777/68497) - a shaded copy embedded inside the jar's own bytecode,
invisible to and unpatchable via the `jackson2.version`/`jackson3.version`
`dependencyManagement` pins above. Checked every stable TinkerPop release from
the current 3.7.7 through the latest 3.8.2 by downloading and inspecting each
jar's bundled `pom.properties` directly: all of them ship the identical
`2.18.9` (3.8.0 actually regresses to `2.15.2`) - no stable release closes
this. The only release bundling something different is the pre-release
`4.0.0-beta.3`, which relocates Jackson entirely to
`org.apache.tinkerpop.shaded.jackson.*`; adopting a beta dependency for an
IL4-hardened build isn't warranted for an unreleased, architecturally
different fix. Reachability is low: SEMOSS's only custom TinkerPop IO wiring
([MyGraphIoRegistry.java](../../src/prerna/util/MyGraphIoRegistry.java),
[MyGraphIoMappingBuilder.java](../../src/prerna/util/MyGraphIoMappingBuilder.java))
registers types against `GryoIo` (Kryo-based binary serialization), not
GraphSON - no `GraphSONMapper`/`GraphSONReader`/`GraphSONWriter` usage exists
anywhere in this repo or Monolith, so the polymorphic-deserialization
preconditions these CVEs need (`@JsonTypeInfo` misuse with a fallback,
`Path`/`XMLGregorianCalendar` binding, `@JsonIdentityInfo` forward references)
have no confirmed path through this embedded copy. See
[the JDBC README](./integrations/jdbc/README.md) for the matching
`databricks-jdbc`/`x-pack-sql-jdbc` writeup - same CVEs, same unpatchable
shaded-copy reasoning. Reassess if TinkerPop ships a stable release bundling
`jackson>=2.22.3`, or if SEMOSS's Gremlin integration is ever extended to use
GraphSON.

## Functional validation and integration status

The localhost-only deployment has passed native administrator login, CSRF-protected
Pixel execution (`1+1`), a real Python/pandas calculation through the SEMOSS worker,
and browser login into the rendered workspace. These checks do not establish that
every connector or external service is operational.

- New homes use `https://localhost:8443/SemossWeb/` as the absolute application
  redirect and `DEFAULT_SCRIPTING_LANGUAGE=PY`. Configure the actual absolute
  deployment URL before production; a relative URL is not supported by the
  application's base-URL handling. Existing data volumes require deliberate
  configuration migration rather than automatic overwrite.
- SQLite's existing checksum-covered JNI library is extracted at build time to
  root-owned `/opt/sqlite`; startup executes [JdbcCheck.java](./JdbcCheck.java).
  This permits native loading without making the writable temporary directory
  executable. It does not upgrade the SQLite driver.
- [functional_smoke.py](./tests/functional_smoke.py) supports CA-verified localhost
  login and Pixel checks. Keep its administrator credential file private
  (mode `0600`); never bake it into the image. Any temporarily enabled native
  registration must be disabled again immediately after administrator bootstrap.
- **AWS Bedrock:** the actual packaged SEMOSS adapter passed a live Claude Sonnet
  4.5 request in GovCloud using the HTTPS FIPS endpoint with certificate
  verification enabled. See [Bedrock checks and deployment requirements](./integrations/bedrock/README.md).
  Persistent ModelEngine registration and a UI conversation remain unverified.
- **PostgreSQL:** a local TLS/SCRAM PostgreSQL 15.19 fixture is registered as
  `LocalPostgresTLS` and visible in the authenticated Database Catalog.
  Persisted connector reload, raw SQL aggregation (3 rows, total 12), and
  metadata-driven selection passed. Wrong CA, hostname and password were rejected;
  the read-only account cannot insert rows. This uses a test-only upstream
  PostgreSQL image, not an approved production Iron Bank server.
- **SQL Server and MariaDB:** drivers are present, but live connections remain
  unverified. Production connections to the owner's existing PostgreSQL servers
  also remain unverified.
  Selected versions are PostgreSQL 42.7.11, SQL Server 13.6.0.jre11, and MariaDB
  3.5.11 following the owner's approval. Strict profiles and a credential-safe
  standalone validation command are documented in the
  [JDBC integration guide](./integrations/jdbc/README.md).
  Require server-certificate and hostname validation, least-privilege accounts,
  and trusted CA material before enabling production connectors.
- **Redis:** not configured in this template - `compose.dev.yml` and
  `entrypoint.sh` set neither `REDIS_ENABLED` nor `SEMOSS_IS_CLUSTER_REDIS`.
  This is deliberate, not a gap: `dev`'s model-usage-limit guard already
  treats Redis as optional and falls back to the in-memory
  `LocalModelUsageCounterStore` when neither variable is set, so usage-limit
  rules still enforce - just per server rather than cluster-wide. Wire up
  both variables and a reachable Redis before running more than one instance
  behind a shared usage-limit rule.

SEMOSS external database registration writes connection properties, potentially
including passwords, to `.smss` files when no supported secrets connector is
configured. Generic `${ENV}` or `_FILE` credential substitution is not established
by this template. Configure and verify an approved secrets backend before
registering production credentials. No enterprise database password or AWS
credential is included in this workspace.

## Python compatibility and supply chain

[requirements-cpu.lock](./python-dependencies/requirements-cpu.lock) locks all
**260 distributions** needed by the 71 upstream runtime requirements and three
CPU-extra requirements. No requested Python dependency is silently dropped.
GPU and development groups are not installed. The original manifest is preserved
in [pyproject.upstream.toml](./python-dependencies/pyproject.upstream.toml), including
its internal `5.3.0` metadata at the pinned SEMOSS 5.4.0 source commit.

Python 3.14 requires these explicitly documented compatibility changes:

| Dependency | Original | Selected | Reason |
| --- | --- | --- | --- |
| pandas | 2.2.3 | 2.3.3 | First CPython 3.14 wheels |
| pyarrow | 20.0.0 | 23.0.1 | First CPython 3.14 wheels (22.0.0), then CVE-2026-25087 |
| datasets | 2.14.3 | 4.4.0 | Arrow API and Python 3.14 pickling compatibility |
| pipecat-ai | 0.0.103 | 1.0.0 | Compatible ONNX Runtime, Numba, and soxr dependencies |
| pipecat-ai | 1.0.0 | 1.4.0 | Closes CVE-2026-44716, CVE-2026-54695 (AWS Inspector2 findings) |
| claude-agent-sdk | 0.2.116 | 0.2.168 | Closes CVE-2026-96620 (CRITICAL, AWS Inspector2 finding) |
| pipecat-ai | 1.4.0 | 1.13.0 | Closes CVE-2026-102682 (AWS Inspector2 finding) |
| fsspec | 2023.10.0 | 2026.6.0 | Closes CVE-2026-104851 (GHSA-27vj-qcqg-25rc, HIGH, AWS Inspector2 finding - Jinja template injection to RCE in `ReferenceFileSystem`). Taken directly from the first patched release; retires the hash-guarded `fsspec_compat.py` source patch. Reachable because datasets 5.0.1 allows `fsspec[http]<=2026.6.0` |
| datasets | 4.4.0 | 5.0.1 | Closes CVE-2026-66007 (GHSA-379c-qx7v-6h59, MEDIUM, AWS Inspector2 finding - path traversal via unsanitized `file_name` metadata in folder-based dataset builders). Needs only `pyarrow>=21.0.0`, so pyarrow stays at 23.0.1 |
| certifi | 2026.10.18 | 2026.10.23 | Closes GHSA-6q48-6c7w-9gw2 (CRITICAL, AWS Inspector2 finding - a compromised, revoked root CA in the bundled trust store). Hand-edited rather than regenerated; see compatibility.json for why |
| pillow | 12.3.0 | 13.0.0 | Closes 39 AWS Inspector2 findings (4 CRITICAL). Forced past pipecat-ai's declared `Pillow<13` via an override plus a hash-guarded metadata patch; see compatibility.json for why |
| pypdf | 6.21.1 | 6.21.2 | Closes CVE-2026-115572, CVE-2026-115580, CVE-2026-115585 (all HIGH, PDF-parsing DoS). Next patch release; already permitted by pyproject.toml's own `pypdf>=6.14.2` |
| pypdf | 6.21.2 | 6.21.4 | Closes CVE-2026-119203 through CVE-2026-119209 (7 CVEs, all MEDIUM, AWS Inspector2 findings). Already permitted by pyproject.toml's own `pypdf>=6.14.2` |
| pyasn1 | 0.6.4 | 0.6.5 | Closes CVE-2026-119194 through CVE-2026-119197 (4 CVEs, all HIGH, AWS Inspector2 findings). Already permitted by the existing `pyasn1>=0.6.3` override (itself forcing it past a vulnerable transitive 0.6.2); re-locked in both requirements-cpu.lock and overrides.lock to stay consistent |
| nltk | 3.10.3 | 3.10.4 | Closes CVE-2026-81726 (HIGH, GHSA-8mgp-746c-j5xp, pathsec sandbox bypass in model-artifact APIs). Inspector2 reported `fixedInVersion: NotAvailable`; confirmed via direct source diff that 3.10.4 (released 3 days before this scan) already contains the fix. Low reachability regardless - requires `pathsec.ENFORCE` plus untrusted model paths, which SEMOSS doesn't use |

Additional constraints are `dill>=0.4.0` and `protobuf<7`; the upstream security
overrides remain applied. Exact pins, failed older candidates, source references,
and caveats are recorded in [compatibility.json](./python-dependencies/compatibility.json).
Datasets 4.x no longer supports dataset loading scripts. Review existing saved
datasets, pickle migrations, custom loaders, and external model integrations
before migrating production data.

`fsspec` 2026.6.0 and `datasets` 5.0.1 close CVE-2026-104851 (GHSA-27vj-qcqg-25rc,
HIGH: Jinja template injection to RCE through `ReferenceFileSystem`'s Kerchunk
reference parsing) and CVE-2026-66007 (GHSA-379c-qx7v-6h59, MEDIUM: path traversal via
unsanitized `file_name` metadata in folder-based dataset builders). Earlier revisions
of this document held both back, believing `fsspec>=2026.6.0` required
`datasets>=5.1.0`, which requires `pyarrow>=24.0.0`, which would reopen the
CPython 3.14 pyarrow pin. PyPI's own published metadata shows that was true only of
5.1.0: `datasets` 5.0.1 requires `pyarrow>=21.0.0` and permits
`fsspec[http]<=2026.6.0`, so both fixes land with pyarrow, pandas and numpy
unchanged (pyarrow stays 23.0.1; the "Deferred" pandas/pyarrow currency note below
is unaffected). This replaces the earlier hash-guarded `fsspec_compat.py` source patch,
which has been removed along with its Dockerfile step.

Verified beyond dependency resolution, in throwaway CPython 3.14 venvs with the locked
versions: the advisory's own proof-of-concept (a Kerchunk reference JSON whose
generator key calls `os.system`) creates its marker file under fsspec 2023.10.0 and
does not under 2026.6.0. 2026.6.0 also ignores Jinja `gen` entries by default
(`simple_templates=True`), and when a caller opts back in with
`simple_templates=False` the sandbox raises `jinja2.exceptions.SecurityError` on the
malicious payload while a benign `{{i}}` generator still expands. SEMOSS does not use
`ReferenceFileSystem`/Kerchunk, so nothing it relies on changes. For datasets 5.0.1:
validate.py's create/map/`to_pandas`/multiprocess check, `Dataset.from_dict` and
`concatenate_datasets` (the only usage in `py/`), and the legacy pickle-to-parquet
migration (a `Dataset` pickled under 4.4.0, converted under 5.0.1: 3 files converted,
0 failed, columns preserved) all pass. Both new packages are pure-Python
`py3-none-any` wheels, and all four hashes were re-checked against PyPI's JSON API
independently of the lock's author. Datasets 5.x is still a major-version update;
see `approved_compatibility_changes` in
[compatibility.json](./python-dependencies/compatibility.json).

**Deferred:** the 2026-10-24 `dev` merge brought `py/install_config/pyproject.toml`
(a normally-merged file, not this directory's hand-maintained spec) to
`pandas==3.0.6` and `pyarrow>=26.0.0` as part of a broader, Python-3.14-driven
currency pass across dozens of packages. This hardened `pyproject.toml` stays
at `pandas==2.3.3`/`pyarrow==23.0.1` for now. Neither bump is security-driven -
pandas has no open advisory, and pyarrow's only relevant one (CVE-2026-25087)
is already closed at this pin - so there is nothing to patch, only currency to
gain. Adopting it later would not reopen the fsspec/datasets chain above:
`datasets==5.0.1` declares only `pyarrow>=21.0.0` with no ceiling, so pyarrow
can move independently of `datasets`/`fsspec` (that chain only reopens if
`fsspec` itself is bumped first). Both `pandas-3.0.6` and `pyarrow-26.0.0`
ship cp314 wheels and numpy's installed `2.5.3` already clears both floors, so
nothing mechanically blocks the bump. It is deferred anyway because
`pandas` 2.x -> 3.x is a major version bump (Copy-on-Write is now mandatory,
not opt-in): a scan of this codebase's ~26 pandas-importing files under `py/`
found no removed APIs and only the safe direct-reference `inplace=True` form
(not the chained-indexing pattern CoW changes), but that is not a substitute
for actually running the worker's pandas smoke check against 3.0.6 before
adopting it. Revisit alongside the next real pandas/pyarrow CVE, or if `dev`'s
pin drifts far enough to make the next security-driven bump here require it.

`pillow` is bumped from 12.3.0 to 13.0.0, closing all 39 findings against the
bundled package as of the 2026-10-23 rescan (4 CRITICAL, mostly TIFF/GIF/APNG/
XBM/MSP/BMP/MPO/DCX/SPIDER/JPEG2000 decoder memory-safety bugs; all fixed
upstream in a single release). `pipecat-ai`'s current pin - and PyPI's own
latest release, so no newer one exists to pick up instead - declares
`Pillow<13`; reaching 13.0.0 requires overriding that bound via
`overrides.in`/`overrides.lock` (the same mechanism already used for
marshmallow/protobuf/numpy/pyasn1/lxml). A source trace of `pipecat-ai`
1.13.0's real PyPI sdist found its actual code only does
`open`/`frombytes`/`convert`/`resize`/`save`/`tobytes` on RGB-ish raster
frames across 14 call sites, touching none of 13.0.0's documented behavioral
deltas - so its `<13` cap reflects an unreviewed precaution, not a real
incompatibility. Forcing the resolver past that bound isn't sufficient on its
own, though: `pipecat-ai`'s installed package metadata still declares
`Pillow<13`, which `uv pip check` (the last line of `install.sh`) audits
independently and fails the build on, before `validate.py` or any functional
test can run. This is closed with a targeted, hash-guarded metadata patch
([pipecat_pillow_compat.py](./python-dependencies/pipecat_pillow_compat.py))
that narrows the declared bound to `Pillow>=11.1.0,<14` - correcting stale
metadata to match what's actually been verified, not suppressing the check
itself, which keeps full strength for every other package. Verified beyond
the standard harness with a functional smoke test importing `pipecat-ai`'s
real shipped `pipecat.utils.image.encode_image` (its actual
`frombytes`/`convert`/`save` call chain) against synthetic raw pixel data,
executed under the real installed Pillow 13.0.0. See
`approved_compatibility_changes` and `applied_source_patches` in
[compatibility.json](./python-dependencies/compatibility.json) for the full
reachability analysis, the pipecat-ai call-site citations, and verification
detail. Live external audio/model/service integrations and the other 13
cited call sites remain untested beyond the static source trace.

The build uses hash-pinned uv and build tools, verifies dependency artifact hashes,
routes PyTorch packages explicitly to its CPU index, and checks the installed
dependency graph. Annoy, pandasql, and swifter require source builds; their sdists,
tooling, and compiler flags are recorded in
[source-builds.json](./python-dependencies/source-builds.json). Annoy targets
`x86-64-v3`, not the build host's `-march=native`. Build tools and caches are not
copied into the final image. The lock pins **inputs**, not reproducible byte hashes
of locally compiled wheels. No pre-approved offline wheelhouse is claimed.

This hash-pinned `uv==0.11.17` is a different, narrower use of `uv` than
`dev`'s own `docker/Dockerfile.python`, which deliberately runs an unpinned,
weekly-rebuilt `uv` so it keeps picking up new CPython 3.14.x security
patches automatically. That concern doesn't apply here: this template's
Python interpreter version is fixed by the Iron Bank `python:v3.14` base
image digest (see [Images and supply chain](#images-and-supply-chain)), not
by `uv`, which this build only ever uses to resolve and hash-verify Python
*packages* against `requirements-cpu.lock`. Keep `install.sh`'s `uv` pin as
reproducibility tooling for the dependency lock, not something to float to
match `dev`'s CI image.

The complete environment is copied to the same absolute path in the runtime.
Set `PYTHONHOME /opt/semoss-python` in SEMOSS's RDF properties, **not** as an
exported CPython `PYTHONHOME` environment variable. `USE_PYTHON` is `true` in
newly seeded homes (`NETTY_PYTHON` and `NATIVE_PY_SERVER` no longer exist in `dev`'s
`RDF_Map.prop`, so they are not set).
The entrypoint checks Python 3.14 and core imports; it performs no installation.
Model weights, provider credentials, and application-specific assets are not
implicitly downloaded or supplied by this template.

### Approved audio patch

Pipecat 1.0 removed `TranscriptProcessor`. [audio_compat.py](./audio_compat.py)
patches only `py/audio/lk_to_pcat.py` in the extracted home:

- Replaces the removed processor with the existing user/assistant aggregators'
  turn-stopped events.
- Preserves the client message fields `type`, `role`, `text`, `ts`, and `isFinal`.
  Speech-to-speech transcript messages now follow aggregated turn boundaries;
  `isFinal=true` means that turn has closed, including interrupted assistant turns.
  Empty assistant turns are not sent. Other transcription/translation paths remain
  unchanged.
- Rejects a changed source hash or non-unique patch target and records both
  original and patched SHA-256 values in `/opt/provenance/assembly.json`.

Pipecat also attempts to download NLTK tokenizer data during import if absent.
The build instead supplies `punkt_tab` from an immutable NLTK data commit with an
explicit SHA-256 in the Dockerfile. `NLTK_DATA=/opt/nltk_data` is root-owned.

Offline tests construct all three SEMOSS audio pipelines using the installed
Pipecat classes and test transcript payloads. The runner, outgoing messages, and
AWS client are doubled: **no live LiveKit/OpenAI/AWS audio session is certified**.
Supported-but-deprecated service constructor arguments currently emit warnings;
they are retained to keep the patch narrowly scoped.

## Build

Docker BuildKit, registry access, and a trusted connection to Maven Central and
UBI repositories, PyPI, the PyTorch CPU index, and the pinned NLTK data URL are
required. The tested platform is `linux/amd64` (UBI10 requires x86-64-v3); do not assume
native SEMOSS dependencies support arm64 without a separate test.

```sh
docker login registry1.dso.mil
docker build --platform linux/amd64 \
  --tag semoss:5.4.0-ubi10-python314-bcfips .
docker run --rm --platform linux/amd64 \
  semoss:5.4.0-ubi10-python314-bcfips --check
```

For a controlled Maven mirror, supply Maven settings as a **BuildKit secret**:

```sh
docker build --platform linux/amd64 \
  --secret id=maven_settings,src=/secure/maven-settings.xml \
  --tag semoss:5.4.0-ubi10-python314-bcfips .
```

Do not pass credentials in build arguments or copy them into the build context.
The allowlisted [.dockerignore](./.dockerignore) excludes unrelated local files.
No secrets or registry credentials are stored in this project.

For higher assurance:

1. Mirror approved, signature-verified payloads and Maven plugins/transitive
   plugin dependencies internally. The nine payload checksums do **not** lock all
   Maven plugin dependencies.
2. Freeze and approve a signed UBI RPM repository snapshot. Package installation
   currently uses the repositories configured in the pinned UBI base; those
   repositories can change, so this is **not a bit-for-bit reproducible OS build**.
3. Run your approved SBOM and vulnerability scanners against the **final image**,
   inspect license notices, and attach build provenance and test results.
4. Sign the resulting image digest and deploy that digest, not a mutable tag.
   The parent image's assessment score does not cover added application content.
5. Restrict build/runtime egress and enforce signature/admission policy. No
   application artifacts are downloaded by the entrypoint, but enabled SEMOSS
   features can make network calls; enforce allowed destinations externally.

### GitHub Actions test-image build

[il4-container.yml](../../.github/workflows/il4-container.yml) builds on the
`SEMOSS/Semoss` **`IL4-dev` branch** using the existing
`codebuild-semoss-github-runner` project. It publishes the tested image to
`ghcr.io/semoss/semoss-il4`, separate from other SEMOSS images.
Changes under `docker/il4` or to the workflow trigger a build on that branch;
manual dispatch is also supported when the workflow is available for dispatch.
Once the workflow is merged into the default `dev` branch, GitHub also schedules
it **every Monday at 09:23 UTC**, checking out `IL4-dev` rather than building
the default branch. GitHub may delay scheduled runs; this is not an exact-time
service guarantee. Keeping the workflow only on `IL4-dev` does not activate
the weekly schedule.
It does not deploy or auto-promote. Run the local build commands in this guide
from `docker/il4`, not from the repository root.

For this initial test build, the owner explicitly approved using the existing
repository secrets **without a GitHub environment approval gate**. `IL4-dev`
was unprotected when prepared. This is not a production promotion pipeline;
add branch protection and an approved environment before production use.

Before uploading, review the allowlisted [.gitignore](./.gitignore) and the
actual staged files. Local SBOM-review outputs, caches, TLS material, credentials,
and unrelated files are excluded by default. An ignore rule is not a secret
scanner; review allowed source/configuration files too. Add future source files
to the allowlist deliberately.

Provision these prerequisites in the destination repository:

1. This destination is the public `SEMOSS/Semoss` repository. Include only
   approved public source and build metadata, never CUI or operational secrets.
   Restrict Actions and CodeBuild webhook access to reviewed workflows.
   Protect `IL4-dev` and require review of workflow changes. No PR event starts
   this workflow; pushes and manual runs on other branches are excluded.
   Scheduled events from the default branch explicitly check out `IL4-dev`.
2. Before production use, create the `container-build` **GitHub environment** with required reviewers,
   prevent self-review where supported, and allow deployments from the protected
   `IL4-dev` branch only. Ensure your GitHub plan supports and enforces these
   protections and add `environment: container-build` to the workflow job.
   The initial test workflow intentionally does not reference this absent
   environment, rather than silently creating an unprotected one.
3. Use the existing **ephemeral Linux x64 CodeBuild runner** with the dynamic
   label `codebuild-semoss-github-runner-<run-id>-<run-attempt>`.
   Its webhook must accept this repository's queued workflow jobs. It must not
   share a Docker daemon with production workloads or execute untrusted pull
   requests. The job uses the same `quay.io/semoss/test-quay:ubuntu-dind`
   tooling container as existing SEMOSS builds, pinned to digest
   `sha256:5711ae2ade8db7de5e95f16bee23a89addd5d9aeb5b905c41c7ccca183ecda20`.
   The CodeBuild host's older glibc cannot run checkout's Node 24 directly;
   the Ubuntu job container supplies the compatible userland. This tooling
   container is not an application base or part of the published image.
   It lacks Python, so the workflow explicitly installs the Ubuntu `python3`
   package for orchestration and isolated source tests. This requires access
   to the tooling image's configured Ubuntu package repositories and does not
   change the Iron Bank Python runtime in the published image.
   The runner must support Node 24 actions (at least 2.327.1); the job needs
   Bash, Git, Python 3.10+, Docker Engine access, and Buildx. Bedrock checks
   are streamed over stdin rather than bind-mounting job-container paths into
   the host daemon. Preflight fails if required tooling is missing.
   The `default` Buildx builder must use the `docker` driver; the workflow uses
   that daemon's embedded BuildKit rather than downloading a builder image.
   Its BuildKit must support `ADD --checksum`. Provision x86-64-v3 CPU support,
   at least 4 CPUs and 8 GiB RAM available to test containers, and enough disk for
   the large Python/Java build and cache; size these from a trial build.
4. The owner confirmed repository secrets `REPO_ONE_USERNAME` and
   `REPO_ONE_PASSWORD` are the existing Iron Bank credentials. They must
   authorize pulling all three pinned images and should be least-privilege.
   Optionally add `MAVEN_SETTINGS` containing the approved Maven settings XML;
   it is passed only as a BuildKit secret, never as a build argument.
   Do not add production TLS keys, database credentials, AWS credentials, or
   administrator passwords to this build environment.
5. Allow the repository's `GITHUB_TOKEN` to write packages. The workflow grants
   only `contents: read` and `packages: write`; it does not require a PAT.
   If the GHCR package already exists, grant this repository Actions write access
   to it. Verify package visibility and repository linkage after the first push.
6. Approve runner egress to GitHub/Actions, GHCR, Iron Bank and the dependency
   sources listed above, including the approved UBI repositories. Configure
   organization trust roots and any required mirrors on the runner/daemon;
   do not bypass TLS validation. Destroy the ephemeral runner and its disks
   after every job, including failures/cancellation. Login actions log out at
   job end and the unique local image tag is removed, but those operations do
   not erase the Docker build cache, workspace, or all credential remnants.

Push reviewed build changes to `IL4-dev`. No environment approval is requested
by this initial test workflow. The push trigger supports the first branch-only run
without modifying `dev` or `main`. GitHub normally exposes **Run workflow** only
when the workflow also exists on the default branch; when available, choose
**Build IL4 test container** and select `IL4-dev`.
The workflow:

- Runs isolated assembly, HTTP-client, and Python/audio unit tests plus
  shell syntax checks.
- Logs in to Iron Bank and builds the existing digest-pinned `linux/amd64`
  Dockerfile, including its build-time validation.
  [refresh_bases.py](./refresh_bases.py) first resolves the current digests for
  Maven `3.10.0`, UBI `10.3`, and Python `v3.14`; any failed lookup or invalid
  digest aborts without falling back to the old pins. The build uses `--pull`
  and `--no-cache`, passing these newly resolved immutable references. This
  refreshes the development bases and RPM installation without automatically
  changing the SEMOSS release or locked application/Python artifacts.
- Loads the candidate locally and repeats the FIPS/JDBC startup probe and Python
  dependency/worker/audio checks without network access, with a read-only root,
  no capabilities, and a noexec temporary filesystem. Bedrock checker unit tests
  run under the same restrictions inside the candidate, where their required
  packaged SEMOSS Python modules are available; no AWS request is made.
- Only after those checks pass, logs in to GHCR and pushes **that same image**,
  without rebuilding. The tag is
  `sha-<full-commit>-<run-id>-<run-attempt>`; no `latest` tag is produced.
- Records the published `ghcr.io/semoss/semoss-il4@sha256:...` reference in the
  run summary. Use that digest for test deployment, with separately provisioned
  BCFKS TLS secrets as described below.

Action revisions are SHA-pinned. The image source/revision labels identify the
build repository and the actual checked-out `IL4-dev` commit, including for
scheduled runs; the SEMOSS source reference remains documented
above and release artifact hashes remain in the artifact lock. Registry
credentials use a job-specific Docker config.
The three resolved base references are recorded in the run summary and the
`org.semoss.base.maven`, `org.semoss.base.ubi`, and `org.semoss.base.python` image
labels. Record the published application image digest for rollback; a later
weekly build intentionally may use different base contents.
The load/test/push path deliberately disables BuildKit attestations because they
are not reliably preserved by a classic local Docker image-store round trip.
The image still contains `/opt/provenance`, but this is **not a signed registry
attestation or a complete SBOM**. Approved scanning, SBOM generation, signing,
and admission policy must be added before production promotion.

For workflow changes, run the following from the repository root with actionlint
and ShellCheck installed:

```sh
actionlint .github/workflows/il4-container.yml
```

These validation tools run locally; no source upload to a third-party lint
service is required.

### Optional SBOM and vulnerability reports

Reporting is **off by default**. For an individual manual run on `IL4-dev`,
select the `image_reports` input. To opt in for push and scheduled builds, set
the repository Actions variable `IL4_IMAGE_REPORTS` to the exact value `true`.
This change does not set that variable or activate the still-pending schedule.

Reports run **after successful publication**, inspect the same local image,
and never gate publishing on vulnerability severity. Trivy 0.74.0 is downloaded
from its versioned release and checked against a pinned SHA-256. It runs locally
on the build runner, not through a hosted scanning service. It requires egress
for the release, vulnerability databases, and Java metadata; image contents
are not uploaded to a third-party scanner.

The optional GitHub artifact `il4-image-reports-<run-id>-<run-attempt>` contains:

- `vulnerabilities.json`: OS/library vulnerability matches, including unfixed
  findings; only the vulnerability scanner is enabled, not secret scanning.
- `sbom.cdx.json`: CycloneDX inventory converted from the same scan's package
  inventory.
- `image-reference.txt` and `image-digests.json`: the image that was analyzed.
- `scanner-version.json`: scanner and downloaded database version information.

Artifacts expire after **14 days**; they are development diagnostics, not a
long-term audit archive or signed attestation. The repository is public: review
report visibility before opting in and never scan images containing sensitive
inputs here. Scanner/DB failures and artifact-upload failures are explicitly
reported in the run summary and warnings, while remaining non-blocking. A
partial artifact or a green publishing job must not be treated as a clean scan.
Disabling the input/variable returns to the existing publishing-only behavior.

This build gate does **not** start Tomcat or exercise a live HTTPS handshake,
backend readiness, administrator login, or live connectors. Follow the runtime
and acceptance procedures below on the published digest. BC-FIPS/BCJSSE TLS
configuration is preserved; successful offline checks alone do not prove an
IL4-authorized deployment. A self-hosted runner and Iron Bank base also do not
authorize GitHub/GHCR to hold CUI, sensitive build inputs, or operational secrets;
obtain the applicable approvals before using those services.

## TLS and runtime

See [HTTPS certificate staging and replacement](./TLS.md) for explicit
development-only generation of a unique seven-day self-signed certificate,
organization-issued chain/private-key packaging, and controlled certificate
rotation. No shared private key or automatic runtime fallback is built in.
Outbound [AWS GovCloud RDS trust](./RDS.md) is a separate configuration surface.

Use the [portable configuration baseline and deployment checklist](./DEPLOYMENT-CHECKLIST.md)
to separate reusable container safeguards from site-specific identity, network,
storage, audit, and authorization requirements. It includes prerequisites,
post-deployment acceptance, evidence ownership, and recurring checks; completion
does not itself establish IL4 authorization. FIPS alternatives are being
evaluated, but the default cryptographic stack is unchanged and its evidence
gaps remain open.

Provision these read-only secret files, readable by UID 10001:

| File inside container | Contents |
| --- | --- |
| `/run/secrets/server.bcfks` | BCFKS private-key entry and complete server certificate chain |
| `/run/secrets/server.password` | Keystore/key password (use the same password for both) |

Use organization-issued certificates and approved key sizes/algorithms. The
private key is not part of the image. Tomcat reads its password from the file,
not a JVM argument. Missing TLS secrets cause startup to fail explicitly.

The generated `/opt/fips/cacerts.bcfks` contains the builder JDK's public trust
anchors plus six pinned GovCloud RDS roots; `changeit` is the integrity password for this **public-certificate-only**
store, not a private-key password. Replace it with an approved, appropriately
limited BCFKS truststore at that path when enterprise/internal CAs are needed;
keep its integrity password consistent with [setenv.sh](./conf/setenv.sh).

Example, after provisioning `./tls` with the two secret files:

```sh
docker volume create semoss-home
docker volume create semoss-public-home
docker run --detach --name semoss --platform linux/amd64 \
  --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --pids-limit=512 --memory=8g --cpus=4 \
  --tmpfs /tmp:rw,noexec,nosuid,nodev \
  --tmpfs /opt/tomcat/temp:rw,noexec,nosuid,nodev,uid=10001,gid=10001 \
  --tmpfs /opt/tomcat/work:rw,noexec,nosuid,nodev,uid=10001,gid=10001 \
  --tmpfs /opt/tomcat/logs:rw,noexec,nosuid,nodev,uid=10001,gid=10001 \
  --mount type=volume,src=semoss-home,dst=/opt/semosshome \
  --mount type=volume,src=semoss-public-home,dst=/opt/tomcat/webapps/Monolith/public_home \
  --mount type=bind,src="$(pwd)/tls",dst=/run/secrets,readonly \
  --publish 127.0.0.1:8443:8443 \
  semoss:5.4.0-ubi10-python314-bcfips
```

`/opt/tomcat/webapps/Monolith/public_home` is where SEMOSS copies a published
app's portal. The image root is read-only, so it needs its own writable mount,
and it must be a **persistent** volume, not a tmpfs: a tmpfs loses every published
app whenever the container stops or is recreated, and the app then has to be
republished. The image creates the directory owned by `10001:10001`, so a new named
volume starts writable; a bind mount or PVC must be made writable by that UID/GID
first. Back this volume up with the home volume.

Docker initializes a **new named volume** from the image's semosshome payload.
An empty bind mount or Kubernetes PVC will hide that payload: seed it in a
controlled init step first. Existing volumes retain their old configuration;
image rebuilds do not update it. Back up databases before migration. This example
uses local bundled databases and is not an HA/external-database architecture.
For an existing home, explicitly migrate the four Python RDF properties listed
above and deploy the patched audio script from the new image. Updating only the
image leaves the old script hidden by the volume. Preserve customizations and
compare script hashes; do not overwrite an existing data volume wholesale.

UI: `https://localhost:8443/SemossWeb/`. Use the DNS name on your certificate.
Backend readiness: `/Monolith/health/ready`, which must return HTTP 200 with
`startupComplete: true`; HTTP 200 from the UI alone is not sufficient.

```sh
curl --fail --cacert /secure/approved-ca.pem \
  https://semoss.example.mil:8443/Monolith/health/ready
docker logs semoss
```

Configure an orchestrator HTTPS readiness probe that verifies that endpoint and
its certificate. No insecure `curl -k` health check is included. Centralize
stdout/stderr and application audit logs; Tomcat access logs omit query strings.
Bootstrap/admin endpoints and authentication policy must be restricted before
network exposure. Review data-source passwords, SSO, proxy trust, upload limits,
external databases, backup, audit retention, and network policy for your deployment.

### Start-up time and Tomcat's jar scan

A cold start takes about 72 s from pod creation to Ready on EKS (container started at 6 s, Tomcat up at 35 s, containers
ready at 41 s, then about 31 s for the load balancer's health checks). Before the jar scan below was skipped it took
about 102 s. Measured on the same deployment, same base commit, two starts of the new image against four of the old:

| Step | Before | After |
| --- | --- | --- |
| Tomcat starts deploying Monolith, to the application's first log line | 26.3 s | 2.5 s |
| Tomcat's reported "Server startup" | 42.4 s | 13.8 to 14.3 s |
| Pod created to containers ready | 71 s | 41 s |
| Pod created to Ready (load balancer healthy, readiness gate) | 102 s | 72 s |
| Two-pod rolling restart | 4 min 29 s | 3 min 28 s |

The 26 s was Tomcat reading all 723 jars in `WEB-INF/lib` (about 300,000 entries, 718 MB) for web fragments, servlet
annotations and `ServletContainerInitializer`s. Monolith declares its servlets, filters and listeners in `web.xml` and
keeps its own classes in `WEB-INF/classes`, so for almost every jar the scan finds nothing. [conf/jar-scan.properties](./conf/jar-scan.properties)
is appended to `catalina.properties` and tells Tomcat to skip every jar except 16 that need it: `log4j-jakarta-web` (the
only web fragment), the Jersey and RESTEasy families, `mcp-core` and `openam-federation-library`.

[tests/check_jar_scan.py](./tests/check_jar_scan.py) runs in the image build and fails it if Tomcat would skip a jar that
carries any of that metadata. When it fails after a dependency change, add the jar it names to `jarsToScan`. The check
looks for `web-fragment.xml`, `ServletContainerInitializer` service files, `@WebServlet`, `@WebFilter`, `@WebListener`,
`@HandlesTypes`, and the JAX-RS types Jersey's initializer inspects (`@Path`, `@Provider`, `@ApplicationPath`, subclasses of
`Application`). Skipped jars are also not searched for JSP tag libraries; the one JSP in the image uses none.

Checked after the change: 18 requests (health, configuration with two different cards, the admin, GitHub, Microsoft Graph,
SAML and public-home paths, a database write through `runPixel`, and an LLM call) returned the same status codes and
sizes as before, and the start-up log has the same set of warning and error messages. That compares behaviour, not the
registered servlets themselves.

An image pull is not part of those numbers. A node that does not have the 2.1 GB image adds its pull time: 50 s and 57 s
on two nodes in this deployment. The rest of a cold start is the 6 s to start the container, about 11 s of start-up
checks before Tomcat, 10 s of application start, and the load balancer's three 10 s health checks.

### Sessions across several containers

A login session normally lives in the memory of the one container that created
it. With a single container that is all you need and nothing below applies. With
several (three tasks behind a load balancer, say) a request that reaches a
container other than the one that holds the user's session is refused, even with
source-IP stickiness: a load balancer can move a user when a target is added,
replaced or marked unhealthy. `SESSION_STORE=jdbc` makes Monolith keep its sessions
in a table in PostgreSQL as well, so any container can pick a session up.

| Variable | Meaning |
| --- | --- |
| `SESSION_STORE` | `memory` (default; nothing changes) or `jdbc`. Anything else stops the start. |
| `SESSION_STORE_URL` | `jdbc:postgresql://host[:port]/database?sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory`. `sslmode=verify-full` is **required**, so the chain and host name are checked ([RDS.md](./RDS.md)). |
| `SESSION_STORE_USER`, `SESSION_STORE_PASSWORD` | Database credentials, supplied as secrets. Read from the environment only; they never appear on a command line or in the JVM options. |
| `SESSION_STORE_TLS_REQUIRED` | `true` (default). `false` is only for a local test database. |
| `SESSION_STORE_SYNC_SECONDS` | How often sessions are written to the store, 1-60, default 2. |
| `SESSION_STORE_POOL_SIZE` | Database connections per container, 1-100, default 10. |

At start the entrypoint validates these, writes a context descriptor for
Monolith only (the static `SemossWeb` keeps in-memory sessions) into a private
`/tmp/session-store` directory with mode 600, points Tomcat's `xmlBase` at it, and
runs `SessionStoreInit`, which creates the `tomcat_sessions` table if it is
missing. `/tmp` must therefore be writable (the compose profile's tmpfs is). A bad
setting, an unreachable database or a failed table check **stops the container**
rather than letting it run with sessions the others cannot see. The database
user needs `CREATE` on its schema for the first start; if an administrator creates
the table first (`SessionStoreInit.java` has the statement), only read and write
on it are needed.

**What it does.** A session is written to the table within `SESSION_STORE_SYNC_SECONDS`
of a login or a change; a container that receives a session id it does not hold
loads it from the table. Keep the load balancer's source-IP stickiness anyway, so a
user normally stays on one container and the table is the failover. A stopping
container leaves its sessions in the table (`saveOnRestart`), so a rolling
replacement does not log everyone out, and a starting container loads the sessions
that are there.

**Checked in a local lab** (two containers, one PostgreSQL 16, the `IL4-dev`
image with these files):

- the first start creates the table; a second container starting at the same time
  finds it
- a user logged in on one container was accepted by the other 1.0 to 1.7 seconds
  later with the 2-second default (5.6 seconds in the one run made with Tomcat's own
  10-second background interval); before that moment the other container refused
  the session
- stopping the container that held a session kept it in the table and the other
  container accepted it on its first request; with `saveOnRestart` off the stop
  deleted it and the request was refused, which is why it is on
- a replacement container started cleanly and with no session errors
- with PostgreSQL stopped, containers kept serving requests from memory and logged
  the connection errors, and recovered when it returned
- an unchanged idle session is not rewritten, so the table does not churn

**Not checked, and limits to know:**

- A real CAC login moving between ECS tasks or EKS pods, a load balancer, three
  containers under load. Run the acceptance steps in the deployment runbooks.
  **The EKS check was made on 2026-12-12 (EKS Auto Mode, Aurora PostgreSQL 18, two pods, `SESSION_STORE=jdbc`) and
  the lab result above was not reproduced.** A CAC session and its CSRF token, sent to the other pod, were refused
  with 403 and the other pod issued a new session cookie (immediately and after 20 seconds); after the pod that held
  the session was deleted, the same cookie and token gave 403 on its replacement. Neither pod logged an error, and the
  `tomcat_sessions` table existed. The cause was not found (the table was not inspected). Until it is, treat sessions as
  per-pod: keep source-IP stickiness, turn cross-zone load balancing on (see DEPLOY-EKS.md step 10), and expect one
  refused request after a pod is replaced.
- Only the login moves. What the old container held in memory for the user (open
  insights, Python/Node/Java worker processes) does not, so the user may have to
  reopen an insight.
- **A logout or expiry on one container does not remove a copy another container
  already loaded.** That copy ends on its own idle timeout (15 minutes). Treat this
  as a gap against session-termination requirements and decide it explicitly.
- The table holds each session's serialized user object, which includes the user's
  access tokens. Treat it as sensitive: encryption at rest, a database account
  only the application can use, TLS enforced (already required above), and
  retention that matches the session timeout (Tomcat deletes expired rows).
- Every request without a session cookie, including load balancer health checks,
  creates a small session (about 430 bytes) that is stored until it expires.
- Other multi-container behavior is separate: scheduled jobs, the project watcher
  and embedded per-project databases are not changed by this.

### Persistence, container rotation, and more than one container

For the step-by-step ECS (Fargate) and EKS deployment, including the rotation
test, see [DEPLOY-ECS.md](./DEPLOY-ECS.md) (exercised) and [DEPLOY-EKS.md](./DEPLOY-EKS.md)
(Auto Mode; exercised once on a test deployment, with the gaps listed in the document).

An app in SEMOSS is two halves, and it is visible only while both exist:

| Half | What it holds | Where it must live |
| --- | --- | --- |
| **Records** | users and their CAC registrations, app records, **permissions** (who owns and can see each app), model and database catalog | the system databases. Set `SEMOSS_REQUIRE_POSTGRES=true` so the container refuses to start rather than fall back to throwaway embedded H2 storage |
| **Files** | the app's code, its project definition (`project/<name>__<id>.smss`), engines, model definitions | the persistent `/opt/semosshome` volume |
| **Published portal** | what "Publish" writes, served from `/Monolith/public_home/<id>/` | the persistent `public_home` volume |

Losing either half makes the app disappear: files without a record are never
listed, and a record without files cannot be loaded. The CAC trust store, TLS
keystore and other configuration are deployment inputs mounted at
`/run/secrets`, so they are re-applied on every start and are not part of the
volume.

**Container refresh (replacement, redeploy, crash).** A new container finds the
same databases and volumes and the same apps. Three conditions keep it that way:
both volumes are persistent and outlive the container; the home volume is seeded
from the image **only when empty** (a populated volume is left alone, so an image
upgrade never overwrites a user's apps; take a backup before migrating); and the
volumes are writable by `10001:10001`. The same seed step must also be safe to
start twice at once, so take a lock (`mkdir` is atomic) and let the loser wait for
the winner's marker file.

**Shared object storage (S3) instead of a shared volume.** With
`SEMOSS_STORAGE_PROVIDER=AWS` (or `S3`), `S3_BUCKET` and `S3_REGION`, SEMOSS keeps
projects in the bucket and each container pulls what it needs. Two things start empty
on a fresh deployment and break the first use unless they are seeded; the entrypoint
does both, so there is nothing to run by hand.

- **Platform apps** (`/opt/semosshome/project/platform__*`). SEMOSS pulls an app's
  portal from the bucket with a *sync*, which deletes local files the bucket lacks,
  so against an empty bucket every platform app answers 404. `seed_platform_projects.py`
  uploads them to `semoss-project/<id>/...` and `semoss-project/<id>-smss/` before
  Tomcat starts. A hash of the image's platform files is kept at
  `semoss-seed/platform-projects.sha256`; when it matches, a start does nothing (about
  a second), and a new image re-uploads only the files that changed. A failure stops
  the container. `SEMOSS_SEED_PLATFORM_PROJECTS=false` turns it off and
  `SEMOSS_PROJECT_PREFIX` changes the key prefix (default `semoss-project`). The task
  or pod role needs `s3:ListBucket`, `s3:GetObject` and `s3:PutObject` on the bucket.
- **Engine tags** (`SEMOSS_ENGINE_TAGS`). The playground lists only models tagged
  `text-generation` (and the vector and database pickers only `embeddings`), and
  nothing creates those tags, so with none the playground fails to create a room.
  Set a JSON list, for example
  `[{"name":"Claude Sonnet 5-5","tags":["text-generation"]},{"name":"Titan Embed Text V2","tags":["embeddings"]}]`
  (`type` defaults to `MODEL`). A bad value stops the container. Once SEMOSS has
  registered the engines, a background step adds the tags to each engine that has **no**
  tag yet, using the system `CUSTOM_SECURITY_*` database settings; a tag an
  administrator changed or removed is not put back, and a name that matches two
  engines is skipped.

**More than one container.** Mount the *same* two volumes in every container, on
storage that several hosts can read and write at once (an NFS-class shared file
system, a `ReadWriteMany` volume), and keep all containers on the same databases.
Then a user, an app and its permissions created through one container are present
in all of them. Three behaviours to plan for:

- **Session affinity is required**, unless `SESSION_STORE=jdbc` is set (see
  "Sessions across several containers" above; keep stickiness even then, so the
  table is only the failover). By default a login session lives in the memory of the
  container that created it. Put source-IP stickiness on a TCP (TLS passthrough)
  listener, which CAC needs anyway because the card's certificate must reach Tomcat;
  or a cookie on a load balancer that terminates TLS. Without it a user is asked to
  log in again whenever the balancer switches containers.
- **An app added while several containers run is not noticed by the others until
  they restart or are asked to open it.** SEMOSS watches `project/` with a local
  file watcher, which does not see changes made by another host through a network
  file system. After importing an app, restart the other containers.
- **Exercised here:** two containers sharing both volumes and one database started
  cleanly, found an existing app, and showed no database lock errors. **Not
  exercised:** both containers using the *same* project's embedded insights
  database file (H2 allows one process per file) under load. Apps of type `CODE`,
  such as the chatbot, have no such file.

**Never import an app that already exists.** A second `UploadProjectApp` of an
existing app fails with "Project id already exists", and the failure path removes
the existing app's `.smss`, its database record **and its permission rows**, leaving
only a folder with no owner: the app vanishes from every container and no container
restart brings it back. To change an app, delete it in the UI first, then import.
To recover one that was damaged this way, put the `.smss` from the original export
back in `project/`, restart (startup re-registers the record, with no owner), then
grant the owner their permission again (permission `1` = owner in
`projectpermission`); a published portal may also need re-publishing.

**Back both halves up together** (the databases and both volumes) and test the
restore. A volume backup alone loses permissions; a database backup alone loses
the app's code.

**Test it before relying on it** (checklist D15): record the size and checksum of
an app's `.smss` and portal and its rows in `project` and `projectpermission`,
replace every container, and confirm all of it is unchanged and the new containers'
logs say the home volume was already seeded.

### Opt-in hardened development deployment

[compose.dev.yml](./compose.dev.yml) provides a separate `hardened-dev` profile.
It does not change the image or any running container. Java, providers, cipher
settings, and existing TLS requirements are unchanged. Authentication, existing
data, repository permissions, and outbound connectivity are also unchanged.

From this directory, with already-provisioned TLS and CA files:

```sh
export SEMOSS_IMAGE='ghcr.io/semoss/semoss-il4@sha256:060aa47f04e5f6c69c8fc6e6d020f0beae5e9ab0469df6f1ebc5eb3091ec73ae'
export SEMOSS_TLS_KEYSTORE='/absolute/path/server.bcfks'
export SEMOSS_TLS_PASSWORD='/absolute/path/server.password'
export SEMOSS_READINESS_CA='/absolute/path/approved-ca.pem'

docker compose -p semoss-hardened-dev -f compose.dev.yml \
  --profile hardened-dev config --quiet
docker compose -p semoss-hardened-dev -f compose.dev.yml \
  --profile hardened-dev up -d
```

Use an approved image digest; the example identifies the previously tested
development image, not an automatically updated tag. The host paths must exist;
missing files are not silently created. The configuration command validates
Compose structure, not file readability or certificate validity.
Bind mounts do **not** fix ownership or permissions: provision files readable
by container UID/GID `10001:10001`, restricting private-key/password access.
Port 8443 must be free; the profile will not replace an existing container
already using it. Use a distinct, unused Compose project name for a new instance.

The profile enforces the existing documented runtime restrictions: non-root,
read-only root, dropped capabilities, no new privileges, noexec/nosuid/nodev
temporary mounts, and memory/CPU/PID limits. A 60-second stop grace period
allows orderly shutdown. Docker's local logging driver bounds each container's
diagnostic logs to three 10 MB files (plus rotation/compression overhead).
Those logs are not centralized audit retention; existing logs are not migrated.

A new project-scoped home volume is seeded from the image. Subsequent launches
retain it; existing homes are not selected, migrated, overwritten, or deleted.
Do not use `down -v` for data you intend to keep. Keep these files available:
the readiness helper is bind-mounted read-only rather than baked into the image.

[readiness.py](./readiness.py) verifies CA trust and hostname, HTTP 200, and the
exact JSON boolean `startupComplete: true`. It rejects redirects, credentials
in URLs, malformed/oversized responses, and bounded-timeout failures without
logging response bodies. The default URL is
`https://localhost:8443/Monolith/health/ready`; its hostname must match the
certificate. If setting `SEMOSS_READINESS_URL`, use a certificate-matching
hostname that resolves to **this container**, not another deployment.
Health checks report status only: Compose does not restart an unhealthy
container automatically. This Python probe does not establish FIPS validation
or IL4 compliance, and does not weaken TLS verification.

Run its hermetic tests with
`python3 -m unittest discover -s tests -p 'test_readiness.py' -v`.
The helper and its tests are deliberately excluded from the image build
context; the full host-side test suite includes them.

`CATALINA_OPTS` can set reviewed heap limits. The entrypoint rejects global
`JAVA_TOOL_OPTIONS`, `JDK_JAVA_OPTIONS`, and `JAVA_OPTS` injection. Treat all
deployment-controlled JVM flags as trusted configuration.

### Read-only runtime configuration and drift audit

[audit_runtime.py](./audit_runtime.py) is a host-side, standard-library Python
3.9+ helper for Docker deployments. It only inspects an existing container and
an already-local expected image; it does not pull, start, stop, modify, or repair
anything. The caller needs Docker inspection access. Other orchestrators need
equivalent runtime-specific inspection rather than fabricated Docker metadata.

```sh
umask 077
python3 audit_runtime.py \
  --container semoss-hardened-dev-semoss-1 \
  --expected-image "$SEMOSS_IMAGE" \
  > /secure/evidence/runtime-current.json
```

Use a repository-qualified `@sha256:` image reference, not a tag. The audit
compares the container's actual image ID to the inspected expected image and
checks that image's repository digests; a matching configured tag is not enough.
The expected image must already be available to the Docker daemon.

The 17 named checks cover image identity, running/healthy state, numeric
non-root identity, no privileged mode, dropped capabilities, no new privileges,
read-only root, positive memory/CPU/PID limits, namespace isolation, device and
runtime-socket exposure, writable home, allowed writable mounts, hardened
temporary mounts, read-only TLS mounts, bounded local logs, and a health check.
The filesystem/logging checks target this template's reference layout and
Docker `local` logging pattern, not every valid production architecture.
Loopback/non-loopback publication counts are recorded, not treated as a
universal ingress policy. Resource sizes remain workload-specific.

Default output is **report-only**: inspect `checks` even when exit status is 0.
Use `--strict` to opt into exit 1 for a failed check or detected drift. Invalid
input, malformed inspection/baseline data, unavailable Docker resources, or
inspection failure returns 2 with a concise diagnostic, never a clean report.
Each Docker inspection has a 10-second timeout.

After reviewing a successful report and the deployment manifest, save that
report as the approved baseline in the site's controlled evidence repository.
Compare later without overwriting that baseline:

```sh
python3 audit_runtime.py \
  --container semoss-hardened-dev-semoss-1 \
  --expected-image "$SEMOSS_IMAGE" \
  --baseline /secure/evidence/runtime-approved.json --strict \
  > /secure/evidence/runtime-current.json
```

Reports contain `schema_version`, `scope`, `image_id`, named boolean `checks`,
a normalized `snapshot`, and `drift` with `compared`, `detected`, and changed
field names. Baselines must be valid versioned reports; they cannot waive the
built-in checks. Snapshots exclude environment values, host paths, secret
contents, raw health output, and publication addresses. Comparison covers
only this normalized subset, including observed health/running state; it will
not detect every manifest difference, changed mounted file content, credential
rotation, or application configuration change. Compare reviewed manifests and
appropriate content evidence separately. Keep reports controlled.

This metadata audit cannot prove effective kernel enforcement, actual file
permissions, certificate trust, readiness endpoint identity, FIPS validation,
or authorization. Test those separately using the deployment checklist.
It does not impose egress policy, schedule checks, or send alerts.

Run all host-side hermetic tests from this directory:

```sh
python3 -m unittest discover -s tests -p 'test_*.py' -v
```

The audit, readiness helper, and their tests remain excluded from the image
build context. Adding them does not change the built image or existing data.

### Isolated portable acceptance result

On 2026-10-01, the published image
`ghcr.io/semoss/semoss-il4@sha256:cad8db15ce6704e728f5a23a4a75b86a0b543aead097585000fdb9ab70358b1f`
was pulled by digest and tested with the opt-in Compose profile on Docker
Desktop, running `linux/amd64` on an Apple Silicon development host. Tests used
a new, disposable home and short-lived synthetic localhost TLS material, not
an existing deployment or organization-issued production credentials.

- All 76 host-side unit tests passed, including 19 audit tests. Audit
  executable-line coverage was 98.2%.
- All 17 live metadata checks passed. Unchanged-baseline and synthetic-drift
  comparisons verified report-only and strict exit behavior.
- Verified HTTPS UI and backend readiness passed; wrong hostname and untrusted
  certificate connections were rejected. The readiness helper's positive and
  wrong-hostname paths were exercised against the live instance.
- Effective UID/GID, zero capabilities, no-new-privileges, seccomp filtering,
  denied root writes, denied execution from temporary storage, temporary mount
  options, required writable paths, and restricted TLS file permissions passed.
  HTTP TRACE was rejected and the synthetic query canary was absent from logs.
- Existing Java/provider/JDBC checks, the Python worker/data-science checks,
  audio integration, and eight mocked Bedrock adapter tests passed under the
  hardened profile. These were not external-service or FIPS certification tests.
- A measured SIGTERM shutdown completed in about 6 seconds with Java exit 143
  (not forced SIGKILL/OOM), and restart became healthy in about 47 seconds.
  Synthetic data in the isolated home survived. Tomcat emitted application
  thread/ThreadLocal cleanup warnings; this was not a warning-free shutdown.
- Local Trivy 0.74.0 report generation and CycloneDX 1.7 conversion completed
  for the exact digest, with 1,366 SBOM components and vulnerability findings.
  Detailed reports remain outside source control. This was not a clean scan or
  production acceptance, and the GitHub artifact-upload path was not exercised.
  Conversion also reported some unrecognized license expressions.

Repeat acceptance on the actual host/orchestrator, ingress, IdP, and storage.
This local exercise does not complete site checklist items, test SSO/production
login, approve vulnerability dispositions, or resolve the FIPS evidence hold.

## Security audit logging

Separate from the engine-invocation `AUDIT_LOGS` table covered above, the
platform keeps one security audit trail, the `USER_AUDIT_EVENTS` table, written
by `UserAuditTrailUtils`. This image used to carry a second trail of its own
(`SECURITY_AUDIT_LOGS`, with its own appender and flags); that trail is gone,
and its role is covered by the platform's. It is off by default; enable it with
the `USER_TRACKING_ENABLED` DIHelper property. Rows land in the configured user
tracking database (`CUSTOM_USER_TRACKING_*`), not in the audit database that
holds `AUDIT_LOGS`/`SERVER_LOGS`.

### What is captured

- The platform records its own security events inside the application:
  permission and access-request changes, denied requests, usage limit changes,
  and the like. Each event has a fixed type (`AuditEventType`), category and
  severity.
- CAC/PIV logins that Monolith's `CACFilter`/`PIVFilter` report, and requests
  refused for having no certificate, reach the trail through
  `SemossLogUtils.logSecurityAuditEvent` (kept for Monolith's reflective call,
  see `CacAudit`). They are recorded as `LOGIN` and `LOGIN_FAILED` events with
  the login type `CAC`.
- A failed CAC/PIV login records no user id, because there is none to record.
- Ordinary reads and writes with no distinct security classification are not
  audited here; `SERVER_LOGS` carries every request's outcome for operational
  logging.

### Tamper-evident hash chain

Each row carries a SHA-256 hash of its own fields plus the previous row's hash,
in one chain for the whole cluster (the chain head is advanced under a row lock
in the same transaction as the insert). Altering, deleting, or reordering a row
breaks the chain from that point forward. The `AdminVerifyAuditTrail` reactor
checks the chain and reports where it breaks. This detects tampering after the
fact; it does not prevent a write.

### Retention

The platform's trail has no retention policy: rows are kept until a site
removes them. Any purge is a decision for the site, and a purge breaks the
chain at the cut unless it is planned for.

### SIEM forwarding

`log4j2.xml` includes a standards-based (RFC 5424 over TLS) `Syslog` appender
on the `SecurityAuditLogger`, so a site can point the stream at its own
SIEM/log collector without this project integrating a specific product. Every
event the trail records also writes one line there (type, category, severity,
status, actor and target; no free text). It carries the human-readable line plus
the RFC5424 envelope, not the full structured/hash-chained record, which stays
in `USER_AUDIT_EVENTS` as the system of record. Set
`SECURITY_AUDIT_SIEM_HOST`/`SECURITY_AUDIT_SIEM_PORT` to point it at a
collector. **It will not establish real TLS trust until you also add a nested
`<Ssl><TrustStore .../></Ssl>` (and `<KeyStore>` for mutual TLS) in
`log4j2.xml` pointed at your collector's actual certificate** - the default JVM
trust store is not appropriate for this per log4j2's own documentation, so it
is deliberately left unconfigured here rather than guessed at. With no listener
configured, log4j2 logs periodic connection warnings to its own internal status
logger; it does not fail application startup or block the trail.

## CAC/PIV authentication

Monolith's `CACFilter`/`PIVFilter` (DoD Common Access Card / PIV client-certificate
authentication) are active by default - this is a change from the general
Monolith template, where they ship commented out of `web.xml`. They are
positioned early in the filter chain (right after `StartUpSuccessFilter`, before
`NoUserExistsFilter`/`SessionCounterExceededFilter`/`MemoryCheckFilter`/
`ShareSessionFilter`/`TrustedTokenFilter`/`UserAccessKeyFilter`) so a CAC/PIV
identity is established before anything downstream that might care whether a
user is present - running them later, where the commented-out template left
them, would authenticate too late for a new user's first request.

### CAC/PIV is required by default

A request with no validated CAC/PIV client certificate never reaches the login
page. Three pieces make that so:

1. **`server.xml`'s `SSLHostConfig` requests a certificate**
   (`certificateVerification="want"`) and validates whatever the browser presents
   against the DoD PKI trust store a site mounts (below). It is set on the
   `SSLHostConfig`, not on the `<Connector>`: Tomcat 11 rejects a Connector-level
   `clientAuth`, and a server configured that way never asks for a card at all.
   It is deliberately `want`, not `true`: a connector that insists on the
   certificate ends the TLS handshake, and the browser then shows its own error
   page with no way to tell the user what to do. **Check the running server**
   with `docker/il4/check_card_request.sh <host>:8443`; it must list the DoD CAs.
2. **Monolith's `CACRequiredFilter`** (first in the chain after
   `StartUpSuccessFilter`; active when `cac.piv.required` is `true`, which
   `setenv.sh` sets from `CAC_PIV_REQUIRED`) turns a request with no validated
   certificate away. A browser navigation is redirected to `/Monolith/cacRequired/`,
   a static page that says a CAC is required, lists the steps (insert the card,
   close other windows, try again) and links back to the site. Any other request
   (an API call, an asset fetch) gets a `403` with a `CAC_REQUIRED` JSON body. Each
   denial sends `Cache-Control: no-store` and `Connection: close`, and is written
   to the security audit trail (`LOGIN_FAILURE`) at most once a minute per client.
   `/health*` and `/cacRequired*` stay reachable, and so do requests whose TCP
   peer is the container itself (the scheduler and local workers calling back
   in, which carry no card) - decided by the socket's peer address only, never by
   `X-Forwarded-For`, which a client can set.
3. **The entrypoint refuses to start without the trust store.** With
   `CAC_PIV_REQUIRED` unset or `true`, `/run/secrets/cac-truststore.bcfks` and
   `/run/secrets/cac-truststore.password` must be present, non-empty and
   readable. Without an explicit trust store the JVM's public-CA store would
   apply and any publicly issued client certificate would be accepted as a CAC.

Because the page is reached by redirect, the user's card prompt and the retry
come from the browser, not from SEMOSS. After the card is inserted, **Try again**
loads the site on a new connection. `server.xml` also sets
`sessionTimeout="30"` so the browser does not resume an earlier TLS session that
had no certificate; the browser may still cache its "no certificate" choice for
the host, which is why the page also says to close the browser and reopen it.
Exercise the retry path with a real card and the browsers you support before
relying on it - it has been tested here only with unit tests.

### Giving the connector its trust store

Build a BCFKS keystore of the DoD PKI root and intermediate CA certificates you
accept (obtain the bundle from DISA/DoD PKI and verify it before use), and mount
it with a password file:

```bash
# one entry per CA certificate in the DoD bundle (PEM files)
for ca in dod-roots/*.pem; do
  keytool -importcert -noprompt -alias "$(basename "$ca" .pem)" -file "$ca" \
    -keystore cac-truststore.bcfks -storetype BCFKS -storepass:file cac-truststore.password \
    -providername BCFIPS -providerclass org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider \
    -providerpath /path/to/bc-fips.jar
done
```

Mount `cac-truststore.bcfks` and `cac-truststore.password` read-only at
`/run/secrets/`, readable by UID/GID 10001, the same way as `server.bcfks`. The
truststore holds public CA certificates only, so the password guards integrity,
not secrecy; it is passed to Tomcat as a JVM property, so it may only contain
letters, digits and `. _ @ % + = : , / -` (the entrypoint checks this). Generate
one with `openssl rand -hex 24`.

Not covered here: certificate revocation checking (CRL/OCSP) on the presented
card. A site that needs it should enable `revocationEnabled`/a CRL on the
`SSLHostConfig` and give the container egress to the DoD OCSP responders.

### Turning it off

`CAC_PIV_REQUIRED=false` runs without the requirement - for local development,
or a site that authenticates users some other way. It must be set explicitly
(`compose.dev.yml` does, for the local stack only), and it re-opens the login
page to anyone who can reach the connector. `CAC_PIV_CLIENT_AUTH=true` together
with `CAC_PIV_REQUIRED=false` requests a certificate without requiring one:
`CACFilter`/`PIVFilter` authenticate a user who has a card, and everyone else
logs in as before.

### What happens once a certificate is presented

`CACFilter` expects a CAC certificate's CN to end in a period-separated DoD
ID (10+ digits) and pulls the email from the certificate's subject
alternative names; `PIVFilter` expects a UID (email) and CN (name) pair, or
falls back to subject alternative names for the email. Both set
`AuthProvider.CAC` - there is no separate `PIV` value in `AuthProvider`; PIV
is treated as the same "DoD PKI certificate" category as CAC, not a
copy-paste bug. `autoAdd=true` (both filters' default) means a certificate
that parses into a valid identity auto-provisions a security-db user the
first time it's seen - deliberate for a DoD PKI identity a site's own CA
already vouches for, but worth knowing before enabling against a trust store
broader than intended.

Both a successful parse and a presented-but-unparseable certificate are
written to the security audit trail (`LOGIN_SUCCESS`/`LOGIN_FAILURE`, see
"Security audit logging" above) via the same
`SemossLogUtils.logSecurityAuditEvent` path `UserResource.loginNative` uses.

### Behind an AWS Application Load Balancer (mutual TLS in verify mode)

A load balancer that ends TLS (an ALB, so that a WAF can sit in front) means Tomcat no longer
sees the card. The ALB checks the card instead, against a trust store of the DoD CAs, and passes the
leaf certificate to the task in the `X-Amzn-Mtls-Clientcert-Leaf` header (URL encoded PEM, with
`+ = /` left as they are). Monolith's `AlbClientCertFilter` turns that header back into the certificate
`CACRequiredFilter`, `CACFilter` and `PIVFilter` read, ahead of them in `web.xml`, so they work unchanged.

| Variable | Meaning |
|---|---|
| `ALB_MTLS_ENABLED` | `true` to honor the header; default `false`, which ignores it. Any other value stops the start. |
| `ALB_MTLS_TRUSTED_CIDRS` | Comma separated subnets the ALB's requests come from, such as `192.168.200.0/24`. Required with `ALB_MTLS_ENABLED=true`: the start is refused without it, or with anything but address characters. |

A header is only as trustworthy as whoever sent it, so the filter is strict:

- It honors the header only when the request's **TCP peer** is inside `ALB_MTLS_TRUSTED_CIDRS`. The peer is the socket's address, never `X-Forwarded-For`, which a client can set.
- **The tasks must accept connections only from the ALB's security group.** The address check is a second layer, not a substitute: a task that anyone can reach directly, from inside the allowed range, can be sent a forged header.
- A certificate that came over a direct TLS connection (no ALB) is never replaced.
- A header that is malformed, over 16 KB, or holds an expired or not yet valid certificate is ignored. The request then has no certificate and is refused further down, like any request without a card.

What is and is not checked where:

- **The ALB** checks the chain against its trust store (and revocation lists, if loaded). This filter does not validate a chain. Load the same DoD roots and ID CAs the Tomcat trust store has, and turn on "advertise trust store CA names" so a browser's certificate picker offers only cards the ALB will accept.
- **Revocation** is the ALB's, and an issuer with no list loaded gets no revocation check at all. The DoD CRLs measured on 2026-11-19 total about 3.1 million entries across 15 lists (about 151 MB as PEM; the three biggest are about 600,000 entries each). That is far over the default of 500,000 entries per trust store and needs a quota increase and a refresh job, because a list is only valid for about a week. Leave it out until that is set up, or check the card against the DoD OCSP responders in the application instead.
- **No card, no page.** In verify mode the ALB refuses a connection that has no acceptable certificate at the TLS stage, so a browser shows its own error and `/cacRequired/` is not reached; retrying prompts for the card again.
- The CAC trust store secret is still required at start (see above). Behind an ALB it is not used to validate clients.

Mapped from the environment by `conf/setenv.sh` to the `alb.mtls.enabled` and `alb.mtls.trusted.cidrs` system properties.

### Not in this pass

`CACReader.java`/`PIVReader.java` (fully dead, commented-out PKCS#11-smartcard
stub files) and a stray `opensc-pkcs11.dll` proof-of-concept were removed as
unused clutter, not revived - the live path here is server-side TLS client-cert
validation (Tomcat/the connector), not a client-side PKCS#11 smart-card reader
running in the browser or on the app server itself.

## Mobile code (Content-Security-Policy)

DoD mobile-code policy (SC-18, DoDI 8552.01) categorizes active content by
risk: Category 1 (signed/unsigned ActiveX, Windows Script Host - largely
prohibited), Category 2 (sandboxed signed code - allowed with controls), and
Category 3 (JavaScript, HTML5 running in a standard browser sandbox with no
ability to perform unmediated actions - generally permitted). SEMOSS's own
frontends are plain JavaScript/TypeScript (React, bundled via Vite) - squarely
Category 3, not the ActiveX/Java-applet-era content SC-18 was originally
written against.

The actual technical question isn't whether first-party JavaScript is
allowed (it is), but whether this platform could be made to load or serve
*unauthorized* mobile code. SEMOSS is an app-building platform - users
publish their own small apps (`project/platform__*`) that get served under
this origin, not just one fixed admin UI, so this is a real question, not a
formality. A survey of every shipped template's `index.html` found zero
external `<script src="...">` references anywhere; the only external
reference at all is a Google Fonts stylesheet in `platform__database-maker`.
User-customized published apps, built on these templates via the App Builder
workflow, are outside what any static survey can cover.

`ContentSecurityPolicyFilter` (`web.xml`, alongside `HeaderSecurityFilter` -
Tomcat's own `HttpHeaderSecurityFilter` does not support CSP) adds a
Content-Security-Policy header to every response: `script-src 'self'` and
`object-src 'none'` are the directives that matter for mobile code -
restricting executable content to this origin and blocking plugin-based
content (Flash, Java applets - Category 1/2) entirely. **It ships in
report-only mode** (`Content-Security-Policy-Report-Only` - logs violations
to the browser console, blocks nothing) because an enforcing policy that's
only been checked against shipped templates, not arbitrary user-published
apps, could break a real customer's published app in a way this repository
has no way to detect. A site enables enforcement by setting the filter's
`reportOnly` init-param to `false` in `web.xml`, after reviewing what the
report-only policy actually would have blocked in its own usage. There is no
report-collection endpoint here (violations only reach whoever has the
browser console open); wiring one up is a reasonable next step but is itself
a judgment call about where reports should go, not a fixed default.

Subresource Integrity (SRI) does not apply here: it protects externally-hosted
resources whose content you don't control, and this survey found none to
protect - if a site later adds a genuine CDN dependency, it should get an SRI
hash at that point, not a placeholder one now.

### Browser automation (Playwright) - inert by omission, not by control

The `dev`-line merge of 2026-10-21 brought in a Playwright-based browser
automation subsystem (`src/prerna/reactor/playwright/` -
`GeneratePlaywrightFieldActionsReactor`, `PlanNextPlaywrightActionReactor`,
`PlaywrightSessionUtility`, and related reactors). `PlaywrightBrowserProvider`
unconditionally lazy-launches a real headless Chromium process directly on the
host JVM the first time any of these reactors runs; there is no `_ENABLED`
flag, config property, or permission check anywhere in that package. An LLM
selects or generates the next browser action
(`PlanNextPlaywrightActionReactor`, `GeneratePlaywrightAutomationGoalReactor`),
which puts this in the same risk family as the Python-pixel-execution surface
discussed above - server-side code acting on model-directed instructions,
not a fixed, auditable script.

This is currently a non-issue only because of the pre-existing baseline
choice recorded above ("browser binaries... are not provisioned"):
`docker/il4/Dockerfile` has no Playwright/Chromium install step, unlike
`docker/Dockerfile.ubuntu22.04`/`ubuntu24.04`, which explicitly run
`install_Playwright_linux_dependencies.sh`. Launching the browser in the
actual IL4 image would fail today. **That protection is incidental, not a
control written for this feature** - it predates Playwright's addition to
SEMOSS and exists for an unrelated reason (R/JEP/browser binaries were never
needed by anything else this template provisions). Nothing stops a future,
unrelated Dockerfile change from installing Chromium for some other purpose
and silently reactivating this unreviewed code path.

**Reassess if**: Playwright, Chromium, or any browser-binary install step is
added to `docker/il4/Dockerfile` for any reason. At that point this needs an
actual decision - a feature flag defaulting to disabled, a permission/role
gate, and a DoDI 8552.01 categorization of LLM-directed browser actions
(Category 2 or 3 depending on what "sandboxed" means for a server-side
headless browser, not a browser-sandboxed script) - rather than continuing to
rely on the binary's absence.

### Node.js code execution (ExecuteNodeCode) - also inert by omission

The same pattern applies to a separate subsystem: `NodeUtils.java` resolves a
`NODE_HOME` environment variable (or RDF_Map property) to a real `node`
executable, and an agent tool handler (`PlatformAgentToolHandlers`,
`HarnessToolExecutor`, `PptxWorkflow`) can invoke arbitrary LLM-generated
JavaScript against a curated dependency set in `js/node_env/` - including a
self-healing `npm ci --omit=dev` if the installed tree doesn't match
`package-lock.json`. A related, separately-documented agent workflow
(`BuildAndPublishApp`, used by the App Builder's React app templates under
`project/platform__*`) depends on the same `node`/`npm`/`pnpm` toolchain to
bundle a cloned app's `client/` source via Vite. `docker/il4/Dockerfile` has
no Node.js install step anywhere (confirmed: zero matches for "node" in the
whole file), so `NODE_HOME` never resolves and both paths fail closed today -
the same incidental, not-written-as-a-control protection as Playwright's
missing Chromium, with the same fragility: any future, unrelated Dockerfile
change that installs Node.js for some other reason would silently reactivate
both LLM-directed JavaScript execution and the app-build pipeline.

Despite being currently unreachable, the dependency manifests this feature
would install from are kept patched rather than left vulnerable, since
reachability here depends entirely on an incidental Dockerfile omission, not
a deliberate control: `js/node_env/package-lock.json` and two copies of
`project/platform__react-template/.../pnpm-lock.yaml` (root workspace and its
nested `client/`) all pinned `undici` 7.29.1 (a transitive dependency of
`cheerio`), vulnerable to three HIGH AWS Inspector2 findings first appearing
in the 2026-10-24 rescan: CVE-2026-109841 (fetch() accepts a response whose
Subresource Integrity digest doesn't match, due to non-lowercase SRI
algorithm tokens being silently skipped), CVE-2026-109869 (a malicious
server can crash the Node process via a crafted five-plus-content-coding
response that closes the connection early), and CVE-2026-109924 (a
malicious Server-Sent Events peer can exhaust process memory via the
EventSource client, bypassing its own byte-based size limits). All three are
fixed in 7.30.1, a same-major-line patch release that `cheerio`'s own
`^7.19.0` range already permits; each lockfile was hand-edited (version plus
registry-verified integrity hash) and independently verified with a real
`npm ci`/`pnpm install --frozen-lockfile` in an isolated copy, confirming
`undici@7.30.1` resolves cleanly with no other package affected.

`cheerio` was later dropped from `js/node_env/package.json` altogether (the
same change dev made in #3484): nothing in the worker, the pptx skill or any
test requires it, and its selector chain (`cheerio-select` -> `css-select` 5
-> `css-what` 6.2.2) carried three medium Inspector2 findings on `css-what`
(CVE-2026-141399, CVE-2026-141400, CVE-2026-141401, fixed only in the
ESM-only `css-what` 8.1.0, which `css-select` 5 and `cheerio-select` 2 do not
declare support for). Removing it also drops its `parse5`, `undici`,
`htmlparser2` and `domutils` subtree, so the `parse5*` and `undici`
overrides that only served it were removed too; `image-size` stays pinned.
A structural diff of the regenerated lockfile showed only that 25-package
subtree removed, nothing added or changed, and `npm ci --omit=dev` plus a
`require()` of every remaining direct dependency passed.

`zod` was bumped from 3.25.76 to 4.6.7 in `js/node_env/package.json`/
`package-lock.json`, closing GHSA-mrhx-c7xc-m3w5 / CVE-2023-54404 (HIGH,
unbounded memory use validating oversized collections; fixed in 4.6.6). This
reverses an earlier decision to keep it as an accepted exception, which rested on
two premises that no longer hold. First, it was described as a transitive peer
dependency of `@modelcontextprotocol/sdk`/`zod-to-json-schema` in three
lockfiles; those came from the `shadcn` CLI, which has since been removed (see
below), leaving `js/node_env` as the only place `zod` appears - and there it is a
plain direct dependency with no dependents (confirmed by walking every package's
dependency/peer/optional maps in the lockfile), not imported by any SEMOSS-authored
code. Second, the cost was framed as a risky major migration, but nothing in this
repo consumes the 3.x API; `node_env` is a curated convenience environment for
agent-written scripts, and Node isn't installed in this image at all. The caveat
that 4.6.6 only protects schemas declaring an explicit `.max()`/`.length()`/
`.size()` bound still stands for any script that builds unbounded container
schemas over untrusted input, but that is now the script author's schema, not a
vulnerable pin shipped by default. Agent scripts written against the 3.x API
should import `zod/v3` (bundled in 4.x) rather than `zod`. Regenerated with
`npm install --package-lock-only` in a scratch copy; a structural diff of the
full lockfile showed only `zod` itself moved, and `npm ci --omit=dev` plus a
`require('zod')` smoke test passed.

`fast-uri` 3.1.8 is pinned via a `pnpm.overrides` entry (alongside
`@modelcontextprotocol/sdk`, `proxy-addr`, and others - the same
force-a-version-past-a-dependent's-declared-range mechanism as the Python
`overrides.in`/`overrides.lock` pair used throughout this project) in both
`project/platform__react-template/package.json` and its `client/` copy,
because `ajv@8.20.0` - the real, current latest ajv release - declares
`"fast-uri": "^3.0.1"` and has never been updated to accept 4.x. Bumped the
override to 4.2.3 anyway, closing all four findings first appearing in the
2026-10-24 rescan: CVE-2026-110180 (MEDIUM, a malformed host with ambiguous
delimiters or stripped control characters is silently rewritten rather than
rejected, letting host-based allow/deny policies be bypassed),
CVE-2026-110306 (MEDIUM, a percent-encoded scheme is decoded into a live
scheme before RFC 3986 validation, so a screened-then-decoded dangerous
scheme can slip through), CVE-2026-110095 and CVE-2026-110725 (both LOW,
relative-reference normalization bugs that can turn a document-relative
path root-relative, or let a bare colon reparse as an absolute URI with a
scheme). fast-uri's real GitHub release history shows the 3.x->4.0.0 bump
itself was version hygiene (migrating a TypeScript type-testing tool,
removing deprecated types, one bug fix - no runtime API changes), not a
breaking rewrite, and forcing the override through left every other
resolved package - `ajv` included - completely unchanged (confirmed via a
full lockfile diff). Verified beyond dependency resolution: wrote and ran a
functional smoke test that actually exercises `ajv`'s real runtime use of
`fast-uri` (schema compilation, `$ref` resolution, and `format: "uri"`
validation against both a valid and an invalid URI) against the upgraded
package in an isolated install, independently for the workspace root and
the standalone `client/` lockfile - not just confirming it resolves.

`body-parser` 2.3.0, a direct dependency of `express` (`^2.2.1`, already
permitting the fix) in the same lockfile pair, closes CVE-2026-111181
(HIGH, first appearing in the 2026-10-24 rescan): a single request with a
`Content-Encoding` such as gzip - one valid compressed frame followed by
trailing bytes - left the decompression stream without an error listener
after the body was read, so the trailing bytes hit the finished decoder and
the resulting error was re-thrown as an uncaught exception, crashing the
process with no route or application code involved (body parsing runs
before routing). Fixed in the very next patch release, 2.4.0 - a same-line
patch, not a major bump. Verified beyond dependency resolution: reproduced
the exact trigger (a real gzip frame plus trailing garbage bytes sent over
an actual HTTP request to a real `http.createServer` + `body-parser`
pipeline, with an `uncaughtException` handler that would fail the test
process if the crash still occurred) against the upgraded package in an
isolated install - the process survived and returned a handled 400 response
instead of crashing, independently for both the workspace root and the
standalone `client/` lockfile.

`vite` 8.2.2, a direct `client/package.json` dependency (`^8.2.2`, already
permitting the fix), closed six findings first appearing in the next
rescan: three in its bundled `launch-editor`/`launch-editor-middleware`
(CVE-2026-112942 HIGH, CVE-2026-112943 MEDIUM - attacker-controlled
filenames or environment-variable content reaching an editor-launch command
line or `cmd` argument) and three in Vite's own dev-server request handling
(CVE-2026-112945 LOW and CVE-2026-112946 MEDIUM - crafted module/proxy URLs
disclosing files outside `server.fs`; CVE-2026-112947 MEDIUM - a
`?vite-wasm-instance` request reading the first 4 bytes of any file on disk
without `server.fs` checks). All six are exclusively dev-server
functionality (opening a file in an editor from an error overlay click, or
handling live HTTP requests to `vite dev`) - this deployment never runs a
Vite dev server; `BuildAndPublishApp` (see the Node.js section above) only
ever invokes `vite build`, a one-shot compiler with no network-facing
request handling. Fixed anyway since the cost was negligible: 8.2.2 ->
8.3.3, a same-major-line patch already permitted by the declared range.
Bumped `client/package.json`'s own floor to match (`pnpm update vite@8.3.3`
also updates the lockfile's recorded specifier to `^8.3.3`, and leaving the
committed `package.json` at the old `^8.2.2` would desync the two, failing
any future `pnpm install --frozen-lockfile` - caught by rerunning the
verification with `--frozen-lockfile` specifically, not just `pnpm install`
or `pnpm update`'s own non-strict install). Verified beyond dependency
resolution: ran the project's actual `tsc -b && vite build` command against
the upgraded package in an isolated install and confirmed it produces the
same `portals/` output (index.html, fonts, CSS, JS bundle) - independently
for the workspace root and the standalone `client/` lockfile, in both this
repo and its sibling.

`@modelcontextprotocol/sdk` 1.31.0, pinned via the same `pnpm.overrides`
mechanism as `fast-uri` (the actual dependent is `shadcn@4.21.0`'s own MCP
integration, not SEMOSS's own code), closed four findings first appearing
in the next rescan, all server-side HTTP-transport bugs: CVE-2026-111767
(HIGH, the experimental tasks feature didn't scope a task to the session
that created it, letting clients sharing one `InMemoryTaskStore` list/read/
cancel each other's tasks), GHSA-rvq5-wwqv-78pq (MEDIUM, bearer-token
verification didn't check the token's audience, so a token issued for a
different service sharing the same authorization server was accepted),
GHSA-46jr-4wx8-v453 (HIGH, no limit on array/object elements validated per
request, letting one request within the default 4 MiB size limit exhaust
server memory), and GHSA-6prh-2h8m-c8cw (MEDIUM, HTTP client transports and
OAuth requests followed redirects to any origin, leaking custom headers,
the session ID, and on a 307/308 the request body - including OAuth
refresh tokens - cross-origin). Fixed in the very next release, 1.32.0,
with an unchanged `zod` peer range (`^3.25 || ^4.0`, still satisfied by our
pinned 3.25.76). Verified the same way as `fast-uri`: a full lockfile diff
confirmed only the SDK itself and one of its own transitive deps (`qs`,
a patch-level bump) moved, then ran the project's actual `tsc -b && vite
build` against the upgraded package in an isolated install with
`--frozen-lockfile` passing cleanly - independently for the workspace root
and the standalone `client/` lockfile.

`ip-address` 10.7.1, pinned via the same `pnpm.overrides` mechanism as
`fast-uri`, closed CVE-2026-111997 (MEDIUM, first appearing in the next
rescan): many `%` characters in input reaching the `Address6` constructor
trigger quadratic-complexity parsing, a CPU-exhaustion DoS. Fixed in the
very next patch, 10.7.4.

`hono` 4.13.7 closed CVE-2026-111757 (MEDIUM, first appearing in the next
rescan): `serveStatic` decodes a routed request path a second time before
its filesystem lookup, so a malformed percent-encoded path can survive
upstream routing middleware's protection for a static prefix and only
become the protected path on the later decode, disclosing a file upstream
middleware was meant to block (no traversal outside the configured static
root). Fixed in 4.13.11. Unlike the other findings in this lockfile pair,
`hono` had no existing direct declaration or override anywhere to anchor a
version bump to - `pnpm update hono@4.13.11` silently no-ops against a pure
transitive dependency with nothing to target, confirmed by checking the
actually-resolved version stayed at 4.13.7 after running it. Added a new
`pnpm.overrides` entry instead, the same mechanism already used for
`fast-uri`/`ip-address`/`@modelcontextprotocol/sdk`.

Both verified the same way as the other overrides above: a full lockfile
diff confirmed only the target package (plus, for `hono`, its directly
peer-linked `@hono/node-server`'s resolved key label) moved, `pnpm install
--frozen-lockfile` passed cleanly, and the project's actual `tsc -b && vite
build` command still produces the same `portals/` output - independently
for the workspace root and the standalone `client/` lockfile.

This accounts for all eight packages with findings first appearing in the
2026-10-24 rescan across these lockfiles: `undici`, `fast-uri`,
`body-parser`, `vite`, `@modelcontextprotocol/sdk`, `ip-address`, `hono`, and
(initially left as an exception, fixed in a later round - see above) `zod`.

**Reassess if**: Node.js, npm, or pnpm is added to `docker/il4/Dockerfile`
for any reason - at that point this needs the same actual decision as
Playwright above (feature flag, permission/role gate, DoDI 8552.01
categorization of LLM-directed code execution), not continued reliance on
the toolchain's absence.

`shadcn` 4.21.0 was removed from `client/package.json` entirely rather than
patched, closing GHSA-gcqx-w48m-w2h4 (MEDIUM, one of the findings carried in
the 2026-11-03 image scan): a prototype-pollution bug in its pinned
`deepmerge` 4.3.1's `mergeObject()`, which doesn't validate keys before
writing them onto the target object's prototype. Unlike every other fix in
this section, there's no newer version to pin to - `deepmerge` 4.3.1
(2023-03-16) is the last version npm has ever published, and GitHub's own
advisory lists `fixedInVersion: NotAvailable`. Searching the full dependency
graph in both lockfiles (not just the direct package list) confirmed `shadcn`
is the only package depending on `deepmerge` at all, so there was no override
target to force a different resolution onto - the whole CLI package had to go.

The template's only runtime use of `shadcn` (as opposed to `@shadcn/react`,
the actual UI component library, which stays and does not depend on
`deepmerge`) was `src/index.css` importing its bundled `tailwind.css` base
theme (Radix-state custom variants and `@theme` design tokens) - not the CLI
itself, which no committed script ever invoked. Vendored that one file as
`src/shadcn-tailwind.css` (copied verbatim from the pinned `shadcn@4.21.0`,
with provenance noted at the top of the file) and repointed the import at the
local copy. Removing `shadcn` also dropped its own vulnerable MCP-integration
transitive tree wholesale - the `@modelcontextprotocol/sdk`, `ip-address`,
`fast-uri`, and `hono` `pnpm.overrides` entries documented above existed only
to patch that tree and are now dead weight, left in place since an unmatched
override is a harmless no-op, not a correctness risk. Future component
scaffolding should run the CLI ad hoc (`pnpm dlx shadcn@latest add ...`)
instead of reinstalling it as a dependency.

Verified beyond dependency resolution: confirmed `deepmerge` and `shadcn` are
gone from both lockfiles entirely (not just re-pinned), and the project's
actual `tsc -b && vite build` command ran clean and produced the same shape
of `portals/` output - independently for the workspace root and the
standalone `client/` lockfile.

## FIPS boundaries

### Alternative-provider feasibility (2026-10-01)

No provider migration has been applied to this image or the publishing workflow.
Two alternatives were investigated separately from the working deployment:

| Candidate | Evidence | Disposition |
| --- | --- | --- |
| Red Hat OpenJDK 25 / NSS on RHEL 9 | The validated NSS module build is `3.90.0-4408e3bb8a34af3a`, supplied in `nss-softokn` and `nss-softokn-freebl` `3.90.0-6.el9_2`. The current public UBI9/OpenJDK25 image inspected contains NSS `3.124.0-5.el9_6`, not this validated baseline. Red Hat Java25 support starts at RHEL9.7; the validated RPMs are from the RHEL9.2 EUS stream. | Paused: no supported public package/runtime combination was established. Do not blindly downgrade NSS or assume the newest package is validated. |
| ACCP-FIPS / AWS-LC | Maven Central's published `2.5.0` Linux x86-64 artifact was checksum-verified and reports AWS-LC-FIPS `3.0.0` at runtime. Isolated Java25 compatibility checks passed, but required PBKDF2 operations fell back to SunJCE. | Evaluation only: neither complete cryptographic routing nor exact certificate coverage was established. Do not promote it as a compliant replacement. |

The inspected Red Hat base was
`registry.access.redhat.com/ubi9/openjdk-25@sha256:68f712c440bccc81af8a1935dda4beff4fbed6466f4037f6d1437c0f455328bc`.
Its existence does not establish NSS certificate applicability. Exact validated
RPMs were absent from the current public UBI repositories checked; Red Hat
documents subscription access for superseded packages. A historical public image
containing the exact binaries was not verified. Acquisition and support for the
combined Java/module/container/host environment remain unresolved.

Compatibility constraints discovered during this investigation:

- Trino JDBC 476 contains base class files at version 66 and needs Java 22+.
  A Java21 downgrade would break that connector without a reviewed driver change.
- The current Python3.14 donor uses RHEL10 RPMs. A RHEL9 migration needs a new
  Python/dependency build; public RHEL9 Python3.12 packages were located but not
  integrated or tested with the full dependency set.
- CAC certificate parsing and GitHub App private-key parsing reference Bouncy
  Castle APIs. Removing all BC libraries would break those features. Replacing
  the registered cryptographic provider is distinct from removing parsing APIs.

The isolated ACCP probe used the existing published Java25/UBI10 image, not a new
SEMOSS release. The public artifact was
`software.amazon.cryptools:AmazonCorrettoCryptoProvider-FIPS:2.5.0:linux-x86_64`,
SHA-256 `55f20ce012de076137c35bb6d505ac87334e8315b4c762289bf1a225a4da3796`.
It demonstrated:

- Non-experimental FIPS-build reporting and passing provider self-tests.
- Default random, SHA-256, AES key generation, and AES-GCM routing to ACCP.
- PKCS12 in-memory key handling and hostname-verified SunJSSE TLS1.2/TLS1.3
  loopback handshakes.
- Native loading from a fixed read-only mount with non-root execution, dropped
  capabilities, read-only root, and noexec temporary storage.
- Explicit rejection when the native library was missing.
- **Missing ACCP PBKDF2WithHmacSHA256/SHA512 implementations** in this release;
  default calls selected SunJCE. A first-priority provider is not a complete
  approved-cryptography enforcement policy.

BC certificate-encoding APIs were used for the synthetic in-memory certificate;
BCFIPS/BCJSSE providers were not registered in the probe. This was not a full
Tomcat, JDBC, login/SSO, Python, or approved-service validation test.

The ACCP main-branch documentation describes `2.6.0` using AWS-LC-FIPS `3.1.0`,
but that release was not available from Maven Central when checked. The static
`3.1.0` module's validation record must not be attributed to the tested
`3.0.0` binary without separate evidence. Its listed operating environment is
Amazon Linux 2023 on specified hardware, not UBI10. Any applicable
user-affirmation portability route requires a documented, accepted assessment;
a local compatibility pass does not supply it. Python cryptography remains a
separate assessment regardless of Java provider.

Before another candidate is promoted, resolve exact module/build/certificate
mapping, approved-service routing (including PBKDF2 and keystores), operating
environment applicability, and the deployment's cryptographic boundary. Preserve
the current image while those gates remain unresolved.

Sources:

- [Red Hat compliance matrix](https://access.redhat.com/compliance/fips)
  and [validated-package advisory](https://access.redhat.com/errata/RHSA-2024:0791).
- [Red Hat OpenJDK support matrix](https://access.redhat.com/articles/1299013)
  and [UBI content availability](https://access.redhat.com/support/policy/updates/ubi).
- [Published ACCP-FIPS versions](https://repo.maven.apache.org/maven2/software/amazon/cryptools/AmazonCorrettoCryptoProvider-FIPS/maven-metadata.xml)
  and [ACCP 2.5.0 documentation](https://github.com/corretto/amazon-corretto-crypto-provider/blob/2.5.0/README.md).

Current certificate numbers and validation records for each candidate module
live in the SSP/Controls package, not here.

### Current BC-based image

The startup and build check exercises BC self-tests and approved-only mode,
provider ordering, secure random, SHA-256, AES-256-GCM, PBKDF2, BCFKS trust loading,
and default BCJSSE key/trust managers and TLS context.

BC native acceleration is explicitly disabled using its supported pure-Java
selector so no native BC library must be loaded from executable temporary
storage. Tomcat session randomness uses `BCFIPS/DEFAULT`. BCJSSE-compatible
algorithm restrictions disallow SHA-1 signatures and weak keys rather than
silently relying on unsupported JDK constraint syntax.

**This does not certify the whole application or make the host FIPS-enabled.**
Python's OpenSSL and cryptography packages do not route through Java's BCFIPS
provider. The Python donor's catalog status and a successful Python smoke test
do not establish FIPS operation for Python TLS, cryptography, or AI libraries.
Only the cryptographic module itself carries a validation boundary. `SUN`
remains registered for JVM functionality and can still supply algorithms
outside BCFIPS; pure-Java algorithms and explicitly selected providers need
separate analysis. Java 25 + this OS/module combination must be checked
against the module's applicable security policy and your authorization
requirements - the module version reviewed for this template lists Java
8/11/17/21 test environments, not Java 25. Do not infer Java 25 validation
from a successful runtime test. Current certificate status for this module
lives in the SSP/Controls package.

FIPS-mode PBKDF2 has password/key-strength constraints (commonly at least 112 bits
of password input). Test real database authentication, stored encrypted data,
SSO, and enabled connectors; a provider swap can expose compatibility issues.

## Validation and release notes

```sh
python3 -m unittest discover -s tests -v
sh -n entrypoint.sh conf/setenv.sh python-dependencies/install.sh
docker run --rm --platform linux/amd64 --network none \
  --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --tmpfs /tmp:rw,noexec,nosuid,nodev --workdir /tmp \
  --entrypoint /bin/sh semoss:5.4.0-ubi10-python314-bcfips -c \
  'python /opt/python-check/validate.py &&
   python /opt/python-check/python_check.py &&
   python /opt/python-check/check_audio.py'
```

Verified after Python integration on `linux/amd64`:

- Runtime OS reports RHEL/UBI 10.3 with glibc 2.39.
- Full image build and non-root Java 25/FIPS crypto probe passed.
- HTTPS UI returned 200; `/Monolith/health/ready` returned
  `{"startupComplete":true,"status":"READY"}`.
- Session creation returned 200 and Secure/HttpOnly/SameSite=Lax cookies.
- Missing TLS secrets and global JVM-option injection were rejected.
- All 260 installed Python distributions exactly matched the lock, without extra
  distributions; the venv was non-writable by runtime UID 10001.
- All 29 dependency checks, the actual packaged SEMOSS worker calculation, and
  audio pipeline construction/event checks passed with networking disabled,
  a read-only root, no capabilities, and a noexec temporary filesystem.
- 32 isolated assembly/HTTP/Python unit tests passed. Standard-library trace
  measured executable-line coverage of 99.1% for assembly, 98.3% for the functional
  HTTP client, 100% for the audio patch, and 98.8% for the worker checker.
  Eight additional Bedrock tests passed with 92.2% checker coverage.
  These measurements are not branch coverage.
- Both webapps deployed and backend readiness passed. ESAPI logged filesystem
  lookup fallbacks, then loaded its properties successfully from the classpath;
  its existing missing logging-property warnings remain visible.

No production SSO, user login, external connector, or application workload has
been certified by these smoke tests. The config API on a fresh home redirects
to initial-admin setup, as expected.

The latest local JDBC-overlay image is
`sha256:e1d25218b3a0e87415d05b7501378374e6b7f55ef22f072afedf3a45af59a4ed`
(local image index, not a published registry reference). The existing
localhost-only test deployment was recreated from it with its home/TLS volumes
and administrator intact. CA-verified readiness, native login/CSRF, and a real
Python/pandas calculation returning `12` passed after replacement.
The default scripting language is now Python and native registration is disabled.
Its disposable localhost certificate is for testing only; replace it before its
seven-day validity expires. The default Docker bridge is not egress isolation.

The Docker build runs unit tests, verifies payload hashes, scans BC class
duplication, compiles the crypto probe, and runs it as UID 10001 on UBI. It also
verifies the Python dependency graph and runs the worker/audio integration checks.
Runtime smoke testing must additionally cover HTTPS, backend readiness, initial
admin setup/login, session cookies, and each connector you intend to enable.
An untested feature is not implied to work by a passing crypto check.

Initial template: pinned SEMOSS 5.4.0 with an explicit BC FIPS overlay and
documented Snowflake/Python/notification exclusions; no SEMOSS source changes.

UBI 10.2 migration: changed only the final OS base, image title, and deployment
documentation. Maven/JDK, SEMOSS, Tomcat, FIPS artifact pins, and feature flags
remain unchanged.

Base refresh 2026-11-16: UBI 10.2 -> 10.3 (Iron Bank `10.3` digest `b6d1084f...`), Maven 3.9.16 and Python v3.14 (now 3.14.10, itself built on UBI 10.3) re-resolved to newer digests, to clear base-image OS findings. No other changes.

JDK security update 2026-11-19 (CVE-2026-114938, "Java4Shell", the HotSpot AVX-512 Base64 decoder): the Maven/JDK base moved from Iron Bank `3.9.16` (Corretto 25.0.4.1, built 2026-08-18, vulnerable) to `3.10.0` (digest `b0956466...`, Corretto 25.0.5.1, JDK dated 2026-11-17, the first Iron Bank JDK 25 with the fix). Maven moved 3.9.16 -> 3.10.0 with it. No other changes.

Python integration: added the digest-pinned Iron Bank Python runtime (3.14.7 initially; 3.14.10 after the 2026-11-16 base refresh),
complete hash-locked CPU dependencies, documented compatibility updates, and
the separately approved SEMOSS audio event patch. Python is enabled; R,
notifications, and the excluded Snowflake connector remain unchanged.

Functional/JDBC integration: corrected absolute HTTPS redirects and the default
scripting language, preserved noexec protection with immutable SQLite JNI loading,
and added the approved SHA-pinned MariaDB/SQL Server driver replacements.
Startup checks exercise the actual drivers' strict TLS property parsing under
BCJSSE. The live Bedrock adapter check and offline safety tests are reproducible;
production database endpoints, secrets-backend registration and live connector
acceptance tests remain deployment prerequisites.

GitHub build preparation: added an IL4-dev CodeBuild
workflow with Iron Bank authentication, restricted offline image checks, and
GHCR publication of the exact tested candidate. Added an upload allowlist;
runner/environment prerequisites and the first successful GitHub run must be
verified before using the image. No production deployment or authorization
is implied. The owner approved existing repository credentials and no
environment approval gate for the initial test build.
Development refresh: resolve fresh digests for the same three Iron Bank version
tags on every run, use uncached builds, and record the inputs in image labels.
A weekly default-branch workflow checks out `IL4-dev`; its scheduling becomes
active only after the corresponding workflow PR is merged into `dev`.
The resolver and its mocked unit tests are also copied into the assembly stage;
they are not copied into the runtime image. The Docker context explicitly
re-excludes directory contents before allowing individual files, so opening a
parent directory does not accidentally include caches or unlisted files.

Additive development safeguards: optional hardened Compose profile,
CA-verified readiness, bounded local container logs, and opt-in post-publication
SBOM/vulnerability reports. Defaults, existing deployments and data, FIPS
configuration, authentication, and network access are unchanged.

Local PostgreSQL validation: added a private-network TLS/SCRAM fixture and the
`LocalPostgresTLS` connector without changing the application image. The local
runtime now mounts a read-only truststore containing the disposable PostgreSQL
test CA. PostgreSQL has no published host port. Normal and metadata-driven
SEMOSS queries passed with a read-only account; the optional `SMSS_DATEDIFF`
auto-creation attempt was denied and remains a documented limitation.
