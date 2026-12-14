#!/usr/bin/env bash
# Prove a built sandbox image is usable: the worker tree matches the given py/, the venv
# python imports the worker, git is present and the image runs as uid 10001 and can write the
# directories a sandbox writes.
#
#   docker/sandbox-smoke-test.sh <image> [py-dir]      # py-dir defaults to the repo's py/
set -euo pipefail

IMAGE="${1:?usage: sandbox-smoke-test.sh <image> [py-dir]}"
PY_DIR="${2:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/py}"

# same exclusions as Dockerfile.sandbox.dockerignore
py_sha() {
  find . -type f -name '*.py' -not -path '*/__pycache__/*' -not -path './.pytest_cache/*' \
    -not -path './.continue/*' -not -path '*.egg-info/*' -not -path './testing/*' \
    -not -path './install_config/.venv/*' -print0 \
    | sort -z | xargs -0 sha256sum | sha256sum | cut -d' ' -f1
}

EXPECT="$(cd "$PY_DIR" && py_sha)"

docker run --rm --entrypoint bash -e EXPECT="$EXPECT" "$IMAGE" -ec "
  $(declare -f py_sha)
  cd /opt/semosshome/py
  test -f gaas_tcp_socket_server.py || { echo 'worker missing at /opt/semosshome/py' >&2; exit 1; }
  GOT=\$(py_sha)
  [ \"\$GOT\" = \"\$EXPECT\" ] || { echo \"py tree in image (\$GOT) differs from $PY_DIR (\$EXPECT)\" >&2; exit 1; }
  P=/usr/lib/python/semossvenv/bin/python3
  [ -x \"\$P\" ] || { echo \"no venv python at \$P\" >&2; exit 1; }
  # the sandbox policy's egress rules name this path (OPENSHELL_PYTHON_BINARY's default)
  [ \"\$(readlink -f \$P)\" = /usr/lib/python/cpython/bin/python3.14 ] \\
    || { echo \"interpreter is \$(readlink -f \$P), not /usr/lib/python/cpython/bin/python3.14\" >&2; exit 1; }
  # same launch shape as OpenShellTransport: explicit interpreter, bare PATH
  env -i PATH=/usr/local/bin:/usr/bin:/bin \"\$P\" -c 'import sys, pandas, numpy, jsonpickle, gaas_tcp_server_handler, gaas_change_watcher; print(sys.version)'
  git --version
  # the Kubernetes driver forces 10001; the Docker driver runs the image's USER, which matches
  [ \"\$(id -u)\" = 10001 ] || { echo 'image does not run as uid 10001' >&2; exit 1; }
  for d in /opt/semosshome /opt/semosshome/insight /opt/semosshome/project /opt/semosshome/room /opt/semosshome/user /opt/semosshome/InsightCache /opt/grants-rw /opt/grants-ro /Users /home; do
    f=\"\$d/.smoke-\$\$\"
    touch \"\$f\" 2>/dev/null || { echo \"uid 10001 cannot write \$d\" >&2; exit 1; }
    rm -f \"\$f\"
  done
  if touch /opt/semosshome/py/.smoke-\$\$ 2>/dev/null; then
    rm -f /opt/semosshome/py/.smoke-\$\$
    echo 'uid 10001 can write /opt/semosshome/py (must be read-only)' >&2
    exit 1
  fi
  # root's and sticky, so uid 10001 cannot move py/ aside and put its own there. Checked by mode:
  # in a plain container the overlay filesystem refuses that rename for its own reasons
  [ \"\$(stat -c '%u %a' /opt/semosshome)\" = '0 1775' ] \\
    || { echo '/opt/semosshome must be root-owned with mode 1775' >&2; exit 1; }
  [ -w /opt/semosshome/insight/log.txt ] || { echo 'worker log is not writable' >&2; exit 1; }
"
echo "smoke test passed for $IMAGE"
