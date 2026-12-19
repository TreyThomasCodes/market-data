#!/usr/bin/env bash
# Install or update the market-data service from this checkout's HEAD (README: Deployment). Run as root:
#
#   sudo deploy/install.sh
#
# uv is found on root's PATH (e.g. /usr/local/bin, which sudo keeps). If it's only under a home directory, pass it:
# sudo UV="$(command -v uv)" deploy/install.sh
#
# What it does (each step safe to repeat):
#   1. A system user and group `market-data`, no login shell, home /opt/market-data.
#   2. /opt/market-data/python: a uv-managed Python 3.13 (not one under a person's home, which the service user can't
#      read).
#   3. /opt/market-data/releases/<commit>/venv: the dependencies exactly as uv.lock pins them, then the service built
#      from HEAD (`git archive`, so uncommitted edits are never installed). /opt/market-data/venv points at the new
#      release; the last 3 are kept for rolling back (point the link back and restart).
#   4. /opt/market-data/duckdb-extensions: ducklake, postgres and icu installed now, read-only, so the service never
#      downloads one.
#   5. /etc/market-data/env, only if it doesn't exist: the catalog settings and ThetaData key from SRC_ENV (default
#      this checkout's .env; nothing else is copied), plus the service's paths and addresses. Mode 600, owned by
#      market-data. Never printed.
#   6. The systemd unit, installed and reloaded. Not enabled or started: do that when nothing else needs the
#      production login (README: Phase 4, installing).
#   7. ufw, when active: port PORT allowed from the LAN subnet only.
#
# The store itself moves once, with deploy/move-store.sh.
#
# Settings (environment): UV (path to uv; default: uv on PATH), LAN_IF (default: the interface of the default route), PORT
# (8780), SRC_ENV.
set -euo pipefail

ROOT=/opt/market-data
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${PORT:-8780}"
SRC_ENV="${SRC_ENV:-$REPO/.env}"
KEEP=3

die() { echo "install: $*" >&2; exit 1; }
step() { echo "== $*"; }

[[ $EUID -eq 0 ]] || die "run as root (sudo deploy/install.sh)"
UV="${UV:-$(command -v uv || true)}"
[[ -n "$UV" && -x "$UV" ]] || die "uv not found on root's PATH; install it system-wide or pass it: sudo UV=\"\$(command -v uv)\" $0"
git() { command git -c safe.directory="$REPO" -C "$REPO" "$@"; }

LAN_IF="${LAN_IF:-$(ip -4 route show default | awk '{print $5; exit}')}"
LAN_CIDR="$(ip -4 -o addr show dev "$LAN_IF" scope global | awk '{print $4; exit}')"
[[ -n "$LAN_CIDR" ]] || die "no IPv4 address on $LAN_IF (set LAN_IF)"
LAN_ADDR="${LAN_CIDR%/*}"

COMMIT="$(git rev-parse HEAD)"
SHORT="${COMMIT:0:12}"
if [[ -n "$(git status --porcelain --untracked-files=no)" ]]; then
    echo "note: the checkout has uncommitted changes; installing HEAD ($SHORT) without them"
fi

step "1. user market-data"
if ! getent passwd market-data >/dev/null; then
    useradd --system --user-group --home-dir "$ROOT" --no-create-home --shell /usr/sbin/nologin market-data
fi
install -d -o root -g root -m 755 "$ROOT" "$ROOT/releases"
install -d -o market-data -g market-data -m 750 "$ROOT/data"

step "2. Python 3.13 under $ROOT/python"
export UV_PYTHON_INSTALL_DIR="$ROOT/python" UV_PYTHON_PREFERENCE=only-managed UV_NO_CONFIG=1
"$UV" python install 3.13 --quiet

step "3. release $SHORT from HEAD"
REL="$ROOT/releases/$SHORT"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
mkdir "$TMP/src"
git archive HEAD | tar -x -C "$TMP/src"
if [[ ! -x "$REL/venv/bin/market-data" ]]; then
    rm -rf "$REL"
    "$UV" export --project "$TMP/src" --frozen --no-dev --no-emit-project --quiet -o "$TMP/requirements.txt"
    "$UV" build --wheel --quiet -o "$TMP/dist" "$TMP/src"
    "$UV" venv --quiet --python 3.13 "$REL/venv"
    "$UV" pip install --quiet --python "$REL/venv/bin/python" --compile-bytecode -r "$TMP/requirements.txt"
    "$UV" pip install --quiet --python "$REL/venv/bin/python" --compile-bytecode --no-deps "$TMP"/dist/*.whl
    printf '%s\n%s\n' "$COMMIT" "$(date -u +%FT%TZ)" > "$REL/COMMIT"
fi
ln -sfn "$REL/venv" "$ROOT/venv.new" && mv -T "$ROOT/venv.new" "$ROOT/venv"
# Keep the newest $KEEP releases, never the one in use.
find "$ROOT/releases" -mindepth 1 -maxdepth 1 -type d -printf '%T@ %p\n' | sort -rn | tail -n +$((KEEP + 1)) |
    while read -r _ old; do [[ "$old" == "$REL" ]] || rm -rf "$old"; done

step "4. DuckDB extensions"
EXT="$ROOT/duckdb-extensions"
install -d -o root -g root -m 755 "$EXT"
"$ROOT/venv/bin/python" - "$EXT" <<'PY'
import sys, duckdb
con = duckdb.connect(config={"extension_directory": sys.argv[1]})
for e in ("ducklake", "postgres", "icu"):
    con.execute(f"INSTALL {e}")
    con.execute(f"LOAD {e}")
print("   ", ", ".join(r[0] for r in con.execute(
    "SELECT extension_name FROM duckdb_extensions() WHERE installed ORDER BY 1").fetchall()))
PY
chmod -R a+rX,go-w "$EXT"

step "5. /etc/market-data/env"
install -d -o root -g market-data -m 750 /etc/market-data
if [[ -e /etc/market-data/env ]]; then
    echo "   exists; left as it is"
else
    [[ -r "$SRC_ENV" ]] || die "can't read $SRC_ENV (set SRC_ENV)"
    umask 077
    {
        echo "# market-data service settings, written by deploy/install.sh from $(basename "$SRC_ENV") on $(date -u +%F)."
        sed -E 's/^export +//' "$SRC_ENV" | grep -E '^(MD_CATALOG_[A-Z_]+|MD_DUCKDB_MEMORY_LIMIT|THETADATA_API_KEY)=' || true
        echo "MD_DATA_DIR=$ROOT/data"
        echo "MD_HOST=127.0.0.1,$LAN_ADDR"
        echo "MD_PORT=$PORT"
        echo "MD_DUCKDB_EXTENSION_DIR=$EXT"
    } > "$TMP/env"
    grep -q '^MD_CATALOG_PASSWORD=' "$TMP/env" || die "$SRC_ENV has no MD_CATALOG_PASSWORD"
    install -o market-data -g market-data -m 600 "$TMP/env" /etc/market-data/env
    echo "   written ($(grep -c '=' "$TMP/env") settings; listening on 127.0.0.1 and $LAN_ADDR:$PORT)"
fi

step "6. systemd unit"
install -o root -g root -m 644 "$REPO/deploy/market-data.service" /etc/systemd/system/market-data.service
systemctl daemon-reload
echo "   installed; $(systemctl is-enabled market-data 2>/dev/null || true), $(systemctl is-active market-data 2>/dev/null || true)"

step "7. firewall"
if command -v ufw >/dev/null && ufw status | grep -q "^Status: active"; then
    NET="$(python3 -c "import ipaddress,sys; print(ipaddress.ip_interface(sys.argv[1]).network)" "$LAN_CIDR")"
    ufw allow from "$NET" to any port "$PORT" proto tcp comment market-data >/dev/null
    echo "   ufw: $PORT/tcp allowed from $NET"
else
    echo "   ufw not active; nothing changed"
fi

echo
echo "Installed $SHORT. If the store hasn't moved yet: sudo deploy/move-store.sh"
echo "Then, when nothing else needs the production login: sudo systemctl enable --now market-data"
echo "After an update: sudo systemctl restart market-data"
