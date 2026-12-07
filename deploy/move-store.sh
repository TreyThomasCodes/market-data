#!/usr/bin/env bash
# Move the store's data directory to the installed service's, once (README: Phase 4, installing). Run as root after
# deploy/install.sh, with the service stopped and nothing else using the store:
#
#   sudo deploy/move-store.sh [from]      # from: default <checkout>/data/lake
#
# DuckLake's catalog records the data directory as one absolute path, and every file under it as relative to it
# (checked 2026-12-07). So the move is a rename on the same disk plus that one catalog row; checked on a scratch
# catalog the same day. An attach that names another path is refused, so nothing can write to the old place after.
#
# Settings (environment): TO (default /opt/market-data/data/lake), CATALOG_CONTAINER (md-catalog), CATALOG_USER
# (market_data), CATALOG_DB (md_catalog).
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FROM="$(realpath -m "${1:-$REPO/data/lake}")"
TO="$(realpath -m "${TO:-/opt/market-data/data/lake}")"
CONTAINER="${CATALOG_CONTAINER:-md-catalog}"
PSQL=(docker exec -i "$CONTAINER" psql -X -q -t -A -v ON_ERROR_STOP=1 -U "${CATALOG_USER:-market_data}"
      -d "${CATALOG_DB:-md_catalog}")

die() { echo "move-store: $*" >&2; exit 1; }

[[ $EUID -eq 0 ]] || die "run as root"
getent passwd market-data >/dev/null || die "no market-data user: run deploy/install.sh first"
[[ -d "$FROM" ]] || die "$FROM isn't a directory"
[[ ! -e "$TO" || -z "$(ls -A "$TO")" ]] || die "$TO exists and isn't empty"
systemctl is-active --quiet market-data && die "the service is running: sudo systemctl stop market-data"

# Nothing may have the store open: a process holding a file in it, or working inside it.
uses() {
    local p=$1 f
    [[ "$(readlink "$p/cwd" 2>/dev/null)" == "$FROM"* ]] && return 0
    for f in "$p"/fd/*; do [[ "$(readlink "$f" 2>/dev/null)" == "$FROM"/* ]] && return 0; done
    return 1
}
users=$(for p in /proc/[0-9]*; do
    if uses "$p"; then echo "${p#/proc/} $(tr '\0' ' ' < "$p/cmdline" | cut -c1-80)"; fi
done)
[[ -z "$users" ]] || die "processes are using $FROM:"$'\n'"$users"

stored="$("${PSQL[@]}" -c "SELECT value FROM ducklake_metadata WHERE key = 'data_path'")"
[[ "$stored" == "$FROM/" ]] || die "the catalog's data path is '$stored', not '$FROM/'"
for t in ducklake_schema ducklake_table ducklake_data_file ducklake_delete_file ducklake_files_scheduled_for_deletion; do
    n="$("${PSQL[@]}" -c "SELECT count(*) FILTER (WHERE NOT path_is_relative) FROM $t")"
    [[ "$n" == "0" ]] || die "$t has $n absolute path(s); moving would orphan them"
done

[[ "$(stat -c %d "$FROM")" == "$(stat -c %d "$(dirname "$TO")")" ]] \
    || die "$FROM and $(dirname "$TO") are on different filesystems; this script only renames"

echo "moving $FROM -> $TO ($(du -sh "$FROM" | cut -f1))"
install -d -o market-data -g market-data -m 750 "$(dirname "$TO")"
mv -T "$FROM" "$TO"
chown -R market-data:market-data "$TO"
chmod -R u=rwX,g=rX,o= "$TO"
if ! "${PSQL[@]}" -c "UPDATE ducklake_metadata SET value = '$TO/' WHERE key = 'data_path'" ; then
    echo "catalog update failed; to undo: mv -T '$TO' '$FROM' && chown -R $(stat -c %U:%G "$REPO") '$FROM'" >&2
    exit 1
fi
echo "catalog data path: $("${PSQL[@]}" -c "SELECT value FROM ducklake_metadata WHERE key = 'data_path'")"
echo "done. Start the service when nothing else needs the production login: sudo systemctl enable --now market-data"
