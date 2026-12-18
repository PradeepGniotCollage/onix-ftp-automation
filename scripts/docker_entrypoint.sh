#!/bin/sh
set -eu

STORAGE_ROOT="${ONIX_STORAGE_ROOT:-/app/storage}"
for sub in downloads extracted archive logs; do
    dir="$STORAGE_ROOT/$sub"
    if ! mkdir -p "$dir" 2>/dev/null; then
        echo "ERROR: Cannot create storage directory '$dir' as uid=$(id -u) ($(id -un))." >&2
        echo "If using a bind mount (e.g. ./storage:/app/storage), run: chown -R 10001:10001 ./storage" >&2
        echo "Or use the default named Docker volume (app_storage) in docker-compose.yml." >&2
        exit 2
    fi
    probe="$dir/.perm_check.$$"
    if ! ( : > "$probe" ) 2>/dev/null; then
        echo "ERROR: Storage directory '$dir' is not writable by uid=$(id -u) ($(id -un))." >&2
        echo "If using a bind mount (e.g. ./storage:/app/storage), run: chown -R 10001:10001 ./storage" >&2
        echo "Or use the default named Docker volume (app_storage) in docker-compose.yml." >&2
        exit 2
    fi
    rm -f "$probe"
done

exec "$@"
