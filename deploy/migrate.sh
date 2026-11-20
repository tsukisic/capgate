#!/bin/sh
set -eu

: "${GW_DATABASE_URL:?set GW_DATABASE_URL}" "${KB_DATABASE_URL:?set KB_DATABASE_URL}"
GOOSE_DBSTRING="$GW_DATABASE_URL" goose -dir migrations -table public.goose_version_gw postgres up
GOOSE_DBSTRING="$KB_DATABASE_URL" goose -dir kb/migrations -table public.goose_version_kb postgres up || {
    status=$?
    echo 'Knowledge base migration failed. For a 0.3.0 volume, see the 0.3.0 to 0.4.0 upgrade steps in README.md.' >&2
    exit "$status"
}
