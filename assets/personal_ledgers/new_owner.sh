#!/bin/sh
# new_owner.sh DIRECTORY csv_camt|ofx: a private place for the ledger of one owner.
set -eu
[ $# -eq 2 ] && [ -f "$(dirname "$0")/$2/asset.template.toml" ] || { echo "usage: $0 DIRECTORY csv_camt|ofx" >&2; exit 2; }
template=$(dirname "$0")/$2
umask 077
mkdir "$1"  # it must be new: nobody writes into the ledger of somebody else
mkdir "$1/ledger"
cp "$template/asset.template.toml" "$1/ledger/asset.toml"
cp "$template/transform.sql" "$1/ledger/transform.sql"
echo "Put the statement beside $1/ledger/asset.toml, then:"
echo "metron --assets $1 --root $1/lakehouse build"
