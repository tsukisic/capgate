#!/bin/sh
set -eu

generated=$(mktemp -d)
trap 'rm -rf "$generated"' EXIT
buf generate proto --template proto/buf.gen.yaml --output "$generated"
diff -ru internal/gen "$generated/internal/gen"
diff -ru -x __pycache__ kb/generated "$generated/kb/generated"
