#!/bin/sh
set -eu

# Buf collects the built-in Python generator's output directory. Emit the
# grpcio-tools service bindings into that directory in the same invocation.
for argument in "$@"; do
    case "$argument" in
        --python_out=*) set -- "$@" "--grpc_python_out=${argument#--python_out=}" ;;
    esac
done
exec uv run --project kb --locked python -m grpc_tools.protoc "$@"
