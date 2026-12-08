#!/usr/bin/env sh
# Generate local multi-tenant development secrets for CapGate and KB.
# Usage: set -a && eval "$(sh scripts/dev-env.sh)" && set +a   or   sh scripts/dev-env.sh > deploy/.env
set -eu

run_python() {
	if python3 -c 'import cryptography' >/dev/null 2>&1; then
		python3 -
	elif command -v uv >/dev/null 2>&1; then
		uv run --project kb --locked python -
	else
		echo "scripts/dev-env.sh requires python3 with cryptography or uv (kb project)" >&2
		exit 1
	fi
}

run_python <<'PY'
import base64, json, secrets
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives import serialization

priv = Ed25519PrivateKey.generate()
priv_b64 = base64.b64encode(
    priv.private_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PrivateFormat.Raw,
        encryption_algorithm=serialization.NoEncryption(),
    )
    + priv.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
).decode("ascii")
pub_b64 = base64.b64encode(
    priv.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
).decode("ascii")

print(f"CAPGATE_ADMIN_TOKEN=dev-admin-{secrets.token_hex(12)}")
print(f"KB_SERVICE_TOKEN=dev-kb-{secrets.token_hex(12)}")
print(f"CAPGATE_DELEGATION_PRIVATE_KEY={priv_b64}")
print(f"KB_DELEGATION_PUBLIC_KEYS='{json.dumps({'k1': pub_b64})}'")
PY
