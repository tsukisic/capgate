#!/usr/bin/env sh
# Generate local multi-tenant development secrets for CapGate and KB.
# Usage: eval "$(sh scripts/dev-env.sh)"  or  sh scripts/dev-env.sh > deploy/.env
set -eu

python3 - <<'PY'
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
