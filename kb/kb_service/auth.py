import base64
import binascii
import json
import re
from collections.abc import Callable, Mapping, Sequence
from contextvars import ContextVar, Token
from dataclasses import dataclass, field

import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key
from psycopg import sql

ISSUER = "capgate"
AUDIENCE_KB = "svc:kb"
DELEGATION_METADATA_KEY = "x-delegation"

AUTH_MODE_SINGLE_USER = "single_user"
AUTH_MODE_API_KEY = "api_key"

ACL_UNRESTRICTED = "unrestricted"
ACL_EXPLICIT = "explicit"
ACL_DENY_ALL = "deny_all"
VALID_ACL_MODES = frozenset((ACL_UNRESTRICTED, ACL_EXPLICIT, ACL_DENY_ALL))

_PEM_BLOCK_RE = re.compile(
    r"^-----BEGIN [A-Z0-9 ]+-----\r?\n[\sA-Za-z0-9+/=]+\r?\n-----END [A-Z0-9 ]+-----$"
)
_STD_B64_RE = re.compile(r"^[A-Za-z0-9+/]+={0,2}$")
_URL_B64_RE = re.compile(r"^[A-Za-z0-9_-]+={0,2}$")


class InvalidDelegationToken(Exception):
    """Raised when an EdDSA delegation token fails verification or schema checks."""


@dataclass(frozen=True)
class ReadRule:
    prefix: str | None = None
    tags: tuple[str, ...] = ()


@dataclass(frozen=True)
class ReadACL:
    mode: str
    rules: tuple[ReadRule, ...] = ()


@dataclass(frozen=True)
class WriteACL:
    mode: str
    prefixes: tuple[str, ...] = ()


@dataclass(frozen=True)
class ACL:
    read: ReadACL
    write: WriteACL


@dataclass(frozen=True)
class AuthContext:
    project_id: str
    consumer_id: str
    acl: ACL
    raw_token: str | None = field(default=None, repr=False)
    request_id: str = ""
    trace_id: str = ""
    caps: tuple[str, ...] = ()
    consumer_version: int = 0
    plan_version: int = 0

    @property
    def is_delegated(self) -> bool:
        return self.raw_token is not None


SINGLE_USER_AUTH = AuthContext(
    project_id="default",
    consumer_id="me",
    acl=ACL(
        read=ReadACL(mode=ACL_UNRESTRICTED),
        write=WriteACL(mode=ACL_UNRESTRICTED),
    ),
    raw_token=None,
)

_CURRENT_AUTH: ContextVar[AuthContext] = ContextVar(
    "kb_current_auth", default=SINGLE_USER_AUTH
)


def current_auth() -> AuthContext:
    return _CURRENT_AUTH.get()


def set_current_auth(auth: AuthContext) -> Token[AuthContext]:
    return _CURRENT_AUTH.set(auth)


def reset_current_auth(token: Token[AuthContext]) -> None:
    _CURRENT_AUTH.reset(token)


def _decode_base64_key(raw: str) -> bytes:
    if len(raw) % 4 == 1:
        raise ValueError("invalid Ed25519 public key encoding")
    if _STD_B64_RE.match(raw):
        padded = raw + ("=" * (-len(raw) % 4))
        try:
            return base64.b64decode(padded, validate=True)
        except (ValueError, binascii.Error) as error:
            raise ValueError("invalid Ed25519 public key encoding") from error
    if _URL_B64_RE.match(raw):
        padded = raw + ("=" * (-len(raw) % 4))
        try:
            return base64.urlsafe_b64decode(padded)
        except (ValueError, binascii.Error) as error:
            raise ValueError("invalid Ed25519 public key encoding") from error
    raise ValueError("invalid Ed25519 public key encoding")


def parse_public_key(raw: str) -> Ed25519PublicKey:
    """Parse an Ed25519 public key from PKIX PEM or base64 32-byte encoding.

    Errors never include key material.
    """
    if not isinstance(raw, str):
        raise TypeError("Ed25519 public key must be a string")
    trimmed = raw.strip()
    if not trimmed:
        raise ValueError("empty Ed25519 public key")
    if trimmed.startswith("-----BEGIN "):
        if "\n" not in trimmed and "\\n" in trimmed:
            trimmed = trimmed.replace("\\n", "\n")
        if trimmed.count("-----BEGIN ") != 1 or not _PEM_BLOCK_RE.match(trimmed):
            raise ValueError("invalid PEM Ed25519 public key")
        try:
            key = load_pem_public_key(trimmed.encode("ascii"))
        except (ValueError, UnicodeEncodeError) as error:
            raise ValueError("invalid PKIX Ed25519 public key") from error
        if not isinstance(key, Ed25519PublicKey):
            raise ValueError("public key must be Ed25519")
        return key
    decoded = _decode_base64_key(trimmed)
    if len(decoded) != 32:
        raise ValueError("invalid Ed25519 public key length")
    try:
        return Ed25519PublicKey.from_public_bytes(decoded)
    except ValueError as error:
        raise ValueError("invalid Ed25519 public key") from error


def parse_public_key_map(raw: str) -> dict[str, Ed25519PublicKey]:
    """Parse a JSON object mapping kid -> Ed25519 public key (PEM or base64)."""
    if not isinstance(raw, str):
        raise TypeError(
            "expected a JSON object mapping kid to Ed25519 public key"
        )
    try:
        decoded = json.loads(raw)
    except ValueError as error:
        raise ValueError(
            "expected a JSON object mapping kid to Ed25519 public key"
        ) from error
    if not isinstance(decoded, dict):
        raise TypeError(
            "expected a JSON object mapping kid to Ed25519 public key"
        )
    keys: dict[str, Ed25519PublicKey] = {}
    for kid, raw_key in decoded.items():
        if not isinstance(kid, str) or not kid or kid.strip() != kid:
            raise ValueError(
                "delegation key ID must be non-empty without surrounding whitespace"
            )
        try:
            keys[kid] = parse_public_key(raw_key)
        except (TypeError, ValueError) as error:
            raise ValueError(f"kid {kid!r}: {error}") from error
    return keys


def parse_acl(raw: object) -> ACL:
    if not isinstance(raw, dict):
        raise InvalidDelegationToken("invalid delegation token")
    read_raw = raw.get("read")
    write_raw = raw.get("write")
    if not isinstance(read_raw, dict) or not isinstance(write_raw, dict):
        raise InvalidDelegationToken("invalid delegation token")

    read_mode = read_raw.get("mode")
    if not isinstance(read_mode, str) or read_mode not in VALID_ACL_MODES:
        raise InvalidDelegationToken("invalid delegation token")
    rules_raw = read_raw.get("rules")
    if read_mode in (ACL_UNRESTRICTED, ACL_DENY_ALL):
        if rules_raw is not None and rules_raw != []:
            raise InvalidDelegationToken("invalid delegation token")
        read_acl = ReadACL(mode=read_mode)
    else:
        if not isinstance(rules_raw, list) or not rules_raw:
            raise InvalidDelegationToken("invalid delegation token")
        rules: list[ReadRule] = []
        for item in rules_raw:
            if not isinstance(item, dict):
                raise InvalidDelegationToken("invalid delegation token")
            prefix = item.get("prefix")
            if prefix is not None:
                if not isinstance(prefix, str) or "\0" in prefix:
                    raise InvalidDelegationToken("invalid delegation token")
                if prefix == "":
                    prefix = None
            tags_raw = item.get("tags")
            if tags_raw is None:
                tags: tuple[str, ...] = ()
            else:
                if not isinstance(tags_raw, list):
                    raise InvalidDelegationToken("invalid delegation token")
                parsed_tags: list[str] = []
                for tag in tags_raw:
                    if not isinstance(tag, str) or not tag.strip() or "\0" in tag:
                        raise InvalidDelegationToken("invalid delegation token")
                    parsed_tags.append(tag)
                tags = tuple(parsed_tags)
            if prefix is None and not tags:
                raise InvalidDelegationToken("invalid delegation token")
            rules.append(ReadRule(prefix=prefix, tags=tags))
        read_acl = ReadACL(mode=ACL_EXPLICIT, rules=tuple(rules))

    write_mode = write_raw.get("mode")
    if not isinstance(write_mode, str) or write_mode not in VALID_ACL_MODES:
        raise InvalidDelegationToken("invalid delegation token")
    prefixes_raw = write_raw.get("prefixes")
    if write_mode in (ACL_UNRESTRICTED, ACL_DENY_ALL):
        if prefixes_raw is not None and prefixes_raw != []:
            raise InvalidDelegationToken("invalid delegation token")
        write_acl = WriteACL(mode=write_mode)
    else:
        if not isinstance(prefixes_raw, list) or not prefixes_raw:
            raise InvalidDelegationToken("invalid delegation token")
        prefixes: list[str] = []
        for prefix in prefixes_raw:
            if not isinstance(prefix, str) or not prefix or "\0" in prefix:
                raise InvalidDelegationToken("invalid delegation token")
            prefixes.append(prefix)
        write_acl = WriteACL(mode=ACL_EXPLICIT, prefixes=tuple(prefixes))

    return ACL(read=read_acl, write=write_acl)


def _is_strict_int(value: object) -> bool:
    return type(value) is int


class DelegationVerifier:
    """Strictly verifies Gateway-issued single-hop EdDSA delegation JWTs."""

    def __init__(
        self,
        public_keys: Mapping[str, Ed25519PublicKey],
        *,
        now: Callable[[], float] | None = None,
    ):
        if not public_keys:
            raise ValueError("at least one Ed25519 public key is required")
        keys: dict[str, Ed25519PublicKey] = {}
        for kid, key in public_keys.items():
            if not isinstance(kid, str) or not kid or kid.strip() != kid:
                raise ValueError(
                    "delegation key ID must be non-empty without surrounding whitespace"
                )
            if not isinstance(key, Ed25519PublicKey):
                raise TypeError(f"kid {kid!r}: public key must be Ed25519")
            keys[kid] = key
        self._keys = keys
        self._now = now

    def verify(self, raw: str) -> AuthContext:
        if not isinstance(raw, str) or not raw or raw != raw.strip():
            raise InvalidDelegationToken("invalid delegation token")
        try:
            header = jwt.get_unverified_header(raw)
        except jwt.InvalidTokenError as error:
            raise InvalidDelegationToken("invalid delegation token") from error

        if header.get("alg") != "EdDSA" or header.get("typ") != "JWT":
            raise InvalidDelegationToken("invalid delegation token")
        kid = header.get("kid")
        if not isinstance(kid, str) or not kid:
            raise InvalidDelegationToken("invalid delegation token")
        public_key = self._keys.get(kid)
        if public_key is None:
            raise InvalidDelegationToken("invalid delegation token")

        verify_exp = self._now is None
        try:
            payload = jwt.decode(
                raw,
                key=public_key,
                algorithms=["EdDSA"],
                options={
                    "require": [
                        "exp",
                        "iss",
                        "aud",
                        "sub",
                        "pid",
                        "rid",
                        "acl",
                        "caps",
                        "perm_ver",
                    ],
                    "verify_signature": True,
                    "verify_exp": verify_exp,
                    "verify_nbf": verify_exp,
                    "verify_iss": False,
                    "verify_aud": False,
                },
            )
        except jwt.InvalidTokenError as error:
            raise InvalidDelegationToken("invalid delegation token") from error

        exp = payload.get("exp")
        if type(exp) not in (int, float):
            raise InvalidDelegationToken("invalid delegation token")
        if self._now is not None and exp <= self._now():
            raise InvalidDelegationToken("invalid delegation token")

        if payload.get("iss") != ISSUER:
            raise InvalidDelegationToken("invalid delegation token")
        aud = payload.get("aud")
        if type(aud) is not str or aud != AUDIENCE_KB:
            raise InvalidDelegationToken("invalid delegation token")

        sub = payload.get("sub")
        pid = payload.get("pid")
        rid = payload.get("rid")
        if (
            type(sub) is not str
            or not sub
            or "\0" in sub
            or type(pid) is not str
            or not pid
            or "\0" in pid
            or type(rid) is not str
            or not rid
            or "\0" in rid
        ):
            raise InvalidDelegationToken("invalid delegation token")

        tid = payload.get("tid", "")
        if type(tid) is not str or "\0" in tid:
            raise InvalidDelegationToken("invalid delegation token")

        perm_ver = payload.get("perm_ver")
        if not isinstance(perm_ver, dict):
            raise InvalidDelegationToken("invalid delegation token")
        consumer_ver = perm_ver.get("consumer")
        plan_ver = perm_ver.get("plan")
        if (
            not _is_strict_int(consumer_ver)
            or consumer_ver <= 0
            or not _is_strict_int(plan_ver)
            or plan_ver <= 0
        ):
            raise InvalidDelegationToken("invalid delegation token")

        caps_raw = payload.get("caps")
        if not isinstance(caps_raw, list) or any(
            type(cap) is not str or "\0" in cap for cap in caps_raw
        ):
            raise InvalidDelegationToken("invalid delegation token")

        acl = parse_acl(payload.get("acl"))
        return AuthContext(
            project_id=pid,
            consumer_id=sub,
            acl=acl,
            raw_token=raw,
            request_id=rid,
            trace_id=tid,
            caps=tuple(caps_raw),
            consumer_version=consumer_ver,
            plan_version=plan_ver,
        )


def path_matches_prefix(path: str, prefix: str) -> bool:
    if not prefix:
        return True
    if prefix.endswith("/"):
        return path.startswith(prefix)
    return path == prefix


def can_read_document(acl: ReadACL, path: str, tags: Sequence[str]) -> bool:
    if acl.mode == ACL_UNRESTRICTED:
        return True
    if acl.mode == ACL_DENY_ALL:
        return False
    if acl.mode != ACL_EXPLICIT or not acl.rules:
        return False
    doc_tags = set(tags)
    for rule in acl.rules:
        if rule.prefix is not None and not path_matches_prefix(path, rule.prefix):
            continue
        if rule.tags and not (doc_tags & set(rule.tags)):
            continue
        return True
    return False


def can_write_path(acl: WriteACL, path: str) -> bool:
    if acl.mode == ACL_UNRESTRICTED:
        return True
    if acl.mode == ACL_DENY_ALL:
        return False
    if acl.mode != ACL_EXPLICIT or not acl.prefixes:
        return False
    return any(path_matches_prefix(path, prefix) for prefix in acl.prefixes)


def read_acl_sql(
    acl: ReadACL, alias: str = "d"
) -> tuple[sql.Composed, dict[str, object]]:
    """Build a parameterized SQL boolean expression for three-state read ACL."""
    if acl.mode == ACL_UNRESTRICTED:
        return sql.Composed([sql.SQL("TRUE")]), {}
    if acl.mode != ACL_EXPLICIT or not acl.rules:
        return sql.Composed([sql.SQL("FALSE")]), {}

    table = sql.Identifier(alias)
    rule_clauses: list[sql.Composed] = []
    params: dict[str, object] = {}
    for index, rule in enumerate(acl.rules):
        parts: list[sql.Composed] = []
        if rule.prefix is not None:
            key = f"_acl_p_{index}"
            if rule.prefix.endswith("/"):
                parts.append(
                    sql.SQL("starts_with({table}.path, {param})").format(
                        table=table, param=sql.Placeholder(key)
                    )
                )
            else:
                parts.append(
                    sql.SQL("{table}.path = {param}").format(
                        table=table, param=sql.Placeholder(key)
                    )
                )
            params[key] = rule.prefix
        if rule.tags:
            key = f"_acl_t_{index}"
            parts.append(
                sql.SQL("{table}.tags && {param}::text[]").format(
                    table=table, param=sql.Placeholder(key)
                )
            )
            params[key] = list(rule.tags)
        if not parts:
            continue
        rule_clauses.append(
            sql.SQL("({})").format(sql.SQL(" AND ").join(parts))
        )
    if not rule_clauses:
        return sql.Composed([sql.SQL("FALSE")]), {}
    return sql.SQL("({})").format(sql.SQL(" OR ").join(rule_clauses)), params
