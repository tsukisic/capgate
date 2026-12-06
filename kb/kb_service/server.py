import asyncio
from hmac import compare_digest

import grpc
import psycopg
from grpc_health.v1 import health_pb2, health_pb2_grpc
from knowledge.v1 import knowledge_pb2, knowledge_pb2_grpc

from .auth import (
    AUTH_MODE_API_KEY,
    DELEGATION_METADATA_KEY,
    SINGLE_USER_AUTH,
    AuthContext,
    DelegationVerifier,
    InvalidDelegationToken,
    reset_current_auth,
    set_current_auth,
)
from .config import Settings, authorization
from .documents import Knowledge

SERVICE_NAME = knowledge_pb2.DESCRIPTOR.services_by_name["Knowledge"].full_name
HEALTH_SERVICE_PREFIX = (
    f"/{health_pb2.DESCRIPTOR.services_by_name['Health'].full_name}/"
)


_RPC_HANDLER_SPECS = {
    (False, False): ("unary_unary", grpc.unary_unary_rpc_method_handler),
    (True, False): ("stream_unary", grpc.stream_unary_rpc_method_handler),
    (False, True): ("unary_stream", grpc.unary_stream_rpc_method_handler),
    (True, True): ("stream_stream", grpc.stream_stream_rpc_method_handler),
}


def _reject_handler(handler, code: grpc.StatusCode, detail: str):
    async def reject(_request, context):
        await context.abort(code, detail)

    _, factory = _RPC_HANDLER_SPECS[
        (handler.request_streaming, handler.response_streaming)
    ]
    return factory(reject)


def _bind_auth_handler(handler, auth_ctx: AuthContext):
    # Bind the ContextVar inside the invoked RPC handler coroutine/async generator
    # rather than intercept_service so grpc.aio tasks never lose or leak it.
    attr, factory = _RPC_HANDLER_SPECS[
        (handler.request_streaming, handler.response_streaming)
    ]
    inner = getattr(handler, attr)

    if handler.response_streaming:

        async def wrapped_stream(request_or_iter, context):
            token = set_current_auth(auth_ctx)
            try:
                async for item in inner(request_or_iter, context):
                    yield item
            finally:
                reset_current_auth(token)

        wrapped = wrapped_stream
    else:

        async def wrapped_unary(request_or_iter, context):
            token = set_current_auth(auth_ctx)
            try:
                return await inner(request_or_iter, context)
            finally:
                reset_current_auth(token)

        wrapped = wrapped_unary

    return factory(
        wrapped,
        request_deserializer=handler.request_deserializer,
        response_serializer=handler.response_serializer,
    )


class ServiceTokenInterceptor(grpc.aio.ServerInterceptor):
    def __init__(
        self,
        token: str,
        *,
        auth_mode: str = "single_user",
        verifier: DelegationVerifier | None = None,
    ):
        self.expected = authorization(token).encode("ascii")
        self.auth_mode = auth_mode
        self.verifier = verifier

    async def intercept_service(self, continuation, call):
        handler = await continuation(call)
        if handler is None:
            return None

        headers = [
            value for key, value in call.invocation_metadata if key == "authorization"
        ]
        if not (
            len(headers) == 1
            and isinstance(headers[0], str)
            and compare_digest(headers[0].encode("utf-8"), self.expected)
        ):
            return _reject_handler(
                handler, grpc.StatusCode.UNAUTHENTICATED, "invalid service token"
            )

        if call.method.startswith(HEALTH_SERVICE_PREFIX):
            return handler

        delegations = [
            value
            for key, value in call.invocation_metadata
            if key == DELEGATION_METADATA_KEY
        ]
        if self.auth_mode != AUTH_MODE_API_KEY and not delegations:
            return _bind_auth_handler(handler, SINGLE_USER_AUTH)

        if (
            self.verifier is None
            or len(delegations) != 1
            or not isinstance(delegations[0], str)
        ):
            return _reject_handler(
                handler, grpc.StatusCode.UNAUTHENTICATED, "invalid delegation token"
            )
        try:
            auth_ctx = self.verifier.verify(delegations[0])
        except InvalidDelegationToken:
            return _reject_handler(
                handler, grpc.StatusCode.UNAUTHENTICATED, "invalid delegation token"
            )
        return _bind_auth_handler(handler, auth_ctx)


class Health(health_pb2_grpc.HealthServicer):
    def __init__(self, database_url: str):
        self.database_url = database_url

    async def Check(self, request, context):
        if request.service not in ("", SERVICE_NAME):
            await context.abort(grpc.StatusCode.NOT_FOUND, "unknown service")

        try:
            async with asyncio.timeout(2):
                async with await psycopg.AsyncConnection.connect(
                    self.database_url
                ) as db:
                    await db.execute("SELECT 1 FROM kb.documents LIMIT 0")
        except (psycopg.Error, TimeoutError):
            return health_pb2.HealthCheckResponse(
                status=health_pb2.HealthCheckResponse.NOT_SERVING
            )
        return health_pb2.HealthCheckResponse(
            status=health_pb2.HealthCheckResponse.SERVING
        )


def create_server(settings: Settings) -> grpc.aio.Server:
    settings.validate_auth()
    verifier = (
        DelegationVerifier(settings.delegation_public_keys)
        if settings.delegation_public_keys
        else None
    )
    server = grpc.aio.server(
        interceptors=[
            ServiceTokenInterceptor(
                settings.service_token,
                auth_mode=settings.auth_mode,
                verifier=verifier,
            )
        ]
    )
    knowledge_pb2_grpc.add_KnowledgeServicer_to_server(Knowledge(settings), server)
    health_pb2_grpc.add_HealthServicer_to_server(Health(settings.database_url), server)
    return server
