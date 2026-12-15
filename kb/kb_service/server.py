import asyncio
from hmac import compare_digest

import grpc
import httpx
import psycopg
from grpc_health.v1 import health_pb2, health_pb2_grpc
from knowledge.v1 import knowledge_pb2, knowledge_pb2_grpc
from psycopg_pool import AsyncConnectionPool

from .auth import (
    DELEGATION_METADATA_KEY,
    AuthContext,
    DelegationVerifier,
    InvalidDelegationToken,
    reset_current_auth,
    set_current_auth,
)
from .config import DEFAULT_POOL_TIMEOUT_SECONDS, Settings, authorization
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
        verifier: DelegationVerifier,
    ):
        self.expected = authorization(token).encode("ascii")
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
        if len(delegations) != 1 or not isinstance(delegations[0], str):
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
    def __init__(
        self,
        database_url: str,
        *,
        pool: AsyncConnectionPool | None = None,
        pool_timeout: float = DEFAULT_POOL_TIMEOUT_SECONDS,
    ):
        self.database_url = database_url
        self._pool = pool
        self._pool_timeout = pool_timeout

    async def Check(self, request, context):
        if request.service not in ("", SERVICE_NAME):
            await context.abort(grpc.StatusCode.NOT_FOUND, "unknown service")

        try:
            async with asyncio.timeout(2):
                if self._pool is not None:
                    async with (
                        self._pool.connection(timeout=self._pool_timeout) as db,
                        db.transaction(),
                    ):
                        await db.execute("SELECT 1 FROM kb.documents LIMIT 0")
                else:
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


def _create_pool(
    database_url: str,
    *,
    min_size: int,
    max_size: int,
    timeout: float,
) -> AsyncConnectionPool:
    return AsyncConnectionPool(
        conninfo=database_url,
        min_size=min_size,
        max_size=max_size,
        timeout=timeout,
        open=False,
        kwargs={"connect_timeout": 5},
    )


class KBServer:
    """Lifecycle wrapper around grpc.aio.Server owning DB pools and HTTP client."""

    def __init__(
        self,
        server: grpc.aio.Server,
        *,
        search_pool: AsyncConnectionPool,
        worker_pool: AsyncConnectionPool,
        knowledge: Knowledge,
        owns_search_pool: bool = True,
        owns_worker_pool: bool = True,
    ):
        self._server = server
        self.search_pool = search_pool
        self.worker_pool = worker_pool
        self.knowledge = knowledge
        self._owns_search_pool = owns_search_pool
        self._owns_worker_pool = owns_worker_pool
        self._search_pool_opened = False
        self._worker_pool_opened = False

    def __getattr__(self, name: str):
        return getattr(self._server, name)

    async def start(self) -> None:
        try:
            if self._owns_search_pool:
                await self.search_pool.open(wait=True)
                self._search_pool_opened = True
            if self._owns_worker_pool:
                await self.worker_pool.open(wait=True)
                self._worker_pool_opened = True
            await self._server.start()
        except BaseException:
            await self._close_resources()
            raise

    async def stop(self, grace: float | None = None) -> None:
        try:
            await self._server.stop(grace)
        finally:
            await self._close_resources()

    async def _close_resources(self) -> None:
        try:
            await self.knowledge.close()
        finally:
            try:
                if self._owns_worker_pool and self._worker_pool_opened:
                    self._worker_pool_opened = False
                    await self.worker_pool.close()
            finally:
                if self._owns_search_pool and self._search_pool_opened:
                    self._search_pool_opened = False
                    await self.search_pool.close()


def create_server(
    settings: Settings,
    *,
    search_pool: AsyncConnectionPool | None = None,
    worker_pool: AsyncConnectionPool | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> KBServer:
    settings.validate_auth()
    verifier = DelegationVerifier(settings.delegation_public_keys)
    owns_search_pool = search_pool is None
    owns_worker_pool = worker_pool is None
    if search_pool is None:
        search_pool = _create_pool(
            settings.database_url,
            min_size=settings.search_pool_min_size,
            max_size=settings.search_pool_max_size,
            timeout=settings.pool_timeout_seconds,
        )
    if worker_pool is None:
        worker_pool = _create_pool(
            settings.database_url,
            min_size=settings.worker_pool_min_size,
            max_size=settings.worker_pool_max_size,
            timeout=settings.pool_timeout_seconds,
        )
    server = grpc.aio.server(
        interceptors=[
            ServiceTokenInterceptor(
                settings.service_token,
                verifier=verifier,
            )
        ]
    )
    knowledge = Knowledge(settings, pool=search_pool, http_client=http_client)
    health = Health(
        settings.database_url,
        pool=search_pool,
        pool_timeout=settings.pool_timeout_seconds,
    )
    knowledge_pb2_grpc.add_KnowledgeServicer_to_server(knowledge, server)
    health_pb2_grpc.add_HealthServicer_to_server(health, server)
    return KBServer(
        server,
        search_pool=search_pool,
        worker_pool=worker_pool,
        knowledge=knowledge,
        owns_search_pool=owns_search_pool,
        owns_worker_pool=owns_worker_pool,
    )
