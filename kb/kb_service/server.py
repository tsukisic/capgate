import asyncio
import logging
from hmac import compare_digest

import grpc
import psycopg
from grpc_health.v1 import health_pb2, health_pb2_grpc
from knowledge.v1 import knowledge_pb2, knowledge_pb2_grpc

from .config import Settings, authorization

logger = logging.getLogger(__name__)
SERVICE_NAME = knowledge_pb2.DESCRIPTOR.services_by_name["Knowledge"].full_name


class ServiceTokenInterceptor(grpc.aio.ServerInterceptor):
    def __init__(self, token: str):
        self.expected = authorization(token).encode("ascii")

    async def intercept_service(self, continuation, call):
        handler = await continuation(call)
        if handler is None:
            return None

        headers = [
            value for key, value in call.invocation_metadata if key == "authorization"
        ]
        if len(headers) == 1 and compare_digest(
            headers[0].encode("utf-8"), self.expected
        ):
            return handler

        async def reject(_request, context):
            await context.abort(
                grpc.StatusCode.UNAUTHENTICATED, "invalid service token"
            )

        factory = {
            (False, False): grpc.unary_unary_rpc_method_handler,
            (True, False): grpc.stream_unary_rpc_method_handler,
            (False, True): grpc.unary_stream_rpc_method_handler,
            (True, True): grpc.stream_stream_rpc_method_handler,
        }[handler.request_streaming, handler.response_streaming]
        return factory(reject)


class Knowledge(knowledge_pb2_grpc.KnowledgeServicer):
    def __init__(self, database_url: str):
        self.database_url = database_url

    async def List(self, request, context):
        try:
            async with asyncio.timeout(2):
                async with await psycopg.AsyncConnection.connect(
                    self.database_url
                ) as db:
                    cursor = await db.execute(
                        "SELECT EXISTS (SELECT 1 FROM kb.documents WHERE deleted_at IS NULL)"
                    )
                    (has_documents,) = await cursor.fetchone()
        except (psycopg.Error, TimeoutError) as error:
            logger.warning("List database check failed (%s)", type(error).__name__)
            await context.abort(
                grpc.StatusCode.UNAVAILABLE, "knowledge database unavailable"
            )

        if has_documents:
            await context.abort(
                grpc.StatusCode.UNIMPLEMENTED, "listing documents is pending"
            )
        return knowledge_pb2.ListResponse()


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
    server = grpc.aio.server(
        interceptors=[ServiceTokenInterceptor(settings.service_token)]
    )
    knowledge_pb2_grpc.add_KnowledgeServicer_to_server(
        Knowledge(settings.database_url), server
    )
    health_pb2_grpc.add_HealthServicer_to_server(Health(settings.database_url), server)
    return server
