import os

import grpc
from grpc_health.v1 import health_pb2, health_pb2_grpc

from .config import authorization, required_env


def check() -> bool:
    port = os.getenv("KB_LISTEN", "127.0.0.1:50051").rsplit(":", 1)[-1]
    token = authorization(required_env("KB_SERVICE_TOKEN"))
    with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
        try:
            response = health_pb2_grpc.HealthStub(channel).Check(
                health_pb2.HealthCheckRequest(),
                metadata=(("authorization", token),),
                timeout=2.5,
            )
        except grpc.RpcError:
            return False
    return response.status == health_pb2.HealthCheckResponse.SERVING


if __name__ == "__main__":
    raise SystemExit(0 if check() else 1)
