import asyncio
import logging
import signal

from .config import Settings
from .server import create_server


async def serve():
    settings = Settings.from_env()
    server = create_server(settings)
    server.add_insecure_port(settings.listen)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await server.start()
    logging.getLogger(__name__).info("Knowledge gRPC listening on %s", settings.listen)
    try:
        await stop.wait()
    finally:
        await server.stop(grace=5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve())
