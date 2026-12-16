import asyncio
import logging
import signal

from .cleanup import clean_staged_uploads, run_cleanup
from .config import Settings
from .server import create_server
from .worker import run_workers


async def serve():
    settings = Settings.from_env()
    clean_staged_uploads(settings.storage_dir)
    server = create_server(settings)
    server.add_insecure_port(settings.listen)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await server.start()
    logging.getLogger(__name__).info("Knowledge gRPC listening on %s", settings.listen)
    try:
        async with asyncio.TaskGroup() as group:
            workers = group.create_task(
                run_workers(settings, pool=server.worker_pool)
            )
            cleanup = group.create_task(run_cleanup(settings))
            await stop.wait()
            workers.cancel()
            cleanup.cancel()
    finally:
        await server.stop(grace=5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve())
