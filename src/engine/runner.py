"""Combined Python worker + watchdog runner for Docker Compose and standalone execution."""

import asyncio
import logging
import signal

from src.database import Base, engine
from src import models  # noqa: F401 — ensure ORM models are registered on Base.metadata
from src.engine.watchdog import Watchdog
from src.engine.worker import Worker

logger = logging.getLogger(__name__)


async def init_schema() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def run_engine(stop_event: asyncio.Event | None = None) -> None:
    await init_schema()

    worker = Worker(batch_size=10)
    watchdog = Watchdog(interval=15, timeout=30)

    worker_task = asyncio.create_task(worker.start())
    watchdog_task = asyncio.create_task(watchdog.start())

    if stop_event is not None:
        await stop_event.wait()
        worker.stop()
        watchdog.stop()
        for task in (worker_task, watchdog_task):
            task.cancel()
        await asyncio.gather(worker_task, watchdog_task, return_exceptions=True)
        return

    await asyncio.gather(worker_task, watchdog_task)


async def _main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    logger.info("Starting Python worker + watchdog runner")
    await run_engine(stop_event)


if __name__ == "__main__":
    asyncio.run(_main())
