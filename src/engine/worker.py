import asyncio
import logging
import random
import time
import uuid
from datetime import datetime, timezone, timedelta
from sqlalchemy import or_, select, update
from sqlalchemy.orm import selectinload

from src.database import AsyncSessionLocal
from src.models import JobTask, TaskStatus
from src.redis_client import RedisDistributedLock
from src.engine.handlers.payment import PaymentTaskHandler
from src.engine.handlers.compute import ComputeTaskHandler
from src.observability.metrics import tasks_total, execution_duration

logger = logging.getLogger(__name__)

HANDLERS = {
    "payment_handler": PaymentTaskHandler(),
    "compute_handler": ComputeTaskHandler()
}


class Worker:
    def __init__(self, batch_size=10, worker_id=None):
        self.worker_id = worker_id or str(uuid.uuid4())
        self.batch_size = batch_size
        self._running = False
        
    async def _heartbeat_loop(self, task_id, lock: RedisDistributedLock, cancel_event: asyncio.Event):
        while not cancel_event.is_set():
            try:
                # 10s wait, using wait_for allows quick cancellation
                await asyncio.wait_for(cancel_event.wait(), timeout=10.0)
            except asyncio.TimeoutError:
                # Renew heartbeat in PostgreSQL only while task is still owned by this worker
                try:
                    async with AsyncSessionLocal() as session:
                        stmt = (
                            update(JobTask)
                            .where(
                                JobTask.id == task_id,
                                JobTask.status == TaskStatus.RUNNING,
                                JobTask.locked_by == self.worker_id,
                            )
                            .values(heartbeat_at=datetime.now(timezone.utc))
                        )
                        res = await session.execute(stmt)
                        await session.commit()
                        if res.rowcount == 0:
                            logger.warning(
                                "Worker %s fenced out of DB heartbeat for task %s",
                                self.worker_id,
                                task_id,
                            )
                            break
                except Exception as e:
                    logger.warning("Failed to renew DB heartbeat for task %s: %s", task_id, e)

                # Renew Redis lock TTL atomically via Lua CAS
                renewed = await lock.renew()
                if not renewed:
                    logger.warning(
                        "Worker %s fenced out of Redis lock for task %s",
                        self.worker_id,
                        task_id,
                    )
                    break
            except asyncio.CancelledError:
                break
                
    def get_backoff(self, retry_count: int) -> float:
        return min(60.0, (2 ** retry_count) + random.uniform(0, 1))
        
    async def run_once(self):
        async with AsyncSessionLocal() as session:
            now = datetime.now(timezone.utc)
            # Poll and claim only ready tasks matching Python-registered handlers
            stmt = (
                select(JobTask)
                .where(
                    JobTask.status == TaskStatus.PENDING,
                    JobTask.handler_name.in_(list(HANDLERS.keys())),
                    or_(JobTask.next_run_at.is_(None), JobTask.next_run_at <= now),
                )
                .order_by(JobTask.created_at.asc())
                .limit(self.batch_size)
                .with_for_update(skip_locked=True)
            )
            result = await session.execute(stmt)
            tasks = result.scalars().all()
            
            if not tasks:
                return 0

            # Claim atomically in DB
            now = datetime.now(timezone.utc)
            for t in tasks:
                t.status = TaskStatus.RUNNING
                t.locked_by = self.worker_id
                t.heartbeat_at = now
                
            await session.commit()
            
        # Process claimed tasks concurrently
        coros = [self._process_task(t.id) for t in tasks]
        await asyncio.gather(*coros)
        
        return len(tasks)

    async def _process_task(self, task_id):
        # Acquire Redis distributed lock with worker_id ownership
        lock = RedisDistributedLock(f"lock:task:{task_id}", owner_id=self.worker_id, ttl_seconds=60)
        acquired = await lock.acquire()
        if not acquired:
            logger.warning("Worker %s could not acquire Redis lock for task %s, skipping", self.worker_id, task_id)
            return

        cancel_event = asyncio.Event()
        heartbeat_task = asyncio.create_task(self._heartbeat_loop(task_id, lock, cancel_event))

        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(
                    select(JobTask).where(JobTask.id == task_id)
                )
                task = result.scalars().first()
                if not task or task.status != TaskStatus.RUNNING or task.locked_by != self.worker_id:
                    return
                handler_name = task.handler_name
                payload = task.payload

            handler = HANDLERS.get(handler_name)
            success = False
            error_msg = None

            start_time = time.time()

            if handler:
                try:
                    await handler.execute(task, payload)
                    success = True
                except Exception as e:
                    error_msg = str(e)
                    try:
                        await handler.rollback(task, payload)
                    except Exception as rb_err:
                        logger.warning("Handler rollback failed for task %s: %s", task_id, rb_err)
            else:
                error_msg = f"Unknown handler: {handler_name}"

            duration = time.time() - start_time
            execution_duration.labels(handler=handler_name).observe(duration)

            async with AsyncSessionLocal() as session:
                result = await session.execute(
                    select(JobTask)
                    .options(selectinload(JobTask.job))
                    .where(JobTask.id == task_id)
                    .with_for_update()
                )
                task = result.scalars().first()
                if not task or task.status != TaskStatus.RUNNING or task.locked_by != self.worker_id:
                    logger.warning(
                        "Worker %s fenced out on outcome write for task %s",
                        self.worker_id,
                        task_id,
                    )
                    return

                if success:
                    task.status = TaskStatus.COMPLETED
                    task.locked_by = None
                    task.heartbeat_at = None
                    task.next_run_at = None

                    if task.job:
                        task.job.status = TaskStatus.COMPLETED

                    tasks_total.labels(status="COMPLETED", handler=handler_name).inc()
                elif task.retry_count + 1 >= task.max_retries:
                    task.status = TaskStatus.DEAD_LETTER
                    task.last_error = error_msg
                    task.locked_by = None
                    task.heartbeat_at = None
                    task.next_run_at = None

                    if task.job:
                        task.job.status = TaskStatus.FAILED

                    tasks_total.labels(status="DEAD_LETTER", handler=handler_name).inc()
                else:
                    tasks_total.labels(status="FAILED", handler=handler_name).inc()
                    backoff = self.get_backoff(task.retry_count)
                    task.last_error = error_msg
                    task.status = TaskStatus.PENDING
                    task.retry_count += 1
                    task.next_run_at = datetime.now(timezone.utc) + timedelta(seconds=backoff)
                    task.locked_by = None
                    task.heartbeat_at = None

                await session.commit()
                
        finally:
            cancel_event.set()
            await heartbeat_task
            await lock.release()

    async def start(self):
        self._running = True
        while self._running:
            try:
                processed = await self.run_once()
                if processed == 0:
                    await asyncio.sleep(1)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Worker %s encountered error during run_once: %s", self.worker_id, e)
                await asyncio.sleep(1)

    def stop(self):
        self._running = False
