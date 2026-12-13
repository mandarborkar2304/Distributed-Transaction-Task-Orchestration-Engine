import asyncio
from datetime import datetime, timezone, timedelta
import pytest
import uuid
from sqlalchemy import select, func
from src.database import AsyncSessionLocal
from src.models import Job, JobTask, TaskStatus
from src.engine.worker import Worker, HANDLERS


@pytest.mark.asyncio
async def test_worker_concurrency(db_setup):
    async with AsyncSessionLocal() as session:
        # Seed 50 jobs
        jobs = []
        tasks = []
        for i in range(50):
            job = Job(idempotency_key=f"worker_test_{uuid.uuid4()}", job_type="payment")
            jobs.append(job)
        session.add_all(jobs)
        await session.flush()
        
        for job in jobs:
            task = JobTask(job_id=job.id, handler_name="payment_handler", payload={"amount": 100})
            tasks.append(task)
        session.add_all(tasks)
        await session.commit()

    workers = [Worker(batch_size=5) for _ in range(5)]
    
    async def run_worker(w):
        for _ in range(3): # run 3 cycles
            await w.run_once()
            await asyncio.sleep(0.1)

    await asyncio.gather(*(run_worker(w) for w in workers))
    
    async with AsyncSessionLocal() as session:
        completed = await session.scalar(
            select(func.count(JobTask.id)).where(JobTask.status == TaskStatus.COMPLETED)
        )
        assert completed == 50


@pytest.mark.asyncio
async def test_worker_failure_backoff(db_setup):
    async with AsyncSessionLocal() as session:
        job = Job(idempotency_key=f"worker_fail_{uuid.uuid4()}", job_type="payment")
        session.add(job)
        await session.flush()

        task = JobTask(
            job_id=job.id,
            handler_name="payment_handler",
            payload={"fail": True, "latency": 0},
        )
        session.add(task)
        await session.commit()
        task_id = task.id

    w = Worker(batch_size=1)

    # 1st attempt -> Fails, schedules non-blocking next_run_at, sets PENDING
    await w.run_once()

    async with AsyncSessionLocal() as session:
        t = await session.get(JobTask, task_id)
        assert t.retry_count == 1
        assert t.status == TaskStatus.PENDING
        assert t.next_run_at is not None
        assert t.next_run_at > datetime.now(timezone.utc) - timedelta(seconds=1)

    # Immediate poll skips task while next_run_at is in the future
    assert await w.run_once() == 0

    # Fast-forward next_run_at for 2nd attempt -> Fails
    async with AsyncSessionLocal() as session:
        t = await session.get(JobTask, task_id)
        t.next_run_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        await session.commit()
    await w.run_once()

    # Fast-forward next_run_at for 3rd attempt -> max retries reached, DEAD_LETTER
    async with AsyncSessionLocal() as session:
        t = await session.get(JobTask, task_id)
        t.next_run_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        await session.commit()
    await w.run_once()

    async with AsyncSessionLocal() as session:
        t = await session.get(JobTask, task_id)
        assert t.status == TaskStatus.DEAD_LETTER
        assert t.retry_count == 2


@pytest.mark.asyncio
async def test_worker_invokes_handler_rollback_on_failure(db_setup, monkeypatch):
    rollback_calls = []
    payment_handler = HANDLERS["payment_handler"]
    orig_rollback = payment_handler.rollback

    async def spy_rollback(task, payload):
        rollback_calls.append(task.id)
        await orig_rollback(task, payload)

    monkeypatch.setattr(payment_handler, "rollback", spy_rollback)

    async with AsyncSessionLocal() as session:
        job = Job(idempotency_key=f"rollback_{uuid.uuid4()}", job_type="payment")
        session.add(job)
        await session.flush()

        task = JobTask(
            job_id=job.id,
            handler_name="payment_handler",
            payload={"fail": True, "latency": 0},
        )
        session.add(task)
        await session.commit()
        task_id = task.id

    await Worker(batch_size=1).run_once()
    assert rollback_calls == [task_id]


@pytest.mark.asyncio
async def test_worker_skips_unregistered_handlers(db_setup):
    async with AsyncSessionLocal() as session:
        job_unknown = Job(idempotency_key=f"unknown_{uuid.uuid4()}", job_type="custom")
        job_payment = Job(idempotency_key=f"pay_{uuid.uuid4()}", job_type="payment")
        session.add_all([job_unknown, job_payment])
        await session.flush()

        task_unknown = JobTask(
            job_id=job_unknown.id,
            handler_name="go_only_custom_handler",
            payload={},
        )
        task_payment = JobTask(
            job_id=job_payment.id,
            handler_name="payment_handler",
            payload={"latency": 0},
        )
        session.add_all([task_unknown, task_payment])
        await session.commit()
        unknown_id = task_unknown.id
        payment_id = task_payment.id

    w = Worker(batch_size=10)
    processed = await w.run_once()
    assert processed == 1

    async with AsyncSessionLocal() as session:
        t_unknown = await session.get(JobTask, unknown_id)
        t_payment = await session.get(JobTask, payment_id)
        assert t_unknown.status == TaskStatus.PENDING
        assert t_unknown.retry_count == 0
        assert t_payment.status == TaskStatus.COMPLETED


@pytest.mark.asyncio
async def test_worker_fenced_out_when_ownership_changes(db_setup):
    async with AsyncSessionLocal() as session:
        job = Job(idempotency_key=f"fence_{uuid.uuid4()}", job_type="payment")
        session.add(job)
        await session.flush()

        task = JobTask(
            job_id=job.id,
            handler_name="payment_handler",
            status=TaskStatus.RUNNING,
            locked_by="worker-new-owner",
            payload={"latency": 0},
        )
        session.add(task)
        await session.commit()
        task_id = task.id
        job_id = job.id

    # Stale worker attempts to process task it no longer owns in DB
    stale_worker = Worker(worker_id="worker-stale-owner")
    await stale_worker._process_task(task_id)

    async with AsyncSessionLocal() as session:
        t = await session.get(JobTask, task_id)
        j = await session.get(Job, job_id)
        assert t.status == TaskStatus.RUNNING
        assert t.locked_by == "worker-new-owner"
        assert j.status == TaskStatus.PENDING


@pytest.mark.asyncio
async def test_worker_start_survives_transient_error(monkeypatch):
    w = Worker(batch_size=1)
    calls = 0

    async def flaky_run_once():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient DB connection drop")
        w.stop()
        return 1

    monkeypatch.setattr(w, "run_once", flaky_run_once)

    async def fast_sleep(_):
        return None

    monkeypatch.setattr(asyncio, "sleep", fast_sleep)

    await w.start()
    assert calls == 2


@pytest.mark.asyncio
async def test_runner_starts_and_stops_cleanly(db_setup):
    from src.engine.runner import run_engine

    stop_event = asyncio.Event()
    runner_task = asyncio.create_task(run_engine(stop_event))
    await asyncio.sleep(0.05)
    stop_event.set()
    await asyncio.wait_for(runner_task, timeout=2.0)
