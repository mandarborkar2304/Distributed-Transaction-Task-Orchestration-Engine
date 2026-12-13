import asyncio
import pytest
import uuid
from httpx import AsyncClient, ASGITransport
from sqlalchemy import select, func
from src.database import AsyncSessionLocal
from src.models import Job, JobTask
from src.main import app
from src.redis_client import redis_client


@pytest.mark.asyncio
async def test_idempotent_ingestion(db_setup):
    idempotency_key = f"idemp_test_{uuid.uuid4()}"
    url = "/v1/jobs"
    headers = {"Idempotency-Key": idempotency_key}
    payload = {
        "job_type": "payment",
        "handler_name": "payment_handler",
        "payload": {"amount": 100}
    }

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Fire 100 concurrent requests
        tasks = [
            client.post(url, json=payload, headers=headers)
            for _ in range(100)
        ]
        
        responses = await asyncio.gather(*tasks)

        # Check responses
        assert len(responses) == 100
        
        status_codes = [r.status_code for r in responses]
        assert all(code == 202 for code in status_codes)

        # Subsequent call hits Redis cache fast-path
        cached_resp = await client.post(url, json=payload, headers=headers)
        assert cached_resp.status_code == 202
        assert cached_resp.json().get("cached") is True

    # Validate live Redis key TTL
    ttl = await redis_client.ttl(f"idemp:{idempotency_key}")
    assert ttl > 0

    async with AsyncSessionLocal() as session:
        jobs_count = await session.scalar(select(func.count(Job.id)))
        tasks_count = await session.scalar(select(func.count(JobTask.id)))
        
        assert jobs_count == 1
        assert tasks_count == 1


@pytest.mark.asyncio
async def test_api_validation_get_job_and_demo_assets(db_setup):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # Whitespace Idempotency-Key -> 400
        resp = await client.post(
            "/v1/jobs",
            json={"job_type": "payment", "handler_name": "payment_handler", "payload": {}},
            headers={"Idempotency-Key": "   "},
        )
        assert resp.status_code == 400

        # Empty job_type -> 422
        resp = await client.post(
            "/v1/jobs",
            json={"job_type": "  ", "handler_name": "payment_handler", "payload": {}},
            headers={"Idempotency-Key": f"val_{uuid.uuid4()}"},
        )
        assert resp.status_code == 422

        # Oversized Idempotency-Key (>128) -> 400; oversized job_type (>64) -> 422
        assert (
            await client.post(
                "/v1/jobs",
                json={"job_type": "payment", "handler_name": "payment_handler", "payload": {}},
                headers={"Idempotency-Key": "k" * 129},
            )
        ).status_code == 400
        assert (
            await client.post(
                "/v1/jobs",
                json={"job_type": "t" * 65, "handler_name": "payment_handler", "payload": {}},
                headers={"Idempotency-Key": f"len_{uuid.uuid4()}"},
            )
        ).status_code == 422

        # Health endpoint
        health_resp = await client.get("/health")
        assert health_resp.status_code == 200
        assert health_resp.json() == {"status": "healthy"}

        # Valid create -> 202, then GET /v1/jobs/{job_id} -> 200
        create_resp = await client.post(
            "/v1/jobs",
            json={"job_type": "compute", "handler_name": "compute_handler", "payload": {}},
            headers={"Idempotency-Key": f"get_{uuid.uuid4()}"},
        )
        assert create_resp.status_code == 202
        job_id = create_resp.json()["job_id"]

        get_resp = await client.get(f"/v1/jobs/{job_id}")
        assert get_resp.status_code == 200
        assert get_resp.json()["id"] == job_id

        assert (await client.get("/v1/jobs/not-a-uuid")).status_code == 400
        assert (await client.get(f"/v1/jobs/{uuid.uuid4()}")).status_code == 404

        # Demo console + split CSS/JS assets
        demo_html = await client.get("/demo")
        assert demo_html.status_code == 200
        assert "text/html" in demo_html.headers["content-type"]

        demo_css = await client.get("/styles.css")
        assert demo_css.status_code == 200
        assert "text/css" in demo_css.headers["content-type"]

        demo_js = await client.get("/app.js")
        assert demo_js.status_code == 200
        assert "javascript" in demo_js.headers["content-type"]
