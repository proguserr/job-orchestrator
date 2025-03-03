import os, uuid, json, time, asyncio
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
from fastapi.responses import PlainTextResponse
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST

from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy.orm import Mapped, mapped_column, DeclarativeBase
from sqlalchemy import text, select, String, Integer, DateTime, JSON

import aio_pika

DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")
API_PORT = int(os.getenv("API_PORT", "8080"))

engine = create_async_engine(DATABASE_URL, echo=False, future=True)
Session = async_sessionmaker(engine, expire_on_commit=False)

app = FastAPI(title="Job Orchestrator API", version="0.1.0")

JOB_CREATED = Counter("jobs_created_total","jobs created")
JOB_STATUS = Counter("jobs_status_total","jobs by final status",["status"])
JOB_ENQUEUE_LAT = Histogram("job_enqueue_latency_seconds","/jobs enqueue latency")
INFLIGHT = Gauge("api_inflight_requests","inflight API requests")

class JobIn(BaseModel):
    job_type: str = Field(..., examples=["email","report","video_transcode"])
    payload: dict
    idempotency_key: Optional[str] = None
    max_attempts: int = Field(3, ge=1, le=10)

@app.on_event("startup")
async def startup():
    # prepare rabbit connection and exchange/queues
    app.state.conn = await aio_pika.connect_robust(RABBITMQ_URL)
    ch = await app.state.conn.channel()
    app.state.channel = ch
    ex = await ch.declare_exchange("jobs", aio_pika.ExchangeType.DIRECT, durable=True)
    # main queue
    q_main = await ch.declare_queue("jobs.main", durable=True, arguments={
        "x-dead-letter-exchange":"jobs.dlx",
        "x-dead-letter-routing-key":"job.dlq"
    })
    await q_main.bind(ex, routing_key="job.main")
    # retry queues with TTLs
    for i,(n,ttl) in enumerate([(1,5000),(2,30000),(3,120000)], start=1):
        q = await ch.declare_queue(f"jobs.retry.{i}", durable=True, arguments={
            "x-dead-letter-exchange":"jobs",
            "x-dead-letter-routing-key":"job.main",
            "x-message-ttl": ttl
        })
        await q.bind(ex, routing_key=f"job.retry.{i}")
    # DLQ exchange
    dlx = await ch.declare_exchange("jobs.dlx", aio_pika.ExchangeType.DIRECT, durable=True)
    q_dlq = await ch.declare_queue("jobs.dlq", durable=True)
    await q_dlq.bind(dlx, routing_key="job.dlq")

@app.on_event("shutdown")
async def shutdown():
    await app.state.channel.close()
    await app.state.conn.close()

@app.post("/jobs")
async def create_job(body: JobIn, request: Request):
    start = time.perf_counter()
    INFLIGHT.inc()
    try:
        job_id = str(uuid.uuid4())
        async with Session() as s:
            # idempotency check
            if body.idempotency_key:
                row = await s.execute(text("SELECT id,status FROM jobs WHERE idempotency_key=:k"),{"k":body.idempotency_key})
                found = row.first()
                if found:
                    return {"id": found[0], "status": found[1], "idempotent": True}

            await s.execute(text("""INSERT INTO jobs (id, job_type, payload, status, max_attempts, idempotency_key)
                VALUES (:id, :job_type, :payload, 'queued', :max_attempts, :idem)"""),
                {"id": job_id, "job_type": body.job_type, "payload": json.dumps(body.payload),
                 "max_attempts": body.max_attempts, "idem": body.idempotency_key})
            await s.execute(text("INSERT INTO job_events (job_id, event, meta) VALUES (:id,'enqueued', :m)"),
                            {"id":job_id,"m":json.dumps({"remote": request.client.host})})
            await s.commit()

        # publish
        ex = await app.state.channel.get_exchange("jobs")
        msg = aio_pika.Message(
            body=orjson.dumps({"id":job_id,"job_type":body.job_type,"payload":body.payload,"attempt":0,"max_attempts":body.max_attempts}),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={"attempt":0}
        )
        await ex.publish(msg, routing_key="job.main")

        JOB_CREATED.inc()
        return {"id": job_id, "status": "queued"}
    finally:
        JOB_ENQUEUE_LAT.observe(time.perf_counter()-start)
        INFLIGHT.dec()

@app.get("/jobs/{job_id}")
async def job_status(job_id: str):
    async with Session() as s:
        row = await s.execute(text("SELECT id,status,attempts,max_attempts,created_at,updated_at,completed_at FROM jobs WHERE id=:id"),{"id":job_id})
        r = row.first()
        if not r: raise HTTPException(404,"job not found")
        return {"id": r[0], "status": r[1], "attempts": r[2], "max_attempts": r[3],
                "created_at": r[4], "updated_at": r[5], "completed_at": r[6]}

@app.get("/healthz", response_class=PlainTextResponse)
async def healthz():
    return "ok"

@app.get("/metrics")
def metrics():
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)

# orjson used in producer message
import orjson
