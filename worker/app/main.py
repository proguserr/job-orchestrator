import os, asyncio, json, time, random
from datetime import datetime
from prometheus_client import start_http_server, Counter, Histogram, Gauge

import aio_pika
import orjson
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy import text
import redis.asyncio as aioredis

DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")
PROM_PORT = int(os.getenv("PROM_PORT","9102"))
REDIS_URL = os.getenv("REDIS_URL","redis://redis:6379/0")

engine = create_async_engine(DATABASE_URL, echo=False, future=True)
Session = async_sessionmaker(engine, expire_on_commit=False)

JOBS_CONSUMED = Counter("jobs_consumed_total","jobs consumed")
JOBS_COMPLETED = Counter("jobs_completed_total","jobs completed")
JOBS_FAILED = Counter("jobs_failed_total","jobs failed")
JOBS_RETRIED = Counter("jobs_retried_total","jobs retried",["level"])
JOB_LAT = Histogram("job_latency_seconds","job processing latency")
HEARTBEATS = Gauge("worker_heartbeats","worker heartbeat")

WORKER_ID = f"worker-{os.getpid()}"

async def heartbeat_task(redis):
    while True:
        await redis.set(f"worker:{WORKER_ID}", int(time.time()), ex=15)
        HEARTBEATS.set_to_current_time()
        await asyncio.sleep(5)

async def do_work(job_type: str, payload: dict) -> None:
    # Simulate realistic work profiles by job type
    if job_type == "email":
        await asyncio.sleep(0.1 + random.random()*0.2)
    elif job_type == "report":
        # CPU-ish work simulated by JSON ops
        for _ in range(20000):
            _ = hash(orjson.dumps(payload))
        await asyncio.sleep(0.05)
    elif job_type == "video_transcode":
        await asyncio.sleep(1.2 + random.random()*0.8)
    else:
        await asyncio.sleep(0.05)

async def main():
    start_http_server(PROM_PORT, addr="0.0.0.0")
    conn = await aio_pika.connect_robust(RABBITMQ_URL)
    ch = await conn.channel()
    ex = await ch.get_exchange("jobs")
    q = await ch.declare_queue("jobs.main", durable=True, arguments={
        "x-dead-letter-exchange":"jobs.dlx", "x-dead-letter-routing-key":"job.dlq"
    })

    redis = await aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    hb = asyncio.create_task(heartbeat_task(redis))

    async with q.iterator() as qiter:
        async for message in qiter:
            start = time.perf_counter()
            async with message.process(requeue=False):
                try:
                    payload = orjson.loads(message.body)
                    job_id = payload["id"]; job_type = payload["job_type"]
                    attempt = int(message.headers.get("attempt", 0))
                    max_attempts = payload.get("max_attempts", 3)

                    JOBS_CONSUMED.inc()

                    # mark running
                    async with Session() as s:
                        await s.execute(text("UPDATE jobs SET status='running', updated_at=NOW() WHERE id=:id"), {"id":job_id})
                        await s.execute(text("INSERT INTO job_events (job_id, event) VALUES (:id,'started')"),{"id":job_id})
                        await s.commit()

                    # do the work
                    # introduce random failure to exercise retries
                    await do_work(job_type, payload["payload"])
                    if random.random() < 0.08 and job_type != "email":
                        raise RuntimeError("simulated failure")

                    # success
                    async with Session() as s:
                        await s.execute(text("UPDATE jobs SET status='completed', completed_at=NOW(), updated_at=NOW() WHERE id=:id"),{"id":job_id})
                        await s.execute(text("INSERT INTO job_events (job_id, event) VALUES (:id,'completed')"),{"id":job_id})
                        await s.commit()
                    JOBS_COMPLETED.inc()
                    JOB_LAT.observe(time.perf_counter()-start)
                except Exception as e:
                    # retry or DLQ
                    level = None
                    attempt = int(message.headers.get("attempt", 0)) + 1
                    if attempt <= 3 and attempt < max_attempts:
                        rk = f"job.retry.{attempt}"
                        new_msg = aio_pika.Message(
                            body=message.body,
                            headers={"attempt": attempt},
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        )
                        await ex.publish(new_msg, routing_key=rk)
                        level = str(attempt)
                        JOBS_RETRIED.labels(level=level).inc()
                    else:
                        dlx = await ch.get_exchange("jobs.dlx")
                        await dlx.publish(aio_pika.Message(body=message.body, headers={"attempt": attempt}), routing_key="job.dlq")
                        level = "dlq"
                        JOBS_FAILED.inc()
                    async with Session() as s:
                        await s.execute(text("UPDATE jobs SET attempts=attempts+1, status=:st, updated_at=NOW() WHERE id=:id"),
                                        {"id":job_id, "st": "queued" if level and level != "dlq" else "failed"})
                        await s.execute(text("INSERT INTO job_events (job_id, event, meta) VALUES (:id,:ev,:m)"),
                                        {"id":job_id, "ev":"retry" if level and level != "dlq" else "failed",
                                         "m": json.dumps({"attempt": attempt, "route": level})})
                        await s.commit()
                    JOB_LAT.observe(time.perf_counter()-start)

if __name__ == "__main__":
    asyncio.run(main())
