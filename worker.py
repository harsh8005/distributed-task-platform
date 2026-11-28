from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import logging
import os
import signal
import socket
import time
from urllib.parse import urlparse

import httpx
from sqlalchemy.orm import Session

from app.broker import QueueMessage, broker
from app.config import get_settings
from app.database import SessionLocal
from app.models import Job
from app.observability import job_processing_seconds, worker_active_gauge
from app.services import claim_next_job, get_job, log_attempt, mark_job_running, update_job_status

settings = get_settings()
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("dtp.worker")

WORKER_ID = os.getenv("WORKER_ID") or f"{socket.gethostname()}-{os.getpid()}"
SHUTDOWN_REQUESTED = False
ALLOWED_WEBHOOK_METHODS = {"GET", "POST", "PUT", "PATCH"}
ALLOWED_TRANSFORM_OPS = {"strip", "lower", "upper", "deduplicate", "sort"}


def handle_shutdown(signum, frame):
    global SHUTDOWN_REQUESTED
    if not SHUTDOWN_REQUESTED:
        logger.info("Shutdown requested. Finishing active job and exiting...")
        SHUTDOWN_REQUESTED = True


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


@contextmanager
def session_scope() -> Session:
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def _handle_webhook(payload: dict) -> dict:
    """Delivers an outbound HTTP webhook and fails on non-2xx responses for retry/DLQ handling."""
    url = str(payload.get("url", "")).strip()
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Webhook payload requires a valid http/https 'url'")

    method = str(payload.get("method", "POST")).upper().strip()
    if method not in ALLOWED_WEBHOOK_METHODS:
        raise ValueError(f"Unsupported webhook method '{method}'")

    timeout = min(max(float(payload.get("timeout_seconds", 5.0)), 1.0), 30.0)
    headers = payload.get("headers") or {}
    if not isinstance(headers, dict):
        raise ValueError("Webhook 'headers' must be a JSON object")

    body = payload.get("body")
    response = httpx.request(
        method=method,
        url=url,
        json=body if method != "GET" and body is not None else None,
        headers={str(k): str(v) for k, v in headers.items()},
        timeout=timeout,
    )
    response.raise_for_status()
    return {
        "action": "webhook",
        "url": url,
        "method": method,
        "status_code": response.status_code,
        "response_preview": response.text[:500],
    }


def _handle_report(payload: dict) -> dict:
    """Aggregates tabular row records into a structured summary report."""
    title = str(payload.get("title", "Untitled Report"))
    rows = payload.get("rows", [])
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("Report 'rows' must be a list of JSON objects")

    group_by = payload.get("group_by")
    sum_field = payload.get("sum_field")
    columns = sorted({key for row in rows for key in row.keys()})

    total = 0.0 if sum_field else None
    grouped_totals: dict[str, float] | None = {} if (group_by and sum_field) else None

    for row in rows:
        if sum_field and sum_field in row and row[sum_field] is not None:
            numeric_val = float(row[sum_field])
            total += numeric_val
            if grouped_totals is not None:
                group_key = str(row.get(group_by, "unknown"))
                grouped_totals[group_key] = round(grouped_totals.get(group_key, 0.0) + numeric_val, 6)

    return {
        "action": "report",
        "title": title,
        "row_count": len(rows),
        "columns": columns,
        "total": round(total, 6) if total is not None else None,
        "grouped_totals": grouped_totals,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


def _handle_batch_transform(payload: dict) -> dict:
    """Applies ordered normalization/deduplication transforms to an item batch."""
    items = payload.get("items", [])
    if not isinstance(items, list):
        raise ValueError("batch_transform 'items' must be a list")

    operations = payload.get("operations", ["strip", "lower", "deduplicate"])
    if not isinstance(operations, list) or any(op not in ALLOWED_TRANSFORM_OPS for op in operations):
        raise ValueError(f"Unsupported operation in {operations!r}; allowed: {sorted(ALLOWED_TRANSFORM_OPS)}")

    transformed = [str(item) for item in items]
    for op in operations:
        if op == "strip":
            transformed = [item.strip() for item in transformed]
        elif op == "lower":
            transformed = [item.lower() for item in transformed]
        elif op == "upper":
            transformed = [item.upper() for item in transformed]
        elif op == "deduplicate":
            transformed = list(dict.fromkeys(transformed))
        elif op == "sort":
            transformed = sorted(transformed)

    return {
        "action": "batch_transform",
        "input_count": len(items),
        "output_count": len(transformed),
        "operations": operations,
        "items": transformed,
    }


def process_payload(payload: dict) -> dict:
    action = payload.get("action", "echo")
    if action == "sleep":
        duration = int(payload.get("seconds", 1))
        time.sleep(max(duration, 0))
        return {"action": action, "slept_seconds": duration}
    if action == "sum":
        numbers = payload.get("numbers", [])
        return {"action": action, "total": sum(numbers)}
    if action == "uppercase":
        return {"action": action, "value": str(payload.get("value", "")).upper()}
    if action == "fail":
        raise RuntimeError(payload.get("message", "Intentional failure"))
    if action == "webhook":
        return _handle_webhook(payload)
    if action == "report":
        return _handle_report(payload)
    if action == "batch_transform":
        return _handle_batch_transform(payload)
    return {"action": action, "echo": payload, "processed_at": datetime.now(timezone.utc).isoformat()}


def process_claimed_job(db: Session, job: Job) -> None:
    # Idempotent Execution Guard: If the job was already completed, skip re-execution
    if job.status == "completed":
        logger.warning("Job %s already marked completed. Skipping redundant execution (idempotency guard).", job.id)
        return

    worker_id = job.worker_id or WORKER_ID
    started = time.perf_counter()
    logger.info("Processing job %s [priority=%s, correlation_id=%s, token=%s]", job.id, job.priority, job.correlation_id, job.execution_token)
    try:
        result = process_payload(job.payload)
        update_job_status(db, job, "completed", result=result, worker_id=worker_id)
        log_attempt(db, job, job.attempts, "completed", worker_id=worker_id, correlation_id=job.correlation_id)
    except Exception as exc:
        error_message = str(exc)
        logger.error("Job %s failed: %s [correlation_id=%s]", job.id, error_message, job.correlation_id)
        log_attempt(db, job, job.attempts, "failed", error_message=error_message, worker_id=worker_id, correlation_id=job.correlation_id)
        if job.attempts < job.max_attempts:
            job.status = "retrying"
            job.last_error = error_message
            job.run_at = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(seconds=settings.retry_delay_seconds)
            db.add(job)
            db.commit()
        else:
            update_job_status(db, job, "dead_letter", error=error_message, worker_id=worker_id)
    finally:
        job_processing_seconds.observe(time.perf_counter() - started)


def consume_with_rabbitmq() -> None:
    def handler(message: QueueMessage) -> None:
        if SHUTDOWN_REQUESTED:
            return
            
        with session_scope() as db:
            job = get_job(db, message.job_id)
            if not job:
                return
            if job.status == "completed":
                logger.info("Job %s already completed. Acknowledging message without duplicate execution.", job.id)
                return
            if job.status not in {"queued", "retrying", "scheduled"}:
                logger.info("Job %s currently in status '%s'; ignoring redelivery.", job.id, job.status)
                return
            job.correlation_id = message.correlation_id or job.correlation_id
            
            from app.tracing import extract_trace_context, trace_span
            parent_ctx = extract_trace_context(message.headers)
            with trace_span("worker.process_job", attributes={"job.id": job.id, "job.priority": job.priority}, parent_context=parent_ctx):
                try:
                    mark_job_running(db, job, worker_id=WORKER_ID)
                except ValueError as exc:
                    logger.info("Skipping job %s claim race: %s", job.id, exc)
                    return
                process_claimed_job(db, job)

    backoff_seconds = 2
    while not SHUTDOWN_REQUESTED:
        try:
            broker.consume(handler)
            backoff_seconds = 2
        except Exception as exc:
            if SHUTDOWN_REQUESTED:
                break
            logger.warning("RabbitMQ consumer disconnected (%s). Retrying in %ss...", exc, backoff_seconds)
            broker._reset_connection()
            time.sleep(backoff_seconds)
            backoff_seconds = min(backoff_seconds * 2, 30)


def poll_database() -> None:
    logger.info("Worker %s started in polling mode", WORKER_ID)
    worker_active_gauge.inc()
    try:
        while not SHUTDOWN_REQUESTED:
            try:
                with session_scope() as db:
                    job = claim_next_job(db, worker_id=WORKER_ID)
                    if job:
                        process_claimed_job(db, job)
                        continue
            except Exception as exc:
                logger.warning("Worker polling tick error: %s", exc)
            time.sleep(settings.worker_poll_interval_seconds)
    finally:
        worker_active_gauge.dec()


def main() -> None:
    from app.database import Base, engine
    from app.tracing import setup_telemetry

    if settings.auto_create_tables:
        try:
            Base.metadata.create_all(bind=engine)
        except Exception as exc:
            logger.warning("Worker table initialization deferred: %s", exc)

    setup_telemetry(service_name="dtp-worker")
    logger.info("Starting worker %s", WORKER_ID)
    if settings.enable_rabbitmq:
        try:
            worker_active_gauge.inc()
            consume_with_rabbitmq()
        finally:
            worker_active_gauge.dec()
    else:
        poll_database()


if __name__ == "__main__":
    main()
