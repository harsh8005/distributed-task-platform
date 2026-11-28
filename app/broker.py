from __future__ import annotations

from contextlib import suppress
import json
import logging
from dataclasses import asdict, dataclass, field
from typing import Callable

from app.config import get_settings

settings = get_settings()
logger = logging.getLogger("dtp.broker")


@dataclass(slots=True)
class QueueMessage:
    job_id: str
    event: str = "process"
    correlation_id: str | None = None
    priority: int = 5
    headers: dict[str, str] = field(default_factory=dict)



class BrokerClient:
    def __init__(self) -> None:
        self.enabled = settings.enable_rabbitmq
        self._connection = None

    def _reset_connection(self) -> None:
        if self._connection is not None:
            with suppress(Exception):
                if getattr(self._connection, "is_open", False):
                    self._connection.close()
            self._connection = None

    def _connect(self):
        if not self.enabled:
            return None
        try:
            import pika

            params = pika.URLParameters(settings.rabbitmq_url)
            self._connection = pika.BlockingConnection(params)
            return self._connection
        except Exception as exc:
            logger.warning("RabbitMQ connection attempt failed: %s", exc)
            self._connection = None
            return None

    def publish(self, message: QueueMessage, queue_name: str | None = None) -> bool:
        if not self.enabled:
            return False
        queue = queue_name or settings.queue_name
        connection = self._connection if getattr(self._connection, "is_open", False) else self._connect()
        if not connection:
            return False
        try:
            import pika

            channel = connection.channel()
            channel.queue_declare(queue=queue, durable=True, arguments={"x-max-priority": 10})
            channel.basic_publish(
                exchange="",
                routing_key=queue,
                body=json.dumps(asdict(message)).encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    priority=min(max(message.priority, 1), 10),
                    headers=message.headers or {},
                ),
            )
            return True
        except Exception as exc:
            logger.warning("RabbitMQ publish failed; resetting connection: %s", exc)
            self._reset_connection()
            return False

    def consume(self, handler: Callable[[QueueMessage], None], queue_name: str | None = None) -> None:
        if not self.enabled:
            raise RuntimeError("RabbitMQ is disabled")

        queue = queue_name or settings.queue_name
        connection = self._connection if getattr(self._connection, "is_open", False) else self._connect()
        if not connection:
            raise RuntimeError("Unable to connect to RabbitMQ")

        channel = connection.channel()
        channel.queue_declare(queue=queue, durable=True, arguments={"x-max-priority": 10})
        channel.basic_qos(prefetch_count=1)

        def on_message(_ch, method, properties, body):
            payload = json.loads(body.decode("utf-8"))
            if properties.headers and "headers" not in payload:
                payload["headers"] = {str(k): str(v) for k, v in properties.headers.items()}
            if properties.priority is not None and "priority" not in payload:
                payload["priority"] = properties.priority
            handler(QueueMessage(**payload))
            _ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(queue=queue, on_message_callback=on_message)
        try:
            channel.start_consuming()
        finally:
            self._reset_connection()


broker = BrokerClient()

