import json
import uuid
from datetime import datetime, timezone
import aio_pika
from aio_pika import Message, DeliveryMode

class EventPublisher:
    def __init__(self, rabbitmq_url: str):
        self.rabbitmq_url = rabbitmq_url
        self.connection = None
        self.channel = None

    async def connect(self):
        self.connection = await aio_pika.connect_robust(self.rabbitmq_url)
        self.channel = await self.connection.channel()
        await self.channel.declare_exchange("project.events", aio_pika.ExchangeType.TOPIC, durable=True)

    async def publish(self, event_type: str, payload: dict, routing_key: str = None):
        if not self.channel:
            await self.connect()
        if routing_key is None:
            routing_key = event_type
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "version": 1,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "payload": payload
        }
        message = Message(
            body=json.dumps(event).encode(),
            delivery_mode=DeliveryMode.PERSISTENT
        )
        # публикуем в exchange с routing_key вида "event.UserCreated"
        await self.channel.default_exchange.publish(message, routing_key=f"event.{routing_key}")
        print(f"Published {event_type} with routing_key event.{routing_key}")

    async def close(self):
        if self.connection:
            await self.connection.close()