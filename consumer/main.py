import asyncio
import json
import aio_pika
import aiosqlite
import os

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
READ_DB_PATH = "./read.db"

async def init_read_db():
    async with aiosqlite.connect(READ_DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS read_users (
                id INTEGER PRIMARY KEY,
                login TEXT,
                first_name TEXT,
                last_name TEXT,
                email TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS read_projects (
                id INTEGER PRIMARY KEY,
                name TEXT,
                description TEXT,
                owner_id INTEGER,
                owner_name TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS read_tasks (
                id INTEGER PRIMARY KEY,
                project_id INTEGER,
                project_name TEXT,
                title TEXT,
                description TEXT,
                assignee_id INTEGER,
                assignee_name TEXT,
                status TEXT,
                priority TEXT
            )
        """)
        await db.commit()

async def update_read_model(event_type, payload):
    async with aiosqlite.connect(READ_DB_PATH) as db:
        if event_type == "UserCreated":
            await db.execute(
                "INSERT OR REPLACE INTO read_users (id, login, first_name, last_name, email) VALUES (?, ?, ?, ?, ?)",
                (payload["user_id"], payload["login"], payload["first_name"], payload["last_name"], payload["email"])
            )
        elif event_type == "ProjectCreated":
            # Для денормализации нужно имя владельца, но в событии нет owner_name – можно взять из read_users
            owner = await db.execute("SELECT first_name || ' ' || last_name FROM read_users WHERE id = ?", (payload["owner_id"],))
            owner_name = (await owner.fetchone())[0] if owner else None
            await db.execute(
                "INSERT OR REPLACE INTO read_projects (id, name, description, owner_id, owner_name) VALUES (?, ?, ?, ?, ?)",
                (payload["project_id"], payload["name"], payload["description"], payload["owner_id"], owner_name)
            )
        elif event_type == "TaskCreated":
            # получить project_name и assignee_name
            proj = await db.execute("SELECT name FROM read_projects WHERE id = ?", (payload["project_id"],))
            project_name = (await proj.fetchone())[0] if proj else None
            assignee_name = None
            if payload.get("assignee_id"):
                user = await db.execute("SELECT first_name || ' ' || last_name FROM read_users WHERE id = ?", (payload["assignee_id"],))
                assignee_name = (await user.fetchone())[0] if user else None
            await db.execute("""
                INSERT OR REPLACE INTO read_tasks 
                (id, project_id, project_name, title, description, assignee_id, assignee_name, status, priority)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                payload["task_id"], payload["project_id"], project_name,
                payload["title"], payload["description"], payload.get("assignee_id"),
                assignee_name, payload["status"], payload["priority"]
            ))
        await db.commit()
    print(f"Read model updated for {event_type}")

async def process_message(message: aio_pika.IncomingMessage):
    async with message.process():
        body = json.loads(message.body.decode())
        event_type = body["event_type"]
        payload = body["payload"]
        print(f"Received event: {event_type}")
        await update_read_model(event_type, payload)

async def main():
    await init_read_db()
    connection = await aio_pika.connect_robust(RABBITMQ_URL)
    channel = await connection.channel()
    await channel.declare_exchange("project.events", aio_pika.ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue("readmodel.queue", durable=True)
    await queue.bind("project.events", routing_key="event.*")
    await queue.consume(process_message)
    print("Consumer started. Waiting for events...")
    await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())