import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from typing import Optional

from shared.event_publisher import EventPublisher
from api.database import get_async_session, engine, Base
from api.models import User, Project, Task

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    app.state.publisher = EventPublisher("amqp://guest:guest@rabbitmq:5672/")
    await app.state.publisher.connect()
    yield
    await app.state.publisher.close()
    await engine.dispose()

app = FastAPI(lifespan=lifespan)

# ----- Commands (write) + publish events -----

@app.post("/users")
async def create_user(login: str, first_name: str, last_name: str, email: str, db: AsyncSession = Depends(get_async_session)):
    # check duplicate login
    existing = await db.execute(select(User).where(User.login == login))
    if existing.scalar_one_or_none():
        raise HTTPException(400, "Login already exists")
    user = User(login=login, first_name=first_name, last_name=last_name, email=email)
    db.add(user)
    await db.commit()
    await db.refresh(user)
    await app.state.publisher.publish("UserCreated", {
        "user_id": user.id,
        "login": user.login,
        "first_name": user.first_name,
        "last_name": user.last_name,
        "email": user.email,
        "created_at": user.created_at.isoformat()
    })
    return {"id": user.id, "login": user.login}

@app.post("/projects")
async def create_project(name: str, description: str, owner_id: int, db: AsyncSession = Depends(get_async_session)):
    # check owner exists
    owner = await db.get(User, owner_id)
    if not owner:
        raise HTTPException(404, "Owner not found")
    project = Project(name=name, description=description, owner_id=owner_id)
    db.add(project)
    await db.commit()
    await db.refresh(project)
    await app.state.publisher.publish("ProjectCreated", {
        "project_id": project.id,
        "name": project.name,
        "description": project.description,
        "owner_id": project.owner_id,
        "created_at": project.created_at.isoformat()
    })
    return {"id": project.id, "name": project.name}

@app.post("/tasks")
async def create_task(project_id: int, title: str, description: str, assignee_id: Optional[int] = None,
                      priority: str = "medium", db: AsyncSession = Depends(get_async_session)):
    project = await db.get(Project, project_id)
    if not project:
        raise HTTPException(404, "Project not found")
    if assignee_id:
        assignee = await db.get(User, assignee_id)
        if not assignee:
            raise HTTPException(404, "Assignee not found")
    task = Task(project_id=project_id, title=title, description=description, assignee_id=assignee_id, priority=priority)
    db.add(task)
    await db.commit()
    await db.refresh(task)
    await app.state.publisher.publish("TaskCreated", {
        "task_id": task.id,
        "project_id": task.project_id,
        "title": task.title,
        "description": task.description,
        "assignee_id": task.assignee_id,
        "status": task.status,
        "priority": task.priority,
        "created_at": task.created_at.isoformat()
    })
    return {"id": task.id, "title": task.title}

# ----- Queries (read) - в реальном CQRS они идут в read модель, здесь для демонстрации используем основную БД -----

@app.get("/users/by-login/{login}")
async def get_user_by_login(login: str, db: AsyncSession = Depends(get_async_session)):
    result = await db.execute(select(User).where(User.login == login))
    user = result.scalar_one_or_none()
    if not user:
        raise HTTPException(404, "User not found")
    return {"id": user.id, "login": user.login, "first_name": user.first_name, "last_name": user.last_name, "email": user.email}

@app.get("/projects/by-name/{name}")
async def get_project_by_name(name: str, db: AsyncSession = Depends(get_async_session)):
    result = await db.execute(select(Project).where(Project.name == name))
    project = result.scalar_one_or_none()
    if not project:
        raise HTTPException(404, "Project not found")
    return {"id": project.id, "name": project.name, "description": project.description, "owner_id": project.owner_id}

@app.get("/projects")
async def list_projects(db: AsyncSession = Depends(get_async_session)):
    result = await db.execute(select(Project))
    projects = result.scalars().all()
    return [{"id": p.id, "name": p.name, "description": p.description} for p in projects]

@app.get("/projects/{project_id}/tasks")
async def get_tasks_by_project(project_id: int, db: AsyncSession = Depends(get_async_session)):
    result = await db.execute(select(Task).where(Task.project_id == project_id))
    tasks = result.scalars().all()
    return [{"id": t.id, "title": t.title, "status": t.status, "priority": t.priority} for t in tasks]

@app.get("/tasks/{task_code}")  # task_code = task_id для простоты
async def get_task_by_code(task_code: int, db: AsyncSession = Depends(get_async_session)):
    task = await db.get(Task, task_code)
    if not task:
        raise HTTPException(404, "Task not found")
    return {"id": task.id, "project_id": task.project_id, "title": task.title, "description": task.description,
            "assignee_id": task.assignee_id, "status": task.status, "priority": task.priority}