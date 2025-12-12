import time
import asyncio
from fastapi import FastAPI, Request, HTTPException, Depends, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from fastapi import BackgroundTasks
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy import Boolean, Column, Integer, String, select
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlmodel import SQLModel, Field
from fastapi import Body
import httpx
from typing import List, Optional
from playwright.async_api import async_playwright

DATABASE_URL = "sqlite+aiosqlite:///./tasks.db"
JSONPLACEHOLDER_TODOS_URL = "https://jsonplaceholder.typicode.com/todos"
CURRENT_TODO_ID: int = 1
MAX_TODO_ID: int = 300
app = FastAPI(title="TODO API", version="1.0")
Base = declarative_base()
engine = create_async_engine(DATABASE_URL, echo=False)
DBSession = sessionmaker(bind=engine, autoflush=False, autocommit=False, class_ = AsyncSession)
bg_task: Optional[asyncio.Task] = None

class ConnectionManager:
    def __init__(self):
        self.active_connection: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connection.append(websocket)

    async def handle(self, data, websocket):
        if data == "spec":
            await websocket.send_text("SPEC OK!")
        elif data == "close":
            await self.disconnect(websocket)
        else:
            await websocket.send_text(data * 10)

    async def disconnect(self, websocket: WebSocket):
        await websocket.close()
        self.active_connection.remove(websocket)

    #рассылка бродкаста
    async def broadcast(self, data: str):
        for ws in self.active_connection:
            await ws.send_text(data)

manager = ConnectionManager()

class TaskModel(SQLModel, table=True):
    __tablename__ = "tasks"

    id: int | None = Field(primary_key=True)
    title: str
    description: str
    done: bool = False

class TaskCreate(BaseModel):
    title: str
    description: str

class TaskUpdate(TaskCreate):
    title: str
    description: str
    done: bool = False

class Task(TaskUpdate):
    id: int

tasks: list[Task] = []
next_id = 1

#создание таблиц
async def get_db():
    db = DBSession()
    try:
        yield db
    finally:
        await db.close()

# Получить одну задачу по id из внешнего API
async def fetch_todo(todo_id: int) -> dict:
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.get(f"{JSONPLACEHOLDER_TODOS_URL}/{todo_id}")
        resp.raise_for_status()
        return resp.json()

# Сохранить задачу в БД асинхронно.
async def save_todo_to_db(item: dict, db: AsyncSession):
    try:
        title = str(item.get("title", "")).strip()
        completed = bool(item.get("completed", False))
        if not title:
            return

        existing = await db.execute(select(TaskModel).where(TaskModel.title == title))
        task_obj = existing.scalars().first()

        if task_obj:
            task_obj.done = completed
            db.add(task_obj)
            action = "updated"
        else:
            ext_id = item.get("id")
            desc = f"from jsonplaceholder (id: {ext_id})" if ext_id is not None else ""
            task_obj = TaskModel(title=title, description=desc, done=completed)
            db.add(task_obj)
            action = "inserted"

        await db.commit()
        print(f"DB: {action} '{title}' (done={completed})")
        return task_obj
    except Exception as e:
        await db.rollback()
        print(f"{e}")
        raise


async def periodic_loader():
    global CURRENT_TODO_ID
    while True:
        try:
            db = DBSession()
            try:
                item = await fetch_todo(CURRENT_TODO_ID)
                await save_todo_to_db(item, db)
                print(f"Фон: загружена задача ID={CURRENT_TODO_ID}")

                CURRENT_TODO_ID += 1
                if CURRENT_TODO_ID > MAX_TODO_ID:
                    CURRENT_TODO_ID = 1

            finally:
                await db.close()

        except Exception as e:
            print(f"{e}")

        await asyncio.sleep(1)


@app.on_event("startup")
async def on_startup():
    async with engine.begin() as conn:
        await conn.run_sync(
            SQLModel.metadata.create_all
        )

    global bg_task
    if not bg_task or bg_task.done():
        loop = asyncio.get_event_loop()
        bg_task = loop.create_task(periodic_loader())
        print("Фоновая задача автоматически запущена при старте")

app.add_middleware(
       CORSMiddleware,
      allow_origins=["*"],
      allow_methods=["*"],
      allow_headers=["*"]
)

@app.middleware("http")
async def log_requests(request: Request, call_next):
    start_time = time.time()
    response = await call_next(request)
    process_time = time.time() - start_time
    response.headers["X-Process_Time"] = str(process_time)
    print(f"Request to {request.url.path} processed in {process_time:.4f} seconds")

    return response

tasks:list[Task] = []
next_id = 1

#REST API для управления списком задач (TODO-list)
#список задач
@app.get("/tasks", response_model=list[TaskModel])
async def get_tasks(db:DBSession=Depends(get_db)):
    stmt = select(TaskModel)
    result = await db.execute(stmt)
    return result.scalars()

#получить задачу
@app.get("/tasks/{task_id}", response_model=Task)
async def get_task(task_id: int,  db: DBSession = Depends(get_db)):
    task = await db.get(TaskModel, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return task

#создать задачу
@app.post("/tasks")
async def create_task(task: TaskCreate, db:DBSession=Depends(get_db)):
    new_task = TaskModel(title = task.title, description = task.description)
    db.add(new_task)
    await db.commit()
    await db.refresh(new_task)

    return new_task

#полное обновление задачи задачу
@app.put("/tasks/{task_id}", response_model=TaskModel)
async def update_task(task_id: int, updated: TaskUpdate, db: DBSession = Depends(get_db)):
    task = await db.get(TaskModel, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    for k, v in updated.model_dump().items():
        setattr(task, k, v)

    db.add(task)
    await db.commit()
    await db.refresh(task)

    return task

#частичное обновление задачи
@app.patch("/tasks/{task_id}", response_model=TaskModel)
async def patch_task(task_id: int, updated: dict = Body(...), db: DBSession = Depends(get_db)):
    task = await db.get(TaskModel, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    for key, value in updated.items():
        if hasattr(task, key):
            setattr(task, key, value)

    db.add(task)
    await db.commit()
    await db.refresh(task)

    return task

#удаление задачи
@app.delete("/tasks/{task_id}", status_code=204)
async def delete_task(task_id: int, db:DBSession=Depends(get_db)):
        task = await db.get(TaskModel, task_id)
        if not task:
            raise HTTPException(status_code=404, detail="Task not found")
        
        task_info = f"Task deleted: {task.id} - {task.title}"

        await db.delete(task)
        await db.commit()

#принудительный вызов фоновой задачи
@app.post("/task-generator/run")
async def start_background(background_tasks: BackgroundTasks):
    global bg_task
    if bg_task and not bg_task.done():
        return {"message": "Фоновая задача уже запущена"}

    loop = asyncio.get_event_loop()
    bg_task = loop.create_task(periodic_loader())

    return {"message": "Фоновая задача запущена"}

class Product(BaseModel):
    name: str
    price: str
    link: str

class CitilinkParser:
    BASE_URL = 'https://www.citilink.ru'

    async def start(self):
        self.playwright = await async_playwright().start()
        launch_options = {
            'headless': True,
            'args': [
                '--no-sandbox',
                '--disable-dev-shm-usage',
                '--disable-setuid-sandbox',
                '--single-process',
            ]
        }

        self.browser = await self.playwright.chromium.launch(**launch_options)
        context = await self.browser.new_context()
        self.page = await context.new_page()

    async def load_page(self, url):
        await self.page.goto(url)
        await self.page.wait_for_selector(
            '[data-meta-name="SnippetProductVerticalLayout"]',
            timeout=15_000
        )

    async def parse_products(self) -> list[Product]:
        products = []
        cards = await self.page.query_selector_all(
            '[data-meta-name="SnippetProductVerticalLayout"]',
        )
        print(f"Найдено товаров: {len(cards)}")

        for card in cards:
            name_el = await card.query_selector(
                '[data-meta-name="Snippet__title"]'
            )
            name = await name_el.inner_text() if name_el else ""

            link_el = await card.query_selector('a[href*="/product/"]')
            href = await link_el.get_attribute("href") if link_el else ""

            link = self.BASE_URL + href if href else ""

            price_el = await card.query_selector(
                "[data-meta-price]"
            )

            price = await price_el.get_attribute("data-meta-price") if price_el else ""

            products.append(
                Product(
                    name=name,
                    link=link,
                    price=price
                )
            )

        return products

@app.get("/parser")
async def parser(background_task: BackgroundTasks):
    citi_parser = CitilinkParser()

    async def func(x):
        await citi_parser.start()
        await citi_parser.load_page(x)
        products = await citi_parser.parse_products()
        print(products)

    async def paginator(url, max_pages):
        for page in range(max_pages):
            new_url = url + f"?p={page + 1}"
            await func(new_url)

    category_url = "https://www.citilink.ru/catalog/smartfony"
    background_task.add_task(paginator, category_url, max_pages=5)
    
    await manager.broadcast("Парсинг Citilink запущен")
    
    return {
        "message": "Парсер запущен в фоне"
    }

#websocket
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)

    async def tick():
        while True:
            await websocket.send_text("FOO!")
            await asyncio.sleep(10)
    asyncio.create_task(tick())
    try:
        while True:
            data = await websocket.receive_text()
            await manager.handle(data, websocket)

    except WebSocketDisconnect:
        await manager.disconnect(websocket)

@app.websocket("/ws/tasks")
async def websocket_tasks_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    # Отправляем текущий статус фоновой задачи
    global bg_task
    if bg_task and not bg_task.done():
        await websocket.send_text(f"Фоновая задача работает (ID={CURRENT_TODO_ID}/{MAX_TODO_ID})")
    else:
        await websocket.send_text("Фоновая задача не запущена")

    try:
        while True:
            data = await websocket.receive_text()
            await manager.handle(data, websocket)
    except WebSocketDisconnect:
        await manager.disconnect(websocket)






