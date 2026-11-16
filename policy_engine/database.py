import os
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
try:
    import redis.asyncio as redis
except ModuleNotFoundError:
    redis = None  # type: ignore[assignment]

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./orchestreca.db")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

try:
    engine = create_async_engine(
        DATABASE_URL,
        echo=False,
        # Wait rather than fail when the audit writer and an API request contend
        # for the SQLite write lock.
        connect_args={"timeout": 30},
    )
    AsyncSessionLocal = sessionmaker(
        bind=engine, class_=AsyncSession, expire_on_commit=False
    )
except ModuleNotFoundError:
    engine = None  # type: ignore[assignment]
    AsyncSessionLocal = None  # type: ignore[assignment]

async def get_db():
    async with AsyncSessionLocal() as session:
        yield session

async def get_redis():
    redis_client = redis.from_url(REDIS_URL)
    try:
        yield redis_client
    finally:
        await redis_client.aclose()

async def init_db():
    from .models import Base
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
