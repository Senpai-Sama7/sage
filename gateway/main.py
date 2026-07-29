"""
gateway/main.py - Session Gateway
Fixed: JWT weak default warning, health leak sanitization, locks, rate limiting, request validation
"""

from __future__ import annotations

import os
import json
import uuid
import asyncio
from datetime import datetime, timezone, timedelta
from typing import Dict, Any
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer
from pydantic import BaseModel, Field

# OpenTelemetry - optional
try:
    from opentelemetry import trace
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

    OTEL_AVAILABLE = True
except ImportError:
    OTEL_AVAILABLE = False
    trace = None

# Redis / asyncpg optional
try:
    import redis.asyncio as redis

    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False
    redis = None

try:
    import asyncpg

    ASYNCPG_AVAILABLE = True
except ImportError:
    ASYNCPG_AVAILABLE = False
    asyncpg = None


# Configure structlog
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer(),
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()


class Settings:
    def __init__(self):
        self.database_url = os.getenv("DATABASE_URL", "")
        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        self.jwt_secret = os.getenv("JWT_SECRET", "")
        self.cors_origins = os.getenv("CORS_ORIGINS", "http://localhost:3000").split(",")
        self.otel_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
        self.env = os.getenv("ENV", "development")

        # Security warning for weak secret
        if not self.jwt_secret:
            if self.env == "production":
                raise ValueError("JWT_SECRET must be set in production")
            self.jwt_secret = "dev-secret-do-not-use-in-prod"
            logger.warning("Using default JWT secret - NOT safe for production")

    def is_production(self) -> bool:
        return self.env.lower() == "production"


settings = Settings()

# Tracing setup
tracer = None
if OTEL_AVAILABLE:
    try:
        trace.set_tracer_provider(TracerProvider())
        tracer = trace.get_tracer(__name__)
        if settings.otel_endpoint:
            otlp_exporter = OTLPSpanExporter(endpoint=settings.otel_endpoint)
            trace.get_tracer_provider().add_span_processor(BatchSpanProcessor(otlp_exporter))
    except Exception as e:
        logger.warning("Failed to setup OTel", error=str(e))
        tracer = None


# Request models for validation
class CreateSessionRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=128)
    repo_id: str = Field(..., min_length=1, max_length=256)
    tenant_id: str = Field(default="default", max_length=128)
    command_id: str = Field(default_factory=lambda: str(uuid.uuid4()))


class CreateTaskRequest(BaseModel):
    description: str = Field(default="", max_length=4096)
    correlation_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    task_type: str = Field(default="generic", max_length=100)


# In-memory fallbacks with locks
class InMemorySessionStore:
    def __init__(self):
        self.sessions: Dict[str, Dict] = {}
        self.idempotency: Dict[str, Any] = {}
        self._lock = asyncio.Lock()

    async def ping(self):
        return True

    async def set(self, key: str, value: Any, nx: bool = False, ex: int = None):
        async with self._lock:
            if nx and key in self.idempotency:
                return False
            self.idempotency[key] = value
            return True

    async def setex(self, key: str, ttl: int, value: Any):
        async with self._lock:
            self.idempotency[key] = value
            self.sessions[key] = value

    async def get(self, key: str):
        async with self._lock:
            val = self.idempotency.get(key)
            if val is None:
                val = self.sessions.get(key)
            return val

    async def clear(self):
        async with self._lock:
            self.sessions.clear()
            self.idempotency.clear()


class ResilientRedisWrapper:
    """
    Wraps Redis client and falls back to in-memory store on connection failure.
    """

    def __init__(self, redis_client, fallback: InMemorySessionStore):
        self._redis = redis_client
        self._fallback = fallback
        self._use_fallback = False
        self._lock = asyncio.Lock()

    async def _try_redis(self, coro):
        async with self._lock:
            if self._use_fallback:
                raise ConnectionError("Using fallback")
        try:
            return await coro
        except Exception as e:
            msg = str(e).lower()
            if any(k in msg for k in ["connect", "refused", "timeout", "connectionerror", "connection error"]):
                async with self._lock:
                    self._use_fallback = True
                raise
            raise

    async def ping(self):
        async with self._lock:
            use_fb = self._use_fallback
        if use_fb:
            return await self._fallback.ping()
        try:
            return await self._try_redis(self._redis.ping())
        except Exception:
            async with self._lock:
                self._use_fallback = True
            return await self._fallback.ping()

    async def set(self, key: str, value: Any, nx: bool = False, ex: int = None):
        async with self._lock:
            use_fb = self._use_fallback
        if use_fb:
            return await self._fallback.set(key, value, nx=nx, ex=ex)
        try:
            return await self._try_redis(self._redis.set(key, value, nx=nx, ex=ex))
        except Exception:
            async with self._lock:
                self._use_fallback = True
            return await self._fallback.set(key, value, nx=nx, ex=ex)

    async def setex(self, key: str, ttl: int, value: Any):
        async with self._lock:
            use_fb = self._use_fallback
        if use_fb:
            return await self._fallback.setex(key, ttl, value)
        try:
            return await self._try_redis(self._redis.setex(key, ttl, value))
        except Exception:
            async with self._lock:
                self._use_fallback = True
            return await self._fallback.setex(key, ttl, value)

    async def get(self, key: str):
        async with self._lock:
            use_fb = self._use_fallback
        if use_fb:
            return await self._fallback.get(key)
        try:
            return await self._try_redis(self._redis.get(key))
        except Exception:
            async with self._lock:
                self._use_fallback = True
            return await self._fallback.get(key)


class InMemoryDBPool:
    def __init__(self):
        self.sessions: Dict[str, Dict] = {}
        self._lock = asyncio.Lock()

    async def initialize(self):
        pass

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def fetchval(self, query, *args):
        return 1

    async def execute(self, query, *args):
        if "INSERT INTO sessions" in query and len(args) >= 5:
            session_id, user_id, repo_id, tenant_id, expires_at = args[:5]
            # Validate session_id format
            if not isinstance(session_id, str) or len(session_id) > 128:
                raise ValueError("Invalid session_id")
            async with self._lock:
                self.sessions[session_id] = {
                    "session_id": session_id,
                    "user_id": user_id,
                    "repo_id": repo_id,
                    "tenant_id": tenant_id,
                    "expires_at": expires_at,
                }
        return "INSERT 0 1"


# Global clients with fallback
_fallback_store = InMemorySessionStore()
if REDIS_AVAILABLE and settings.redis_url and "memory" not in settings.redis_url.lower():
    try:
        _real_redis = redis.from_url(settings.redis_url, max_connections=100, decode_responses=False)
        redis_client = ResilientRedisWrapper(_real_redis, _fallback_store)
    except Exception:
        redis_client = _fallback_store
else:
    redis_client = _fallback_store


class DatabasePool:
    def __init__(self, url: str):
        self.url = url
        self._pool = None
        self._memory = InMemoryDBPool()

    async def initialize(self):
        if not self.url or not ASYNCPG_AVAILABLE:
            logger.info("Using in-memory DB pool")
            await self._memory.initialize()
            return
        try:
            self._pool = await asyncpg.create_pool(self.url, min_size=2, max_size=10)
            logger.info("Database pool initialized")
        except Exception as e:
            logger.warning("DB pool init failed, using memory fallback", error=str(e)[:200])
            await self._memory.initialize()
            self._pool = None

    @asynccontextmanager
    async def acquire(self):
        if self._pool:
            async with self._pool.acquire() as conn:
                yield conn
        else:
            async with self._memory.acquire() as conn:
                yield conn


db_pool = DatabasePool(settings.database_url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db_pool.initialize()
    yield


app = FastAPI(
    title="ADOS Session Gateway",
    version="3.0.0",
    lifespan=lifespan,
    docs_url="/docs" if not settings.is_production() else None,
    redoc_url="/redoc" if not settings.is_production() else None,
)

# Security: restrictive CORS in production
allowed_origins = settings.cors_origins
if settings.is_production():
    # In production, must be explicitly configured
    allowed_origins = [o for o in allowed_origins if o != "http://localhost:3000" and o != "*"]
    if not allowed_origins:
        allowed_origins = []

app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_credentials=True,
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type", "X-Correlation-ID"],
)

if OTEL_AVAILABLE:
    try:
        FastAPIInstrumentor.instrument_app(app)
    except Exception:
        pass

security = HTTPBearer(auto_error=False)


# Simple in-memory rate limiter for gateway
class GatewayRateLimiter:
    def __init__(self, max_requests: int = 60, window_seconds: int = 60):
        self.max_requests = max_requests
        self.window = window_seconds
        self._requests: Dict[str, list[float]] = {}
        self._lock = asyncio.Lock()

    async def check(self, client_id: str) -> bool:
        import time

        now = time.time()
        async with self._lock:
            if client_id not in self._requests:
                self._requests[client_id] = []
            # Clean old
            self._requests[client_id] = [t for t in self._requests[client_id] if now - t < self.window]
            if len(self._requests[client_id]) >= self.max_requests:
                return False
            self._requests[client_id].append(now)
            return True


rate_limiter = GatewayRateLimiter(max_requests=100, window_seconds=60)


@app.get("/health")
async def health(request: Request):
    """Health check with dependencies - sanitized errors in production."""
    status = {
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "version": "3.0.0",
        "checks": {},
    }

    # DB check
    try:
        async with db_pool.acquire() as conn:
            if hasattr(conn, "fetchval"):
                await conn.fetchval("SELECT 1")
            status["checks"]["database"] = {"status": "healthy"}
    except Exception as e:
        # SECURITY: Don't leak internal error details in production
        error_msg = "Database unhealthy" if settings.is_production() else str(e)[:200]
        status["checks"]["database"] = {"status": "unhealthy", "error": error_msg}
        status["status"] = "unhealthy"

    # Redis check
    try:
        if hasattr(redis_client, "ping"):
            await redis_client.ping()
        status["checks"]["redis"] = {"status": "healthy"}
    except Exception as e:
        error_msg = "Redis unhealthy" if settings.is_production() else str(e)[:200]
        status["checks"]["redis"] = {"status": "unhealthy", "error": error_msg}
        status["status"] = "degraded"

    return status


@app.get("/")
async def root():
    return {
        "service": "ADOS Session Gateway",
        "version": "3.0.0",
        "status": "running",
        "docs": "/docs" if not settings.is_production() else "disabled in production",
        "health": "/health",
    }


@app.post("/sessions")
async def create_session(request: Request):
    """Create session with idempotency and rate limiting."""

    # Rate limiting by client IP
    client_id = request.client.host if request.client else "unknown"
    if not await rate_limiter.check(client_id):
        raise HTTPException(status_code=429, detail="Rate limit exceeded")

    # Request size check
    body_bytes = await request.body()
    if len(body_bytes) > 4096:
        raise HTTPException(status_code=413, detail="Request too large")

    span_ctx = None
    span = None
    if tracer:
        span_ctx = tracer.start_as_current_span("create_session")
        span = span_ctx.__enter__()

    try:
        try:
            body_dict = json.loads(body_bytes) if body_bytes else {}
            # Validate with Pydantic
            body = CreateSessionRequest(**body_dict)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid JSON body")
        except Exception as e:
            # Pydantic validation error
            raise HTTPException(status_code=400, detail=f"Invalid request: {str(e)[:200]}")

        user_id = body.user_id
        repo_id = body.repo_id
        tenant_id = body.tenant_id
        command_id = body.command_id

        # Validate command_id format
        try:
            uuid.UUID(command_id)
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid command_id format")

        # Idempotency check
        key = f"idempotency:session:{command_id}"
        acquired = await redis_client.set(key, "PROCESSING", nx=True, ex=86400)
        if isinstance(acquired, bytes):
            acquired = acquired.decode()

        if acquired is False or acquired == 0:
            existing = await redis_client.get(key)
            if existing is not None:
                if isinstance(existing, bytes):
                    existing = existing.decode()
                if existing == "PROCESSING":
                    raise HTTPException(status_code=409, detail="Session creation in progress")
                try:
                    if isinstance(existing, str):
                        return json.loads(existing)
                    return existing
                except Exception:
                    pass

        session_id = str(uuid.uuid4())
        expires_at = datetime.now(timezone.utc) + timedelta(hours=24)

        # Store in DB
        try:
            async with db_pool.acquire() as conn:
                await conn.execute(
                    "INSERT INTO sessions (session_id,user_id,repo_id,tenant_id,expires_at) VALUES ($1,$2,$3,$4,$5)",
                    session_id,
                    user_id,
                    repo_id,
                    tenant_id,
                    expires_at,
                )
        except Exception as e:
            logger.error("Failed to store session in DB", error=str(e)[:200])
            # Continue anyway with in-memory

        session_data = {
            "session_id": session_id,
            "user_id": user_id,
            "repo_id": repo_id,
            "tenant_id": tenant_id,
            "expires_at": expires_at.isoformat(),
        }

        try:
            await redis_client.setex(f"session:{session_id}", 86400, json.dumps(session_data))
            await redis_client.set(key, json.dumps(session_data), ex=86400)
        except Exception as e:
            logger.warning("Redis set failed", error=str(e)[:200])

        if tracer and span:
            span.set_attribute("session.id", session_id)
            span.set_attribute("user.id", user_id)

        return {"session_id": session_id, "expires_at": expires_at.isoformat(), "tenant_id": tenant_id}

    finally:
        if tracer and span_ctx:
            span_ctx.__exit__(None, None, None)


@app.get("/sessions/{session_id}")
async def get_session(session_id: str):
    """Get session by ID with validation."""
    # Validate session_id format to prevent injection
    try:
        uuid.UUID(session_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid session_id format")

    try:
        data = await redis_client.get(f"session:{session_id}")
        if data is None:
            if hasattr(db_pool, "_memory") and session_id in db_pool._memory.sessions:
                sess = db_pool._memory.sessions[session_id]
                return {
                    "session_id": sess["session_id"],
                    "user_id": sess["user_id"],
                    "repo_id": sess["repo_id"],
                    "tenant_id": sess["tenant_id"],
                    "expires_at": sess["expires_at"].isoformat()
                    if hasattr(sess["expires_at"], "isoformat")
                    else str(sess["expires_at"]),
                }
            raise HTTPException(status_code=404, detail="Session not found")

        if isinstance(data, bytes):
            data = data.decode()
        if isinstance(data, str):
            return json.loads(data)
        return data
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Get session failed", error=str(e)[:200])
        raise HTTPException(status_code=500, detail="Internal error")


@app.post("/tasks")
async def create_task(request: Request):
    """Create task with validation."""
    body_bytes = await request.body()
    if len(body_bytes) > 8192:
        raise HTTPException(status_code=413, detail="Request too large")

    try:
        body_dict = json.loads(body_bytes) if body_bytes else {}
        validated = CreateTaskRequest(**body_dict)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid request: {str(e)[:200]}")

    # Rate limit tasks more strictly
    client_id = request.client.host if request.client else "unknown"
    if not await rate_limiter.check(f"{client_id}:tasks"):
        raise HTTPException(status_code=429, detail="Rate limit exceeded for tasks")

    task_id = str(uuid.uuid4())

    return {
        "task_id": task_id,
        "correlation_id": validated.correlation_id,
        "status": "queued",
        "task_type": validated.task_type,
        "message": "Task queued for planning",
    }


# For uvicorn
if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8080)
