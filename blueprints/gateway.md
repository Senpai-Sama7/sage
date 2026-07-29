# blueprints/gateway.md
# Session Gateway Implementation (FastAPI + JWT + mTLS + OPA)

```python
# gateway/main.py
from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import redis.asyncio as redis
import asyncpg
from datetime import datetime, timezone, timedelta
import json
import uuid
import os
from contextlib import asynccontextmanager
from opentelemetry import trace, metrics
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
import structlog

structlog.configure(processors=[structlog.std.add_log_level, structlog.std.add_logger_name,
                                 structlog.processors.TimeStamper(fmt="iso"), structlog.processors.JSONRenderer()])
logger = structlog.get_logger()

class Settings:
    database_url = os.getenv("DATABASE_URL")
    redis_url = os.getenv("REDIS_URL")
    jwt_secret = os.getenv("JWT_SECRET")
    cors_origins = ["http://localhost:3000"]

settings = Settings()
trace.set_tracer_provider(TracerProvider())
tracer = trace.get_tracer(__name__)
otlp_exporter = OTLPSpanExporter(endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
trace.get_tracer_provider().add_span_processor(BatchSpanProcessor(otlp_exporter))

app = FastAPI(title="ADOS Session Gateway", version="3.0.0")
app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origins, allow_credentials=True,
                   allow_methods=["GET","POST"], allow_headers=["Authorization","Content-Type"])
FastAPIInstrumentor.instrument_app(app)

redis_client = redis.from_url(settings.redis_url, max_connections=100)

class DatabasePool:
    def __init__(self, url): self.url = url; self._pool = None
    async def initialize(self):
        self._pool = await asyncpg.create_pool(self.url, min_size=10, max_size=50)
    @asynccontextmanager
    async def acquire(self):
        async with self._pool.acquire() as conn: yield conn

db_pool = DatabasePool(settings.database_url)

@app.on_event("startup")
async def startup(): await db_pool.initialize()

@app.get("/health")
async def health():
    status = {"status":"healthy","timestamp":datetime.now(timezone.utc).isoformat(),"checks":{}}
    try:
        async with db_pool.acquire() as conn: await conn.fetchval("SELECT 1")
        status["checks"]["database"] = {"status":"healthy"}
    except Exception as e: status["checks"]["database"]={"status":"unhealthy","error":str(e)}; status["status"]="unhealthy"
    try: await redis_client.ping(); status["checks"]["redis"]={"status":"healthy"}
    except Exception as e: status["checks"]["redis"]={"status":"unhealthy","error":str(e)}; status["status"]="unhealthy"
    return status

@app.post("/sessions")
async def create_session(request: Request):
    with tracer.start_as_current_span("create_session") as span:
        body = await request.json()
        user_id, repo_id, tenant_id = body.get("user_id"), body.get("repo_id"), body.get("tenant_id","default")
        command_id = body.get("command_id", str(uuid.uuid4()))
        key = f"idempotency:session:{command_id}"
        acquired = await redis_client.set(key, "PROCESSING", nx=True, ex=86400)
        if not acquired:
            existing = await redis_client.get(key)
            if existing == "PROCESSING": raise HTTPException(409, "Session creation in progress")
            return json.loads(existing)
        session_id = str(uuid.uuid4())
        expires_at = datetime.now(timezone.utc) + timedelta(hours=24)
        async with db_pool.acquire() as conn:
            await conn.execute("INSERT INTO sessions (session_id,user_id,repo_id,tenant_id,expires_at) VALUES ($1,$2,$3,$4,$5)",
                               session_id, user_id, repo_id, tenant_id, expires_at)
        session_data = {"session_id":session_id,"user_id":user_id,"repo_id":repo_id,"expires_at":expires_at.isoformat()}
        await redis_client.setex(f"session:{session_id}", 86400, json.dumps(session_data))
        await redis_client.set(key, json.dumps(session_data), ex=86400)
        span.set_attribute("session.id", session_id)
        return {"session_id":session_id,"expires_at":expires_at.isoformat()}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
```
