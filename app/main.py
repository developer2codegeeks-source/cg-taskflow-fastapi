import csv
import io
import json
import os
import queue
import threading
import time
import traceback
from collections import OrderedDict, deque
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional, Tuple

import jwt
import pymysql
from dotenv import dotenv_values
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

# Load ../backend/.env as local dev fallback, overridden by non-empty values in ./fastapi-service/.env and process env
SERVICE_DIR = Path(__file__).resolve().parent.parent
_fallback_env = dotenv_values(SERVICE_DIR.parent / "backend" / ".env", interpolate=False)
_local_env = dotenv_values(SERVICE_DIR / ".env", interpolate=False)


def get_setting(key: str, default: str = "") -> str:
    return (
        os.environ.get(key)
        or _local_env.get(key)
        or _fallback_env.get(key)
        or default
    )


DB_HOST = get_setting("DB_HOST", "127.0.0.1")
DB_PORT = int(get_setting("DB_PORT", "3306"))
DB_USER = get_setting("DB_USER", "")
DB_PASSWORD = get_setting("DB_PASSWORD", "")
DB_NAME = get_setting("DB_NAME", "")
DB_SSL = get_setting("DB_SSL", "false").lower() == "true"
JWT_ACCESS_SECRET = get_setting("JWT_ACCESS_SECRET", "dev-access-secret")
FRONTEND_URL = get_setting("FRONTEND_URL", "http://localhost:5173")

DB_POOL_SIZE = int(get_setting("FASTAPI_DB_POOL_SIZE", "10"))
DB_ACQUIRE_TIMEOUT = float(get_setting("FASTAPI_DB_ACQUIRE_TIMEOUT", "5"))
CACHE_TTL_SECONDS = float(get_setting("FASTAPI_CACHE_TTL_SECONDS", "15"))
CACHE_MAX_ENTRIES = int(get_setting("FASTAPI_CACHE_MAX_ENTRIES", "256"))
MAX_CONCURRENT_READS = int(get_setting("FASTAPI_MAX_CONCURRENT_READS", "30"))
MAX_CONCURRENT_EXPORTS = int(get_setting("FASTAPI_MAX_CONCURRENT_EXPORTS", "5"))

# ---------------------------------------------------------------------------
# 0. Weekly Rotating Error Logger (fastapi-service/logs/errors-YYYY-Www.log)
# ---------------------------------------------------------------------------
LOGS_DIR = Path("/tmp/logs") if os.environ.get("VERCEL") == "1" else (SERVICE_DIR / "logs")
_log_lock = threading.Lock()


def get_iso_week_key(dt: Optional[datetime] = None) -> str:
    now = dt or datetime.now(timezone.utc)
    iso_year, iso_week, _ = now.isocalendar()
    return f"{iso_year}-W{iso_week:02d}"


def log_major_error(
    message: str,
    level: str = "ERROR",
    source: str = "fastapi-service",
    exc: Optional[BaseException] = None,
    request: Optional[Request] = None,
    status_code: int = 500,
    meta: Optional[dict] = None,
):
    now = datetime.now(timezone.utc)
    week_key = get_iso_week_key(now)
    entry = {
        "timestamp": now.isoformat(),
        "week": week_key,
        "level": level,
        "source": source,
        "statusCode": status_code,
        "method": request.method if request else None,
        "url": str(request.url.path) if request else None,
        "ip": request.client.host if (request and request.client) else None,
        "errorName": type(exc).__name__ if exc else None,
        "message": message,
        "stack": traceback.format_exc().splitlines()[-12:] if exc else None,
    }
    if meta:
        entry["meta"] = meta

    line = json.dumps(entry) + "\n"
    try:
        with _log_lock:
            LOGS_DIR.mkdir(parents=True, exist_ok=True)
            with open(LOGS_DIR / f"errors-{week_key}.log", "a", encoding="utf-8") as f:
                f.write(line)
    except Exception as fs_err:
        print(f"[ErrorLogger] Failed writing to disk: {fs_err}")

    print(f"[{level}] [{source}] {message} (status={status_code})")


# ---------------------------------------------------------------------------
# 1. Thread-Safe Bounded MySQL Connection Pool (Concurrency & Load Control)
# ---------------------------------------------------------------------------
class MySQLConnectionPool:
    def __init__(self, max_size: int = 10, idle_timeout: float = 60.0):
        self.max_size = max_size
        self.idle_timeout = idle_timeout
        self._pool: "queue.LifoQueue[Tuple[Any, float]]" = queue.LifoQueue(maxsize=max_size)
        self._semaphore = threading.BoundedSemaphore(max_size)
        self._lock = threading.Lock()
        self._in_use = 0
        self._created = 0

    def _create_connection(self):
        kwargs = {
            "host": DB_HOST,
            "port": DB_PORT,
            "user": DB_USER,
            "password": DB_PASSWORD,
            "database": DB_NAME,
            "cursorclass": pymysql.cursors.DictCursor,
            "autocommit": True,
            "connect_timeout": 5,
            "read_timeout": 15,
            "write_timeout": 15,
        }
        if DB_SSL:
            kwargs["ssl"] = {"ssl": {}}
        return pymysql.connect(**kwargs)

    @contextmanager
    def connection(self):
        acquired = self._semaphore.acquire(timeout=DB_ACQUIRE_TIMEOUT)
        if not acquired:
            log_major_error(
                message=f"MySQL pool exhausted ({self.max_size} max connections)",
                level="CRITICAL",
                source="fastapi-db-pool",
                status_code=503,
            )
            raise HTTPException(
                status_code=503,
                detail="Analytics database pool is busy. Please retry shortly.",
                headers={"Retry-After": "2"},
            )

        conn = None
        broken = False
        with self._lock:
            self._in_use += 1

        try:
            now = time.monotonic()
            while True:
                try:
                    candidate, last_used = self._pool.get_nowait()
                except queue.Empty:
                    conn = self._create_connection()
                    with self._lock:
                        self._created += 1
                    break

                if now - last_used > self.idle_timeout:
                    try:
                        candidate.close()
                    except Exception:
                        pass
                    continue

                try:
                    candidate.ping(reconnect=True)
                    conn = candidate
                    break
                except Exception:
                    try:
                        candidate.close()
                    except Exception:
                        pass

            yield conn
        except pymysql.MySQLError:
            broken = True
            raise
        finally:
            if conn is not None:
                if broken:
                    try:
                        conn.close()
                    except Exception:
                        pass
                else:
                    try:
                        self._pool.put_nowait((conn, time.monotonic()))
                    except queue.Full:
                        try:
                            conn.close()
                        except Exception:
                            pass
            with self._lock:
                self._in_use = max(0, self._in_use - 1)
            self._semaphore.release()

    def stats(self) -> dict:
        with self._lock:
            return {
                "maxSize": self.max_size,
                "inUse": self._in_use,
                "idle": self._pool.qsize(),
                "totalCreated": self._created,
            }


# ---------------------------------------------------------------------------
# 2. Singleflight TTL Cache (Prevents Thundering-Herd / Cache Stampede)
# ---------------------------------------------------------------------------
class SingleflightTTLCache:
    def __init__(self, ttl_seconds: float = 15.0, max_entries: int = 256):
        self.ttl = ttl_seconds
        self.max_entries = max_entries
        self._lock = threading.Lock()
        self._store: "OrderedDict[str, Tuple[Any, float]]" = OrderedDict()
        self._inflight: dict[str, dict[str, Any]] = {}
        self._hits = 0
        self._misses = 0
        self._coalesced = 0

    def get_or_compute(self, key: str, loader: Callable[[], Any]) -> Tuple[Any, str]:
        now = time.monotonic()
        waiter = None
        is_leader = False

        with self._lock:
            entry = self._store.get(key)
            if entry is not None:
                value, expires_at = entry
                if expires_at > now:
                    self._store.move_to_end(key)
                    self._hits += 1
                    return value, "HIT"
                del self._store[key]

            if key in self._inflight:
                waiter = self._inflight[key]
                self._coalesced += 1
            else:
                waiter = {"event": threading.Event(), "value": None, "error": None}
                self._inflight[key] = waiter
                self._misses += 1
                is_leader = True

        if not is_leader:
            waiter["event"].wait(timeout=15.0)
            if waiter["error"] is not None:
                raise waiter["error"]
            return waiter["value"], "COALESCED"

        try:
            value = loader()
            with self._lock:
                self._store[key] = (value, time.monotonic() + self.ttl)
                self._store.move_to_end(key)
                while len(self._store) > self.max_entries:
                    self._store.popitem(last=False)
                waiter["value"] = value
                self._inflight.pop(key, None)
                waiter["event"].set()
            return value, "MISS"
        except Exception as exc:
            with self._lock:
                waiter["error"] = exc
                self._inflight.pop(key, None)
                waiter["event"].set()
            raise

    def stats(self) -> dict:
        with self._lock:
            return {
                "entries": len(self._store),
                "maxEntries": self.max_entries,
                "ttlSeconds": self.ttl,
                "hits": self._hits,
                "misses": self._misses,
                "coalesced": self._coalesced,
            }


# ---------------------------------------------------------------------------
# 3. Sliding-Window Rate Limiter & Bulkhead Concurrency Isolation
# ---------------------------------------------------------------------------
class SlidingWindowRateLimiter:
    def __init__(self, max_requests: int, window_seconds: int = 60):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._buckets: dict[str, deque] = {}

    def check(self, key: str):
        now = time.monotonic()
        cutoff = now - self.window_seconds
        with self._lock:
            dq = self._buckets.get(key)
            if dq is None:
                dq = deque()
                self._buckets[key] = dq
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= self.max_requests:
                retry_after = max(1, int(self.window_seconds - (now - dq[0])))
                raise HTTPException(
                    status_code=429,
                    detail="Rate limit exceeded. Please slow down and retry shortly.",
                    headers={"Retry-After": str(retry_after)},
                )
            dq.append(now)
            # Periodic cleanup to keep memory bounded
            if len(self._buckets) > 2000:
                stale = [k for k, v in self._buckets.items() if not v or v[-1] <= cutoff]
                for k in stale:
                    del self._buckets[k]


@contextmanager
def bulkhead(sem: threading.BoundedSemaphore, label: str):
    if not sem.acquire(blocking=False):
        log_major_error(
            message=f"{label} bulkhead at capacity",
            level="CRITICAL",
            source="fastapi-bulkhead",
            status_code=503,
        )
        raise HTTPException(
            status_code=503,
            detail=f"{label} is currently at capacity. Please retry in a moment.",
            headers={"Retry-After": "2"},
        )
    try:
        yield
    finally:
        sem.release()


db_pool = MySQLConnectionPool(max_size=DB_POOL_SIZE)
analytics_cache = SingleflightTTLCache(ttl_seconds=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
read_limiter = SlidingWindowRateLimiter(max_requests=60, window_seconds=60)
export_limiter = SlidingWindowRateLimiter(max_requests=10, window_seconds=60)
reads_bulkhead = threading.BoundedSemaphore(MAX_CONCURRENT_READS)
exports_bulkhead = threading.BoundedSemaphore(MAX_CONCURRENT_EXPORTS)

app = FastAPI(
    title="CodeGeeks Tasks Analytics, Search & Export Service",
    version="1.1.0",
)

allowed_origins = [o.strip() for o in FRONTEND_URL.split(",") if o.strip()]
if "http://localhost:5173" not in allowed_origins:
    allowed_origins.append("http://localhost:5173")

app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    log_major_error(
        message=str(exc) or "Unhandled FastAPI error",
        level="CRITICAL",
        source="fastapi-http",
        exc=exc,
        request=request,
        status_code=500,
    )
    return JSONResponse(
        status_code=500,
        content={"success": False, "detail": "Internal analytics service error"},
    )


def get_current_user(authorization: Optional[str] = Header(default=None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Authentication required")
    token = authorization.split(" ", 1)[1]
    try:
        payload = jwt.decode(token, JWT_ACCESS_SECRET, algorithms=["HS256"])
        return {"id": payload["sub"], "email": payload.get("email")}
    except jwt.PyJWTError:
        raise HTTPException(status_code=401, detail="Invalid or expired access token")


def rate_key(request: Request, user: dict) -> str:
    ip = request.client.host if request.client else "unknown"
    return f"{user['id']}:{ip}"


def verify_board_access(conn, board_id: str, user_id: str):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, workspace_id, title, visibility FROM boards WHERE id = %s LIMIT 1",
            (board_id,),
        )
        board = cur.fetchone()
        if not board:
            raise HTTPException(status_code=404, detail="Board not found")

        if board["visibility"] == "public":
            return board

        cur.execute(
            "SELECT 1 FROM board_members WHERE board_id = %s AND user_id = %s LIMIT 1",
            (board_id, user_id),
        )
        if cur.fetchone():
            return board

        cur.execute(
            "SELECT role FROM workspace_members WHERE workspace_id = %s AND user_id = %s LIMIT 1",
            (board["workspace_id"], user_id),
        )
        ws_member = cur.fetchone()
        if ws_member and (board["visibility"] == "workspace" or ws_member["role"] == "admin"):
            return board

        raise HTTPException(status_code=403, detail="You do not have access to this board")


@app.get("/")
def root():
    return {
        "success": True,
        "service": "CodeGeeks Tasks FastAPI Analytics & Search",
        "endpoints": {
            "health": "/api/analytics/health",
            "boardAnalytics": "/api/analytics/boards/{board_id}",
            "search": "/api/analytics/search",
            "export": "/api/analytics/boards/{board_id}/export?format=json|csv",
        },
    }


@app.get("/api/analytics/health")
def health():
    try:
        with db_pool.connection() as conn:
            conn.ping(reconnect=True)
        return {
            "success": True,
            "status": "ok",
            "database": "connected",
            "dbPool": db_pool.stats(),
            "cache": analytics_cache.stats(),
            "bulkheads": {
                "maxConcurrentReads": MAX_CONCURRENT_READS,
                "maxConcurrentExports": MAX_CONCURRENT_EXPORTS,
            },
        }
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={"success": False, "status": "degraded", "error": str(exc)},
        )


@app.get("/api/analytics/boards/{board_id}")
def board_analytics(
    board_id: str,
    request: Request,
    response: Response,
    user=Depends(get_current_user),
):
    read_limiter.check(rate_key(request, user))

    with bulkhead(reads_bulkhead, "Analytics service"):
        # Verify access per user before serving cached board metrics
        with db_pool.connection() as conn:
            board = verify_board_access(conn, board_id, user["id"])

        def compute_analytics():
            with db_pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT
                          COUNT(*) AS total_cards,
                          SUM(CASE WHEN due_complete = TRUE THEN 1 ELSE 0 END) AS completed_cards,
                          SUM(CASE WHEN due_date IS NOT NULL AND due_complete = FALSE AND due_date < UTC_TIMESTAMP() THEN 1 ELSE 0 END) AS overdue_cards
                        FROM cards
                        WHERE board_id = %s AND is_archived = FALSE
                        """,
                        (board_id,),
                    )
                    summary = cur.fetchone() or {}

                    cur.execute(
                        """
                        SELECT
                          COUNT(*) AS total_items,
                          SUM(CASE WHEN ci.is_completed = TRUE THEN 1 ELSE 0 END) AS completed_items
                        FROM checklist_items ci
                        INNER JOIN cards c ON c.id = ci.card_id
                        WHERE c.board_id = %s AND c.is_archived = FALSE
                        """,
                        (board_id,),
                    )
                    checklist = cur.fetchone() or {}

                    cur.execute(
                        """
                        SELECT l.id, l.title, COUNT(c.id) AS card_count
                        FROM lists l
                        LEFT JOIN cards c ON c.list_id = l.id AND c.is_archived = FALSE
                        WHERE l.board_id = %s AND l.is_archived = FALSE
                        GROUP BY l.id, l.title, l.position
                        ORDER BY l.position ASC
                        """,
                        (board_id,),
                    )
                    cards_per_list = cur.fetchall()

                    cur.execute(
                        """
                        SELECT lb.id, lb.name, lb.color, COUNT(cl.card_id) AS card_count
                        FROM labels lb
                        LEFT JOIN card_labels cl ON cl.label_id = lb.id
                        WHERE lb.board_id = %s
                        GROUP BY lb.id, lb.name, lb.color
                        """,
                        (board_id,),
                    )
                    cards_per_label = cur.fetchall()

                    cur.execute(
                        """
                        SELECT u.id, u.name, COUNT(ca.card_id) AS card_count
                        FROM card_assignees ca
                        INNER JOIN cards c ON c.id = ca.card_id
                        INNER JOIN users u ON u.id = ca.user_id
                        WHERE c.board_id = %s AND c.is_archived = FALSE
                        GROUP BY u.id, u.name
                        ORDER BY card_count DESC
                        """,
                        (board_id,),
                    )
                    cards_per_assignee = cur.fetchall()

                    cur.execute(
                        """
                        SELECT a.id, a.action, a.details, a.created_at, u.name AS user_name
                        FROM activity_logs a
                        INNER JOIN users u ON u.id = a.user_id
                        WHERE a.board_id = %s
                        ORDER BY a.created_at DESC
                        LIMIT 20
                        """,
                        (board_id,),
                    )
                    recent_activity = cur.fetchall()
                    for item in recent_activity:
                        if isinstance(item.get("details"), str):
                            try:
                                item["details"] = json.loads(item["details"])
                            except Exception:
                                pass

            total_items = int(checklist.get("total_items") or 0)
            completed_items = int(checklist.get("completed_items") or 0)

            return {
                "success": True,
                "data": {
                    "board": {"id": board["id"], "title": board["title"]},
                    "summary": {
                        "totalCards": int(summary.get("total_cards") or 0),
                        "completedCards": int(summary.get("completed_cards") or 0),
                        "overdueCards": int(summary.get("overdue_cards") or 0),
                        "checklistTotal": total_items,
                        "checklistCompleted": completed_items,
                        "checklistCompletionRate": round((completed_items / total_items) * 100, 1)
                        if total_items > 0
                        else 0.0,
                    },
                    "cardsPerList": cards_per_list,
                    "cardsPerLabel": cards_per_label,
                    "cardsPerAssignee": cards_per_assignee,
                    "recentActivity": recent_activity,
                },
            }

        payload, cache_status = analytics_cache.get_or_compute(
            f"board_analytics:{board_id}", compute_analytics
        )
        response.headers["X-Cache"] = cache_status
        return payload


@app.get("/api/analytics/search")
def search_cards(
    request: Request,
    q: Optional[str] = Query(default=None, description="Keyword search in card title/description"),
    board_id: Optional[str] = Query(default=None),
    label_id: Optional[str] = Query(default=None),
    assignee_id: Optional[str] = Query(default=None),
    due: Optional[str] = Query(default=None, pattern="^(overdue|upcoming|complete)$"),
    user=Depends(get_current_user),
):
    read_limiter.check(rate_key(request, user))

    with bulkhead(reads_bulkhead, "Search service"):
        with db_pool.connection() as conn:
            conditions = [
                "c.is_archived = FALSE",
                "b.is_archived = FALSE",
                """(
                    bm.user_id IS NOT NULL
                    OR (b.visibility = 'workspace' AND wm.user_id IS NOT NULL)
                    OR wm.role = 'admin'
                )""",
            ]
            params = [user["id"], user["id"]]

            if q:
                conditions.append("(c.title LIKE %s OR c.description LIKE %s)")
                like = f"%{q}%"
                params.extend([like, like])

            if board_id:
                conditions.append("c.board_id = %s")
                params.append(board_id)

            if label_id:
                conditions.append(
                    "EXISTS (SELECT 1 FROM card_labels cl WHERE cl.card_id = c.id AND cl.label_id = %s)"
                )
                params.append(label_id)

            if assignee_id:
                conditions.append(
                    "EXISTS (SELECT 1 FROM card_assignees ca WHERE ca.card_id = c.id AND ca.user_id = %s)"
                )
                params.append(assignee_id)

            if due == "overdue":
                conditions.append(
                    "c.due_date IS NOT NULL AND c.due_complete = FALSE AND c.due_date < UTC_TIMESTAMP()"
                )
            elif due == "upcoming":
                conditions.append(
                    "c.due_date IS NOT NULL AND c.due_complete = FALSE AND c.due_date >= UTC_TIMESTAMP()"
                )
            elif due == "complete":
                conditions.append("c.due_complete = TRUE")

            sql = f"""
                SELECT c.id, c.title, c.description, c.board_id, b.title AS board_title,
                       c.list_id, l.title AS list_title, c.due_date, c.due_complete, c.cover_color
                FROM cards c
                INNER JOIN boards b ON b.id = c.board_id
                INNER JOIN lists l ON l.id = c.list_id
                LEFT JOIN board_members bm ON bm.board_id = b.id AND bm.user_id = %s
                LEFT JOIN workspace_members wm ON wm.workspace_id = b.workspace_id AND wm.user_id = %s
                WHERE {' AND '.join(conditions)}
                ORDER BY c.updated_at DESC
                LIMIT 50
            """

            with conn.cursor() as cur:
                cur.execute(sql, params)
                results = cur.fetchall()

            return {"success": True, "data": {"count": len(results), "cards": results}}


@app.get("/api/analytics/boards/{board_id}/export")
def export_board(
    board_id: str,
    request: Request,
    format: str = Query(default="json", pattern="^(json|csv)$"),
    user=Depends(get_current_user),
):
    export_limiter.check(rate_key(request, user))

    with bulkhead(exports_bulkhead, "Export service"):
        with db_pool.connection() as conn:
            board = verify_board_access(conn, board_id, user["id"])
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT l.title AS list_title, c.id AS card_id, c.title AS card_title,
                           c.description, c.due_date, c.due_complete, c.created_at
                    FROM lists l
                    LEFT JOIN cards c ON c.list_id = l.id AND c.is_archived = FALSE
                    WHERE l.board_id = %s AND l.is_archived = FALSE
                    ORDER BY l.position ASC, c.position ASC
                    """,
                    (board_id,),
                )
                rows = cur.fetchall()

        if format == "csv":
            output = io.StringIO()
            writer = csv.writer(output)
            writer.writerow(
                ["List", "Card ID", "Card Title", "Description", "Due Date", "Completed", "Created At"]
            )
            for r in rows:
                if not r["card_id"]:
                    continue
                writer.writerow(
                    [
                        r["list_title"],
                        r["card_id"],
                        r["card_title"],
                        r["description"] or "",
                        str(r["due_date"] or ""),
                        bool(r["due_complete"]),
                        str(r["created_at"] or ""),
                    ]
                )
            output.seek(0)
            filename = f"{board['title'].lower().replace(' ', '-')}.csv"
            return StreamingResponse(
                iter([output.getvalue()]),
                media_type="text/csv",
                headers={"Content-Disposition": f'attachment; filename="{filename}"'},
            )

        return {"success": True, "data": {"board": board, "items": rows}}
