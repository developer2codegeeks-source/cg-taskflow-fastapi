import csv
import io
import json
import os
from pathlib import Path
from typing import Optional

import jwt
import pymysql
from dotenv import dotenv_values
from fastapi import Depends, FastAPI, Header, HTTPException, Query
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
JWT_ACCESS_SECRET = get_setting("JWT_ACCESS_SECRET", "dev-access-secret")
FRONTEND_URL = get_setting("FRONTEND_URL", "http://localhost:5173")

app = FastAPI(
    title="CodeGeeks Tasks Analytics, Search & Export Service",
    version="1.0.0",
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


def get_db_connection():
    return pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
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


def verify_board_access(conn, board_id: str, user_id: str):
    with conn.cursor() as cur:
        cur.execute("SELECT id, workspace_id, title, visibility FROM boards WHERE id = %s LIMIT 1", (board_id,))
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
        conn = get_db_connection()
        try:
            conn.ping(reconnect=True)
        finally:
            conn.close()
        return {"success": True, "status": "ok", "database": "connected"}
    except Exception as exc:
        return JSONResponse(
            status_code=503,
            content={"success": False, "status": "degraded", "error": str(exc)},
        )


@app.get("/api/analytics/boards/{board_id}")
def board_analytics(board_id: str, user=Depends(get_current_user)):
    conn = get_db_connection()
    try:
        board = verify_board_access(conn, board_id, user["id"])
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
    finally:
        conn.close()


@app.get("/api/analytics/search")
def search_cards(
    q: Optional[str] = Query(default=None, description="Keyword search in card title/description"),
    board_id: Optional[str] = Query(default=None),
    label_id: Optional[str] = Query(default=None),
    assignee_id: Optional[str] = Query(default=None),
    due: Optional[str] = Query(default=None, pattern="^(overdue|upcoming|complete)$"),
    user=Depends(get_current_user),
):
    conn = get_db_connection()
    try:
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
    finally:
        conn.close()


@app.get("/api/analytics/boards/{board_id}/export")
def export_board(
    board_id: str,
    format: str = Query(default="json", pattern="^(json|csv)$"),
    user=Depends(get_current_user),
):
    conn = get_db_connection()
    try:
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
    finally:
        conn.close()
