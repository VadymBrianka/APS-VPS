import os
import io
import csv
import html
import hmac
import json
import base64
import hashlib
import asyncio
import logging
from urllib.parse import parse_qsl
from datetime import date, datetime, timedelta, timezone
from typing import Optional
from enum import IntEnum

import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel
import uvicorn

from aiogram import Bot, Dispatcher, types, F
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import CommandStart, Command, BaseFilter
from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiogram.types import BufferedInputFile, BotCommand, BotCommandScopeDefault
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage

from PIL import Image, ImageDraw, ImageFont

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

DATABASE_URL = (os.getenv("DATABASE_URL") or "").strip().strip('"').strip("'")
DATABASE_URL_UNPOOLED = (os.getenv("DATABASE_URL_UNPOOLED") or "").strip().strip('"').strip("'")
AUDIT_DATABASE_URL = (os.getenv("AUDIT_DATABASE_URL") or os.getenv("AUDIT_DATABASE_URL_UNPOOLED") or "").strip().strip('"').strip("'")
DB_HOST = os.getenv("DB_HOST", "postgres_db")
DB_PORT = int(os.getenv("DB_PORT", 5432))
DB_NAME = os.getenv("DB_NAME", "cloudfarms_db")
DB_USER = os.getenv("DB_USER", "cf_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cf_secure_password_123")
BOT_TOKEN = os.getenv("BOT_TOKEN")
WEBAPP_URL = os.getenv("WEBAPP_URL", "").strip()

if WEBAPP_URL and not WEBAPP_URL.startswith("https://"):
    logging.warning("⚠️ УВАГА: WEBAPP_URL має починатися з https://, інакше Telegram не відкриє Mini App!")

FARMS = {
    1: {"name": "Ферма №1 (с. Настасів)", "db_id": 12788, "has_br": True},
    7: {"name": "Ферма №7 (с. Старе місто)", "db_id": 12790, "has_br": False},
    14: {"name": "Ферма №14 (с. Зарожани)", "db_id": 12786, "has_br": False}
}

class FarmEnum(IntEnum):
    f1 = 1
    f7 = 7
    f14 = 14

class BroadcastStates(StatesGroup):
    waiting_for_message = State()

class FeedbackStates(StatesGroup):
    waiting_for_content = State()
    waiting_for_admin_reply = State()
    waiting_for_user_append = State()
    waiting_for_internal_note = State()

def get_db(use_unpooled: bool = False):
    dsn = (DATABASE_URL_UNPOOLED or DATABASE_URL) if use_unpooled else (DATABASE_URL or DATABASE_URL_UNPOOLED)
    if dsn:
        return psycopg2.connect(dsn, cursor_factory=RealDictCursor)
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
        user=DB_USER, password=DB_PASSWORD,
        cursor_factory=RealDictCursor
    )


def get_audit_db():
    if not AUDIT_DATABASE_URL:
        return None
    return psycopg2.connect(AUDIT_DATABASE_URL, cursor_factory=RealDictCursor)


def _farm_label_by_db_id(db_farm_id) -> str:
    if db_farm_id is None:
        return "Без ферми"
    for f_num, f_info in FARMS.items():
        if f_info["db_id"] == db_farm_id:
            return f"Ферма №{f_num}"
    return f"Ферма ID:{db_farm_id}"


def _resolve_farm_db_id(farm_filter: int | str | None) -> int | None:
    if farm_filter is None or str(farm_filter) in ("", "0", "all"):
        return None
    val = int(farm_filter)
    if val in FARMS:
        return FARMS[val]["db_id"]
    return val


def get_audit_tables() -> list[str]:
    conn = get_audit_db()
    if not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT table_name FROM audit_events ORDER BY table_name ASC;")
            return [r["table_name"] for r in cur.fetchall()]
    except Exception:
        return []
    finally:
        conn.close()


def _build_audit_where(
    action: str = "ALL",
    farm_id=None,
    table_name: str = None,
    period: str = "7d",
    search: str = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    clauses = []
    params = []

    act = (action or "ALL").upper()
    if act in ("UPD", "UPDATED"):
        clauses.append("audit_action = %s")
        params.append("UPDATED")
    elif act in ("DEL", "DELETED"):
        clauses.append("audit_action = %s")
        params.append("DELETED")

    db_farm_id = _resolve_farm_db_id(farm_id)
    if db_farm_id is not None:
        clauses.append("farm_id = %s")
        params.append(db_farm_id)

    if table_name and table_name not in ("all", "0"):
        clauses.append("table_name = %s")
        params.append(table_name)

    if date_from or date_to:
        if date_from:
            try:
                dt_from = datetime.fromisoformat(date_from.strip()).replace(tzinfo=timezone.utc)
                clauses.append("audit_changed_at >= %s")
                params.append(dt_from)
            except Exception:
                pass
        if date_to:
            try:
                dt_to = datetime.fromisoformat(date_to.strip()).replace(hour=23, minute=59, second=59, tzinfo=timezone.utc)
                clauses.append("audit_changed_at <= %s")
                params.append(dt_to)
            except Exception:
                pass
    else:
        now = datetime.now(timezone.utc)
        if period == "1d":
            clauses.append("audit_changed_at >= %s")
            params.append(now - timedelta(days=1))
        elif period == "7d":
            clauses.append("audit_changed_at >= %s")
            params.append(now - timedelta(days=7))
        elif period == "30d":
            clauses.append("audit_changed_at >= %s")
            params.append(now - timedelta(days=30))

    if search and search.strip():
        like = f"%{search.strip()}%"
        clauses.append("(COALESCE(audit_changed_by, '') ILIKE %s OR record_pk::text ILIKE %s OR table_name ILIKE %s)")
        params.extend([like, like, like])

    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    return where_sql, params


def query_audit_events(
    action: str = "ALL",
    farm_id=None,
    table_name: str = None,
    period: str = "7d",
    sort: str = "newest",
    search: str = None,
    limit: int = 20,
    offset: int = 0,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
) -> tuple[list[dict], int, dict]:
    conn = get_audit_db()
    if not conn:
        return [], 0, {"total": 0, "updated": 0, "deleted": 0}

    sort_map = {
        "newest": "audit_changed_at DESC, id DESC",
        "new": "audit_changed_at DESC, id DESC",
        "oldest": "audit_changed_at ASC, id ASC",
        "old": "audit_changed_at ASC, id ASC",
        "table": "table_name ASC, audit_changed_at DESC",
        "tbl": "table_name ASC, audit_changed_at DESC",
        "action": "audit_action ASC, audit_changed_at DESC",
        "act": "audit_action ASC, audit_changed_at DESC",
    }
    order_sql = sort_map.get(sort, "audit_changed_at DESC, id DESC")
    where_sql, params = _build_audit_where(
        action=action, farm_id=farm_id, table_name=table_name, period=period,
        search=search, date_from=date_from, date_to=date_to,
    )

    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE audit_action = 'UPDATED') AS updated_cnt,
                    COUNT(*) FILTER (WHERE audit_action = 'DELETED') AS deleted_cnt
                FROM audit_events
                {where_sql};
                """,
                params,
            )
            stats_row = cur.fetchone() or {}
            total = int(stats_row.get("total") or 0)
            summary = {
                "total": total,
                "updated": int(stats_row.get("updated_cnt") or 0),
                "deleted": int(stats_row.get("deleted_cnt") or 0),
            }

            cur.execute(
                f"""
                SELECT id, table_name, record_audit_id, record_pk, farm_id,
                       audit_action, audit_changed_at, audit_changed_by,
                       audit_changed_by_id, audit_changed_fields, record_snapshot,
                       audit_recorded_at
                FROM audit_events
                {where_sql}
                ORDER BY {order_sql}
                LIMIT %s OFFSET %s;
                """,
                params + [limit, offset],
            )
            rows = []
            for r in cur.fetchall():
                item = dict(r)
                item["farm_label"] = _farm_label_by_db_id(item.get("farm_id"))
                for dt_key in ("audit_changed_at", "audit_recorded_at"):
                    if isinstance(item.get(dt_key), datetime):
                        item[dt_key] = item[dt_key].isoformat()
                rows.append(item)
            return rows, total, summary
    finally:
        conn.close()


def export_audit_csv(
    action: str = "ALL",
    farm_id=None,
    table_name: str = None,
    period: str = "7d",
    sort: str = "newest",
    search: str = None,
    limit: int = 2000,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
) -> io.BytesIO:
    rows, _, _ = query_audit_events(
        action=action, farm_id=farm_id, table_name=table_name,
        period=period, sort=sort, search=search, limit=limit, offset=0,
        date_from=date_from, date_to=date_to,
    )
    text_buf = io.StringIO()
    writer = csv.writer(text_buf)
    writer.writerow([
        "event_id", "table_name", "action", "farm", "record_pk",
        "changed_by", "changed_at", "changed_fields", "record_snapshot",
    ])
    for r in rows:
        writer.writerow([
            r.get("id"),
            r.get("table_name"),
            r.get("audit_action"),
            r.get("farm_label"),
            json.dumps(r.get("record_pk") or {}, ensure_ascii=False),
            r.get("audit_changed_by") or "",
            r.get("audit_changed_at") or "",
            json.dumps(r.get("audit_changed_fields") or {}, ensure_ascii=False),
            json.dumps(r.get("record_snapshot") or {}, ensure_ascii=False),
        ])
    byte_buf = io.BytesIO(text_buf.getvalue().encode("utf-8-sig"))
    byte_buf.seek(0)
    return byte_buf


def export_audit_xlsx(
    action: str = "ALL",
    farm_id=None,
    table_name: str = None,
    period: str = "7d",
    sort: str = "newest",
    search: str = None,
    limit: int = 2000,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
) -> io.BytesIO:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment

    rows, _, _ = query_audit_events(
        action=action, farm_id=farm_id, table_name=table_name,
        period=period, sort=sort, search=search, limit=limit, offset=0,
        date_from=date_from, date_to=date_to,
    )
    wb = Workbook()
    ws = wb.active
    ws.title = "Audit Report"

    headers = [
        "ID події", "Таблиця", "Дія", "Ферма", "ID запису (PK)",
        "Хто змінив", "Коли змінено", "Змінені поля (було -> стало)", "Повний запис (JSON)",
    ]
    ws.append(headers)
    header_fill = PatternFill("solid", fgColor="0F172A")
    header_font = Font(bold=True, color="FFFFFF")
    for cell in ws[1]:
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center", vertical="center")

    upd_fill = PatternFill("solid", fgColor="FEF3C7")
    del_fill = PatternFill("solid", fgColor="FEE2E2")

    for r in rows:
        diff_parts = []
        for col, ch in (r.get("audit_changed_fields") or {}).items():
            diff_parts.append(f"{col}: {ch.get('old')} -> {ch.get('new')}")
        pk_str = ", ".join(f"{k}={v}" for k, v in (r.get("record_pk") or {}).items())
        ws.append([
            r.get("id"),
            r.get("table_name"),
            r.get("audit_action"),
            r.get("farm_label"),
            pk_str,
            r.get("audit_changed_by") or "",
            (r.get("audit_changed_at") or "")[:19].replace("T", " "),
            "; ".join(diff_parts),
            json.dumps(r.get("record_snapshot") or {}, ensure_ascii=False),
        ])
        row_idx = ws.max_row
        fill = del_fill if r.get("audit_action") == "DELETED" else upd_fill
        ws.cell(row=row_idx, column=3).fill = fill

    widths = [10, 20, 12, 16, 22, 24, 20, 48, 60]
    for idx, w in enumerate(widths, start=1):
        col_letter = ws.cell(row=1, column=idx).column_letter
        ws.column_dimensions[col_letter].width = w

    out = io.BytesIO()
    wb.save(out)
    out.seek(0)
    return out


def get_audit_analytics(days: int = 7) -> dict:
    conn = get_audit_db()
    if not conn:
        return {"top_actors": [], "top_tables": [], "recent_critical_deletes": []}
    since_dt = datetime.now(timezone.utc) - timedelta(days=days)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(audit_changed_by, 'Невідомо') AS actor,
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE audit_action = 'UPDATED') AS updated_cnt,
                    COUNT(*) FILTER (WHERE audit_action = 'DELETED') AS deleted_cnt
                FROM audit_events
                WHERE audit_changed_at >= %s
                GROUP BY actor
                ORDER BY deleted_cnt DESC, total DESC
                LIMIT 10;
                """,
                (since_dt,),
            )
            top_actors = [dict(r) for r in cur.fetchall()]

            cur.execute(
                """
                SELECT
                    table_name,
                    COUNT(*) AS total,
                    COUNT(*) FILTER (WHERE audit_action = 'UPDATED') AS updated_cnt,
                    COUNT(*) FILTER (WHERE audit_action = 'DELETED') AS deleted_cnt
                FROM audit_events
                WHERE audit_changed_at >= %s
                GROUP BY table_name
                ORDER BY total DESC
                LIMIT 10;
                """,
                (since_dt,),
            )
            top_tables = [dict(r) for r in cur.fetchall()]

            cur.execute(
                """
                SELECT id, table_name, record_pk, farm_id, audit_changed_by, audit_changed_at
                FROM audit_events
                WHERE audit_action = 'DELETED'
                  AND table_name IN ('death', 'farrowing', 'sow', 'litter')
                ORDER BY audit_changed_at DESC
                LIMIT 10;
                """
            )
            critical = []
            for r in cur.fetchall():
                item = dict(r)
                item["farm_label"] = _farm_label_by_db_id(item.get("farm_id"))
                if isinstance(item.get("audit_changed_at"), datetime):
                    item["audit_changed_at"] = item["audit_changed_at"].isoformat()
                critical.append(item)

            return {
                "top_actors": top_actors,
                "top_tables": top_tables,
                "recent_critical_deletes": critical,
            }
    finally:
        conn.close()


ANTIFRAUD_ROOT_TABLES = {"death", "farrowing", "mating", "pregnancy_scan", "weaning", "fostering", "litter", "selling", "buying"}
ANTIFRAUD_CASCADE_TABLES = {"sow", "cycle", "local_transfer", "local_transfer_individual", "local_transfer_group", "batch_location"}
ANTIFRAUD_SENSITIVE_FIELDS = {
    "liveborn", "stillborn", "mummified", "count", "quantity", "weight",
    "death_type_id", "location_id", "farm_id", "status", "state", "reason", "is_dead",
}
ANTIFRAUD_DATE_FIELDS = ("death_date", "farrowing_date", "weaning_date", "mating_date", "pregnancy_scan_date", "create_date")


def ensure_antifraud_table(audit_conn):
    with audit_conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS antifraud_reviews (
                audit_event_id BIGINT PRIMARY KEY,
                status VARCHAR(24) NOT NULL,
                comment TEXT,
                reviewed_by BIGINT,
                reviewed_by_name TEXT,
                reviewed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """)
    audit_conn.commit()


def _parse_business_date(snapshot: dict) -> Optional[datetime]:
    if not isinstance(snapshot, dict):
        return None
    for k in ANTIFRAUD_DATE_FIELDS:
        val = snapshot.get(k)
        if not val:
            continue
        try:
            s = str(val).strip()
            if len(s) == 10:
                return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except Exception:
            continue
    return None


def _load_root_events_for_sows(
    sow_ids: set[int],
    cycle_ids: set[int],
    since_dt: datetime,
    until_dt: datetime,
) -> tuple[dict[int, list[tuple[str, datetime]]], dict[int, list[tuple[str, datetime]]]]:
    """Завантажує з основної БД першопричини (farrowing, mating, weaning, pregnancy_scan, death) через sow_id та cycle_id."""
    if not sow_ids and not cycle_ids:
        return {}, {}
    sow_list = list(sow_ids) if sow_ids else [-1]
    cycle_list = list(cycle_ids) if cycle_ids else [-1]
    window_start = since_dt - timedelta(minutes=30)
    window_end = until_dt + timedelta(minutes=30)
    by_sow: dict[int, list[tuple[str, datetime]]] = {}
    by_cycle: dict[int, list[tuple[str, datetime]]] = {}
    conn = get_db()
    try:
        with conn.cursor() as cur:
            # Таблиці, що прив'язані до cycle_id (farrowing, mating, weaning, pregnancy_scan)
            for tbl in ("farrowing", "mating", "weaning", "pregnancy_scan"):
                try:
                    cur.execute(
                        f"""
                        SELECT c.sow_id, t.cycle_id, COALESCE(t.update_date, t.create_date) AS evt_dt
                        FROM {tbl} t
                        JOIN cycle c ON c.id = t.cycle_id AND c.farm_id = t.farm_id
                        WHERE (c.sow_id = ANY(%s) OR t.cycle_id = ANY(%s))
                          AND COALESCE(t.update_date, t.create_date) BETWEEN %s AND %s;
                        """,
                        (sow_list, cycle_list, window_start, window_end),
                    )
                    for row in cur.fetchall():
                        sid = row.get("sow_id")
                        cid = row.get("cycle_id")
                        dt = row.get("evt_dt")
                        if dt is not None:
                            if isinstance(dt, datetime) and dt.tzinfo is None:
                                dt = dt.replace(tzinfo=timezone.utc)
                            if sid is not None:
                                by_sow.setdefault(int(sid), []).append((tbl, dt))
                            if cid is not None:
                                by_cycle.setdefault(int(cid), []).append((tbl, dt))
                except Exception:
                    conn.rollback()

            # death має прямий sow_id та cycle_id
            try:
                cur.execute(
                    """
                    SELECT sow_id, cycle_id, COALESCE(update_date, create_date) AS evt_dt
                    FROM death
                    WHERE (sow_id = ANY(%s) OR cycle_id = ANY(%s))
                      AND COALESCE(update_date, create_date) BETWEEN %s AND %s;
                    """,
                    (sow_list, cycle_list, window_start, window_end),
                )
                for row in cur.fetchall():
                    sid = row.get("sow_id")
                    cid = row.get("cycle_id")
                    dt = row.get("evt_dt")
                    if dt is not None:
                        if isinstance(dt, datetime) and dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        if sid is not None:
                            by_sow.setdefault(int(sid), []).append(("death", dt))
                        if cid is not None:
                            by_cycle.setdefault(int(cid), []).append(("death", dt))
            except Exception:
                conn.rollback()
    finally:
        conn.close()
    return by_sow, by_cycle


def compute_antifraud_report(
    days: int = 7,
    farm_id=None,
    min_risk: int = 0,
    actor_filter: str = "",
    review_filter: str = "all",
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    include_cascades: bool = False,
    sort: str = "risk_desc",
) -> dict:
    conn = get_audit_db()
    if not conn:
        return {
            "summary": {"total_events": 0, "flagged_count": 0, "critical_count": 0, "high_count": 0, "critical_deletes": 0, "retroactive_edits": 0, "night_ops": 0, "unreviewed_count": 0, "suppressed_cascades": 0},
            "actor_risks": [],
            "flagged_events": [],
        }

    now_utc = datetime.now(timezone.utc)
    if date_from:
        try:
            since_dt = datetime.fromisoformat(date_from.strip()).replace(tzinfo=timezone.utc)
        except Exception:
            since_dt = now_utc - timedelta(days=days)
    else:
        since_dt = now_utc - timedelta(days=days)

    if date_to:
        try:
            until_dt = datetime.fromisoformat(date_to.strip()).replace(hour=23, minute=59, second=59, tzinfo=timezone.utc)
        except Exception:
            until_dt = now_utc
    else:
        until_dt = now_utc

    db_farm_id = _resolve_farm_db_id(farm_id)
    try:
        ensure_antifraud_table(conn)
        clauses = ["e.audit_changed_at >= %s", "e.audit_changed_at <= %s"]
        params: list = [since_dt, until_dt]
        if db_farm_id is not None:
            clauses.append("e.farm_id = %s")
            params.append(db_farm_id)
        if actor_filter and actor_filter.strip():
            clauses.append("COALESCE(e.audit_changed_by, 'Невідомо') ILIKE %s")
            params.append(f"%{actor_filter.strip()}%")

        where_sql = "WHERE " + " AND ".join(clauses)
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT e.id, e.table_name, e.record_pk, e.farm_id, e.audit_action,
                       e.audit_changed_at, e.audit_changed_by, e.audit_changed_fields,
                       e.record_snapshot,
                       r.status AS review_status, r.comment AS review_comment,
                       r.reviewed_by_name, r.reviewed_at
                FROM audit_events e
                LEFT JOIN antifraud_reviews r ON r.audit_event_id = e.id
                {where_sql}
                ORDER BY e.audit_changed_at DESC
                LIMIT 3000;
                """,
                params,
            )
            rows = cur.fetchall()

        # Збираємо sow_id, cycle_id та кореневі події з audit_events + основної БД для розпізнавання каскадів
        sow_ids = set()
        cycle_ids = set()
        audit_root_by_sow: dict[int, list[tuple[str, str, datetime]]] = {}
        audit_root_by_cycle: dict[int, list[tuple[str, str, datetime]]] = {}
        audit_root_by_farm_actor: dict[tuple, list[tuple[str, str, datetime]]] = {}
        actor_counts = {}

        def _parse_dt(val):
            if isinstance(val, datetime):
                return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
            if isinstance(val, str) and val:
                dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
                return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            return None

        for r in rows:
            tbl = r["table_name"]
            act = r.get("audit_changed_by") or "Невідомо"
            st = actor_counts.setdefault(act, {"updates": 0, "deletes": 0})
            if r["audit_action"] == "DELETED":
                st["deletes"] += 1
            else:
                st["updates"] += 1

            snap = r.get("record_snapshot") or {}
            sid = snap.get("sow_id") or (snap.get("id") if tbl == "sow" else None)
            cid = snap.get("cycle_id") or (snap.get("id") if tbl == "cycle" else None)
            if sid is not None:
                try:
                    sow_ids.add(int(sid))
                except Exception:
                    pass
            if cid is not None:
                try:
                    cycle_ids.add(int(cid))
                except Exception:
                    pass

            dt = _parse_dt(r.get("audit_changed_at"))
            if tbl in ANTIFRAUD_ROOT_TABLES and dt:
                if sid is not None:
                    try:
                        audit_root_by_sow.setdefault(int(sid), []).append((tbl, r["audit_action"], dt))
                    except Exception:
                        pass
                if cid is not None:
                    try:
                        audit_root_by_cycle.setdefault(int(cid), []).append((tbl, r["audit_action"], dt))
                    except Exception:
                        pass
                audit_root_by_farm_actor.setdefault((r.get("farm_id"), act), []).append((tbl, r["audit_action"], dt))

        db_root_by_sow, db_root_by_cycle = _load_root_events_for_sows(sow_ids, cycle_ids, since_dt, until_dt)

        kyiv_tz = timezone(timedelta(hours=2))
        actor_stats = {}
        flagged_events = []

        summary = {
            "total_events": len(rows),
            "flagged_count": 0,
            "critical_count": 0,
            "high_count": 0,
            "critical_deletes": 0,
            "retroactive_edits": 0,
            "night_ops": 0,
            "unreviewed_count": 0,
            "suppressed_cascades": 0,
        }

        for r in rows:
            tbl = r["table_name"]
            action = r["audit_action"]
            actor = r.get("audit_changed_by") or "Невідомо"
            changed_at = _parse_dt(r.get("audit_changed_at"))
            changed_fields = r.get("audit_changed_fields") or {}
            snapshot = r.get("record_snapshot") or {}

            # Перевірка: чи є ця подія каскадним наслідком (sow, cycle, local_transfer*)?
            cascade_source = None
            is_cascade_from_delete = False
            if tbl in ANTIFRAUD_CASCADE_TABLES and changed_at:
                sid = snapshot.get("sow_id") or (snapshot.get("id") if tbl == "sow" else None)
                cid = snapshot.get("cycle_id") or (snapshot.get("id") if tbl == "cycle" else None)
                if sid is not None:
                    try:
                        sid_int = int(sid)
                        for r_tbl, r_act, r_dt in audit_root_by_sow.get(sid_int, []):
                            if abs((changed_at - r_dt).total_seconds()) <= 600:
                                cascade_source = f"{r_tbl} ({r_act})"
                                if r_act == "DELETED":
                                    is_cascade_from_delete = True
                                break
                        if not cascade_source:
                            for r_tbl, r_dt in db_root_by_sow.get(sid_int, []):
                                if abs((changed_at - r_dt).total_seconds()) <= 600:
                                    cascade_source = f"{r_tbl} (подія в БД)"
                                    break
                    except Exception:
                        pass
                if not cascade_source and cid is not None:
                    try:
                        cid_int = int(cid)
                        for r_tbl, r_act, r_dt in audit_root_by_cycle.get(cid_int, []):
                            if abs((changed_at - r_dt).total_seconds()) <= 600:
                                cascade_source = f"{r_tbl} ({r_act})"
                                if r_act == "DELETED":
                                    is_cascade_from_delete = True
                                break
                        if not cascade_source:
                            for r_tbl, r_dt in db_root_by_cycle.get(cid_int, []):
                                if abs((changed_at - r_dt).total_seconds()) <= 600:
                                    cascade_source = f"{r_tbl} (подія в БД)"
                                    break
                    except Exception:
                        pass
                if not cascade_source:
                    for r_tbl, r_act, r_dt in audit_root_by_farm_actor.get((r.get("farm_id"), actor), []):
                        if abs((changed_at - r_dt).total_seconds()) <= 180:
                            cascade_source = f"{r_tbl} ({r_act})"
                            if r_act == "DELETED":
                                is_cascade_from_delete = True
                            break
                # Статус свиноматки (sow.state) у CloudFarms неможливо змінити вручну — це завжди наслідок події (відлучки, опоросу, осіменіння, смерті)
                if not cascade_source and tbl == "sow" and action == "UPDATED" and "state" in changed_fields:
                    cascade_source = "подія життєвого циклу (зміна state)"

            # Нормальний каскад (від створення/оновлення опоросу, осіменіння, смерті, сканування) не є шахрайством
            if cascade_source and not is_cascade_from_delete:
                summary["suppressed_cascades"] += 1
                if not include_cascades:
                    continue

            score = 0
            reasons = []
            is_crit_delete = False
            is_retro = False
            is_sensitive = False
            is_night = False

            if cascade_source:
                if is_cascade_from_delete:
                    score += 15
                    reasons.append(f"🔗 Каскад від видалення {cascade_source}")
                else:
                    reasons.append(f"🔗 Нормальний каскад від {cascade_source}")

            # 1. Видалення
            if action == "DELETED":
                if tbl in {"death", "farrowing", "mating", "pregnancy_scan"}:
                    score += 55
                    reasons.append(f"🚨 Видалення первинної події ({tbl})")
                    is_crit_delete = True
                elif tbl in ANTIFRAUD_ROOT_TABLES:
                    score += 45
                    reasons.append(f"🗑️ Видалення критичної таблиці ({tbl})")
                    is_crit_delete = True
                elif tbl in ANTIFRAUD_CASCADE_TABLES and not cascade_source:
                    score += 35
                    reasons.append(f"⚠️ Самостійне видалення каскадної таблиці ({tbl})")
                else:
                    score += 20
                    reasons.append(f"🗑️ Видалення запису ({tbl})")

            # 2. Зміна чутливих числових/статусних полів
            if action == "UPDATED" and changed_fields and not (cascade_source and not is_cascade_from_delete):
                sens_cols = [c for c in changed_fields.keys() if c in ANTIFRAUD_SENSITIVE_FIELDS]
                if sens_cols:
                    if tbl in ANTIFRAUD_ROOT_TABLES:
                        score += 35
                        reasons.append(f"🔢 Змінено крит. поля ({tbl}): {', '.join(sens_cols[:3])}")
                    elif tbl in ANTIFRAUD_CASCADE_TABLES and not cascade_source:
                        score += 25
                        reasons.append(f"⚠️ Ручна зміна {tbl} без першопричини: {', '.join(sens_cols[:3])}")
                    else:
                        score += 20
                        reasons.append(f"🔢 Змінено поля: {', '.join(sens_cols[:3])}")
                    is_sensitive = True

            # 3. Редагування/видалення заднім числом (ігноруємо для нормальних каскадів)
            if not (cascade_source and not is_cascade_from_delete):
                biz_dt = _parse_business_date(snapshot)
                if biz_dt and changed_at:
                    lag_days = (changed_at - biz_dt).total_seconds() / 86400.0
                    if lag_days > 7:
                        score += 40
                        reasons.append(f"⏳ Заднім числом (-{int(lag_days)} дн.)")
                        is_retro = True
                    elif lag_days > 2:
                        score += 25
                        reasons.append(f"⏳ Запізніла правка (-{int(lag_days)} дн.)")
                        is_retro = True

            # 4. Нічна активність (22:00 - 06:00 за Києвом)
            if changed_at and not (cascade_source and not is_cascade_from_delete):
                local_hour = changed_at.astimezone(kyiv_tz).hour
                if local_hour >= 22 or local_hour < 6:
                    score += 20
                    reasons.append(f"🌙 Нічна операція ({changed_at.astimezone(kyiv_tz).strftime('%H:%M')})")
                    is_night = True

            # 5. Масовий сплеск активності
            ac = actor_counts.get(actor, {})
            if not cascade_source and (ac.get("deletes", 0) >= 10 or ac.get("updates", 0) >= 25):
                score += 20
                reasons.append("⚡ Масова активність")

            score = min(score, 100)
            if score == 0 and not include_cascades:
                continue

            risk_level = "critical" if score >= 70 else ("high" if score >= 40 else "medium")
            rev_status = r.get("review_status") or "pending"

            if score > 0:
                summary["flagged_count"] += 1
                if score >= 70:
                    summary["critical_count"] += 1
                elif score >= 40:
                    summary["high_count"] += 1
                if is_crit_delete:
                    summary["critical_deletes"] += 1
                if is_retro:
                    summary["retroactive_edits"] += 1
                if is_night:
                    summary["night_ops"] += 1
                if rev_status == "pending":
                    summary["unreviewed_count"] += 1

                ast = actor_stats.setdefault(actor, {
                    "actor": actor,
                    "max_risk": 0,
                    "total_risk": 0,
                    "flagged_count": 0,
                    "deletes_count": 0,
                    "retroactive_count": 0,
                    "sensitive_count": 0,
                    "night_count": 0,
                })
                ast["max_risk"] = max(ast["max_risk"], score)
                ast["total_risk"] += score
                ast["flagged_count"] += 1
                if action == "DELETED":
                    ast["deletes_count"] += 1
                if is_retro:
                    ast["retroactive_count"] += 1
                if is_sensitive:
                    ast["sensitive_count"] += 1
                if is_night:
                    ast["night_count"] += 1

            if score < min_risk:
                continue
            if review_filter != "all" and rev_status != review_filter:
                continue

            rev_at = r.get("reviewed_at")
            flagged_events.append({
                "id": r["id"],
                "table_name": tbl,
                "record_pk": r.get("record_pk"),
                "farm_id": r.get("farm_id"),
                "farm_label": _farm_label_by_db_id(r.get("farm_id")),
                "audit_action": action,
                "audit_changed_at": changed_at.isoformat() if changed_at else None,
                "audit_changed_by": actor,
                "audit_changed_fields": changed_fields,
                "record_snapshot": snapshot,
                "risk_score": score,
                "risk_level": risk_level,
                "reasons": reasons,
                "cascade_source": cascade_source,
                "review_status": rev_status,
                "review_comment": r.get("review_comment") or "",
                "reviewed_by_name": r.get("reviewed_by_name") or "",
                "reviewed_at": rev_at.isoformat() if isinstance(rev_at, datetime) else rev_at,
            })

        if sort == "risk_asc":
            flagged_events.sort(key=lambda x: (x["risk_score"], x["audit_changed_at"] or ""))
        elif sort == "newest":
            flagged_events.sort(key=lambda x: (x["audit_changed_at"] or "", x["risk_score"]), reverse=True)
        elif sort == "oldest":
            flagged_events.sort(key=lambda x: (x["audit_changed_at"] or "", x["risk_score"]))
        elif sort == "table":
            flagged_events.sort(key=lambda x: (x["table_name"], -x["risk_score"]))
        elif sort == "actor":
            flagged_events.sort(key=lambda x: (x["audit_changed_by"].lower(), -x["risk_score"]))
        else:
            flagged_events.sort(key=lambda x: (x["risk_score"], x["audit_changed_at"] or ""), reverse=True)
        actor_risks = sorted(
            actor_stats.values(),
            key=lambda a: (a["max_risk"], a["deletes_count"], a["total_risk"]),
            reverse=True,
        )
        return {
            "summary": summary,
            "actor_risks": actor_risks[:20],
            "flagged_events": flagged_events[:120],
        }
    finally:
        conn.close()


def save_antifraud_review(event_id: int, status: str, comment: str, admin_id: int, admin_name: str):
    conn = get_audit_db()
    if not conn:
        raise HTTPException(status_code=503, detail="БД аудиту не підключена")
    try:
        ensure_antifraud_table(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO antifraud_reviews (audit_event_id, status, comment, reviewed_by, reviewed_by_name, reviewed_at)
                VALUES (%s, %s, %s, %s, %s, NOW())
                ON CONFLICT (audit_event_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    comment = EXCLUDED.comment,
                    reviewed_by = EXCLUDED.reviewed_by,
                    reviewed_by_name = EXCLUDED.reviewed_by_name,
                    reviewed_at = NOW();
                """,
                (event_id, status, comment, admin_id, admin_name),
            )
        conn.commit()
    finally:
        conn.close()


def export_antifraud_xlsx(
    days: int = 7,
    farm_id=None,
    min_risk: int = 0,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    include_cascades: bool = False,
    sort: str = "risk_desc",
) -> io.BytesIO:
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment

    report = compute_antifraud_report(
        days=days, farm_id=farm_id, min_risk=min_risk,
        date_from=date_from, date_to=date_to, include_cascades=include_cascades, sort=sort,
    )
    wb = Workbook()

    ws1 = wb.active
    ws1.title = "Підозрілі події"
    ws1.append(["ID", "Ризик", "Рівень", "Причини", "Таблиця", "Дія", "Ферма", "PK", "Користувач", "Час", "Зміни", "Статус перевірки", "Коментар"])
    hdr_fill = PatternFill("solid", fgColor="0F172A")
    hdr_font = Font(bold=True, color="FFFFFF")
    for c in ws1[1]:
        c.fill = hdr_fill
        c.font = hdr_font
        c.alignment = Alignment(horizontal="center")

    crit_fill = PatternFill("solid", fgColor="FEE2E2")
    high_fill = PatternFill("solid", fgColor="FEF3C7")

    for ev in report["flagged_events"]:
        pk_str = ", ".join(f"{k}={v}" for k, v in (ev.get("record_pk") or {}).items())
        diff_str = "; ".join(f"{k}: {v.get('old')} -> {v.get('new')}" for k, v in (ev.get("audit_changed_fields") or {}).items())
        ws1.append([
            ev["id"],
            ev["risk_score"],
            ev["risk_level"].upper(),
            " | ".join(ev["reasons"]),
            ev["table_name"],
            ev["audit_action"],
            ev["farm_label"],
            pk_str,
            ev["audit_changed_by"],
            (ev.get("audit_changed_at") or "")[:19].replace("T", " "),
            diff_str,
            ev["review_status"],
            ev.get("review_comment") or "",
        ])
        r_idx = ws1.max_row
        if ev["risk_level"] == "critical":
            ws1.cell(row=r_idx, column=2).fill = crit_fill
        elif ev["risk_level"] == "high":
            ws1.cell(row=r_idx, column=2).fill = high_fill

    for idx, w in enumerate([10, 10, 12, 42, 18, 12, 16, 18, 24, 20, 40, 18, 28], start=1):
        ws1.column_dimensions[ws1.cell(row=1, column=idx).column_letter].width = w

    ws2 = wb.create_sheet("Рейтинг ризику")
    ws2.append(["Користувач", "Макс. ризик", "Сумарний ризик", "Підозрілих подій", "Видалень", "Заднім числом", "Крит. полів", "Нічних"])
    for c in ws2[1]:
        c.fill = hdr_fill
        c.font = hdr_font
    for a in report["actor_risks"]:
        ws2.append([
            a["actor"], a["max_risk"], a["total_risk"], a["flagged_count"],
            a["deletes_count"], a["retroactive_count"], a["sensitive_count"], a["night_count"],
        ])
    for idx, w in enumerate([28, 14, 16, 18, 12, 16, 14, 12], start=1):
        ws2.column_dimensions[ws2.cell(row=1, column=idx).column_letter].width = w

    out = io.BytesIO()
    wb.save(out)
    out.seek(0)
    return out


def verify_telegram_init_data(init_data: str) -> dict | None:
    """Перевіряє підпис Telegram WebApp initData через BOT_TOKEN."""
    if not init_data or not BOT_TOKEN:
        return None
    try:
        parsed = dict(parse_qsl(init_data, keep_blank_values=True))
        received_hash = parsed.pop("hash", None)
        if not received_hash:
            return None
        data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(parsed.items()))
        secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode("utf-8"), hashlib.sha256).digest()
        calculated_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calculated_hash, received_hash):
            return None
        user_raw = parsed.get("user")
        return json.loads(user_raw) if user_raw else None
    except Exception:
        return None


def is_telegram_user_admin(telegram_id: int) -> bool:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT role FROM bot_user WHERE telegram_id = %s;", (telegram_id,))
            row = cur.fetchone()
            return bool(row and row.get("role") == "admin")
    finally:
        conn.close()


def require_user_from_request(request: Request) -> dict:
    init_data = request.headers.get("X-Telegram-Init-Data") or request.query_params.get("init_data") or ""
    tg_user = verify_telegram_init_data(init_data)
    if not tg_user or not tg_user.get("id"):
        raise HTTPException(status_code=401, detail="Необхідна авторизація через Telegram Mini App")
    return tg_user


def require_admin_from_request(request: Request) -> dict:
    tg_user = require_user_from_request(request)
    if not is_telegram_user_admin(int(tg_user["id"])):
        raise HTTPException(status_code=403, detail="Доступ лише для адміністраторів")
    return tg_user


def _serialize_rows(rows: list[dict]) -> list[dict]:
    out = []
    for r in rows:
        item = dict(r)
        for k, v in item.items():
            if isinstance(v, (datetime, date)):
                item[k] = v.isoformat()
        out.append(item)
    return out


class FeedbackCreateBody(BaseModel):
    feedback_type: str
    text_content: str
    photo_base64: Optional[str] = None


class TextMessageBody(BaseModel):
    text: str


class RoleUpdateBody(BaseModel):
    role: str


class FarmAssignBody(BaseModel):
    farm_id: Optional[int] = None


class FeedbackStatusBody(BaseModel):
    status: str


class BroadcastBody(BaseModel):
    target: str
    text: str

def ensure_bot_user_table():
    conn = get_db(use_unpooled=True)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS bot_user (
                    telegram_id BIGINT PRIMARY KEY,
                    username VARCHAR(255),
                    first_name VARCHAR(255) NOT NULL,
                    last_name VARCHAR(255),
                    language_code VARCHAR(10),
                    is_premium BOOLEAN NOT NULL DEFAULT FALSE,
                    is_bot BOOLEAN NOT NULL DEFAULT FALSE,
                    phone_number VARCHAR(32),
                    latitude NUMERIC(10, 7),
                    longitude NUMERIC(10, 7),
                    start_payload VARCHAR(255),
                    entry_point VARCHAR(50),
                    role VARCHAR(50) NOT NULL DEFAULT 'viewer',
                    assigned_farm_id INTEGER,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    is_bot_blocked BOOLEAN NOT NULL DEFAULT FALSE,
                    interactions_count INTEGER NOT NULL DEFAULT 0,
                    reports_generated_count INTEGER NOT NULL DEFAULT 0,
                    last_action VARCHAR(100),
                    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    client_ip INET,
                    client_platform VARCHAR(50),
                    user_agent TEXT,
                    telegram_app_version VARCHAR(50)
                );

                CREATE TABLE IF NOT EXISTS feedback (
                    id BIGSERIAL PRIMARY KEY,
                    telegram_id BIGINT NOT NULL,
                    feedback_type VARCHAR(50) NOT NULL,
                    content_type VARCHAR(30) NOT NULL DEFAULT 'text',
                    text_content TEXT,
                    file_id VARCHAR(255),
                    status VARCHAR(30) NOT NULL DEFAULT 'new',
                    handler_admin_id BIGINT,
                    resolved_by_admin_id BIGINT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );

                ALTER TABLE feedback ADD COLUMN IF NOT EXISTS handler_admin_id BIGINT;
                ALTER TABLE feedback ADD COLUMN IF NOT EXISTS resolved_by_admin_id BIGINT;

                CREATE TABLE IF NOT EXISTS feedback_message (
                    id BIGSERIAL PRIMARY KEY,
                    feedback_id BIGINT NOT NULL REFERENCES feedback(id) ON DELETE CASCADE,
                    sender_id BIGINT NOT NULL,
                    sender_role VARCHAR(30) NOT NULL,
                    content_type VARCHAR(30) NOT NULL DEFAULT 'text',
                    text_content TEXT,
                    file_id VARCHAR(255),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS feedback_internal_note (
                    id BIGSERIAL PRIMARY KEY,
                    feedback_id BIGINT NOT NULL REFERENCES feedback(id) ON DELETE CASCADE,
                    admin_id BIGINT NOT NULL,
                    note_text TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );

                CREATE INDEX IF NOT EXISTS idx_bot_user_username ON bot_user(username);
                CREATE INDEX IF NOT EXISTS idx_bot_user_last_seen ON bot_user(last_seen_at);
                CREATE INDEX IF NOT EXISTS idx_bot_user_farm ON bot_user(assigned_farm_id);
                DO $$
                BEGIN
                    IF to_regclass('public.death') IS NOT NULL THEN
                        CREATE INDEX IF NOT EXISTS idx_death_report_lookup ON death(farm_id, location_id, death_date);
                    END IF;
                    IF to_regclass('public.farrowing') IS NOT NULL THEN
                        CREATE INDEX IF NOT EXISTS idx_farrowing_report_lookup ON farrowing(farm_id, farrowing_date);
                    END IF;
                END $$;
                CREATE INDEX IF NOT EXISTS idx_feedback_status ON feedback(status);
                CREATE INDEX IF NOT EXISTS idx_feedback_user ON feedback(telegram_id);
                CREATE INDEX IF NOT EXISTS idx_feedback_handler ON feedback(handler_admin_id);
                CREATE INDEX IF NOT EXISTS idx_feedback_created_at ON feedback(created_at DESC);
                CREATE INDEX IF NOT EXISTS idx_fb_msg_fb_id ON feedback_message(feedback_id, created_at ASC);
                CREATE INDEX IF NOT EXISTS idx_fb_note_fb_id ON feedback_internal_note(feedback_id, created_at ASC);
            """)
        conn.commit()
    except Exception:
        conn.rollback()
        logging.exception("Не вдалося ініціалізувати таблиці бази даних")
        raise
    finally:
        conn.close()

def save_or_update_user(
    user: types.User,
    action: str,
    start_payload: Optional[str] = None,
    assigned_farm_id: Optional[int] = None,
):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO bot_user (
                    telegram_id, username, first_name, last_name,
                    language_code, is_premium, is_bot, start_payload,
                    entry_point, assigned_farm_id, interactions_count,
                    last_action, last_seen_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, NOW(), NOW())
                ON CONFLICT (telegram_id) DO UPDATE SET
                    username = EXCLUDED.username,
                    first_name = EXCLUDED.first_name,
                    last_name = EXCLUDED.last_name,
                    language_code = EXCLUDED.language_code,
                    is_premium = EXCLUDED.is_premium,
                    is_bot = EXCLUDED.is_bot,
                    is_bot_blocked = FALSE,
                    assigned_farm_id = COALESCE(EXCLUDED.assigned_farm_id, bot_user.assigned_farm_id),
                    interactions_count = bot_user.interactions_count + 1,
                    reports_generated_count = bot_user.reports_generated_count
                        + CASE WHEN EXCLUDED.last_action IN ('location', 'refresh_report')
                               THEN 1 ELSE 0 END,
                    last_action = EXCLUDED.last_action,
                    last_seen_at = NOW(),
                    updated_at = NOW()
            """, (
                user.id,
                user.username,
                user.first_name or "",
                user.last_name,
                user.language_code,
                bool(user.is_premium),
                user.is_bot,
                start_payload,
                "bot",
                assigned_farm_id,
                action,
            ))
        conn.commit()
    except Exception:
        conn.rollback()
        logging.exception("Не вдалося зберегти користувача Telegram %s", user.id)
        raise
    finally:
        conn.close()

def is_user_admin(telegram_id: int) -> bool:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT role FROM bot_user WHERE telegram_id = %s;", (telegram_id,))
            row = cur.fetchone()
            return bool(row and row.get("role") == "admin")
    finally:
        conn.close()

def get_admin_metrics() -> dict:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT 
                    COUNT(*) AS total_users,
                    COUNT(*) FILTER (WHERE role = 'admin') AS admins_count,
                    COUNT(*) FILTER (WHERE is_active IS TRUE AND is_bot_blocked IS FALSE) AS active_recipients,
                    COUNT(*) FILTER (WHERE last_seen_at >= NOW() - INTERVAL '24 HOURS') AS active_today,
                    COALESCE(SUM(reports_generated_count), 0) AS total_reports,
                    COALESCE(SUM(interactions_count), 0) AS total_interactions,
                    (SELECT COUNT(*) FROM feedback WHERE status = 'new') AS new_feedbacks,
                    (SELECT COUNT(*) FROM feedback) AS total_feedbacks
                FROM bot_user;
            """)
            return dict(cur.fetchone() or {})
    finally:
        conn.close()

def get_recent_users(limit: int = 10, offset: int = 0, search: str = "") -> tuple[list[dict], int]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            if search and search.strip():
                like = f"%{search.strip()}%"
                cur.execute(
                    """
                    SELECT COUNT(*) AS cnt FROM bot_user
                    WHERE COALESCE(first_name, '') ILIKE %s
                       OR COALESCE(username, '') ILIKE %s
                       OR telegram_id::text ILIKE %s;
                    """,
                    (like, like, like),
                )
                total = int((cur.fetchone() or {}).get("cnt") or 0)
                cur.execute(
                    """
                    SELECT
                        telegram_id, username, first_name, last_name,
                        role, assigned_farm_id, is_active, is_bot_blocked,
                        reports_generated_count, last_seen_at
                    FROM bot_user
                    WHERE COALESCE(first_name, '') ILIKE %s
                       OR COALESCE(username, '') ILIKE %s
                       OR telegram_id::text ILIKE %s
                    ORDER BY last_seen_at DESC
                    LIMIT %s OFFSET %s;
                    """,
                    (like, like, like, limit, offset),
                )
            else:
                cur.execute("SELECT COUNT(*) AS cnt FROM bot_user;")
                total = int((cur.fetchone() or {}).get("cnt") or 0)
                cur.execute(
                    """
                    SELECT
                        telegram_id, username, first_name, last_name,
                        role, assigned_farm_id, is_active, is_bot_blocked,
                        reports_generated_count, last_seen_at
                    FROM bot_user
                    ORDER BY last_seen_at DESC
                    LIMIT %s OFFSET %s;
                    """,
                    (limit, offset),
                )
            return cur.fetchall(), total
    finally:
        conn.close()


def update_user_farm(telegram_id: int, farm_id: Optional[int]):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE bot_user SET assigned_farm_id = %s, updated_at = NOW() WHERE telegram_id = %s;",
                (farm_id, telegram_id),
            )
        conn.commit()
    finally:
        conn.close()

def get_user_by_id(telegram_id: int) -> Optional[dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM bot_user WHERE telegram_id = %s;", (telegram_id,))
            row = cur.fetchone()
            return dict(row) if row else None
    finally:
        conn.close()

def update_user_role(telegram_id: int, new_role: str):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE bot_user 
                SET role = %s, updated_at = NOW() 
                WHERE telegram_id = %s;
            """, (new_role, telegram_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def mark_bot_blocked(telegram_id: int):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE bot_user 
                SET is_bot_blocked = TRUE, updated_at = NOW() 
                WHERE telegram_id = %s;
            """, (telegram_id,))
        conn.commit()
    except Exception:
        conn.rollback()
    finally:
        conn.close()

def get_broadcast_recipients(farm_id: Optional[int] = None) -> list[int]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            if farm_id is not None:
                cur.execute("""
                    SELECT telegram_id 
                    FROM bot_user 
                    WHERE is_active IS TRUE 
                      AND is_bot_blocked IS FALSE 
                      AND (assigned_farm_id = %s OR assigned_farm_id = 0);
                """, (farm_id,))
            else:
                cur.execute("""
                    SELECT telegram_id 
                    FROM bot_user 
                    WHERE is_active IS TRUE 
                      AND is_bot_blocked IS FALSE;
                """)
            return [row["telegram_id"] for row in cur.fetchall()]
    finally:
        conn.close()

def get_all_admin_ids() -> list[int]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT telegram_id FROM bot_user WHERE role = 'admin' AND is_bot_blocked IS FALSE;")
            return [r["telegram_id"] for r in cur.fetchall()]
    finally:
        conn.close()

# --- Робота з БД: Скарги, Історія та Нотатки ---
def save_feedback(
    telegram_id: int,
    feedback_type: str,
    content_type: str,
    text_content: Optional[str] = None,
    file_id: Optional[str] = None
) -> int:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO feedback (
                    telegram_id, feedback_type, content_type,
                    text_content, file_id, status, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, 'new', NOW(), NOW())
                RETURNING id;
            """, (telegram_id, feedback_type, content_type, text_content, file_id))
            feedback_id = cur.fetchone()["id"]

            cur.execute("""
                INSERT INTO feedback_message (
                    feedback_id, sender_id, sender_role,
                    content_type, text_content, file_id, created_at
                )
                VALUES (%s, %s, 'user', %s, %s, %s, NOW());
            """, (feedback_id, telegram_id, content_type, text_content, file_id))

        conn.commit()
        return feedback_id
    except Exception:
        conn.rollback()
        logging.exception("Помилка збереження звернення користувача %s", telegram_id)
        raise
    finally:
        conn.close()

def add_feedback_message(
    feedback_id: int,
    sender_id: int,
    sender_role: str,
    content_type: str,
    text_content: Optional[str] = None,
    file_id: Optional[str] = None
):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO feedback_message (
                    feedback_id, sender_id, sender_role,
                    content_type, text_content, file_id, created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, NOW());
            """, (feedback_id, sender_id, sender_role, content_type, text_content, file_id))
            cur.execute("UPDATE feedback SET updated_at = NOW() WHERE id = %s;", (feedback_id,))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def add_internal_note(feedback_id: int, admin_id: int, note_text: str):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO feedback_internal_note (feedback_id, admin_id, note_text, created_at)
                VALUES (%s, %s, %s, NOW());
            """, (feedback_id, admin_id, note_text))
            cur.execute("UPDATE feedback SET updated_at = NOW() WHERE id = %s;", (feedback_id,))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def get_feedback_internal_notes(feedback_id: int) -> list[dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT n.*, u.first_name, u.username
                FROM feedback_internal_note n
                LEFT JOIN bot_user u ON n.admin_id = u.telegram_id
                WHERE n.feedback_id = %s
                ORDER BY n.created_at ASC;
            """, (feedback_id,))
            return cur.fetchall()
    finally:
        conn.close()

def get_feedback_messages(feedback_id: int) -> list[dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT m.*, u.first_name, u.last_name, u.username
                FROM feedback_message m
                LEFT JOIN bot_user u ON m.sender_id = u.telegram_id
                WHERE m.feedback_id = %s
                ORDER BY m.created_at ASC;
            """, (feedback_id,))
            return cur.fetchall()
    finally:
        conn.close()

def get_user_feedbacks(telegram_id: int, filter_type: str = "all") -> list[dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            if filter_type == "in_progress":
                cur.execute("""
                    SELECT * FROM feedback 
                    WHERE telegram_id = %s AND status = 'in_progress'
                    ORDER BY created_at DESC;
                """, (telegram_id,))
            elif filter_type == "resolved":
                cur.execute("""
                    SELECT * FROM feedback 
                    WHERE telegram_id = %s AND status = 'resolved'
                    ORDER BY created_at DESC;
                """, (telegram_id,))
            else:
                cur.execute("""
                    SELECT * FROM feedback 
                    WHERE telegram_id = %s 
                    ORDER BY created_at DESC;
                """, (telegram_id,))
            return cur.fetchall()
    finally:
        conn.close()

def get_feedbacks(filter_type: str = "all", admin_id: Optional[int] = None, limit: int = 10, offset: int = 0) -> list[dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            if filter_type == "new":
                cur.execute("""
                    SELECT f.*, u.username, u.first_name, u.last_name
                    FROM feedback f
                    LEFT JOIN bot_user u ON f.telegram_id = u.telegram_id
                    WHERE f.status = 'new'
                    ORDER BY f.created_at DESC
                    LIMIT %s OFFSET %s;
                """, (limit, offset))
            elif filter_type == "in_progress":
                cur.execute("""
                    SELECT f.*, u.username, u.first_name, u.last_name
                    FROM feedback f
                    LEFT JOIN bot_user u ON f.telegram_id = u.telegram_id
                    WHERE f.status = 'in_progress'
                    ORDER BY f.created_at DESC
                    LIMIT %s OFFSET %s;
                """, (limit, offset))
            elif filter_type == "my_in_progress":
                cur.execute("""
                    SELECT f.*, u.username, u.first_name, u.last_name
                    FROM feedback f
                    LEFT JOIN bot_user u ON f.telegram_id = u.telegram_id
                    WHERE f.status = 'in_progress' AND f.handler_admin_id = %s
                    ORDER BY f.created_at DESC
                    LIMIT %s OFFSET %s;
                """, (admin_id, limit, offset))
            else:
                cur.execute("""
                    SELECT f.*, u.username, u.first_name, u.last_name
                    FROM feedback f
                    LEFT JOIN bot_user u ON f.telegram_id = u.telegram_id
                    ORDER BY f.created_at DESC
                    LIMIT %s OFFSET %s;
                """, (limit, offset))
            return cur.fetchall()
    finally:
        conn.close()

def get_feedback_by_id(feedback_id: int) -> Optional[dict]:
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT 
                    f.*, 
                    u.username, u.first_name, u.last_name, u.phone_number,
                    adm_h.first_name AS handler_first_name,
                    adm_h.username AS handler_username,
                    adm_r.first_name AS resolver_first_name,
                    adm_r.username AS resolver_username
                FROM feedback f
                LEFT JOIN bot_user u ON f.telegram_id = u.telegram_id
                LEFT JOIN bot_user adm_h ON f.handler_admin_id = adm_h.telegram_id
                LEFT JOIN bot_user adm_r ON f.resolved_by_admin_id = adm_r.telegram_id
                WHERE f.id = %s;
            """, (feedback_id,))
            row = cur.fetchone()
            return dict(row) if row else None
    finally:
        conn.close()

def update_feedback_status(
    feedback_id: int, 
    new_status: str, 
    admin_id: Optional[int] = None
):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            if new_status == "in_progress":
                cur.execute("""
                    UPDATE feedback
                    SET status = 'in_progress', handler_admin_id = %s, resolved_by_admin_id = NULL, updated_at = NOW()
                    WHERE id = %s;
                """, (admin_id, feedback_id))
            elif new_status == "resolved":
                cur.execute("""
                    UPDATE feedback
                    SET status = 'resolved', resolved_by_admin_id = %s, updated_at = NOW()
                    WHERE id = %s;
                """, (admin_id, feedback_id))
            elif new_status == "new":
                cur.execute("""
                    UPDATE feedback
                    SET status = 'new', handler_admin_id = NULL, resolved_by_admin_id = NULL, updated_at = NOW()
                    WHERE id = %s;
                """, (feedback_id,))
            else:
                cur.execute("""
                    UPDATE feedback
                    SET status = %s, updated_at = NOW()
                    WHERE id = %s;
                """, (new_status, feedback_id))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def render_feedback_card_text(fb: dict, is_admin_view: bool = True) -> str:
    type_str = "⚠️ Скарга" if fb["feedback_type"] == "complaint" else "💡 Пропозиція / Зауваження"
    
    if fb["status"] == "in_progress":
        h_name = html.escape(fb.get("handler_first_name") or f"ID: {fb.get('handler_admin_id')}")
        if fb.get("handler_username"):
            h_name += f" (@{html.escape(fb['handler_username'])})"
        status_str = f"⏳ В роботі у: <b>{h_name}</b>"
    elif fb["status"] == "resolved":
        r_name = html.escape(fb.get("resolver_first_name") or f"ID: {fb.get('resolved_by_admin_id')}")
        if fb.get("resolver_username"):
            r_name += f" (@{html.escape(fb['resolver_username'])})"
        status_str = f"✅ Вирішено (адмін: <b>{r_name}</b>)"
    else:
        status_str = "🆕 Новий"

    uname = f"@{html.escape(fb['username'])}" if fb.get("username") else "немає"
    first_name = html.escape(fb.get("first_name") or "")
    last_name = html.escape(fb.get("last_name") or "")
    phone = html.escape(fb.get("phone_number") or "не вказано")
    created = fb["created_at"].strftime("%d.%m.%Y %H:%M")
    
    text = (
        f"📋 <b>Звернення #{fb['id']}</b>\n\n"
        f"• <b>Тип:</b> {type_str}\n"
        f"• <b>Статус:</b> {status_str}\n"
        f"• <b>Створено:</b> {created}\n\n"
    )

    if is_admin_view:
        text += (
            f"👤 <b>Автор звернення:</b>\n"
            f"• <b>Ім'я:</b> {first_name} {last_name}\n"
            f"• <b>Username:</b> {uname}\n"
            f"• <b>Telegram ID:</b> <code>{fb['telegram_id']}</code>\n"
            f"• <b>Телефон:</b> {phone}\n\n"
        )

    # 1. Початковий текст звернення
    init_content = html.escape(fb.get("text_content") or f"[{fb.get('content_type', 'text').upper()}]")
    text += f"📌 <b>Початкове звернення автора:</b>\n{init_content}\n\n"

    # 2. Історія діалогу у текстовому вигляді (без розмноження медіа)
    all_messages = get_feedback_messages(fb["id"])
    dialog_messages = []
    if all_messages:
        first_m = all_messages[0]
        if first_m["sender_role"] == "user" and first_m.get("text_content") == fb.get("text_content"):
            dialog_messages = all_messages[1:]
        else:
            dialog_messages = all_messages

    if dialog_messages:
        text += "💬 <b>Історія листування / доповнень:</b>\n"
        for m in dialog_messages:
            time_str = m["created_at"].strftime("%d.%m %H:%M")
            if m["sender_role"] == "admin":
                adm_n = html.escape(m.get("first_name") or "Адміністратор")
                header = f"🔹 <b>{adm_n} (Адмін)</b> [<i>{time_str}</i>]:"
            else:
                header = f"🔸 <b>Автор (доповнення)</b> [<i>{time_str}</i>]:"
            
            c_type = m.get("content_type", "text")
            if c_type == "photo":
                content = f"<i>[🖼 Фото]</i> " + (html.escape(m.get("text_content") or ""))
            elif c_type == "video":
                content = f"<i>[📹 Відео]</i> " + (html.escape(m.get("text_content") or ""))
            elif c_type == "document":
                content = f"<i>[📎 Документ]</i> " + (html.escape(m.get("text_content") or ""))
            else:
                content = html.escape(m.get("text_content") or "")
                
            text += f"{header}\n{content.strip()}\n\n"

    # 3. Внутрішні нотатки для адмінів
    if is_admin_view:
        notes = get_feedback_internal_notes(fb["id"])
        if notes:
            text += "🔒 <b>Внутрішні нотатки для адмінів:</b>\n"
            for n in notes:
                n_adm = html.escape(n.get("first_name") or f"ID {n['admin_id']}")
                n_time = n["created_at"].strftime("%d.%m %H:%M")
                text += f"• [<i>{n_time}</i>] <b>{n_adm}:</b> {html.escape(n['note_text'])}\n"
            text += "\n"

    return text

class AdminOnlyFilter(BaseFilter):
    async def __call__(self, event: types.TelegramObject) -> bool:
        user = getattr(event, "from_user", None)
        if not user:
            return False
        return await asyncio.to_thread(is_user_admin, user.id)

# --- Розрахунок аналітики ферм ---
def get_farrowing_locations(farm_num: int):
    farm_info = FARMS.get(farm_num)
    if not farm_info:
        return []
    
    conn = get_db()
    cur = conn.cursor()
    query = """
        SELECT id, name, locationnumber
        FROM location
        WHERE farm_id = %s
          AND (forbidfarrowing IS FALSE OR forbidfarrowing IS NULL)
          AND inhabitanttype_code = 'SOW'
          AND locationtype_id IN ('ST', 'HO', 'SE')
        ORDER BY name ASC;
    """
    cur.execute(query, (farm_info["db_id"],))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows

def get_death_totals(
    cur,
    farm_id: int,
    location_ids: tuple[int, ...],
    start_date: date,
):
    placeholders = ", ".join(["%s"] * len(location_ids))
    cur.execute(
        f"""
            SELECT
                location_id,
                (sow_id IS NULL) AS is_piglet,
                death_date::date AS death_day,
                SUM(amount) AS amount_sum,
                COUNT(id) AS row_count
            FROM death
            WHERE farm_id = %s
              AND location_id IN ({placeholders})
              AND death_date >= %s
            GROUP BY location_id, (sow_id IS NULL), death_date::date;
        """,
        (farm_id, *location_ids, start_date),
    )
    return cur.fetchall()

def calculate_batches_by_location(
    farm_num: int, 
    location_id: int, 
    include_babyroom: bool = True, 
    include_sows: bool = True
):
    farm_info = FARMS.get(farm_num)
    if not farm_info:
        return [], "", False
    
    db_farm_id = farm_info["db_id"]
    conn = get_db()
    cur = conn.cursor()

    cur.execute("SELECT id, name, locationnumber FROM location WHERE id = %s AND farm_id = %s;", (location_id, db_farm_id))
    loc_row = cur.fetchone()
    if not loc_row:
        cur.close()
        conn.close()
        return [], "", False

    location_display_name = loc_row["locationnumber"] or loc_row["name"]

    br_loc_id = None
    should_calc_br = farm_info["has_br"] and include_babyroom

    if should_calc_br:
        digits = "".join(filter(str.isdigit, loc_row["locationnumber"] or loc_row["name"]))
        if digits:
            cur.execute("""
                SELECT id FROM location
                WHERE farm_id = %s
                  AND inhabitanttype_code = 'PIGL'
                  AND (locationnumber ILIKE %s OR name ILIKE %s)
                LIMIT 1;
            """, (db_farm_id, f"%BR{digits}%", f"%BR{digits}%"))
            br_row = cur.fetchone()
            if br_row:
                br_loc_id = br_row["id"]

    cutoff_date = date.today() - timedelta(days=365)

    query_farrowings = """
        SELECT 
            f.id,
            f.farrowing_date::date as f_date,
            COALESCE(f.liveborn, 0) as liveborn,
            c.id as cycle_id
        FROM farrowing f
        JOIN cycle c ON f.cycle_id = c.id AND f.farm_id = c.farm_id
        WHERE f.farm_id = %s
          AND (c.farrow_location_id = %s OR f.cycle_id IN (
              SELECT id FROM cycle WHERE farrow_location_id = %s AND farm_id = %s
          ))
          AND f.farrowing_date::date >= %s
        ORDER BY f.farrowing_date ASC;
    """
    cur.execute(query_farrowings, (db_farm_id, location_id, location_id, db_farm_id, cutoff_date))
    farrowings = cur.fetchall()

    if not farrowings:
        cur.close()
        conn.close()
        return [], location_display_name, False

    batches = []
    current_batch = [farrowings[0]]

    for f in farrowings[1:]:
        prev_date = current_batch[-1]["f_date"]
        curr_date = f["f_date"]
        if (curr_date - prev_date).days > 6:
            batches.append(current_batch)
            current_batch = [f]
        else:
            current_batch.append(f)
    if current_batch:
        batches.append(current_batch)

    death_totals = {}
    if should_calc_br and br_loc_id:
        death_location_ids = (location_id, br_loc_id)
    else:
        death_location_ids = (location_id,)

    for death_row in get_death_totals(cur, db_farm_id, death_location_ids, cutoff_date):
        key = (death_row["location_id"], death_row["is_piglet"])
        death_totals.setdefault(key, []).append(death_row)

    results = []
    total_batches = len(batches)
    has_any_sow_deaths = False

    for idx, batch in enumerate(batches):
        start_d = batch[0]["f_date"]
        is_last_batch = (idx + 1 == total_batches)

        if not is_last_batch:
            next_start_d = batches[idx + 1][0]["f_date"]
            end_d = next_start_d - timedelta(days=1)
        else:
            last_farrow_d = batch[-1]["f_date"]
            today = date.today()
            end_d = today if today >= last_farrow_d else last_farrow_d

        days = (end_d - start_d).days + 1
        liveborn_sum = sum(item["liveborn"] for item in batch)
        sows_count = len(batch)
        per_sow = liveborn_sum / sows_count if sows_count > 0 else 0.0

        def count_deaths(location: int, is_piglet: bool) -> int:
            rows = [
                row for row in death_totals.get((location, is_piglet), [])
                if start_d <= row["death_day"] <= end_d
            ]
            amount_sum = sum(
                row["amount_sum"] for row in rows if row["amount_sum"] is not None
            )
            row_count = sum(row["row_count"] for row in rows)
            return int(amount_sum if any(row["amount_sum"] is not None for row in rows) else row_count)

        piglet_deaths = count_deaths(location_id, True)
        piglet_death_pct = (piglet_deaths / liveborn_sum * 100) if liveborn_sum > 0 else 0.0

        sow_deaths = 0
        sow_death_pct = 0.0
        if include_sows:
            sow_deaths = count_deaths(location_id, False)
            sow_death_pct = (sow_deaths / sows_count * 100) if sows_count > 0 else 0.0

            if sow_deaths > 0:
                has_any_sow_deaths = True

        br_deaths = None
        br_pct = None
        if should_calc_br and br_loc_id:
            br_deaths = count_deaths(br_loc_id, True)
            br_pct = (br_deaths / liveborn_sum * 100) if liveborn_sum > 0 else 0.0

        all_piglet_deaths = piglet_deaths + (br_deaths or 0)
        all_piglet_death_pct = (all_piglet_deaths / liveborn_sum * 100) if liveborn_sum > 0 else 0.0

        total_all_deaths = all_piglet_deaths + (sow_deaths if include_sows else 0)
        total_all_pct = (total_all_deaths / liveborn_sum * 100) if liveborn_sum > 0 else 0.0

        results.append({
            "start_date": start_d.strftime("%d.%m.%Y"),
            "end_date": end_d.strftime("%d.%m.%Y"),
            "days": days,
            "liveborn": liveborn_sum,
            "sows": sows_count,
            "per_sow": round(per_sow, 2),
            "piglet_deaths": piglet_deaths,
            "piglet_death_pct": round(piglet_death_pct, 2),
            "sow_deaths": sow_deaths if include_sows else 0,
            "sow_death_pct": round(sow_death_pct, 2) if include_sows else 0.0,
            "br": br_deaths if should_calc_br else None,
            "br_pct": round(br_pct, 2) if (should_calc_br and br_pct is not None) else None,
            "all_piglet_deaths": all_piglet_deaths,
            "all_piglet_death_pct": round(all_piglet_death_pct, 2),
            "total_all_deaths": total_all_deaths,
            "total_all_pct": round(total_all_pct, 2),
            "is_current": is_last_batch
        })

    cur.close()
    conn.close()
    return results, location_display_name, (has_any_sow_deaths and include_sows)

def get_cyrillic_font(size: int = 14):
    candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "C:\\Windows\\Fonts\\arial.ttf",
        "C:\\Windows\\Fonts\\calibri.ttf"
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                return ImageFont.truetype(path, size)
            except Exception:
                continue
    return ImageFont.load_default()

def render_table_image(data: list, show_babyroom: bool, show_sows: bool = False) -> io.BytesIO:
    headers = ["Початок", "Кінець", "Днів", "Живонародж.", "Свиноматок", "Порос./СМ", "Падіж пор.", "% Падежу"]
    
    if show_sows:
        headers.extend(["Падіж СМ", "% СМ"])

    if show_babyroom:
        headers.extend(["Падіж BR", "% BR", "Падіж пор. заг.", "Заг. % пор."])

    if show_sows or show_babyroom:
        headers.extend(["Всього пад.", "Всього %"])

    rows = []
    for r in data:
        row = [
            r["start_date"],
            r["end_date"],
            str(r["days"]),
            str(r["liveborn"]),
            str(r["sows"]),
            f"{r['per_sow']:.2f}",
            str(r["piglet_deaths"]),
            f"{r['piglet_death_pct']:.2f}%"
        ]
        
        if show_sows:
            row.extend([
                str(r["sow_deaths"]),
                f"{r['sow_death_pct']:.2f}%"
            ])

        if show_babyroom:
            row.extend([
                str(r["br"]) if r["br"] is not None else "-",
                f"{r['br_pct']:.2f}%" if r["br_pct"] is not None else "-",
                str(r["all_piglet_deaths"]),
                f"{r['all_piglet_death_pct']:.2f}%"
            ])

        if show_sows or show_babyroom:
            row.extend([
                str(r["total_all_deaths"]),
                f"{r['total_all_pct']:.2f}%"
            ])

        rows.append(row)

    font = get_cyrillic_font(13)
    font_header = get_cyrillic_font(13)
    row_height = 42
    padding_x = 14

    dummy_img = Image.new("RGB", (1, 1))
    dummy_draw = ImageDraw.Draw(dummy_img)

    col_widths = []
    for i, h in enumerate(headers):
        bbox_h = dummy_draw.textbbox((0, 0), h, font=font_header)
        max_w = bbox_h[2] - bbox_h[0]
        for r in rows:
            bbox_v = dummy_draw.textbbox((0, 0), r[i], font=font)
            max_w = max(max_w, bbox_v[2] - bbox_v[0])
        col_widths.append(max_w + padding_x * 2)

    width = sum(col_widths) + 50
    height = (len(rows) + 1) * row_height + 40

    img = Image.new("RGB", (width, height), color=(255, 255, 255))
    draw = ImageDraw.Draw(img)

    start_x = 25
    start_y = 20

    curr_x = start_x
    for i, header in enumerate(headers):
        w = col_widths[i]
        draw.rectangle([curr_x, start_y, curr_x + w, start_y + row_height], fill=(235, 240, 246), outline=(180, 190, 200), width=1)
        bbox = draw.textbbox((0, 0), header, font=font_header)
        tw = bbox[2] - bbox[0]
        th = bbox[3] - bbox[1]
        draw.text((curr_x + (w - tw) / 2, start_y + (row_height - th) / 2 - 1), header, fill=(30, 41, 59), font=font_header)
        curr_x += w

    curr_y = start_y + row_height
    for row_idx, row in enumerate(rows):
        curr_x = start_x
        is_current_batch = data[row_idx].get("is_current", False)

        if is_current_batch:
            row_bg = (224, 242, 254)
            text_color = (3, 105, 161)
        elif row_idx % 2 == 0:
            row_bg = (255, 255, 255)
            text_color = (15, 23, 42)
        else:
            row_bg = (248, 250, 252)
            text_color = (15, 23, 42)

        for i, val in enumerate(row):
            w = col_widths[i]
            draw.rectangle([curr_x, curr_y, curr_x + w, curr_y + row_height], fill=row_bg, outline=(203, 213, 225), width=1)
            bbox = draw.textbbox((0, 0), val, font=font)
            tw = bbox[2] - bbox[0]
            th = bbox[3] - bbox[1]
            draw.text((curr_x + (w - tw) / 2, curr_y + (row_height - th) / 2 - 1), val, fill=text_color, font=font)
            curr_x += w
        curr_y += row_height

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    buf.seek(0)
    return buf

# --- REST API ---
app = FastAPI(title="CloudFarms Analytics API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.middleware("http")
async def add_telegram_iframe_headers(request: Request, call_next):
    response: Response = await call_next(request)
    if "x-frame-options" in response.headers:
        del response.headers["x-frame-options"]
    response.headers["Content-Security-Policy"] = "frame-ancestors 'self' https://web.telegram.org https://*.telegram.org https://*.t.me;"
    return response

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
if os.path.exists(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

@app.get("/health")
def health_check(response: Response):
    try:
        conn = get_db()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS ok;")
                cur.fetchone()
        finally:
            conn.close()
        return {"status": "ok", "db": "connected"}
    except Exception as exc:
        response.status_code = 503
        return {"status": "error", "db": str(exc)}

@app.get("/")
def serve_home():
    index_path = os.path.join(STATIC_DIR, "index.html")
    if os.path.exists(index_path):
        return FileResponse(index_path)
    return {"status": "ok", "message": f"static/index.html not found at {index_path}"}

@app.get("/api/farms")
def api_get_farms():
    return [{"id": k, "name": v["name"]} for k, v in FARMS.items()]

@app.get("/api/departments")
def api_get_departments(farm_id: FarmEnum = Query(...)):
    return get_farrowing_locations(farm_id.value)

@app.get("/api/report")
def api_report(
    farm_id: FarmEnum = Query(...), 
    location_id: int = Query(...),
    include_babyroom: bool = Query(True),
    include_sows: bool = Query(True)
):
    data, _, _ = calculate_batches_by_location(
        farm_id.value, 
        location_id, 
        include_babyroom=include_babyroom,
        include_sows=include_sows
    )
    return data


@app.get("/api/me")
def api_me(request: Request):
    init_data = request.headers.get("X-Telegram-Init-Data") or request.query_params.get("init_data") or ""
    tg_user = verify_telegram_init_data(init_data)
    if not tg_user or not tg_user.get("id"):
        return {"authenticated": False, "is_admin": False}
    return {
        "authenticated": True,
        "is_admin": is_telegram_user_admin(int(tg_user["id"])),
        "user": {
            "id": tg_user.get("id"),
            "first_name": tg_user.get("first_name"),
            "username": tg_user.get("username"),
        },
    }


@app.get("/api/audit/tables")
def api_audit_tables(request: Request):
    require_admin_from_request(request)
    return {"tables": get_audit_tables()}


@app.get("/api/audit/events")
def api_audit_events(
    request: Request,
    action: str = Query("ALL"),
    farm_id: str = Query("0"),
    table_name: str = Query("all"),
    period: str = Query("7d"),
    sort: str = Query("newest"),
    search: str = Query(""),
    limit: int = Query(25, ge=1, le=200),
    offset: int = Query(0, ge=0),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
):
    require_admin_from_request(request)
    items, total, summary = query_audit_events(
        action=action,
        farm_id=farm_id,
        table_name=table_name,
        period=period,
        sort=sort,
        search=search,
        limit=limit,
        offset=offset,
        date_from=date_from,
        date_to=date_to,
    )
    return {"items": items, "total": total, "summary": summary}


@app.get("/api/audit/export")
def api_audit_export(
    request: Request,
    action: str = Query("ALL"),
    farm_id: str = Query("0"),
    table_name: str = Query("all"),
    period: str = Query("7d"),
    sort: str = Query("newest"),
    search: str = Query(""),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
):
    require_admin_from_request(request)
    csv_buf = export_audit_csv(
        action=action,
        farm_id=farm_id,
        table_name=table_name,
        period=period,
        sort=sort,
        search=search,
        date_from=date_from,
        date_to=date_to,
    )
    filename = f"audit_report_{action.lower()}_{period}.csv"
    return StreamingResponse(
        csv_buf,
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/api/report/image")
def api_report_image(
    farm_id: FarmEnum = Query(...),
    location_id: int = Query(...),
    include_babyroom: bool = Query(True),
    include_sows: bool = Query(True),
):
    data, show_br, show_sows = calculate_batches_by_location(
        farm_id.value,
        location_id,
        include_babyroom=include_babyroom,
        include_sows=include_sows,
    )
    if not data:
        raise HTTPException(status_code=404, detail="Даних для звіту не знайдено")
    img_buf = render_table_image(data, show_br, show_sows)
    return StreamingResponse(
        img_buf,
        media_type="image/png",
        headers={"Content-Disposition": f'attachment; filename="report_{farm_id.value}_{location_id}.png"'},
    )


@app.get("/api/feedbacks/my")
def api_my_feedbacks(request: Request, filter_type: str = Query("all")):
    tg_user = require_user_from_request(request)
    rows = get_user_feedbacks(int(tg_user["id"]), filter_type=filter_type)
    return {"items": _serialize_rows(rows)}


@app.get("/api/sync/status")
def api_sync_status():
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT next_since, updated_at FROM sync_state WHERE pipeline_name = 'cloudfarms_main';")
            row = cur.fetchone()
            if not row:
                return {"next_since": None, "updated_at": None}
            upd = row.get("updated_at")
            return {
                "next_since": row.get("next_since"),
                "updated_at": upd.isoformat() if isinstance(upd, datetime) else upd,
            }
    except Exception:
        return {"next_since": None, "updated_at": None}
    finally:
        conn.close()


_FARMS_SUMMARY_CACHE = {"ts": 0.0, "data": None}


@app.get("/api/farms/summary")
def api_farms_summary():
    import time as _time
    now_ts = _time.time()
    if _FARMS_SUMMARY_CACHE["data"] is not None and (now_ts - _FARMS_SUMMARY_CACHE["ts"]) < 120:
        return _FARMS_SUMMARY_CACHE["data"]

    summary = []
    for f_num, f_info in FARMS.items():
        depts = get_farrowing_locations(f_num)
        liveborn = 0
        sows = 0
        piglet_deaths = 0
        sow_deaths = 0
        for d in depts:
            rows, _, _ = calculate_batches_by_location(
                f_num, d["id"], include_babyroom=f_info.get("has_br", False), include_sows=True
            )
            for r in rows:
                liveborn += r.get("liveborn") or 0
                sows += r.get("sows") or 0
                piglet_deaths += r.get("all_piglet_deaths") if r.get("all_piglet_deaths") is not None else (r.get("piglet_deaths") or 0)
                sow_deaths += r.get("sow_deaths") or 0
        per_sow = round(liveborn / sows, 2) if sows > 0 else 0.0
        piglet_pct = round((piglet_deaths / liveborn) * 100, 2) if liveborn > 0 else 0.0
        sow_pct = round((sow_deaths / sows) * 100, 2) if sows > 0 else 0.0
        summary.append({
            "farm_id": f_num,
            "name": f_info["name"],
            "departments_count": len(depts),
            "liveborn": liveborn,
            "sows": sows,
            "per_sow": per_sow,
            "piglet_deaths": piglet_deaths,
            "piglet_death_pct": piglet_pct,
            "sow_deaths": sow_deaths,
            "sow_death_pct": sow_pct,
        })
    result = {"farms": summary}
    _FARMS_SUMMARY_CACHE["ts"] = now_ts
    _FARMS_SUMMARY_CACHE["data"] = result
    return result


@app.get("/api/audit/export/xlsx")
def api_audit_export_xlsx(
    request: Request,
    action: str = Query("ALL"),
    farm_id: str = Query("0"),
    table_name: str = Query("all"),
    period: str = Query("7d"),
    sort: str = Query("newest"),
    search: str = Query(""),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
):
    require_admin_from_request(request)
    xlsx_buf = export_audit_xlsx(
        action=action,
        farm_id=farm_id,
        table_name=table_name,
        period=period,
        sort=sort,
        search=search,
        date_from=date_from,
        date_to=date_to,
    )
    filename = f"audit_report_{action.lower()}_{period}.xlsx"
    return StreamingResponse(
        xlsx_buf,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


class AuditSendFileBody(BaseModel):
    format: str = "csv"
    action: str = "ALL"
    farm_id: str = "0"
    table_name: str = "all"
    period: str = "7d"
    sort: str = "newest"
    search: str = ""
    date_from: Optional[str] = None
    date_to: Optional[str] = None


class ReportSendCsvBody(BaseModel):
    farm_id: int
    location_id: int
    include_babyroom: bool = True
    include_sows: bool = True


@app.post("/api/audit/send-file")
async def api_audit_send_file(request: Request, body: AuditSendFileBody):
    admin_user = require_admin_from_request(request)
    fmt = "xlsx" if body.format.lower() == "xlsx" else "csv"
    if fmt == "xlsx":
        buf = await asyncio.to_thread(
            export_audit_xlsx,
            action=body.action,
            farm_id=body.farm_id,
            table_name=body.table_name,
            period=body.period,
            sort=body.sort,
            search=body.search,
            date_from=body.date_from,
            date_to=body.date_to,
        )
    else:
        buf = await asyncio.to_thread(
            export_audit_csv,
            action=body.action,
            farm_id=body.farm_id,
            table_name=body.table_name,
            period=body.period,
            sort=body.sort,
            search=body.search,
            date_from=body.date_from,
            date_to=body.date_to,
        )
    filename = f"audit_report_{body.action.lower()}_{body.period}.{fmt}"
    await bot.send_document(
        int(admin_user["id"]),
        document=BufferedInputFile(buf.getvalue(), filename=filename),
        caption=f"📊 Звіт аудиту ({body.action}, період: {body.period})",
    )
    return {"status": "ok", "filename": filename}


@app.post("/api/report/send-csv")
async def api_report_send_csv(request: Request, body: ReportSendCsvBody):
    tg_user = require_user_from_request(request)
    data, _, _ = await asyncio.to_thread(
        calculate_batches_by_location,
        body.farm_id,
        body.location_id,
        include_babyroom=body.include_babyroom,
        include_sows=body.include_sows,
    )
    if not data:
        raise HTTPException(status_code=404, detail="Даних для звіту не знайдено")
    text_buf = io.StringIO()
    writer = csv.writer(text_buf)
    writer.writerow(["З", "До", "Днів", "Поросят", "СМ", "На СМ", "Падіж пор.", "% П", "Падіж СМ", "% СМ", "Всього пад.", "% Всього"])
    for r in data:
        writer.writerow([
            r["start_date"], r["end_date"], r["days"], r["liveborn"], r["sows"],
            f"{r['per_sow']:.2f}", r["piglet_deaths"], f"{r['piglet_death_pct']:.2f}",
            r["sow_deaths"], f"{r['sow_death_pct']:.2f}", r["total_all_deaths"], f"{r['total_all_pct']:.2f}",
        ])
    filename = f"report_f{body.farm_id}_d{body.location_id}.csv"
    await bot.send_document(
        int(tg_user["id"]),
        document=BufferedInputFile(text_buf.getvalue().encode("utf-8-sig"), filename=filename),
        caption=f"📥 Звіт по опоросах (Ферма №{body.farm_id})",
    )
    return {"status": "ok", "filename": filename}


class AntifraudReviewBody(BaseModel):
    event_id: int
    status: str
    comment: str = ""


class AntifraudExportBody(BaseModel):
    days: int = 7
    farm_id: str = "0"
    min_risk: int = 0
    date_from: Optional[str] = None
    date_to: Optional[str] = None
    include_cascades: bool = False
    sort: str = "risk_desc"


@app.get("/api/admin/audit/analytics")
def api_admin_audit_analytics(request: Request, days: int = Query(7, ge=1, le=90)):
    require_admin_from_request(request)
    return get_audit_analytics(days=days)


@app.get("/api/admin/antifraud")
def api_admin_antifraud(
    request: Request,
    days: int = Query(7, ge=1, le=365),
    farm_id: str = Query("0"),
    min_risk: int = Query(0, ge=0, le=100),
    actor: str = Query(""),
    review_status: str = Query("all"),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    include_cascades: bool = Query(False),
    sort: str = Query("risk_desc"),
):
    require_admin_from_request(request)
    return compute_antifraud_report(
        days=days,
        farm_id=farm_id,
        min_risk=min_risk,
        actor_filter=actor,
        review_filter=review_status,
        date_from=date_from,
        date_to=date_to,
        include_cascades=include_cascades,
        sort=sort,
    )


@app.post("/api/admin/antifraud/review")
def api_admin_antifraud_review(request: Request, body: AntifraudReviewBody):
    admin_user = require_admin_from_request(request)
    if body.status not in ("pending", "reviewed_ok", "confirmed_fraud"):
        raise HTTPException(status_code=400, detail="Некоректний статус перевірки")
    admin_name = admin_user.get("first_name") or admin_user.get("username") or str(admin_user["id"])
    save_antifraud_review(body.event_id, body.status, body.comment.strip(), int(admin_user["id"]), admin_name)
    return {"status": "ok"}


@app.post("/api/admin/antifraud/send-xlsx")
async def api_admin_antifraud_send_xlsx(request: Request, body: AntifraudExportBody):
    admin_user = require_admin_from_request(request)
    xlsx_buf = await asyncio.to_thread(
        export_antifraud_xlsx,
        days=body.days,
        farm_id=body.farm_id,
        min_risk=body.min_risk,
        date_from=body.date_from,
        date_to=body.date_to,
        include_cascades=body.include_cascades,
        sort=body.sort,
    )
    filename = f"antifraud_report_{body.days}d_f{body.farm_id}.xlsx"
    await bot.send_document(
        int(admin_user["id"]),
        document=BufferedInputFile(xlsx_buf.getvalue(), filename=filename),
        caption=f"🚨 Антифрод-звіт (останні {body.days} дн., мін. ризик: {body.min_risk})",
    )
    return {"status": "ok", "filename": filename}


@app.post("/api/feedbacks")
async def api_create_feedback(request: Request, body: FeedbackCreateBody):
    tg_user = require_user_from_request(request)
    text = (body.text_content or "").strip()
    if not text and not body.photo_base64:
        raise HTTPException(status_code=400, detail="Текст або фото звернення не може бути порожнім")
    fb_type = body.feedback_type if body.feedback_type in ("complaint", "suggestion") else "suggestion"
    user_id = int(tg_user["id"])

    photo_bytes = None
    if body.photo_base64:
        try:
            raw_b64 = body.photo_base64.split(",")[-1]
            photo_bytes = base64.b64decode(raw_b64)
        except Exception:
            raise HTTPException(status_code=400, detail="Некоректний формат фото")

    content_type = "photo" if photo_bytes else "text"
    fb_id = await asyncio.to_thread(save_feedback, user_id, fb_type, content_type, text or "(фото)", None)

    type_label = "⚠️ Скарга" if fb_type == "complaint" else "💡 Пропозиція / Зауваження"
    uname = f"@{tg_user.get('username')}" if tg_user.get("username") else str(user_id)
    notify_text = (
        f"🆕 <b>Нове звернення #{fb_id} (Mini App)</b>\n"
        f"📌 <b>Тип:</b> {type_label}\n"
        f"👤 <b>Від:</b> {html.escape(tg_user.get('first_name') or '')} ({html.escape(uname)})\n\n"
        f"{html.escape(text)}"
    )
    admin_ids = await asyncio.to_thread(get_all_admin_ids)
    for aid in admin_ids:
        try:
            if photo_bytes:
                await bot.send_photo(
                    aid,
                    photo=BufferedInputFile(photo_bytes, filename=f"feedback_{fb_id}.jpg"),
                    caption=notify_text[:1024],
                    parse_mode="HTML",
                )
            else:
                await bot.send_message(aid, notify_text, parse_mode="HTML")
        except Exception:
            pass
    return {"status": "ok", "id": fb_id}


@app.get("/api/feedbacks/my/{fb_id}")
def api_my_feedback_detail(request: Request, fb_id: int):
    tg_user = require_user_from_request(request)
    fb = get_feedback_by_id(fb_id)
    if not fb or int(fb["telegram_id"]) != int(tg_user["id"]):
        raise HTTPException(status_code=404, detail="Звернення не знайдено")
    msgs = get_feedback_messages(fb_id)
    return {"feedback": _serialize_rows([fb])[0], "messages": _serialize_rows(msgs)}


@app.post("/api/feedbacks/my/{fb_id}/messages")
async def api_my_feedback_append(request: Request, fb_id: int, body: TextMessageBody):
    tg_user = require_user_from_request(request)
    user_id = int(tg_user["id"])
    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)
    if not fb or int(fb["telegram_id"]) != user_id:
        raise HTTPException(status_code=404, detail="Звернення не знайдено")
    text = (body.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Повідомлення не може бути порожнім")
    await asyncio.to_thread(add_feedback_message, fb_id, user_id, "user", "text", text)
    admin_ids = await asyncio.to_thread(get_all_admin_ids)
    for aid in admin_ids:
        try:
            await bot.send_message(
                aid,
                f"💬 <b>Нове доповнення до звернення #{fb_id} (Mini App)</b>\n\n{html.escape(text)}",
                parse_mode="HTML",
            )
        except Exception:
            pass
    return {"status": "ok"}


@app.get("/api/admin/metrics")
def api_admin_metrics(request: Request):
    require_admin_from_request(request)
    return get_admin_metrics()


@app.get("/api/admin/users")
def api_admin_users(
    request: Request,
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    search: str = Query(""),
):
    require_admin_from_request(request)
    users, total = get_recent_users(limit=limit, offset=offset, search=search)
    return {"items": _serialize_rows(users), "total": total}


@app.post("/api/admin/users/{target_id}/role")
def api_admin_set_user_role(request: Request, target_id: int, body: RoleUpdateBody):
    admin_user = require_admin_from_request(request)
    if body.role not in ("admin", "viewer"):
        raise HTTPException(status_code=400, detail="Некоректна роль")
    if int(admin_user["id"]) == target_id and body.role != "admin":
        raise HTTPException(status_code=400, detail="Не можна понизити власну роль")
    update_user_role(target_id, body.role)
    return {"status": "ok"}


@app.post("/api/admin/users/{target_id}/farm")
def api_admin_set_user_farm(request: Request, target_id: int, body: FarmAssignBody):
    require_admin_from_request(request)
    if body.farm_id is not None and body.farm_id != 0 and body.farm_id not in FARMS:
        raise HTTPException(status_code=400, detail="Некоректна ферма")
    update_user_farm(target_id, body.farm_id)
    return {"status": "ok"}


@app.get("/api/admin/sync/status")
def api_admin_sync_status(request: Request):
    require_admin_from_request(request)
    sync_info = api_sync_status()
    counts = {}
    conn = get_db()
    try:
        with conn.cursor() as cur:
            for tbl in ("sow", "farrowing", "death", "location"):
                try:
                    cur.execute(f"SELECT COUNT(*) AS c FROM {tbl};")
                    counts[tbl] = int((cur.fetchone() or {}).get("c") or 0)
                except Exception:
                    counts[tbl] = 0
    finally:
        conn.close()

    audit_total = 0
    aconn = get_audit_db()
    if aconn:
        try:
            with aconn.cursor() as cur:
                cur.execute("SELECT COUNT(*) AS c FROM audit_events;")
                audit_total = int((cur.fetchone() or {}).get("c") or 0)
        except Exception:
            pass
        finally:
            aconn.close()

    return {"sync": sync_info, "table_counts": counts, "audit_events_count": audit_total}


@app.post("/api/admin/sync/trigger")
async def api_admin_sync_trigger(request: Request):
    require_admin_from_request(request)
    import sys
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    import sync_service
    await asyncio.to_thread(sync_service.sync_cycle)
    return {"status": "ok", "sync": api_sync_status()}


@app.get("/api/admin/feedbacks")
def api_admin_feedbacks(
    request: Request,
    filter_type: str = Query("all"),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    admin_user = require_admin_from_request(request)
    rows = get_feedbacks(filter_type=filter_type, admin_id=int(admin_user["id"]), limit=limit, offset=offset)
    return {"items": _serialize_rows(rows)}


@app.get("/api/admin/feedbacks/{fb_id}")
def api_admin_feedback_detail(request: Request, fb_id: int):
    require_admin_from_request(request)
    fb = get_feedback_by_id(fb_id)
    if not fb:
        raise HTTPException(status_code=404, detail="Звернення не знайдено")
    msgs = get_feedback_messages(fb_id)
    notes = get_feedback_internal_notes(fb_id)
    return {
        "feedback": _serialize_rows([fb])[0],
        "messages": _serialize_rows(msgs),
        "notes": _serialize_rows(notes),
    }


@app.post("/api/admin/feedbacks/{fb_id}/status")
async def api_admin_feedback_status(request: Request, fb_id: int, body: FeedbackStatusBody):
    admin_user = require_admin_from_request(request)
    if body.status not in ("new", "in_progress", "resolved"):
        raise HTTPException(status_code=400, detail="Некоректний статус")
    await asyncio.to_thread(update_feedback_status, fb_id, body.status, int(admin_user["id"]))
    return {"status": "ok"}


@app.post("/api/admin/feedbacks/{fb_id}/reply")
async def api_admin_feedback_reply(request: Request, fb_id: int, body: TextMessageBody):
    admin_user = require_admin_from_request(request)
    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)
    if not fb:
        raise HTTPException(status_code=404, detail="Звернення не знайдено")
    text = (body.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Відповідь не може бути порожньою")
    await asyncio.to_thread(add_feedback_message, fb_id, int(admin_user["id"]), "admin", "text", text)
    if fb.get("status") == "new":
        await asyncio.to_thread(update_feedback_status, fb_id, "in_progress", int(admin_user["id"]))
    try:
        await bot.send_message(
            int(fb["telegram_id"]),
            f"📩 <b>Відповідь адміністратора на звернення #{fb_id}:</b>\n\n{html.escape(text)}",
            parse_mode="HTML",
        )
    except TelegramForbiddenError:
        await asyncio.to_thread(mark_bot_blocked, int(fb["telegram_id"]))
    except Exception:
        pass
    return {"status": "ok"}


@app.post("/api/admin/feedbacks/{fb_id}/note")
async def api_admin_feedback_note(request: Request, fb_id: int, body: TextMessageBody):
    admin_user = require_admin_from_request(request)
    text = (body.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Нотатка не може бути порожньою")
    await asyncio.to_thread(add_internal_note, fb_id, int(admin_user["id"]), text)
    return {"status": "ok"}


@app.post("/api/admin/broadcast")
async def api_admin_broadcast(request: Request, body: BroadcastBody):
    require_admin_from_request(request)
    text = (body.text or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Текст розсилки не може бути порожнім")
    farm_id = None if body.target == "all" else int(body.target)
    recipients = await asyncio.to_thread(get_broadcast_recipients, farm_id)
    sent = 0
    blocked = 0
    for uid in recipients:
        try:
            await bot.send_message(uid, f"📢 <b>Повідомлення від адміністрації:</b>\n\n{html.escape(text)}", parse_mode="HTML")
            sent += 1
        except TelegramForbiddenError:
            blocked += 1
            await asyncio.to_thread(mark_bot_blocked, uid)
        except Exception:
            pass
    return {"status": "ok", "sent": sent, "blocked": blocked, "total": len(recipients)}

# --- Telegram Bot & FSM ---
bot = Bot(token=BOT_TOKEN)
storage = MemoryStorage()
dp = Dispatcher(storage=storage)

async def setup_bot_commands():
    commands = [
        BotCommand(command="start", description="Головне меню / Вибір ферми"),
        BotCommand(command="report", description="Сформувати новий звіт"),
        BotCommand(command="feedback", description="Подати скаргу / зауваження"),
        BotCommand(command="my_feedbacks", description="Мої звернення та листування"),
        BotCommand(command="admin", description="Панель адміністратора")
    ]
    await bot.set_my_commands(commands, scope=BotCommandScopeDefault())

async def setup_database():
    await asyncio.to_thread(ensure_bot_user_table)

# --- Генератори клавіатур ---
def build_farms_keyboard(is_admin: bool = False):
    builder = InlineKeyboardBuilder()
    for f_num, f_data in FARMS.items():
        builder.button(text=f_data["name"], callback_data=f"farm_{f_num}")
    builder.adjust(1)
    
    if WEBAPP_URL and WEBAPP_URL.startswith("https://"):
        builder.row(types.InlineKeyboardButton(
            text="📱 Відкрити Web Mini App",
            web_app=types.WebAppInfo(url=WEBAPP_URL)
        ))
        
    builder.row(
        types.InlineKeyboardButton(text="📩 Подати звернення", callback_data="user_feedback_start"),
        types.InlineKeyboardButton(text="📁 Мої звернення", callback_data="user_fb_list_all")
    )

    if is_admin:
        builder.row(types.InlineKeyboardButton(
            text="🔐 Панель адміністратора",
            callback_data="admin_home"
        ))
        
    return builder.as_markup()

def build_dept_keyboard(farm_num: int, locations: list):
    builder = InlineKeyboardBuilder()
    for loc in locations:
        btn_text = f"{loc['locationnumber']} ({loc['name']})" if loc['locationnumber'] != loc['name'] else loc['name']
        builder.button(text=btn_text, callback_data=f"loc_{farm_num}_{loc['id']}_1_1")
    builder.adjust(2)
    builder.row(types.InlineKeyboardButton(text="⬅️ До вибору ферми", callback_data="back_farms"))
    return builder.as_markup()

def build_admin_main_keyboard(new_feedbacks: int = 0):
    builder = InlineKeyboardBuilder()
    builder.button(text="🚨 Антифрод-звіт", callback_data="af:7:0")
    builder.button(text="🛡️ Аудит змін (CloudFarms)", callback_data="aa:ALL:0:7d:new:0:0")
    builder.button(text="👥 Список користувачів", callback_data="admin_users_0")
    
    fb_label = f"📥 Скарги та пропозиції ({new_feedbacks} нових)" if new_feedbacks > 0 else "📥 Скарги та пропозиції"
    builder.button(text=fb_label, callback_data="admin_fb_list_all_0")
    builder.button(text="📢 Створити розсилку", callback_data="admin_bc_audience")
    builder.button(text="🔄 Оновити дані", callback_data="admin_refresh")
    builder.button(text="⬅️ До вибору ферми", callback_data="back_farms")
    builder.adjust(1)
    return builder.as_markup()

def build_users_list_keyboard(users: list[dict], offset: int = 0, limit: int = 10):
    builder = InlineKeyboardBuilder()
    for u in users:
        role_mark = "👑" if u["role"] == "admin" else "👤"
        uname = f"@{u['username']}" if u.get("username") else str(u["telegram_id"])
        btn_title = f"{role_mark} {u.get('first_name', '')} ({uname})"
        builder.button(text=btn_title, callback_data=f"admin_view_{u['telegram_id']}_{offset}")

    builder.adjust(1)

    nav_buttons = []
    if offset >= limit:
        nav_buttons.append(types.InlineKeyboardButton(text="⬅️ Попередня", callback_data=f"admin_users_{offset - limit}"))
    if len(users) == limit:
        nav_buttons.append(types.InlineKeyboardButton(text="Наступна ➡️", callback_data=f"admin_users_{offset + limit}"))

    if nav_buttons:
        builder.row(*nav_buttons)
    builder.row(types.InlineKeyboardButton(text="⬅️ До адмін-панелі", callback_data="admin_home"))
    return builder.as_markup()

def build_user_card_keyboard(target_id: int, current_role: str, offset: int):
    builder = InlineKeyboardBuilder()
    if current_role == "admin":
        builder.button(text="🔻 Понизити до Viewer", callback_data=f"admin_setrole_{target_id}_viewer_{offset}")
    else:
        builder.button(text="👑 Призначити Admin", callback_data=f"admin_setrole_{target_id}_admin_{offset}")
    builder.button(text="⬅️ Назад до списку", callback_data=f"admin_users_{offset}")
    builder.adjust(1)
    return builder.as_markup()

def build_audience_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="🌐 Всім користувачам", callback_data="admin_bc_target_all")
    for f_num, f_data in FARMS.items():
        builder.button(text=f"🏢 Тільки {f_data['name']}", callback_data=f"admin_bc_target_{f_num}")
    builder.button(text="❌ Скасувати", callback_data="admin_home")
    builder.adjust(1)
    return builder.as_markup()

def build_broadcast_confirm_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="🚀 Підтвердити та відправити", callback_data="admin_bc_confirm")
    builder.button(text="❌ Скасувати", callback_data="admin_bc_cancel")
    builder.adjust(1)
    return builder.as_markup()

def build_feedback_type_keyboard():
    builder = InlineKeyboardBuilder()
    builder.button(text="⚠️ Скарга", callback_data="fbtype_complaint")
    builder.button(text="💡 Пропозиція / Зауваження", callback_data="fbtype_suggestion")
    builder.button(text="❌ Скасувати", callback_data="back_farms")
    builder.adjust(1)
    return builder.as_markup()

def build_feedback_list_keyboard(feedbacks: list[dict], current_filter: str, offset: int = 0, limit: int = 10):
    builder = InlineKeyboardBuilder()
    
    f_all = "🔵 Всі" if current_filter == "all" else "Всі"
    f_new = "🟢 Нові" if current_filter == "new" else "Нові"
    f_inp = "⏳ В роботі (Всі)" if current_filter == "in_progress" else "В роботі (Всі)"
    f_my = "👤 Мої в роботі" if current_filter == "my_in_progress" else "Мої в роботі"

    builder.row(
        types.InlineKeyboardButton(text=f_all, callback_data="admin_fb_list_all_0"),
        types.InlineKeyboardButton(text=f_new, callback_data="admin_fb_list_new_0")
    )
    builder.row(
        types.InlineKeyboardButton(text=f_inp, callback_data="admin_fb_list_in_progress_0"),
        types.InlineKeyboardButton(text=f_my, callback_data="admin_fb_list_my_in_progress_0")
    )

    for fb in feedbacks:
        type_icon = "⚠️" if fb["feedback_type"] == "complaint" else "💡"
        status_icon = "🆕" if fb["status"] == "new" else ("⏳" if fb["status"] == "in_progress" else "✅")
        author = f"@{fb['username']}" if fb.get("username") else str(fb["telegram_id"])
        date_str = fb["created_at"].strftime("%d.%m %H:%M")
        btn_text = f"{status_icon} {type_icon} #{fb['id']} від {author} ({date_str})"
        builder.button(text=btn_text, callback_data=f"admin_fbview_{fb['id']}_{current_filter}_{offset}")

    builder.adjust(2, 2, 1)

    nav_buttons = []
    if offset >= limit:
        nav_buttons.append(types.InlineKeyboardButton(text="⬅️ Попередня", callback_data=f"admin_fb_list_{current_filter}_{offset - limit}"))
    if len(feedbacks) == limit:
        nav_buttons.append(types.InlineKeyboardButton(text="Наступна ➡️", callback_data=f"admin_fb_list_{current_filter}_{offset + limit}"))

    if nav_buttons:
        builder.row(*nav_buttons)
    builder.row(types.InlineKeyboardButton(text="⬅️ До адмін-панелі", callback_data="admin_home"))
    return builder.as_markup()

def build_feedback_card_keyboard(fb_id: int, current_status: str, back_filter: str, back_offset: int):
    builder = InlineKeyboardBuilder()

    if current_status == "new":
        builder.button(text="⏳ Взяти в роботу", callback_data=f"admin_fbst_{fb_id}_in_progress_{back_filter}_{back_offset}")
        builder.button(text="✅ Позначити вирішеним", callback_data=f"admin_fbst_{fb_id}_resolved_{back_filter}_{back_offset}")
    elif current_status == "in_progress":
        builder.button(text="↩️ Відмовитися від заявки", callback_data=f"admin_fbst_{fb_id}_new_{back_filter}_{back_offset}")
        builder.button(text="✅ Позначити вирішеним", callback_data=f"admin_fbst_{fb_id}_resolved_{back_filter}_{back_offset}")
    elif current_status == "resolved":
        builder.button(text="⏳ Взяти в роботу", callback_data=f"admin_fbst_{fb_id}_in_progress_{back_filter}_{back_offset}")
        builder.button(text="❌ Позначити невирішеним", callback_data=f"admin_fbst_{fb_id}_new_{back_filter}_{back_offset}")

    builder.button(text="✉️ Відповісти автору (діалог)", callback_data=f"admin_fbreply_{fb_id}_{back_filter}_{back_offset}")
    builder.button(text="📝 Додати внутрішню нотатку (тільки адмінам)", callback_data=f"admin_fbnote_{fb_id}_{back_filter}_{back_offset}")
    builder.button(text="⬅️ Назад до списку", callback_data=f"admin_fb_list_{back_filter}_{back_offset}")
    
    builder.adjust(1)
    return builder.as_markup()

def build_user_feedbacks_keyboard(feedbacks: list[dict], current_filter: str = "all"):
    builder = InlineKeyboardBuilder()
    
    f_all = "🔵 Всі" if current_filter == "all" else "Всі"
    f_inp = "⏳ В роботі" if current_filter == "in_progress" else "В роботі"
    f_res = "✅ Виконані" if current_filter == "resolved" else "Виконані"

    builder.row(
        types.InlineKeyboardButton(text=f_all, callback_data="user_fb_list_all"),
        types.InlineKeyboardButton(text=f_inp, callback_data="user_fb_list_in_progress"),
        types.InlineKeyboardButton(text=f_res, callback_data="user_fb_list_resolved")
    )

    for fb in feedbacks:
        type_icon = "⚠️" if fb["feedback_type"] == "complaint" else "💡"
        status_icon = "🆕" if fb["status"] == "new" else ("⏳" if fb["status"] == "in_progress" else "✅")
        date_str = fb["created_at"].strftime("%d.%m.%Y")
        btn_title = f"{status_icon} {type_icon} Звернення #{fb['id']} від {date_str}"
        builder.button(text=btn_title, callback_data=f"user_fb_view_{fb['id']}_{current_filter}")
    builder.adjust(3, 1)
    builder.row(types.InlineKeyboardButton(text="⬅️ На головну", callback_data="back_farms"))
    return builder.as_markup()

def build_user_feedback_detail_keyboard(fb_id: int, back_filter: str = "all"):
    builder = InlineKeyboardBuilder()
    builder.button(text="💬 Доповнити / Відповісти", callback_data=f"user_fb_append_{fb_id}_{back_filter}")
    builder.button(text="⬅️ До списку моїх звернень", callback_data=f"user_fb_list_{back_filter}")
    builder.adjust(1)
    return builder.as_markup()

# --- Стартові та базові хендлери ---
@dp.message(CommandStart())
@dp.message(Command("report"))
async def cmd_start(message: types.Message, state: FSMContext):
    await state.clear()
    start_payload = None
    if message.text:
        parts = message.text.split(maxsplit=1)
        if len(parts) == 2:
            start_payload = parts[1][:255]
    await asyncio.to_thread(
        save_or_update_user,
        message.from_user,
        "start" if message.text and message.text.startswith("/start") else "report",
        start_payload,
    )
    is_admin = await asyncio.to_thread(is_user_admin, message.from_user.id)
    await message.answer(
        "👋 <b>Аналітика опоросів та падежів</b>\n\nОберіть потрібну ферму для формування звіту або скористайтеся меню нижче:",
        reply_markup=build_farms_keyboard(is_admin=is_admin),
        parse_mode="HTML"
    )

# --- Клієнтська частина: подача скарг та зауважень ---
@dp.message(Command("feedback"))
@dp.callback_query(F.data == "user_feedback_start")
async def cmd_feedback_start(event: types.TelegramObject, state: FSMContext):
    await state.clear()
    text = (
        "📩 <b>Форма подачі скарг та зауважень</b>\n\n"
        "Оберіть категорію звернення:"
    )
    if isinstance(event, types.CallbackQuery):
        await event.message.edit_text(text, reply_markup=build_feedback_type_keyboard(), parse_mode="HTML")
        await event.answer()
    else:
        await event.answer(text, reply_markup=build_feedback_type_keyboard(), parse_mode="HTML")

@dp.callback_query(F.data.startswith("fbtype_"))
async def cb_feedback_type(callback: types.CallbackQuery, state: FSMContext):
    fb_type = callback.data.replace("fbtype_", "")
    await state.update_data(feedback_type=fb_type)
    await state.set_state(FeedbackStates.waiting_for_content)

    type_title = "⚠️ Скаргу" if fb_type == "complaint" else "💡 Пропозицію / Зауваження"
    text = (
        f"Ви обрали: <b>{type_title}</b>\n\n"
        "✍️ <b>Опишіть деталі звернення одним повідомленням.</b>\n"
        "Ви можете надіслати текст, фото, відео або документ з описом.\n\n"
        "<i>Для скасування натисніть кнопку нижче або надішліть /cancel</i>"
    )
    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Скасувати", callback_data="back_farms")
    await callback.message.edit_text(text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()

@dp.message(FeedbackStates.waiting_for_content)
async def process_feedback_content(message: types.Message, state: FSMContext):
    data = await state.get_data()
    fb_type = data.get("feedback_type", "complaint")

    content_type = "text"
    text_content = message.text
    file_id = None

    if message.photo:
        content_type = "photo"
        text_content = message.caption
        file_id = message.photo[-1].file_id
    elif message.video:
        content_type = "video"
        text_content = message.caption
        file_id = message.video.file_id
    elif message.document:
        content_type = "document"
        text_content = message.caption
        file_id = message.document.file_id

    if not text_content and not file_id:
        await message.answer("⚠️ Будь ласка, надішліть текст, фото, відео або документ із описом.")
        return

    await asyncio.to_thread(save_or_update_user, message.from_user, "submit_feedback")

    fb_id = await asyncio.to_thread(
        save_feedback,
        message.from_user.id,
        fb_type,
        content_type,
        text_content,
        file_id
    )

    await state.clear()
    is_admin = await asyncio.to_thread(is_user_admin, message.from_user.id)
    
    await message.answer(
        f"✅ <b>Ваше звернення #{fb_id} успішно зареєстровано!</b>\n\n"
        "Адміністратори ознайомляться з ним найближчим часом. Ви завжди можете стежити за статусом або доповнювати його в розділі '📁 Мої звернення'.",
        reply_markup=build_farms_keyboard(is_admin=is_admin),
        parse_mode="HTML"
    )

    admin_ids = await asyncio.to_thread(get_all_admin_ids)
    type_label = "⚠️ СКАРГА" if fb_type == "complaint" else "💡 ЗАУВАЖЕННЯ/ПРОПОЗИЦІЯ"
    author_info = f"@{html.escape(message.from_user.username)}" if message.from_user.username else f"ID: {message.from_user.id}"
    short_content = html.escape(text_content[:200]) if text_content else f"[Без тексту, прикріплено {content_type}]"
    notify_text = (
        f"🔔 <b>Нове звернення #{fb_id}!</b>\n"
        f"• <b>Тип:</b> {type_label}\n"
        f"• <b>Від кого:</b> {html.escape(message.from_user.full_name)} ({author_info})\n"
        f"• <b>Контент:</b> {short_content}"
    )
    for adm_id in admin_ids:
        try:
            await bot.send_message(adm_id, notify_text, parse_mode="HTML")
        except Exception:
            pass

# --- Клієнтська частина: Панель користувача "Мої звернення" з фільтрами ---
@dp.message(Command("my_feedbacks"))
@dp.callback_query(F.data.startswith("user_fb_list"))
async def cb_user_feedbacks_list(event: types.TelegramObject, state: FSMContext):
    await state.clear()
    user_id = event.from_user.id
    
    current_filter = "all"
    if isinstance(event, types.CallbackQuery) and event.data.startswith("user_fb_list_"):
        current_filter = event.data.replace("user_fb_list_", "")
        
    feedbacks = await asyncio.to_thread(get_user_feedbacks, user_id, current_filter)

    filter_titles = {
        "all": "Всі",
        "in_progress": "В роботі",
        "resolved": "Виконані"
    }
    title = filter_titles.get(current_filter, "Всі")
    text = f"📁 <b>Ваші звернення ({title}):</b>\nОберіть звернення для перегляду листування та доповнення:"
    
    if not feedbacks:
        text += "\n\n<i>Звернень у цій категорії немає.</i>"

    keyboard = build_user_feedbacks_keyboard(feedbacks, current_filter)
    
    if isinstance(event, types.CallbackQuery):
        if event.message.photo or event.message.video or event.message.document:
            await event.message.answer(text, reply_markup=keyboard, parse_mode="HTML")
            try:
                await event.message.delete()
            except TelegramBadRequest:
                pass
        else:
            try:
                await event.message.edit_text(text, reply_markup=keyboard, parse_mode="HTML")
            except TelegramBadRequest as e:
                if "message is not modified" not in str(e).lower():
                    await event.message.answer(text, reply_markup=keyboard, parse_mode="HTML")
        await event.answer()
    else:
        await event.answer(text, reply_markup=keyboard, parse_mode="HTML")

@dp.callback_query(F.data.startswith("user_fb_view_"))
async def cb_user_feedback_view(callback: types.CallbackQuery):
    payload = callback.data.replace("user_fb_view_", "")
    parts = payload.split("_")
    fb_id = int(parts[0])
    back_filter = parts[1] if len(parts) > 1 else "all"

    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)

    if not fb or fb["telegram_id"] != callback.from_user.id:
        await callback.answer("Звернення не знайдено або доступ заборонено.", show_alert=True)
        return

    text = render_feedback_card_text(fb, is_admin_view=False)
    keyboard = build_user_feedback_detail_keyboard(fb_id, back_filter)

    # При перегляді звернення надсилаємо збережене медіа (фото або відео)
    if fb["content_type"] == "photo" and fb.get("file_id"):
        await callback.message.answer_photo(photo=fb["file_id"], caption=text, reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    elif fb["content_type"] == "video" and fb.get("file_id"):
        await callback.message.answer_video(video=fb["file_id"], caption=text, reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    elif fb["content_type"] == "document" and fb.get("file_id"):
        await callback.message.answer_document(document=fb["file_id"], caption=text, reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        if callback.message.photo or callback.message.video or callback.message.document:
            await callback.message.answer(text, reply_markup=keyboard, parse_mode="HTML")
            try:
                await callback.message.delete()
            except TelegramBadRequest:
                pass
        else:
            try:
                await callback.message.edit_text(text, reply_markup=keyboard, parse_mode="HTML")
            except TelegramBadRequest as e:
                if "message is not modified" not in str(e).lower():
                    await callback.message.answer(text, reply_markup=keyboard, parse_mode="HTML")
            
    await callback.answer()

@dp.callback_query(F.data.startswith("user_fb_append_"))
async def cb_user_feedback_append(callback: types.CallbackQuery, state: FSMContext):
    payload = callback.data.replace("user_fb_append_", "")
    parts = payload.split("_")
    fb_id = int(parts[0])
    back_filter = parts[1] if len(parts) > 1 else "all"

    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)

    if not fb or fb["telegram_id"] != callback.from_user.id:
        await callback.answer("Помилка доступу.", show_alert=True)
        return

    await state.update_data(append_fb_id=fb_id, back_filter=back_filter)
    await state.set_state(FeedbackStates.waiting_for_user_append)

    text = (
        f"💬 <b>Доповнення до звернення #{fb_id}</b>\n\n"
        "Надішліть наступним повідомленням ваш текст, фото, відео або файл, який буде додано до історії звернення:\n\n"
        "<i>Для скасування натисніть кнопку нижче:</i>"
    )
    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Скасувати", callback_data=f"user_fb_view_{fb_id}_{back_filter}")
    if callback.message.photo or callback.message.video or callback.message.document:
        await callback.message.answer(text, reply_markup=builder.as_markup(), parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        await callback.message.edit_text(text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()

@dp.message(FeedbackStates.waiting_for_user_append)
async def process_user_append_content(message: types.Message, state: FSMContext):
    data = await state.get_data()
    fb_id = data.get("append_fb_id")
    back_filter = data.get("back_filter", "all")

    content_type = "text"
    text_content = message.text
    file_id = None

    if message.photo:
        content_type = "photo"
        text_content = message.caption
        file_id = message.photo[-1].file_id
    elif message.video:
        content_type = "video"
        text_content = message.caption
        file_id = message.video.file_id
    elif message.document:
        content_type = "document"
        text_content = message.caption
        file_id = message.document.file_id

    if not text_content and not file_id:
        await message.answer("⚠️ Будь ласка, надішліть текст, фото, відео або файл.")
        return

    await asyncio.to_thread(
        add_feedback_message,
        fb_id,
        message.from_user.id,
        "user",
        content_type,
        text_content,
        file_id
    )
    await state.clear()

    # Повідомлення користувача з медіа залишається в чаті
    builder = InlineKeyboardBuilder()
    builder.button(text="📁 Переглянути звернення", callback_data=f"user_fb_view_{fb_id}_{back_filter}")
    await message.answer(
        f"✅ Ваше доповнення успішно збережено в історії звернення #{fb_id}!",
        reply_markup=builder.as_markup(),
        parse_mode="HTML"
    )

    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)
    notify_text = (
        f"📬 <b>Нове повідомлення від автора по зверненню #{fb_id}!</b>\n"
        f"• <b>Автор:</b> {html.escape(message.from_user.full_name)}\n"
        f"• <b>Текст:</b> {html.escape(text_content) if text_content else ''}"
    )
    target_admins = [fb["handler_admin_id"]] if fb.get("handler_admin_id") else await asyncio.to_thread(get_all_admin_ids)
    for adm_id in target_admins:
        if adm_id:
            try:
                if content_type == "photo":
                    await bot.send_photo(adm_id, photo=file_id, caption=notify_text, parse_mode="HTML")
                elif content_type == "video":
                    await bot.send_video(adm_id, video=file_id, caption=notify_text, parse_mode="HTML")
                elif content_type == "document":
                    await bot.send_document(adm_id, document=file_id, caption=notify_text, parse_mode="HTML")
                else:
                    await bot.send_message(adm_id, notify_text, parse_mode="HTML")
            except Exception:
                pass

# --- Адмін-панель: Головна та метрики ---
@dp.message(Command("admin"), AdminOnlyFilter())
async def cmd_admin(message: types.Message, state: FSMContext):
    await state.clear()
    await asyncio.to_thread(save_or_update_user, message.from_user, "admin_panel")
    metrics = await asyncio.to_thread(get_admin_metrics)
    new_fb = metrics.get("new_feedbacks", 0)
    text = (
        "🔐 <b>Панель адміністратора</b>\n\n"
        f"👥 <b>Всього користувачів:</b> <code>{metrics.get('total_users', 0)}</code>\n"
        f"👑 <b>Адміністраторів:</b> <code>{metrics.get('admins_count', 0)}</code>\n"
        f"📬 <b>Активних одержувачів:</b> <code>{metrics.get('active_recipients', 0)}</code>\n"
        f"🟢 <b>Активні за 24г:</b> <code>{metrics.get('active_today', 0)}</code>\n"
        f"📊 <b>Згенеровано звітів:</b> <code>{metrics.get('total_reports', 0)}</code>\n"
        f"💬 <b>Всього дій:</b> <code>{metrics.get('total_interactions', 0)}</code>\n\n"
        f"📩 <b>Скарги та пропозиції:</b> <code>{metrics.get('total_feedbacks', 0)}</code> (нових: <code>{new_fb}</code>)"
    )
    await message.answer(text, reply_markup=build_admin_main_keyboard(new_feedbacks=new_fb), parse_mode="HTML")

@dp.message(Command("admin"))
async def cmd_admin_denied(message: types.Message):
    await message.answer("⛔️ У вас немає доступу до панелі адміністратора.")

@dp.callback_query(F.data.in_(["admin_home", "admin_refresh"]), AdminOnlyFilter())
async def cb_admin_home(callback: types.CallbackQuery, state: FSMContext):
    await state.clear()
    await asyncio.to_thread(save_or_update_user, callback.from_user, "admin_panel")
    metrics = await asyncio.to_thread(get_admin_metrics)
    new_fb = metrics.get("new_feedbacks", 0)
    text = (
        "🔐 <b>Панель адміністратора</b>\n\n"
        f"👥 <b>Всього користувачів:</b> <code>{metrics.get('total_users', 0)}</code>\n"
        f"👑 <b>Адміністраторів:</b> <code>{metrics.get('admins_count', 0)}</code>\n"
        f"📬 <b>Активних одержувачів:</b> <code>{metrics.get('active_recipients', 0)}</code>\n"
        f"🟢 <b>Активні за 24г:</b> <code>{metrics.get('active_today', 0)}</code>\n"
        f"📊 <b>Згенеровано звітів:</b> <code>{metrics.get('total_reports', 0)}</code>\n"
        f"💬 <b>Всього дій:</b> <code>{metrics.get('total_interactions', 0)}</code>\n\n"
        f"📩 <b>Скарги та пропозиції:</b> <code>{metrics.get('total_feedbacks', 0)}</code> (нових: <code>{new_fb}</code>)"
    )
    markup = build_admin_main_keyboard(new_feedbacks=new_fb)
    if callback.message.photo or callback.message.video or callback.message.document:
        await callback.message.answer(text, reply_markup=markup, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        try:
            await callback.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest as e:
            if "message is not modified" not in str(e).lower():
                await callback.message.answer(text, reply_markup=markup, parse_mode="HTML")
    await callback.answer()

# --- Адмін-панель: Аудит змін CloudFarms (видалені та оновлені записи) ---
def _parse_audit_cb(data: str) -> tuple[str, int, str, str, int, int]:
    parts = data.split(":")
    action = parts[1] if len(parts) > 1 else "ALL"
    farm = int(parts[2]) if len(parts) > 2 else 0
    period = parts[3] if len(parts) > 3 else "7d"
    sort = parts[4] if len(parts) > 4 else "new"
    table_idx = int(parts[5]) if len(parts) > 5 else 0
    page = int(parts[6]) if len(parts) > 6 else 0
    return action, farm, period, sort, table_idx, page


def _build_audit_keyboard(action: str, farm: int, period: str, sort: str, table_idx: int, page: int, total: int, tables: list[str], page_size: int = 5):
    builder = InlineKeyboardBuilder()

    # 1. Фільтр дії
    for code, label in [("ALL", "Всі"), ("UPD", "✏️ Оновлені"), ("DEL", "🗑️ Видалені")]:
        mark = "✅ " if action == code else ""
        builder.button(text=f"{mark}{label}", callback_data=f"aa:{code}:{farm}:{period}:{sort}:{table_idx}:0")

    # 2. Фільтр ферми
    for f_code, f_lbl in [(0, "Всі ферми"), (1, "Ф1"), (7, "Ф7"), (14, "Ф14")]:
        mark = "✅ " if farm == f_code else ""
        builder.button(text=f"{mark}{f_lbl}", callback_data=f"aa:{action}:{f_code}:{period}:{sort}:{table_idx}:0")

    # 3. Період
    for p_code, p_lbl in [("1d", "24г"), ("7d", "7д"), ("30d", "30д"), ("all", "Весь час")]:
        mark = "✅ " if period == p_code else ""
        builder.button(text=f"{mark}{p_lbl}", callback_data=f"aa:{action}:{farm}:{p_code}:{sort}:{table_idx}:0")

    # 4. Сортування
    for s_code, s_lbl in [("new", "⬇️ Нові"), ("old", "⬆️ Старі"), ("tbl", "📑 Таблиця"), ("act", "🏷️ Дія")]:
        mark = "✅ " if sort == s_code else ""
        builder.button(text=f"{mark}{s_lbl}", callback_data=f"aa:{action}:{farm}:{period}:{s_code}:{table_idx}:0")

    # 5. Таблиця (перемикання по колу або скидання) та Експорт CSV
    current_tbl = tables[table_idx - 1] if (0 < table_idx <= len(tables)) else "Усі таблиці"
    next_tbl_idx = (table_idx + 1) % (len(tables) + 1) if tables else 0
    builder.button(text=f"🗂️ {current_tbl}", callback_data=f"aa:{action}:{farm}:{period}:{sort}:{next_tbl_idx}:0")
    builder.button(text="📥 Експорт CSV", callback_data=f"aa_csv:{action}:{farm}:{period}:{sort}:{table_idx}")

    # 6. Пагінація
    total_pages = max(1, (total + page_size - 1) // page_size)
    nav = []
    if page > 0:
        nav.append(types.InlineKeyboardButton(text="⬅️ Назад", callback_data=f"aa:{action}:{farm}:{period}:{sort}:{table_idx}:{page - 1}"))
    nav.append(types.InlineKeyboardButton(text=f"📄 {page + 1}/{total_pages}", callback_data=f"aa:{action}:{farm}:{period}:{sort}:{table_idx}:{page}"))
    if (page + 1) * page_size < total:
        nav.append(types.InlineKeyboardButton(text="Далі ➡️", callback_data=f"aa:{action}:{farm}:{period}:{sort}:{table_idx}:{page + 1}"))

    builder.adjust(3, 4, 4, 4, 2)
    builder.row(*nav)
    builder.row(types.InlineKeyboardButton(text="⬅️ До адмін-панелі", callback_data="admin_home"))
    return builder.as_markup()


def _format_audit_message(items: list[dict], total: int, summary: dict, action: str, farm: int, period: str, sort: str, table_name: str | None, page: int, page_size: int = 5) -> str:
    if not AUDIT_DATABASE_URL:
        return "⚠️ <b>БД аудиту не підключена.</b>\nДодайте змінну <code>AUDIT_DATABASE_URL</code> у налаштування середовища."

    act_map = {"ALL": "Усі (оновлені + видалені)", "UPD": "Лише оновлені", "DEL": "Лише видалені"}
    farm_map = {0: "Усі ферми", 1: "Ферма №1", 7: "Ферма №7", 14: "Ферма №14"}
    header = (
        "🛡️ <b>Аудит змін CloudFarms</b>\n"
        f"• <b>Фільтр:</b> {act_map.get(action, action)} | {farm_map.get(farm, farm)} | <code>{table_name or 'Усі таблиці'}</code>\n"
        f"• <b>Знайдено:</b> <code>{summary.get('total', 0)}</code> "
        f"(✏️ <code>{summary.get('updated', 0)}</code> | 🗑️ <code>{summary.get('deleted', 0)}</code>)\n\n"
    )
    if not items:
        return header + "За обраними фільтрами записів не знайдено."

    blocks = []
    for idx, item in enumerate(items, start=page * page_size + 1):
        badge = "🗑️ <b>ВИДАЛЕНО</b>" if item["audit_action"] == "DELETED" else "✏️ <b>ОНОВЛЕНО</b>"
        pk_str = ", ".join(f"{k}={v}" for k, v in (item.get("record_pk") or {}).items())
        actor = html.escape(str(item.get("audit_changed_by") or "Невідомо"))
        dt_str = str(item.get("audit_changed_at") or "")[:19].replace("T", " ")
        lines = [
            f"<b>{idx}.</b> {badge} | <code>{html.escape(item['table_name'])}</code> ({html.escape(pk_str)})",
            f"   🏢 {html.escape(item.get('farm_label', ''))} | 👤 {actor} | 🕒 <code>{dt_str}</code>",
        ]
        if item["audit_action"] == "UPDATED" and item.get("audit_changed_fields"):
            diffs = []
            for col, ch in list(item["audit_changed_fields"].items())[:5]:
                old_v = html.escape(str(ch.get("old")))
                new_v = html.escape(str(ch.get("new")))
                diffs.append(f"<code>{html.escape(col)}</code>: {old_v} → {new_v}")
            more = len(item["audit_changed_fields"]) - 5
            if more > 0:
                diffs.append(f"<i>(+ ще {more} полів)</i>")
            lines.append("   🔄 " + "; ".join(diffs))
        elif item["audit_action"] == "DELETED" and item.get("record_snapshot"):
            snap = item["record_snapshot"]
            preview_keys = [k for k in snap.keys() if k not in ("id", "farm_id") and snap[k] is not None][:4]
            if preview_keys:
                preview = ", ".join(f"{k}={html.escape(str(snap[k]))}" for k in preview_keys)
                lines.append(f"   📄 {preview}")
        blocks.append("\n".join(lines))

    return header + "\n\n".join(blocks)


@dp.callback_query(F.data.startswith("aa:"), AdminOnlyFilter())
async def cb_admin_audit(callback: types.CallbackQuery):
    action, farm, period, sort, table_idx, page = _parse_audit_cb(callback.data)
    tables = await asyncio.to_thread(get_audit_tables)
    selected_table = tables[table_idx - 1] if (0 < table_idx <= len(tables)) else None

    items, total, summary = await asyncio.to_thread(
        query_audit_events,
        action=action,
        farm_id=farm,
        table_name=selected_table,
        period=period,
        sort=sort,
        limit=5,
        offset=page * 5,
    )
    text = _format_audit_message(items, total, summary, action, farm, period, sort, selected_table, page, page_size=5)
    markup = _build_audit_keyboard(action, farm, period, sort, table_idx, page, total, tables, page_size=5)

    try:
        await callback.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
    except TelegramBadRequest as e:
        if "message is not modified" not in str(e).lower():
            await callback.message.answer(text, reply_markup=markup, parse_mode="HTML")
    await callback.answer()


@dp.callback_query(F.data.startswith("aa_csv:"), AdminOnlyFilter())
async def cb_admin_audit_csv(callback: types.CallbackQuery):
    action, farm, period, sort, table_idx, _ = _parse_audit_cb(callback.data)
    tables = await asyncio.to_thread(get_audit_tables)
    selected_table = tables[table_idx - 1] if (0 < table_idx <= len(tables)) else None

    csv_buf = await asyncio.to_thread(
        export_audit_csv,
        action=action,
        farm_id=farm,
        table_name=selected_table,
        period=period,
        sort=sort,
    )
    filename = f"audit_{action.lower()}_f{farm}_{period}.csv"
    await callback.message.answer_document(
        document=BufferedInputFile(csv_buf.getvalue(), filename=filename),
        caption=f"📥 Звіт аудиту ({action}, ферма: {farm or 'всі'}, період: {period})",
    )
    await callback.answer("Файл сформовано!")


@dp.callback_query(F.data.startswith("af:"), AdminOnlyFilter())
async def cb_admin_antifraud(callback: types.CallbackQuery):
    parts = callback.data.split(":")
    days = int(parts[1]) if len(parts) > 1 else 7
    farm = int(parts[2]) if len(parts) > 2 else 0

    report = await asyncio.to_thread(compute_antifraud_report, days=days, farm_id=farm, min_risk=20)
    s = report["summary"]
    actors = report["actor_risks"][:5]
    events = report["flagged_events"][:5]

    farm_lbl = "Усі ферми" if farm == 0 else f"Ферма №{farm}"
    lines = [
        f"🚨 <b>Антифрод-звіт ({days} дн. | {farm_lbl})</b>\n",
        f"• <b>Підозрілих подій:</b> <code>{s['flagged_count']}</code> (🔴 крит.: <code>{s['critical_count']}</code>, 🟠 вис.: <code>{s['high_count']}</code>)",
        f"• <b>Видалень крит. таблиць:</b> <code>{s['critical_deletes']}</code>",
        f"• <b>Змін заднім числом:</b> <code>{s['retroactive_edits']}</code> | <b>Нічних:</b> <code>{s['night_ops']}</code>",
        f"• <b>Неперевірених:</b> <code>{s['unreviewed_count']}</code>\n",
    ]
    if actors:
        lines.append("<b>👤 Топ ризику по користувачах:</b>")
        for a in actors:
            lines.append(f"• {html.escape(a['actor'])}: макс. <b>{a['max_risk']}</b>/100 (подій: {a['flagged_count']}, видалень: {a['deletes_count']})")
        lines.append("")
    if events:
        lines.append("<b>⚠️ Найкритичніші інциденти:</b>")
        for ev in events:
            icon = "🔴" if ev["risk_level"] == "critical" else "🟠"
            lines.append(
                f"{icon} <b>[{ev['risk_score']}]</b> <code>{html.escape(ev['table_name'])}</code> "
                f"({html.escape(ev['audit_changed_by'])}) — {html.escape(', '.join(ev['reasons'][:2]))}"
            )
    else:
        lines.append("✅ Підозрілих інцидентів за цей період не знайдено.")

    builder = InlineKeyboardBuilder()
    for d in (1, 7, 30):
        mark = "✅ " if days == d else ""
        builder.button(text=f"{mark}{d}д", callback_data=f"af:{d}:{farm}")
    for f_code, f_name in [(0, "Всі"), (1, "Ф1"), (7, "Ф7"), (14, "Ф14")]:
        mark = "✅ " if farm == f_code else ""
        builder.button(text=f"{mark}{f_name}", callback_data=f"af:{days}:{f_code}")
    builder.button(text="📊 Експорт Excel (.xlsx)", callback_data=f"af_xlsx:{days}:{farm}")
    builder.button(text="⬅️ До адмін-панелі", callback_data="admin_home")
    builder.adjust(3, 4, 1, 1)

    text = "\n".join(lines)
    try:
        await callback.message.edit_text(text, reply_markup=builder.as_markup(), parse_mode="HTML")
    except TelegramBadRequest as e:
        if "message is not modified" not in str(e).lower():
            await callback.message.answer(text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()


@dp.callback_query(F.data.startswith("af_xlsx:"), AdminOnlyFilter())
async def cb_admin_antifraud_xlsx(callback: types.CallbackQuery):
    parts = callback.data.split(":")
    days = int(parts[1]) if len(parts) > 1 else 7
    farm = int(parts[2]) if len(parts) > 2 else 0
    xlsx_buf = await asyncio.to_thread(export_antifraud_xlsx, days=days, farm_id=farm, min_risk=0)
    filename = f"antifraud_{days}d_f{farm}.xlsx"
    await callback.message.answer_document(
        document=BufferedInputFile(xlsx_buf.getvalue(), filename=filename),
        caption=f"🚨 Антифрод-звіт у Excel ({days} дн.)",
    )
    await callback.answer("Excel-звіт сформовано!")


# --- Адмін-панель: Перегляд скарг і зауважень ---
@dp.callback_query(F.data.startswith("admin_fb_list_"), AdminOnlyFilter())
async def cb_admin_fb_list(callback: types.CallbackQuery):
    payload = callback.data[len("admin_fb_list_"):]
    parts = payload.split("_")
    offset = int(parts[-1])
    filter_type = "_".join(parts[:-1])
    limit = 10

    admin_id = callback.from_user.id
    feedbacks = await asyncio.to_thread(get_feedbacks, filter_type, admin_id, limit, offset)

    if not feedbacks and offset > 0:
        await callback.answer("Більше записів немає.", show_alert=True)
        return

    filter_titles = {
        "all": "Усі",
        "new": "Тільки нові",
        "in_progress": "В роботі (Всі)",
        "my_in_progress": "Мої в роботі"
    }
    title = filter_titles.get(filter_type, "Усі")
    text = f"📥 <b>Список звернень</b> ({title}):"
    if not feedbacks:
        text += "\n\n<i>Звернень у цій категорії немає.</i>"

    markup = build_feedback_list_keyboard(feedbacks, filter_type, offset, limit)

    if callback.message.photo or callback.message.video or callback.message.document:
        await callback.message.answer(text, reply_markup=markup, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        try:
            await callback.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest as e:
            if "message is not modified" not in str(e).lower():
                await callback.message.answer(text, reply_markup=markup, parse_mode="HTML")

    await callback.answer()

@dp.callback_query(F.data.startswith("admin_fbview_"), AdminOnlyFilter())
async def cb_admin_fb_view(callback: types.CallbackQuery):
    payload = callback.data[len("admin_fbview_"):]
    parts = payload.split("_")
    fb_id = int(parts[0])
    back_offset = int(parts[-1])
    back_filter = "_".join(parts[1:-1])

    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)
    if not fb:
        await callback.answer("Звернення не знайдено.", show_alert=True)
        return

    text = render_feedback_card_text(fb, is_admin_view=True)
    keyboard = build_feedback_card_keyboard(fb_id, fb["status"], back_filter, back_offset)

    if fb["content_type"] == "photo" and fb.get("file_id"):
        await callback.message.answer_photo(photo=fb["file_id"], caption=text, reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    elif fb["content_type"] == "video" and fb.get("file_id"):
        await callback.message.answer_video(video=fb["file_id"], caption=text, reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    elif fb["content_type"] == "document" and fb.get("file_id"):
        await callback.message.answer_document(document=fb["file_id"], caption=text, reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        if callback.message.photo or callback.message.video or callback.message.document:
            await callback.message.answer(text, reply_markup=keyboard, parse_mode="HTML")
            try:
                await callback.message.delete()
            except TelegramBadRequest:
                pass
        else:
            try:
                await callback.message.edit_text(text, reply_markup=keyboard, parse_mode="HTML")
            except TelegramBadRequest as e:
                if "message is not modified" not in str(e).lower():
                    await callback.message.answer(text, reply_markup=keyboard, parse_mode="HTML")

    await callback.answer()

@dp.callback_query(F.data.startswith("admin_fbst_"), AdminOnlyFilter())
async def cb_admin_fb_status(callback: types.CallbackQuery):
    payload = callback.data[len("admin_fbst_"):]
    parts = payload.split("_")
    
    fb_id = int(parts[0])
    back_offset = int(parts[-1])
    back_filter = parts[-2]
    new_status = "_".join(parts[1:-2])
    admin_id = callback.from_user.id

    await asyncio.to_thread(save_or_update_user, callback.from_user, "change_feedback_status")
    await asyncio.to_thread(update_feedback_status, fb_id, new_status, admin_id)
    
    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)
    text = render_feedback_card_text(fb, is_admin_view=True)
    keyboard = build_feedback_card_keyboard(fb_id, fb["status"], back_filter, back_offset)

    status_labels = {
        "new": "повернуто до статусу 'Нове'",
        "in_progress": "взято в роботу",
        "resolved": "позначено вирішеним"
    }
    await callback.answer(f"Звернення #{fb_id} {status_labels.get(new_status, 'оновлено')}!")

    if callback.message.photo or callback.message.video or callback.message.document:
        try:
            await callback.message.edit_caption(caption=text, reply_markup=keyboard, parse_mode="HTML")
        except TelegramBadRequest as e:
            if "message is not modified" not in str(e).lower():
                await callback.message.answer(text, reply_markup=keyboard, parse_mode="HTML")
    else:
        try:
            await callback.message.edit_text(text, reply_markup=keyboard, parse_mode="HTML")
        except TelegramBadRequest as e:
            if "message is not modified" not in str(e).lower():
                await callback.message.answer(text, reply_markup=keyboard, parse_mode="HTML")

# --- Внутрішні нотатки адмінів ---
@dp.callback_query(F.data.startswith("admin_fbnote_"), AdminOnlyFilter())
async def cb_admin_fb_note_prompt(callback: types.CallbackQuery, state: FSMContext):
    payload = callback.data[len("admin_fbnote_"):]
    parts = payload.split("_")
    fb_id = int(parts[0])
    back_offset = int(parts[-1])
    back_filter = "_".join(parts[1:-1])

    await state.update_data(
        note_fb_id=fb_id,
        back_filter=back_filter,
        back_offset=back_offset
    )
    await state.set_state(FeedbackStates.waiting_for_internal_note)

    prompt = (
        f"📝 <b>Додавання внутрішньої нотатки до звернення #{fb_id}</b>\n\n"
        "Ця нотатка буде видима <b>лише іншим адміністраторам</b> у панелі. Автор звернення її ніколи не побачить.\n\n"
        "Введіть текст нотатки наступним повідомленням:"
    )
    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Скасувати", callback_data=f"admin_fbview_{fb_id}_{back_filter}_{back_offset}")

    if callback.message.photo or callback.message.video or callback.message.document:
        await callback.message.answer(prompt, reply_markup=builder.as_markup(), parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        await callback.message.edit_text(prompt, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()

@dp.message(FeedbackStates.waiting_for_internal_note, AdminOnlyFilter())
async def process_admin_note_save(message: types.Message, state: FSMContext):
    data = await state.get_data()
    fb_id = data.get("note_fb_id")
    back_filter = data.get("back_filter", "all")
    back_offset = data.get("back_offset", 0)

    if not message.text:
        await message.answer("⚠️ Нотатка має бути текстовою. Спробуйте ще раз або скасуйте.")
        return

    await asyncio.to_thread(save_or_update_user, message.from_user, "add_internal_note")
    await asyncio.to_thread(add_internal_note, fb_id, message.from_user.id, message.text)
    await state.clear()

    builder = InlineKeyboardBuilder()
    builder.button(text="⬅️ Назад до звернення", callback_data=f"admin_fbview_{fb_id}_{back_filter}_{back_offset}")
    await message.answer(f"🔒 Внутрішню нотатку до звернення #{fb_id} успішно додано!", reply_markup=builder.as_markup(), parse_mode="HTML")

# --- Діалог / Відповідь автору ---
@dp.callback_query(F.data.startswith("admin_fbreply_"), AdminOnlyFilter())
async def cb_admin_fb_reply_prompt(callback: types.CallbackQuery, state: FSMContext):
    payload = callback.data[len("admin_fbreply_"):]
    parts = payload.split("_")
    fb_id = int(parts[0])
    back_offset = int(parts[-1])
    back_filter = "_".join(parts[1:-1])
    
    fb = await asyncio.to_thread(get_feedback_by_id, fb_id)
    if not fb:
        await callback.answer("Звернення не знайдено.", show_alert=True)
        return

    await state.update_data(
        reply_fb_id=fb_id,
        reply_target_id=fb["telegram_id"],
        back_filter=back_filter,
        back_offset=back_offset
    )
    await state.set_state(FeedbackStates.waiting_for_admin_reply)

    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Скасувати відповідь", callback_data=f"admin_fbview_{fb_id}_{back_filter}_{back_offset}")

    first_n = html.escape(fb.get('first_name') or '')
    prompt_text = (
        f"✉️ <b>Відповідь автору звернення #{fb_id}</b>\n"
        f"Одержувач: {first_n} (<code>{fb['telegram_id']}</code>)\n\n"
        "<i>Увага: відправка відповіді НЕ змінює статус звернення на 'Вирішено'. Заявка залишається активною для подальшої роботи.</i>\n\n"
        "Надішліть текст, фото, відео або документ відповіді:"
    )
    if callback.message.photo or callback.message.video or callback.message.document:
        await callback.message.answer(prompt_text, reply_markup=builder.as_markup(), parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
    else:
        await callback.message.edit_text(prompt_text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()

@dp.message(FeedbackStates.waiting_for_admin_reply, AdminOnlyFilter())
async def process_admin_reply_send(message: types.Message, state: FSMContext):
    data = await state.get_data()
    fb_id = data.get("reply_fb_id")
    target_user_id = data.get("reply_target_id")
    back_filter = data.get("back_filter", "all")
    back_offset = data.get("back_offset", 0)

    content_type = "text"
    text_content = message.text
    file_id = None

    if message.photo:
        content_type = "photo"
        text_content = message.caption
        file_id = message.photo[-1].file_id
    elif message.video:
        content_type = "video"
        text_content = message.caption
        file_id = message.video.file_id
    elif message.document:
        content_type = "document"
        text_content = message.caption
        file_id = message.document.file_id

    try:
        user_header = f"📩 <b>Відповідь адміністрації по вашому зверненню #{fb_id}:</b>\n\n"
        user_builder = InlineKeyboardBuilder()
        user_builder.button(text="💬 Відповісти / Доповнити", callback_data=f"user_fb_append_{fb_id}_all")
        user_builder.button(text="📁 Переглянути всю історію", callback_data=f"user_fb_view_{fb_id}_all")
        user_builder.adjust(1)

        if content_type == "photo":
            caption_text = user_header + (html.escape(text_content) if text_content else "")
            await bot.send_photo(target_user_id, photo=file_id, caption=caption_text, reply_markup=user_builder.as_markup(), parse_mode="HTML")
        elif content_type == "video":
            caption_text = user_header + (html.escape(text_content) if text_content else "")
            await bot.send_video(target_user_id, video=file_id, caption=caption_text, reply_markup=user_builder.as_markup(), parse_mode="HTML")
        elif content_type == "document":
            caption_text = user_header + (html.escape(text_content) if text_content else "")
            await bot.send_document(target_user_id, document=file_id, caption=caption_text, reply_markup=user_builder.as_markup(), parse_mode="HTML")
        else:
            await bot.send_message(target_user_id, user_header + html.escape(message.text), reply_markup=user_builder.as_markup(), parse_mode="HTML")

        await asyncio.to_thread(save_or_update_user, message.from_user, "reply_feedback")
        await asyncio.to_thread(
            add_feedback_message,
            fb_id,
            message.from_user.id,
            "admin",
            content_type,
            text_content,
            file_id
        )
        await state.clear()

        builder = InlineKeyboardBuilder()
        builder.button(text="⬅️ До картки звернення", callback_data=f"admin_fbview_{fb_id}_{back_filter}_{back_offset}")
        await message.answer(
            f"✅ Відповідь надіслано автору та зафіксовано в історії звернення #{fb_id}!",
            reply_markup=builder.as_markup(),
            parse_mode="HTML"
        )
    except Exception as e:
        logging.error("Не вдалося відправити відповідь користувачу %s: %s", target_user_id, e)
        await message.answer(f"⚠️ Не вдалося доставити відповідь: {e}")

# --- Адмін-панель: Користувачі ---
@dp.callback_query(F.data.startswith("admin_users_"), AdminOnlyFilter())
async def cb_admin_users(callback: types.CallbackQuery):
    offset = int(callback.data.split("_")[2])
    limit = 10
    users = await asyncio.to_thread(get_recent_users, limit, offset)

    if not users:
        await callback.answer("Користувачів більше немає.", show_alert=True)
        return

    text = f"👥 <b>Список користувачів</b> (показано {offset + 1}–{offset + len(users)}):"
    await callback.message.edit_text(text, reply_markup=build_users_list_keyboard(users, offset, limit), parse_mode="HTML")
    await callback.answer()

@dp.callback_query(F.data.startswith("admin_view_"), AdminOnlyFilter())
async def cb_admin_user_card(callback: types.CallbackQuery):
    _, _, target_id_str, offset_str = callback.data.split("_")
    target_id = int(target_id_str)
    offset = int(offset_str)

    user = await asyncio.to_thread(get_user_by_id, target_id)
    if not user:
        await callback.answer("Користувача не знайдено.", show_alert=True)
        return

    last_seen = user["last_seen_at"].strftime("%d.%m.%Y %H:%M") if user.get("last_seen_at") else "-"
    blocked_status = "⚠️ Заблокував бота" if user.get("is_bot_blocked") else "✅ Активний"
    
    first_n = html.escape(user['first_name'] or '')
    last_n = html.escape(user.get('last_name') or '')
    uname = f"@{html.escape(user['username'])}" if user.get("username") else "-"
    last_act = html.escape(user['last_action'] or '-')

    text = (
        f"👤 <b>Профіль користувача:</b>\n\n"
        f"• <b>Telegram ID:</b> <code>{user['telegram_id']}</code>\n"
        f"• <b>Нікнейм:</b> {uname}\n"
        f"• <b>Ім'я:</b> {first_n} {last_n}\n"
        f"• <b>Роль:</b> <code>{user['role']}</code>\n"
        f"• <b>Статус:</b> {blocked_status}\n"
        f"• <b>Остання дія:</b> <code>{last_act}</code>\n"
        f"• <b>Остання активність:</b> {last_seen}\n"
        f"• <b>Згенеровано звітів:</b> <code>{user['reports_generated_count']}</code>\n"
        f"• <b>Всього взаємодій:</b> <code>{user['interactions_count']}</code>"
    )
    await callback.message.edit_text(text, reply_markup=build_user_card_keyboard(target_id, user["role"], offset), parse_mode="HTML")
    await callback.answer()

@dp.callback_query(F.data.startswith("admin_setrole_"), AdminOnlyFilter())
async def cb_admin_set_role(callback: types.CallbackQuery):
    _, _, target_id_str, new_role, offset_str = callback.data.split("_")
    target_id = int(target_id_str)
    offset = int(offset_str)

    if target_id == callback.from_user.id and new_role != "admin":
        await callback.answer("⚠️ Ви не можете понизити власну роль!", show_alert=True)
        return

    await asyncio.to_thread(update_user_role, target_id, new_role)
    await callback.answer(f"Роль змінено на {new_role}!", show_alert=True)

    user = await asyncio.to_thread(get_user_by_id, target_id)
    last_seen = user["last_seen_at"].strftime("%d.%m.%Y %H:%M") if user.get("last_seen_at") else "-"
    blocked_status = "⚠️ Заблокував бота" if user.get("is_bot_blocked") else "✅ Активний"
    
    first_n = html.escape(user['first_name'] or '')
    last_n = html.escape(user.get('last_name') or '')
    uname = f"@{html.escape(user['username'])}" if user.get("username") else "-"
    last_act = html.escape(user['last_action'] or '-')

    text = (
        f"👤 <b>Профіль користувача:</b>\n\n"
        f"• <b>Telegram ID:</b> <code>{user['telegram_id']}</code>\n"
        f"• <b>Нікнейм:</b> {uname}\n"
        f"• <b>Ім'я:</b> {first_n} {last_n}\n"
        f"• <b>Роль:</b> <code>{user['role']}</code>\n"
        f"• <b>Статус:</b> {blocked_status}\n"
        f"• <b>Остання дія:</b> <code>{last_act}</code>\n"
        f"• <b>Остання активність:</b> {last_seen}\n"
        f"• <b>Згенеровано звітів:</b> <code>{user['reports_generated_count']}</code>\n"
        f"• <b>Всього взаємодій:</b> <code>{user['interactions_count']}</code>"
    )
    await callback.message.edit_text(text, reply_markup=build_user_card_keyboard(target_id, user["role"], offset), parse_mode="HTML")

# --- Розсилка повідомлень ---
@dp.callback_query(F.data == "admin_bc_audience", AdminOnlyFilter())
async def cb_admin_bc_audience(callback: types.CallbackQuery):
    text = "📢 <b>Створення розсилки</b>\n\nОберіть аудиторію для відправки повідомлення:"
    await callback.message.edit_text(text, reply_markup=build_audience_keyboard(), parse_mode="HTML")
    await callback.answer()

@dp.callback_query(F.data.startswith("admin_bc_target_"), AdminOnlyFilter())
async def cb_admin_bc_target(callback: types.CallbackQuery, state: FSMContext):
    target_str = callback.data.replace("admin_bc_target_", "")
    target_farm_id = None if target_str == "all" else int(target_str)
    
    recipients = await asyncio.to_thread(get_broadcast_recipients, target_farm_id)
    count = len(recipients)
    
    if count == 0:
        await callback.answer("⚠️ Для цієї категорії немає активних отримувачів.", show_alert=True)
        return
        
    await state.update_data(target_farm_id=target_farm_id, recipients_count=count)
    await state.set_state(BroadcastStates.waiting_for_message)
    
    target_name = FARMS[target_farm_id]["name"] if target_farm_id else "Всі зареєстровані користувачі"
    text = (
        f"📢 <b>Розсилка для:</b> {target_name}\n"
        f"👥 <b>Одержувачів:</b> <code>{count}</code>\n\n"
        "✍️ <b>Надішліть наступним повідомленням те, що хочете розіслати.</b>\n"
        "Підтримуються: звичайний текст, фотографії, відео, файли з підписами.\n\n"
        "<i>Для скасування надішліть /cancel</i>"
    )
    builder = InlineKeyboardBuilder()
    builder.button(text="❌ Скасувати розсилку", callback_data="admin_bc_cancel")
    await callback.message.edit_text(text, reply_markup=builder.as_markup(), parse_mode="HTML")
    await callback.answer()

@dp.callback_query(F.data == "admin_bc_cancel", AdminOnlyFilter())
@dp.message(Command("cancel"), AdminOnlyFilter())
async def cb_admin_bc_cancel(event: types.TelegramObject, state: FSMContext):
    await state.clear()
    text = "❌ Дію скасовано. Ви повернулися до адмін-панелі."
    if isinstance(event, types.CallbackQuery):
        await event.message.edit_text(text, reply_markup=build_admin_main_keyboard())
        await event.answer()
    else:
        await event.answer(text, reply_markup=build_admin_main_keyboard())

@dp.message(BroadcastStates.waiting_for_message, AdminOnlyFilter())
async def process_broadcast_content(message: types.Message, state: FSMContext):
    data = await state.get_data()
    target_farm_id = data.get("target_farm_id")
    recipients_count = data.get("recipients_count", 0)

    await state.update_data(
        from_chat_id=message.chat.id,
        message_id=message.message_id
    )

    await message.answer("👁 <b>Попередній перегляд вашого оголошення:</b>", parse_mode="HTML")
    await message.copy_to(chat_id=message.chat.id)

    target_name = FARMS[target_farm_id]["name"] if target_farm_id else "Всі користувачі"
    confirm_text = (
        f"⚠️ <b>Підтвердження відправки</b>\n\n"
        f"• <b>Аудиторія:</b> {target_name}\n"
        f"• <b>Кількість одержувачів:</b> <code>{recipients_count}</code>\n\n"
        "Відправити це оголошення всім користувачам?"
    )
    await message.answer(confirm_text, reply_markup=build_broadcast_confirm_keyboard(), parse_mode="HTML")

@dp.callback_query(F.data == "admin_bc_confirm", AdminOnlyFilter())
async def cb_admin_bc_execute(callback: types.CallbackQuery, state: FSMContext):
    data = await state.get_data()
    from_chat_id = data.get("from_chat_id")
    message_id = data.get("message_id")
    target_farm_id = data.get("target_farm_id")

    if not from_chat_id or not message_id:
        await callback.answer("⚠️ Помилка: дані повідомлення втрачено. Почніть спочатку.", show_alert=True)
        await state.clear()
        return

    recipients = await asyncio.to_thread(get_broadcast_recipients, target_farm_id)
    total_count = len(recipients)

    await callback.message.edit_text(f"⏳ <b>Розсилка розпочалася...</b>\nОдержувачів: <code>{total_count}</code>. Зачекайте завершення.", parse_mode="HTML")
    await callback.answer()

    success_count = 0
    blocked_count = 0
    error_count = 0

    for user_id in recipients:
        try:
            await bot.copy_message(
                chat_id=user_id,
                from_chat_id=from_chat_id,
                message_id=message_id
            )
            success_count += 1
            await asyncio.sleep(0.04)
        except TelegramForbiddenError:
            blocked_count += 1
            await asyncio.to_thread(mark_bot_blocked, user_id)
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after)
            try:
                await bot.copy_message(
                    chat_id=user_id,
                    from_chat_id=from_chat_id,
                    message_id=message_id
                )
                success_count += 1
            except Exception:
                error_count += 1
        except Exception as e:
            logging.error(f"Помилка надсилання користувачу {user_id}: {e}")
            error_count += 1

    await state.clear()
    report_text = (
        "✅ <b>Розсилку успішно завершено!</b>\n\n"
        f"• <b>Усього адресатів:</b> <code>{total_count}</code>\n"
        f"• <b>Успішно доставлено:</b> <code>{success_count}</code>\n"
        f"• <b>Заблокували бота:</b> <code>{blocked_count}</code> (позначено в базі)\n"
        f"• <b>Помилок надсилання:</b> <code>{error_count}</code>"
    )
    await callback.message.answer(report_text, reply_markup=build_admin_main_keyboard(), parse_mode="HTML")

# --- Обробка ферм та звітів ---
@dp.callback_query(F.data.startswith("farm_"))
async def on_farm_chosen(callback: types.CallbackQuery):
    farm_num = int(callback.data.split("_")[1])
    await asyncio.to_thread(
        save_or_update_user,
        callback.from_user,
        f"farm_{farm_num}",
        assigned_farm_id=farm_num,
    )
    locations = await asyncio.to_thread(get_farrowing_locations, farm_num)

    if not locations:
        await callback.answer("У базі не знайдено відділень опоросу для цієї ферми.", show_alert=True)
        return

    reply_markup = build_dept_keyboard(farm_num, locations)
    text = f"📍 <b>{FARMS[farm_num]['name']}</b>\nОберіть відділення опоросу:"

    if callback.message.photo:
        await callback.message.answer(text, reply_markup=reply_markup, parse_mode="HTML")
        await callback.answer()
    else:
        await callback.message.edit_text(text, reply_markup=reply_markup, parse_mode="HTML")

@dp.callback_query(F.data == "back_farms")
async def on_back_farms(callback: types.CallbackQuery, state: FSMContext):
    await state.clear()
    await asyncio.to_thread(save_or_update_user, callback.from_user, "back_farms")
    is_admin = await asyncio.to_thread(is_user_admin, callback.from_user.id)
    keyboard = build_farms_keyboard(is_admin=is_admin)

    if callback.message.photo or callback.message.video or callback.message.document:
        await callback.message.answer("Оберіть ферму:", reply_markup=keyboard, parse_mode="HTML")
        try:
            await callback.message.delete()
        except TelegramBadRequest:
            pass
        await callback.answer()
    else:
        try:
            await callback.message.edit_text("Оберіть ферму:", reply_markup=keyboard, parse_mode="HTML")
        except TelegramBadRequest as e:
            if "message is not modified" not in str(e).lower():
                await callback.message.answer("Оберіть ферму:", reply_markup=keyboard, parse_mode="HTML")
        await callback.answer()

@dp.callback_query(F.data.startswith("loc_"))
async def on_location_chosen(callback: types.CallbackQuery):
    parts = callback.data.split("_")
    farm_num = int(parts[1])
    location_id = int(parts[2])
    
    br_flag = int(parts[3]) if len(parts) > 3 else 1
    sow_flag = int(parts[4]) if len(parts) > 4 else 1

    include_babyroom = (br_flag == 1)
    include_sows = (sow_flag == 1)

    await asyncio.to_thread(
        save_or_update_user,
        callback.from_user,
        "refresh_report" if len(parts) > 3 else "location",
        assigned_farm_id=farm_num,
    )
    await callback.answer("Формування звіту...")
    data, loc_name, _ = await asyncio.to_thread(
        calculate_batches_by_location,
        farm_num,
        location_id,
        include_babyroom,
        include_sows,
    )

    if not data:
        await callback.message.answer("⚠️ Не знайдено даних по опоросах для цього відділення.")
        return

    show_br = FARMS[farm_num]["has_br"] and include_babyroom
    img_buffer = await asyncio.to_thread(
        render_table_image,
        data,
        show_br,
        include_sows,
    )
    photo_file = BufferedInputFile(img_buffer.getvalue(), filename=f"report_{farm_num}_{location_id}.png")

    builder = InlineKeyboardBuilder()

    if FARMS[farm_num]["has_br"]:
        next_br_flag = 0 if include_babyroom else 1
        toggle_icon_br = "✅" if include_babyroom else "⬜"
        toggle_text_br = f"{toggle_icon_br} babyroom: {'Враховано' if include_babyroom else 'Вимкнено'}"
        builder.button(text=toggle_text_br, callback_data=f"loc_{farm_num}_{location_id}_{next_br_flag}_{sow_flag}")

    next_sow_flag = 0 if include_sows else 1
    toggle_icon_sow = "✅" if include_sows else "⬜"
    toggle_text_sow = f"{toggle_icon_sow} Свиноматки: {'Враховано' if include_sows else 'Вимкнено'}"
    builder.button(text=toggle_text_sow, callback_data=f"loc_{farm_num}_{location_id}_{br_flag}_{next_sow_flag}")

    builder.button(text="🔄 Оновити", callback_data=callback.data)
    builder.button(text="⬅️ Назад до відділень", callback_data=f"farm_{farm_num}")
    
    if FARMS[farm_num]["has_br"]:
        builder.adjust(1, 1, 2)
    else:
        builder.adjust(1, 2)

    caption_text = (
        f"📊 <b>Звіт по опоросах</b>\n"
        f"🏢 <b>Ферма:</b> {FARMS[farm_num]['name']}\n"
        f"🚪 <b>Відділення:</b> {html.escape(loc_name)}"
    )

    if callback.message.photo:
        try:
            await callback.message.edit_media(
                media=types.InputMediaPhoto(media=photo_file, caption=caption_text, parse_mode="HTML"),
                reply_markup=builder.as_markup()
            )
        except TelegramBadRequest as error:
            if "message is not modified" not in str(error).lower():
                raise
            await callback.answer("Звіт уже актуальний.")
    else:
        await callback.message.answer_photo(
            photo=photo_file,
            caption=caption_text,
            reply_markup=builder.as_markup(),
            parse_mode="HTML"
        )

async def main():
    await setup_database()
    await setup_bot_commands()

    if os.getenv("ENABLE_SYNC_WORKER", "").lower() in ("1", "true", "yes"):
        import sys
        import threading
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        if repo_root not in sys.path:
            sys.path.insert(0, repo_root)
        import sync_service
        threading.Thread(target=sync_service.run_sync_loop, daemon=True, name="sync-worker").start()
        logging.info("Фоновий sync_worker запущено в тому ж контейнері.")

    polling_task = asyncio.create_task(dp.start_polling(bot))
    
    port = int(os.getenv("PORT", 8080))
    config = uvicorn.Config(app=app, host="0.0.0.0", port=port, log_level="info")
    server = uvicorn.Server(config)
    try:
        await server.serve()
    finally:
        polling_task.cancel()
        await bot.session.close()

if __name__ == "__main__":
    asyncio.run(main())