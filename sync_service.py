import os
import glob
import json
import time
import logging
from decimal import Decimal
from datetime import date, datetime, timezone
import requests
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_batch, RealDictCursor, Json

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

# Читання конфігурації з .env
DATABASE_URL = (os.getenv("DATABASE_URL_UNPOOLED") or os.getenv("DATABASE_URL") or "").strip().strip('"').strip("'")
AUDIT_DATABASE_URL = (os.getenv("AUDIT_DATABASE_URL_UNPOOLED") or os.getenv("AUDIT_DATABASE_URL") or "").strip().strip('"').strip("'")
DB_HOST = os.getenv("DB_HOST", "postgres_db")
DB_PORT = int(os.getenv("DB_PORT", 5432))
DB_NAME = os.getenv("DB_NAME", "cloudfarms_db")
DB_USER = os.getenv("DB_USER", "cf_user")
DB_PASSWORD = os.getenv("DB_PASSWORD")

CF_AUTH_URL = os.getenv("CF_AUTH_URL")
CF_DATA_URL = os.getenv("CF_DATA_URL")
CF_CLIENT_ID = os.getenv("CF_CLIENT_ID")
CF_CLIENT_SECRET = os.getenv("CF_CLIENT_SECRET")
CF_TOKEN_DURATION = int(os.getenv("CF_TOKEN_DURATION", 60))
INITIAL_SINCE = os.getenv("INITIAL_SINCE", "2026-10-25T00:00:00Z")
SYNC_INTERVAL_SECONDS = int(os.getenv("SYNC_INTERVAL_SECONDS", 300))
BOT_TOKEN = (os.getenv("BOT_TOKEN") or "").strip()
CRITICAL_AUDIT_TABLES = {"death", "farrowing", "mating", "pregnancy_scan", "weaning", "fostering", "litter"}
SENSITIVE_AUDIT_FIELDS = {
    "liveborn", "stillborn", "mummified", "count", "quantity", "weight",
    "death_type_id", "location_id", "farm_id", "status", "reason", "is_dead",
}

TABLE_SCHEMAS = {}
ACCOUNT_CACHE = {}


def get_db_connection():
    if DATABASE_URL:
        return psycopg2.connect(DATABASE_URL)
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )


def get_audit_connection():
    if not AUDIT_DATABASE_URL:
        return None
    return psycopg2.connect(AUDIT_DATABASE_URL)


def wait_for_postgres():
    """Очікує повної готовності сервера БД."""
    while True:
        try:
            conn = get_db_connection()
            conn.close()
            logging.info("Підключення до PostgreSQL встановлено успішно.")
            break
        except psycopg2.OperationalError:
            logging.info("Очікування запуску PostgreSQL...")
            time.sleep(2)


def map_type(db_type_name: str, precision: int = None, scale: int = None) -> str:
    """Мапує типи з JSON-метаданих у коректні типи PostgreSQL."""
    dt = db_type_name.lower()
    if dt == "bigserial":
        return "BIGINT"  # Значення постачаються з API, автоінкремент заважатиме upsert
    if dt == "int4":
        return "INTEGER"
    if dt == "int8":
        return "BIGINT"
    if dt == "int2":
        return "SMALLINT"
    if dt == "varchar":
        return f"VARCHAR({precision})" if precision else "VARCHAR"
    if dt == "bpchar":
        return f"CHAR({precision})" if precision else "CHAR"
    if dt == "numeric":
        return f"NUMERIC({precision},{scale})" if (precision and scale is not None) else "NUMERIC"
    if dt == "float8":
        return "DOUBLE PRECISION"
    if dt == "bool":
        return "BOOLEAN"
    if dt == "timestamptz":
        return "TIMESTAMPTZ"
    if dt == "timestamp":
        return "TIMESTAMP"
    if dt == "date":
        return "DATE"
    if dt == "text":
        return "TEXT"
    return "TEXT"


def init_database():
    """Створює службові таблиці та всі таблиці за JSON-схемами."""
    global TABLE_SCHEMAS
    schemas_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schemas")
    schema_files = glob.glob(os.path.join(schemas_dir, "*.json"))
    for file_path in schema_files:
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            for table_def in data:
                TABLE_SCHEMAS[table_def["name"]] = table_def

    conn = get_db_connection()
    cur = conn.cursor()

    # Таблиця збереження стану інкрементальної синхронізації
    cur.execute("""
        CREATE TABLE IF NOT EXISTS sync_state (
            pipeline_name VARCHAR(100) PRIMARY KEY,
            next_since VARCHAR(100) NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
    """)

    # Створення цільових таблиць
    for table_name, table_def in TABLE_SCHEMAS.items():
        cols_sql = []
        for col in table_def["columns"]:
            c_name = col["name"]
            c_type = map_type(col["dbTypeName"], col.get("precision"), col.get("scale"))
            cols_sql.append(f'"{c_name}" {c_type}')

        keys = table_def.get("key", [])
        if keys:
            pk_cols = ", ".join([f'"{k}"' for k in keys])
            cols_sql.append(f"PRIMARY KEY ({pk_cols})")

        create_stmt = f'CREATE TABLE IF NOT EXISTS "{table_name}" (\n  ' + ",\n  ".join(cols_sql) + "\n);"
        cur.execute(create_stmt)

    conn.commit()
    cur.close()
    conn.close()
    logging.info(f"Схеми {len(TABLE_SCHEMAS)} таблиць успішно ініціалізовано в PostgreSQL.")
    init_audit_database()


def init_audit_database():
    """Створює в окремій БД аудиту всі таблиці зі схеми + зведену таблицю audit_events."""
    audit_conn = get_audit_connection()
    if not audit_conn:
        logging.warning("AUDIT_DATABASE_URL не задано — ініціалізацію БД аудиту пропущено.")
        return

    try:
        cur = audit_conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS audit_events (
                id BIGSERIAL PRIMARY KEY,
                table_name VARCHAR(120) NOT NULL,
                record_audit_id BIGINT,
                record_pk JSONB NOT NULL,
                farm_id BIGINT,
                audit_action VARCHAR(16) NOT NULL,
                audit_changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                audit_changed_by TEXT,
                audit_changed_by_id BIGINT,
                audit_changed_fields JSONB,
                record_snapshot JSONB NOT NULL,
                audit_recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_audit_events_changed_at ON audit_events(audit_changed_at DESC);
            CREATE INDEX IF NOT EXISTS idx_audit_events_action ON audit_events(audit_action);
            CREATE INDEX IF NOT EXISTS idx_audit_events_farm ON audit_events(farm_id);
            CREATE INDEX IF NOT EXISTS idx_audit_events_table ON audit_events(table_name);
        """)

        for table_name, table_def in TABLE_SCHEMAS.items():
            cols_sql = [
                "audit_id BIGSERIAL PRIMARY KEY",
                "audit_action VARCHAR(16) NOT NULL",
                "audit_changed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP",
                "audit_changed_by TEXT",
                "audit_changed_by_id BIGINT",
                "audit_changed_fields JSONB",
                "audit_recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP",
            ]
            col_names = set()
            for col in table_def["columns"]:
                c_name = col["name"]
                col_names.add(c_name)
                c_type = map_type(col["dbTypeName"], col.get("precision"), col.get("scale"))
                cols_sql.append(f'"{c_name}" {c_type}')

            create_stmt = f'CREATE TABLE IF NOT EXISTS "{table_name}" (\n  ' + ",\n  ".join(cols_sql) + "\n);"
            cur.execute(create_stmt)
            cur.execute(
                sql.SQL("CREATE INDEX IF NOT EXISTS {idx} ON {tbl} (audit_changed_at DESC)").format(
                    idx=sql.Identifier(f"idx_{table_name}_audit_changed_at"),
                    tbl=sql.Identifier(table_name),
                )
            )
            cur.execute(
                sql.SQL("CREATE INDEX IF NOT EXISTS {idx} ON {tbl} (audit_action)").format(
                    idx=sql.Identifier(f"idx_{table_name}_audit_action"),
                    tbl=sql.Identifier(table_name),
                )
            )
            if "farm_id" in col_names:
                cur.execute(
                    sql.SQL("CREATE INDEX IF NOT EXISTS {idx} ON {tbl} (farm_id)").format(
                        idx=sql.Identifier(f"idx_{table_name}_audit_farm"),
                        tbl=sql.Identifier(table_name),
                    )
                )

        audit_conn.commit()
        cur.close()
        logging.info(f"БД аудиту: ініціалізовано {len(TABLE_SCHEMAS)} таблиць та audit_events.")
    finally:
        audit_conn.close()


def get_bearer_token() -> str:
    """Виконує запит авторизації та повертає JWT Bearer-токен."""
    payload = {
        "clientId": CF_CLIENT_ID,
        "clientSecret": CF_CLIENT_SECRET,
        "duration": CF_TOKEN_DURATION
    }
    response = requests.post(CF_AUTH_URL, json=payload, timeout=20)
    response.raise_for_status()
    data = response.json()
    return data["token"]


def get_current_since() -> str:
    """Отримує збережений nextSince з БД або дефолтний INITIAL_SINCE."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT next_since FROM sync_state WHERE pipeline_name = 'cloudfarms_main';")
    row = cur.fetchone()
    cur.close()
    conn.close()
    return row[0] if row else INITIAL_SINCE


def save_next_since(next_since: str):
    """Зберігає отриманий новий nextSince в БД."""
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO sync_state (pipeline_name, next_since, updated_at)
        VALUES ('cloudfarms_main', %s, CURRENT_TIMESTAMP)
        ON CONFLICT (pipeline_name)
        DO UPDATE SET next_since = EXCLUDED.next_since, updated_at = CURRENT_TIMESTAMP;
    """, (next_since,))
    conn.commit()
    cur.close()
    conn.close()


def _serialize_val(val):
    """Перетворює значення з PostgreSQL/Python у JSON-сумісний формат."""
    if isinstance(val, (datetime, date)):
        return val.isoformat()
    if isinstance(val, Decimal):
        normalized = val.normalize()
        return float(normalized) if normalized == normalized.to_integral_value() and "." in str(val) else float(val)
    return val


def _normalize_for_compare(val):
    """Нормалізує значення для коректного порівняння старого рядка БД та нового JSON."""
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, Decimal):
        return format(val.normalize(), "f") if val != 0 else "0"
    if isinstance(val, (int, float)):
        try:
            d = Decimal(str(val))
            return format(d.normalize(), "f") if d != 0 else "0"
        except Exception:
            return str(val)
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            val = val.astimezone(timezone.utc).replace(tzinfo=None)
        return val.isoformat(timespec="seconds")
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, str):
        s = val.strip()
        # Спроба нормалізувати ISO datetime/date рядок
        if len(s) >= 10 and s[4:5] == "-" and s[7:8] == "-":
            try:
                if "T" in s or " " in s:
                    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
                    if dt.tzinfo is not None:
                        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
                    return dt.isoformat(timespec="seconds")
            except ValueError:
                pass
        return s
    return str(val)


def _values_equal(old_val, new_val) -> bool:
    if old_val is None and new_val is None:
        return True
    if old_val is None or new_val is None:
        return False
    return _normalize_for_compare(old_val) == _normalize_for_compare(new_val)


def _load_account_cache(main_conn):
    """Кешує користувачів CloudFarms (account) для відображення хто вніс зміну."""
    global ACCOUNT_CACHE
    try:
        with main_conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT id, name, abbr, email FROM account;")
            for row in cur.fetchall():
                label = row.get("name") or row.get("email") or str(row["id"])
                if row.get("abbr"):
                    label = f"{label} ({row['abbr']})"
                ACCOUNT_CACHE[int(row["id"])] = label
    except Exception:
        pass


def _resolve_actor(main_conn, item: dict, fallback_item: dict = None) -> tuple[int | None, str | None]:
    """Витягує хто змінив/видалив запис (ID та читабельне ім'я)."""
    actor_keys = (
        "deletedBy", "deleted_by", "deleted_account_id", "deletedAccountId",
        "update_account_id", "updateAccountId", "modified_by", "modifiedBy",
        "account_id", "accountId", "create_account_id", "createAccountId",
    )
    raw_actor = None
    for src in (item, fallback_item or {}):
        for k in actor_keys:
            if src.get(k) is not None and src.get(k) != "":
                raw_actor = src.get(k)
                break
        if raw_actor is not None:
            break

    if raw_actor is None:
        return None, None

    try:
        acc_id = int(raw_actor)
        if acc_id not in ACCOUNT_CACHE:
            _load_account_cache(main_conn)
        return acc_id, ACCOUNT_CACHE.get(acc_id, f"ID:{acc_id}")
    except (ValueError, TypeError):
        return None, str(raw_actor)


def _extract_changed_at(item: dict, fallback_item: dict = None) -> datetime:
    """Витягує дату/час зміни або видалення."""
    date_keys = (
        "deletedAt", "deleted_at", "deleted_on", "deletedOn",
        "update_date", "updateDate", "updated_at", "lastModified", "last_modified",
        "create_date", "createDate",
    )
    for src in (item, fallback_item or {}):
        for k in date_keys:
            val = src.get(k)
            if isinstance(val, datetime):
                return val if val.tzinfo else val.replace(tzinfo=timezone.utc)
            if isinstance(val, str) and val.strip():
                try:
                    dt = datetime.fromisoformat(val.strip().replace("Z", "+00:00"))
                    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    pass
    return datetime.now(timezone.utc)


def _fetch_existing_rows(main_conn, table_name: str, keys: list[str], items: list[dict]) -> dict:
    """Повертає словник {pk_tuple: dict_row} для всіх існуючих записів в основній БД."""
    pk_tuples = []
    for item in items:
        if all(item.get(k) is not None for k in keys):
            pk_tuples.append(tuple(item[k] for k in keys))

    if not pk_tuples:
        return {}

    existing = {}
    with main_conn.cursor(cursor_factory=RealDictCursor) as cur:
        batch_size = 500
        for i in range(0, len(pk_tuples), batch_size):
            batch = pk_tuples[i:i + batch_size]
            if len(keys) == 1:
                k = keys[0]
                vals = [t[0] for t in batch]
                q = sql.SQL("SELECT * FROM {tbl} WHERE {col} = ANY(%s)").format(
                    tbl=sql.Identifier(table_name),
                    col=sql.Identifier(k),
                )
                cur.execute(q, (vals,))
            else:
                cols_sql = sql.SQL(", ").join(sql.Identifier(k) for k in keys)
                placeholders = sql.SQL(", ").join(
                    sql.SQL("(") + sql.SQL(", ").join(sql.Placeholder() for _ in keys) + sql.SQL(")")
                    for _ in batch
                )
                flat_params = [v for t in batch for v in t]
                q = sql.SQL("SELECT * FROM {tbl} WHERE ({cols}) IN ({vals})").format(
                    tbl=sql.Identifier(table_name),
                    cols=cols_sql,
                    vals=placeholders,
                )
                cur.execute(q, flat_params)

            for row in cur.fetchall():
                pk = tuple(row[k] for k in keys)
                existing[pk] = dict(row)
    return existing


def _insert_audit_record(
    audit_cur,
    table_name: str,
    columns: list[str],
    keys: list[str],
    record_data: dict,
    action: str,
    changed_at: datetime,
    changed_by: str | None,
    changed_by_id: int | None,
    changed_fields: dict | None,
):
    """Записує повний рядок у таблицю БД аудиту та у зведену таблицю audit_events."""
    audit_cols = [
        "audit_action",
        "audit_changed_at",
        "audit_changed_by",
        "audit_changed_by_id",
        "audit_changed_fields",
    ] + columns

    values = [
        action,
        changed_at,
        changed_by,
        changed_by_id,
        Json(changed_fields) if changed_fields is not None else None,
    ] + [record_data.get(c) for c in columns]

    insert_stmt = sql.SQL("""
        INSERT INTO {tbl} ({cols})
        VALUES ({placeholders})
        RETURNING audit_id
    """).format(
        tbl=sql.Identifier(table_name),
        cols=sql.SQL(", ").join(sql.Identifier(c) for c in audit_cols),
        placeholders=sql.SQL(", ").join(sql.Placeholder() for _ in audit_cols),
    )
    audit_cur.execute(insert_stmt, values)
    audit_id = audit_cur.fetchone()[0]

    pk_obj = {k: _serialize_val(record_data.get(k)) for k in keys}
    farm_id = record_data.get("farm_id")
    snapshot = {c: _serialize_val(record_data.get(c)) for c in columns}

    audit_cur.execute(
        """
        INSERT INTO audit_events (
            table_name, record_audit_id, record_pk, farm_id,
            audit_action, audit_changed_at, audit_changed_by,
            audit_changed_by_id, audit_changed_fields, record_snapshot
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            table_name,
            audit_id,
            Json(pk_obj),
            farm_id,
            action,
            changed_at,
            changed_by,
            changed_by_id,
            Json(changed_fields) if changed_fields is not None else None,
            Json(snapshot),
        ),
    )


def _send_critical_delete_alerts(main_conn, alerts: list[dict]):
    """Надсилає адміністраторам сповіщення в Telegram при підозрілих діях (видалення / зміни крит. полів)."""
    if not BOT_TOKEN or not alerts:
        return
    try:
        with main_conn.cursor() as cur:
            cur.execute("SELECT telegram_id FROM bot_user WHERE role = 'admin' AND is_active = TRUE AND is_bot_blocked = FALSE;")
            admin_ids = [r[0] for r in cur.fetchall()]
        if not admin_ids:
            return
        lines = ["🚨 <b>Антифрод-алерт у CloudFarms</b>"]
        for a in alerts[:10]:
            lines.append(
                f"• <b>{a['kind']}</b> <code>{a['table']}</code> ({a['pk']}) — "
                f"👤 {a['actor'] or 'Невідомо'}{a.get('detail', '')}"
            )
        if len(alerts) > 10:
            lines.append(f"<i>...та ще {len(alerts) - 10} підозрілих подій</i>")
        text = "\n".join(lines)
        for aid in admin_ids:
            try:
                requests.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                    json={"chat_id": aid, "text": text, "parse_mode": "HTML"},
                    timeout=5,
                )
            except Exception:
                pass
    except Exception:
        pass


def process_delta_table(conn, table_name: str, payload: dict, audit_conn=None, delete_alerts: list = None):
    """Виконує Upsert/Delete в основній БД та логує оновлені/видалені записи в БД аудиту."""
    table_def = TABLE_SCHEMAS.get(table_name)
    if not table_def:
        return

    cur = conn.cursor()
    audit_cur = audit_conn.cursor() if audit_conn else None
    keys = table_def.get("key", [])
    columns = [c["name"] for c in table_def["columns"]]
    upserted_rows = payload.get("upserted", [])
    deleted_rows = payload.get("deleted", [])

    # 1. Обробка UPSERTED (логуємо в аудит ТІЛЬКИ якщо запис уже існує і має зміни)
    if upserted_rows and keys:
        existing_upserts = _fetch_existing_rows(conn, table_name, keys, upserted_rows) if audit_cur else {}

        if audit_cur and existing_upserts:
            for item in upserted_rows:
                if not all(item.get(k) is not None for k in keys):
                    continue
                pk = tuple(item[k] for k in keys)
                old_row = existing_upserts.get(pk)
                if not old_row:
                    continue  # Новий запис (INSERT) — в аудит не пишемо

                changed_fields = {}
                for col in columns:
                    old_val = old_row.get(col)
                    new_val = item.get(col)
                    if not _values_equal(old_val, new_val):
                        changed_fields[col] = {
                            "old": _serialize_val(old_val),
                            "new": _serialize_val(new_val),
                        }

                if changed_fields:
                    actor_id, actor_name = _resolve_actor(conn, item, old_row)
                    changed_at = _extract_changed_at(item, old_row)
                    _insert_audit_record(
                        audit_cur=audit_cur,
                        table_name=table_name,
                        columns=columns,
                        keys=keys,
                        record_data=item,
                        action="UPDATED",
                        changed_at=changed_at,
                        changed_by=actor_name,
                        changed_by_id=actor_id,
                        changed_fields=changed_fields,
                    )
                    if delete_alerts is not None and table_name in CRITICAL_AUDIT_TABLES:
                        sens_hits = [
                            f"{c}: {changed_fields[c]['old']}→{changed_fields[c]['new']}"
                            for c in changed_fields if c in SENSITIVE_AUDIT_FIELDS
                        ]
                        if sens_hits:
                            pk_str = ", ".join(f"{k}={item.get(k)}" for k in keys)
                            delete_alerts.append({
                                "kind": "✏️ Зміна крит. поля",
                                "table": table_name,
                                "pk": pk_str,
                                "actor": actor_name,
                                "detail": f" [{', '.join(sens_hits[:3])}]",
                            })

        col_identifiers = [sql.Identifier(col) for col in columns]
        key_identifiers = [sql.Identifier(k) for k in keys]
        non_key_cols = [c for c in columns if c not in keys]

        if non_key_cols:
            update_assignments = [
                sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c))
                for c in non_key_cols
            ]
            conflict_action = sql.SQL("DO UPDATE SET {updates}").format(
                updates=sql.SQL(", ").join(update_assignments)
            )
        else:
            conflict_action = sql.SQL("DO NOTHING")

        query = sql.SQL("""
            INSERT INTO {table} ({columns})
            VALUES ({placeholders})
            ON CONFLICT ({conflict_cols})
            {conflict_action}
        """).format(
            table=sql.Identifier(table_name),
            columns=sql.SQL(", ").join(col_identifiers),
            placeholders=sql.SQL(", ").join([sql.Placeholder() for _ in columns]),
            conflict_cols=sql.SQL(", ").join(key_identifiers),
            conflict_action=conflict_action
        )

        records_data = [tuple(item.get(col) for col in columns) for item in upserted_rows]
        execute_batch(cur, query, records_data, page_size=200)

    # 2. Обробка DELETED (логуємо в аудит ТІЛЬКИ якщо запис існує в нашій основній БД)
    if deleted_rows and keys:
        existing_deletes = _fetch_existing_rows(conn, table_name, keys, deleted_rows) if audit_cur else {}

        if audit_cur and existing_deletes:
            for item in deleted_rows:
                if not all(item.get(k) is not None for k in keys):
                    continue
                pk = tuple(item[k] for k in keys)
                old_row = existing_deletes.get(pk)
                if not old_row:
                    continue  # Запису немає в основній БД — нічого не записуємо в аудит

                actor_id, actor_name = _resolve_actor(conn, item, old_row)
                changed_at = _extract_changed_at(item, old_row)
                _insert_audit_record(
                    audit_cur=audit_cur,
                    table_name=table_name,
                    columns=columns,
                    keys=keys,
                    record_data=old_row,
                    action="DELETED",
                    changed_at=changed_at,
                    changed_by=actor_name,
                    changed_by_id=actor_id,
                    changed_fields=None,
                )
                if delete_alerts is not None and table_name in CRITICAL_AUDIT_TABLES:
                    pk_str = ", ".join(f"{k}={old_row.get(k)}" for k in keys)
                    delete_alerts.append({
                        "kind": "🗑️ Видалення",
                        "table": table_name,
                        "pk": pk_str,
                        "actor": actor_name,
                        "detail": "",
                    })

        where_clauses = [
            sql.SQL("{col} = {placeholder}").format(
                col=sql.Identifier(k),
                placeholder=sql.Placeholder()
            )
            for k in keys
        ]
        delete_query = sql.SQL("""
            DELETE FROM {table} WHERE {where_conditions}
        """).format(
            table=sql.Identifier(table_name),
            where_conditions=sql.SQL(" AND ").join(where_clauses)
        )

        delete_tuples = [
            tuple(item[k] for k in keys)
            for item in deleted_rows
            if all(item.get(k) is not None for k in keys)
        ]

        if delete_tuples:
            execute_batch(cur, delete_query, delete_tuples, page_size=200)

    if audit_cur:
        audit_cur.close()
    cur.close()


def sync_cycle():
    """Повний цикл: токен -> вибірка дельти -> оновлення БД -> збереження nextSince."""
    try:
        since_val = get_current_since()
        logging.info(f"Запуск синхронізації. Параметр since={since_val}")

        token = get_bearer_token()
        headers = {"Authorization": f"Bearer {token}"}
        params = {"since": since_val}

        response = requests.get(CF_DATA_URL, headers=headers, params=params, timeout=60)
        response.raise_for_status()
        data = response.json()

        next_since = data.get("nextSince")
        if not next_since:
            logging.warning("Відповідь API не містить nextSince. Пропуск оновлення.")
            return

        conn = get_db_connection()
        audit_conn = get_audit_connection()
        delete_alerts = []
        try:
            _load_account_cache(conn)
            # Спочатку оновлюємо account (якщо є в дельті), щоб кеш імен був актуальним
            if isinstance(data.get("account"), dict):
                process_delta_table(conn, "account", data["account"], audit_conn=audit_conn, delete_alerts=delete_alerts)
                _load_account_cache(conn)

            for key, value in data.items():
                if key == "account":
                    continue
                if isinstance(value, dict) and ("upserted" in value or "deleted" in value):
                    process_delta_table(conn, key, value, audit_conn=audit_conn, delete_alerts=delete_alerts)

            conn.commit()
            if audit_conn:
                audit_conn.commit()
            if delete_alerts:
                _send_critical_delete_alerts(conn, delete_alerts)
        except Exception:
            conn.rollback()
            if audit_conn:
                audit_conn.rollback()
            raise
        finally:
            conn.close()
            if audit_conn:
                audit_conn.close()

        save_next_since(next_since)
        logging.info(f"Синхронізація успішна. Новий nextSince збережено: {next_since}")

    except Exception as e:
        logging.error(f"Помилка під час синхронізації: {e}", exc_info=True)


def run_sync_loop():
    """Запускає нескінченний цикл синхронізації (можна викликати у фоновому потоці)."""
    wait_for_postgres()
    init_database()
    logging.info(f"Сервіс запущено. Періодичність виконання: кожні {SYNC_INTERVAL_SECONDS} секунд.")

    while True:
        sync_cycle()
        time.sleep(SYNC_INTERVAL_SECONDS)


if __name__ == "__main__":
    run_sync_loop()