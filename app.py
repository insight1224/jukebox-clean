import base64
import csv
import hashlib
import hmac
import io
import json
import os
import threading
import time
import secrets
import sqlite3
import zipfile
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
import smtplib
import re
import traceback
import urllib.parse
import requests
from email import encoders
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.application import MIMEApplication
from email.mime.image import MIMEImage
from email.utils import make_msgid
from functools import wraps
from urllib import error as urlerror
from urllib import request as urlrequest

from flask import (
    Flask,
    Response,
    redirect,
    render_template,
    request,
    send_from_directory,
    session,
    url_for,
)
from werkzeug.utils import secure_filename
try:
    from google.oauth2.credentials import Credentials as GoogleCredentials
    from google.auth.transport.requests import Request as GoogleRequest
    from googleapiclient.discovery import build as google_build
except Exception:
    GoogleCredentials = None
    GoogleRequest = None
    google_build = None

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    # Fallback lightweight .env loader.
    env_path = os.path.join(os.path.dirname(__file__), ".env")
    if os.path.exists(env_path):
        with open(env_path, "r", encoding="utf-8") as env_file:
            for line in env_file:
                raw = line.strip()
                if not raw or raw.startswith("#") or "=" not in raw:
                    continue
                key, value = raw.split("=", 1)
                key = key.strip()
                value = value.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = value

DB_PATH = os.getenv("DATABASE_PATH", "database.db").strip() or "database.db"

GALLERY_UPLOAD_DIR = (
    os.getenv("GALLERY_UPLOAD_DIR", "").strip()
    or os.path.join(
        os.path.dirname(os.path.abspath(DB_PATH)),
        "gallery_uploads",
    )
)

GALLERY_ALLOWED_IMAGE_EXTENSIONS = {
    "jpg",
    "jpeg",
    "png",
    "webp",
}

GALLERY_MAX_FILE_SIZE = 12 * 1024 * 1024

os.makedirs(GALLERY_UPLOAD_DIR, exist_ok=True)

def parse_event_date_value(value):
    raw = (value or "").strip()
    if not raw:
        return None

    formats = [
        "%Y-%m-%d",
        "%m/%d/%Y",
        "%B %d, %Y",
        "%A, %B %d, %Y",
        "%b %d, %Y",
        "%A, %b %d, %Y",
    ]

    for fmt in formats:
        try:
            return datetime.strptime(raw, fmt).date()
        except ValueError:
            continue

    return None


RECURRING_DASHBOARD_EVENTS = {
    "the friday reset",
}


def automatic_event_status(event_date_value, fallback_status="Upcoming", event_name=""):
    stored = (fallback_status or "Upcoming").strip() or "Upcoming"

    # Recurring nights keep going after the first saved date.
    # A manual Completed / Past status is still honored.
    if (event_name or "").strip().lower() in RECURRING_DASHBOARD_EVENTS:
        if stored.lower() in {"completed", "past"}:
            return "Past"
        if stored.lower() == "live":
            return "Live"
        return "Upcoming"

    event_day = parse_event_date_value(event_date_value)
    if not event_day:
        return stored

    today = date.today()

    if event_day > today:
        return "Upcoming"
    if event_day == today:
        return "Live"
    return "Past"


def normalize_dashboard_event_name(event_name):
    clean_name = (event_name or "").strip()

    if clean_name.lower() in {
        "battle of the djs part two",
        "battle of the djs part 2",
    }:
        return "Battle of the DJs Part 2"

    return clean_name


def event_badge_class(status_label):
    status = (status_label or "").strip().lower()

    if status == "past" or status == "completed":
        return "success"
    if status in ("live", "active"):
        return "live"
    return "warning"



def seed_vip_signups_from_csv(cursor):
    seed_path = os.path.join(os.path.dirname(__file__), "data", "vip_seed.csv")
    if not os.path.exists(seed_path):
        return

    with open(seed_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            email = (row.get("email") or "").strip().lower()
            if not email:
                continue
            name = (row.get("name") or "").strip() or "VIP Member"
            details = (row.get("details") or "Phone: ").strip()
            status = (row.get("status") or "Active").strip() or "Active"
            if status not in ("Active", "Inactive"):
                status = "Active"

            cursor.execute(
                """
                SELECT id FROM leads
                WHERE type = 'VIP Signup'
                  AND LOWER(COALESCE(email, '')) = ?
                LIMIT 1
                """,
                (email,),
            )
            existing = cursor.fetchone()
            if existing:
                cursor.execute(
                    """
                    UPDATE leads
                    SET name = ?,
                        details = ?,
                        status = ?,
                        archived = CASE WHEN ? = 'Inactive' THEN 1 ELSE 0 END,
                        archived_at = CASE WHEN ? = 'Inactive' THEN CURRENT_TIMESTAMP ELSE NULL END
                    WHERE id = ?
                    """,
                    (name, details, status, status, status, existing[0]),
                )
            else:
                cursor.execute(
                    """
                    INSERT INTO leads (type, name, email, details, status, archived, archived_at, created_at)
                    VALUES ('VIP Signup', ?, ?, ?, ?, CASE WHEN ?='Inactive' THEN 1 ELSE 0 END,
                            CASE WHEN ?='Inactive' THEN CURRENT_TIMESTAMP ELSE NULL END, CURRENT_TIMESTAMP)
                    """,
                    (name, email, details, status, status, status),
                )

def clean_event_name(name):
    name = name.lower().strip()

    mapping = {
        "line dancing": "Line Dancing",
        "line dance": "Line Dancing",
        "linedancing": "Line Dancing",

        "afrobeats": "Afrobeats",
        "afro beats": "Afrobeats",

        "hip hop": "Hip Hop",
        "hiphop": "Hip Hop"
    }

    return mapping.get(name, name.title())

def auth_profiles():
    return {
        "admin": {
            "label": "Owner / Admin",
            "username": os.getenv("ADMIN_USERNAME", "admin"),
            "password": os.getenv("ADMIN_PASSWORD", "jukebox123"),
        },
        "manager": {
            "label": "Manager",
            "username": os.getenv("MANAGER_USERNAME", "manager"),
            "password": os.getenv("MANAGER_PASSWORD", ""),
        },
        "door": {
            "label": "Door Staff",
            "username": os.getenv("DOOR_USERNAME", "door"),
            "password": os.getenv("DOOR_PASSWORD", ""),
        },
        "bookkeeper": {
            "label": "Bookkeeper",
            "username": os.getenv("BOOKKEEPER_USERNAME", "bookkeeper"),
            "password": os.getenv("BOOKKEEPER_PASSWORD", ""),
        },
    }


def get_auth_role(username, password):
    username = (username or "").strip()
    password = password or ""

    # 1) Backup/admin logins from Render environment variables.
    for role, profile in auth_profiles().items():
        profile_user = (profile.get("username") or "").strip()
        profile_pass = profile.get("password") or ""

        # Only active profiles can log in. A blank password disables that role.
        if profile_user and profile_pass and username == profile_user and password == profile_pass:
            return role

    # 2) Staff accounts created inside the dashboard.
    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT role
            FROM staff_users
            WHERE LOWER(TRIM(username)) = LOWER(TRIM(?))
              AND password = ?
              AND COALESCE(active, 1) = 1
            LIMIT 1
            """,
            (username, password),
        )
        row = cursor.fetchone()
        conn.close()

        if row and row[0]:
            return str(row[0]).strip().lower()
    except Exception as exc:
        print("[auth] staff user lookup failed:", exc)

    return None


def check_auth(username, password):
    return get_auth_role(username, password) is not None


def authenticate():
    return Response(
        "Login Required", 401,
        {"WWW-Authenticate": 'Basic realm="Login Required"'}
    )


def requires_roles(*allowed_roles):
    def decorator(f):
        @wraps(f)
        def decorated(*args, **kwargs):
            role = (session.get("auth_role") or "").strip().lower()

            if not role:
                if request.path.startswith("/api/"):
                    return {
                        "ok": False,
                        "error": "Your dashboard session has expired. Please log in again.",
                        "login_url": "/dashboard/login",
                    }, 401

                next_url = request.full_path if request.query_string else request.path
                return redirect(
                    url_for("dashboard_login", next=next_url)
                )

            if allowed_roles and role not in allowed_roles:
                # Door staff use the check-in list, not the admin dashboard.
                if role == "door" and request.path.startswith("/dashboard"):
                    return redirect("/checkin")
                return Response("Access denied", 403)

            request.auth_role = role
            return f(*args, **kwargs)
        return decorated
    return decorator


def requires_auth(f):
    # Full dashboard access. Door staff are sent to the check-in list instead.
    return requires_roles("admin", "manager", "bookkeeper")(f)

def render_thank_you_safe(title, message):
    try:
        return render_template("thank_you.html", title=title, message=message)
    except Exception as exc:
        print("[thank-you] fallback render used:", exc)
        traceback.print_exc()
        safe_title = (title or "Thank You")
        safe_message = (message or "Submission received.")
        return (
            f"""
            <!doctype html>
            <html>
              <head>
                <meta charset="utf-8">
                <meta name="viewport" content="width=device-width, initial-scale=1.0">
                <title>{safe_title}</title>
                <style>
                  body {{
                    margin: 0;
                    background: #0a0a0a;
                    color: #f7f7f7;
                    font-family: Arial, sans-serif;
                    display: grid;
                    place-items: center;
                    min-height: 100vh;
                  }}
                  .card {{
                    width: min(640px, 92vw);
                    border: 1px solid rgba(212, 175, 55, 0.45);
                    border-radius: 14px;
                    background: #141414;
                    padding: 28px;
                    text-align: center;
                  }}
                  h1 {{ color: #D4AF37; margin: 0 0 10px; }}
                  p {{ margin: 0 0 16px; line-height: 1.6; }}
                  a {{
                    display: inline-block;
                    margin-top: 8px;
                    color: #111;
                    background: #D4AF37;
                    text-decoration: none;
                    font-weight: 700;
                    border-radius: 8px;
                    padding: 10px 14px;
                  }}
                </style>
              </head>
              <body>
                <div class="card">
                  <h1>{safe_title}</h1>
                  <p>{safe_message}</p>
                  <a href="/">Back Home</a>
                </div>
              </body>
            </html>
            """,
            200,
            {"Content-Type": "text/html; charset=utf-8"},
        )

# -------------------------
# DATABASE SETUP
# -------------------------
# ✅ DATABASE SETUP (RUN ON APP START)

def init_db():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    def ensure_column(table_name, column_name, column_def):
        cursor.execute(f"PRAGMA table_info({table_name})")
        existing = [row[1] for row in cursor.fetchall()]
        if column_name not in existing:
            cursor.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_def}")

    # STAFF USERS
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS staff_users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT,
        username TEXT UNIQUE,
        password TEXT,
        role TEXT DEFAULT 'door',
        active INTEGER DEFAULT 1,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    # LEADS
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS leads (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        type TEXT,
        name TEXT,
        email TEXT,
        details TEXT,
        status TEXT DEFAULT 'New'
    )
    """)
    ensure_column("leads", "created_at", "TEXT")
    ensure_column("leads", "archived", "INTEGER DEFAULT 0")
    ensure_column("leads", "archived_at", "TEXT")
    ensure_column("leads", "notes", "TEXT")
    cursor.execute(
        """
        UPDATE leads
        SET created_at = COALESCE(created_at, CURRENT_TIMESTAMP)
        WHERE created_at IS NULL OR TRIM(created_at) = ''
        """
    )

    # MEMBERSHIPS
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS memberships (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        email TEXT,
        amount REAL,
        status TEXT DEFAULT 'Active',
        name TEXT,
        payment_id TEXT,
        source TEXT DEFAULT 'square',
        membership_group TEXT DEFAULT 'Circle',
        started_at TEXT DEFAULT CURRENT_TIMESTAMP,
        last_payment_at TEXT
    )
    """)

    cursor.execute("PRAGMA table_info(memberships)")
    membership_columns = [row[1] for row in cursor.fetchall()]
    membership_missing_columns = {
        "name": "TEXT",
        "payment_id": "TEXT",
        "source": "TEXT DEFAULT 'square'",
        "membership_group": "TEXT DEFAULT 'Circle'",
        "started_at": "TEXT",
        "last_payment_at": "TEXT",
        "square_customer_id": "TEXT",
        "square_subscription_id": "TEXT",
        "square_subscription_status": "TEXT",
        "membership_status_updated_at": "TEXT",
    }
    for column_name, column_type in membership_missing_columns.items():
        if column_name not in membership_columns:
            cursor.execute(f"ALTER TABLE memberships ADD COLUMN {column_name} {column_type}")
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS membership_payments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        membership_id INTEGER,
        name TEXT,
        email TEXT,
        amount REAL DEFAULT 0,
        amount_cents INTEGER DEFAULT 0,
        payment_id TEXT UNIQUE,
        source TEXT DEFAULT 'square',
        paid_at TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    ensure_column("membership_payments", "membership_id", "INTEGER")
    ensure_column("membership_payments", "amount", "REAL DEFAULT 0")
    ensure_column("membership_payments", "amount_cents", "INTEGER DEFAULT 0")
    ensure_column("membership_payments", "paid_at", "TEXT")

    ensure_column("memberships", "name", "TEXT")
    ensure_column("memberships", "payment_id", "TEXT")
    ensure_column("memberships", "source", "TEXT DEFAULT 'square'")
    try:
        cursor.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS idx_memberships_payment_id
        ON memberships(payment_id)
        """)
    except sqlite3.IntegrityError:
        print("[db] skipped unique membership payment index because some payment ids are already reused")

    # EVENT REQUESTS
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_requests (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT,
        status TEXT DEFAULT 'New'
    )
    """)
    ensure_column("event_requests", "created_at", "TEXT DEFAULT CURRENT_TIMESTAMP")
    ensure_column("event_requests", "archived", "INTEGER DEFAULT 0")
    ensure_column("event_requests", "archived_at", "TEXT")

    # EVENT VOTES ✅ (FIXED INDENT)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_votes (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT UNIQUE,
        votes INTEGER DEFAULT 0
    )
    """)

    # ✅ SEED VOTING OPTIONS
    vinyl_options = [
        "Grown and Sexy Ball",
        "Line Dancing",
        "Afrobeats",
        "Live Bands",
        "Open Mic"
    ]

    for option in vinyl_options:
        cursor.execute("""
            INSERT INTO event_votes (event_name, votes)
            SELECT ?, 0
            WHERE NOT EXISTS (
                SELECT 1 FROM event_votes WHERE event_name = ?
            )
        """, (option, option))

    # TICKET TABLE ✅ (FIXED POSITION)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS ticket_types (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT,
        ticket_name TEXT,
        price REAL,
        max_quantity INTEGER,
        sold INTEGER DEFAULT 0
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS square_payment_log (
        payment_id TEXT PRIMARY KEY,
        category TEXT,
        amount_cents INTEGER,
        tip_cents INTEGER DEFAULT 0,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS square_sync_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        last_attempt_at TEXT,
        last_success_at TEXT,
        last_error TEXT,
        last_summary TEXT,
        payments_seen INTEGER DEFAULT 0,
        payments_imported INTEGER DEFAULT 0
    )
    """)

    cursor.execute("PRAGMA table_info(square_payment_log)")
    square_payment_log_columns = [row[1] for row in cursor.fetchall()]
    if "tip_cents" not in square_payment_log_columns:
        cursor.execute("ALTER TABLE square_payment_log ADD COLUMN tip_cents INTEGER DEFAULT 0")

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS square_unmapped_payments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        payment_id TEXT NOT NULL,
        line_uid TEXT,
        amount_cents INTEGER DEFAULT 0,
        email TEXT,
        reason TEXT,
        item_name TEXT,
        variation_name TEXT,
        catalog_object_id TEXT,
        variation_catalog_object_id TEXT,
        receipt_number TEXT,
        status TEXT DEFAULT 'Unmapped',
        resolved_event_name TEXT,
        resolved_ticket_type TEXT,
        resolved_at TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(payment_id, line_uid)
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS merch_orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL UNIQUE,
        customer_name TEXT NOT NULL,
        customer_email TEXT NOT NULL,
        customer_phone TEXT,
        fulfillment_method TEXT NOT NULL,
        shipping_address_1 TEXT,
        shipping_address_2 TEXT,
        shipping_city TEXT,
        shipping_state TEXT,
        shipping_zip TEXT,
        cart_json TEXT NOT NULL,
        subtotal_cents INTEGER NOT NULL DEFAULT 0,
        shipping_cents INTEGER NOT NULL DEFAULT 0,
        tax_cents INTEGER NOT NULL DEFAULT 0,
        total_cents INTEGER NOT NULL DEFAULT 0,
        square_order_id TEXT,
        square_payment_link_id TEXT,
        square_payment_url TEXT,
        square_payment_id TEXT,
        payment_status TEXT NOT NULL DEFAULT 'Pending',
        order_status TEXT NOT NULL DEFAULT 'New',
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        paid_at TEXT
    )
    """)

    cursor.execute("PRAGMA table_info(merch_orders)")
    merch_order_columns = [row[1] for row in cursor.fetchall()]

    if "confirmation_email_sent_at" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN confirmation_email_sent_at TEXT
            """
        )

    if "owner_notification_sent_at" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN owner_notification_sent_at TEXT
            """
        )

    if "complimentary_reason" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN complimentary_reason TEXT
            """
        )

    if "manual_payment_method" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN manual_payment_method TEXT
            """
        )

    if "manual_payment_notes" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN manual_payment_notes TEXT
            """
        )

    if "shipping_carrier" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN shipping_carrier TEXT
            """
        )

    if "tracking_number" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN tracking_number TEXT
            """
        )

    if "tracking_url" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN tracking_url TEXT
            """
        )

    if "ready_email_sent_at" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN ready_email_sent_at TEXT
            """
        )

    if "shipped_email_sent_at" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN shipped_email_sent_at TEXT
            """
        )

    if "completed_email_sent_at" not in merch_order_columns:
        cursor.execute(
            """
            ALTER TABLE merch_orders
            ADD COLUMN completed_email_sent_at TEXT
            """
        )

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_merch_orders_email
    ON merch_orders(customer_email)
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_merch_orders_payment_status
    ON merch_orders(payment_status)
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS ticket_orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL UNIQUE,
        event_name TEXT NOT NULL,
        customer_name TEXT NOT NULL,
        customer_email TEXT NOT NULL,
        customer_phone TEXT,
        tickets_json TEXT NOT NULL,
        subtotal_cents INTEGER NOT NULL DEFAULT 0,
        tax_cents INTEGER NOT NULL DEFAULT 0,
        total_cents INTEGER NOT NULL DEFAULT 0,
        total_ticket_quantity INTEGER NOT NULL DEFAULT 0,
        square_order_id TEXT,
        square_payment_link_id TEXT,
        square_payment_url TEXT,
        square_payment_id TEXT,
        payment_status TEXT NOT NULL DEFAULT 'Pending',
        order_status TEXT NOT NULL DEFAULT 'New',
        confirmation_email_sent_at TEXT,
        tickets_created_at TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        paid_at TEXT
    )
    """)

    ensure_column("ticket_orders", "event_date", "TEXT")

    # Inventory reservations for Battle of the DJs Part 4.
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS part4_ticket_reservations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL,
        ticket_type TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(quantity > 0),
        status TEXT NOT NULL DEFAULT 'Held',
        square_payment_link_id TEXT,
        expires_at TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(order_number, ticket_type)
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_part4_reservations_status
    ON part4_ticket_reservations(status, expires_at)
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS quiet_storm_room_reservations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL UNIQUE,
        ticket_type TEXT NOT NULL DEFAULT 'private_room',
        quantity INTEGER NOT NULL CHECK(quantity = 1),
        status TEXT NOT NULL DEFAULT 'Held',
        square_payment_link_id TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    # Butta Team Reunion inventory reservations.
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS butta_team_reservations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL,
        ticket_type TEXT NOT NULL CHECK(ticket_type IN ('early', 'ga')),
        quantity INTEGER NOT NULL CHECK(quantity > 0),
        status TEXT NOT NULL DEFAULT 'Held',
        square_payment_link_id TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(order_number, ticket_type)
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_butta_team_reservations_status
    ON butta_team_reservations(ticket_type, status)
    """)

    # Saturday Spin inventory reservations.
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS saturday_spin_reservations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL,
        ticket_type TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(quantity > 0),
        status TEXT NOT NULL DEFAULT 'Held',
        square_payment_link_id TEXT,
        expires_at TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(order_number, ticket_type)
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_saturday_spin_reservations_status
    ON saturday_spin_reservations(status, expires_at)
    """)

    # Friday Reset reservations are tracked separately for each event date.
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS friday_reset_reservations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_number TEXT NOT NULL,
        event_date TEXT NOT NULL,
        ticket_type TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(quantity > 0),
        status TEXT NOT NULL DEFAULT 'Held',
        square_payment_link_id TEXT,
        expires_at TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(order_number, ticket_type)
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_friday_reset_reservations_inventory
    ON friday_reset_reservations(event_date, status, expires_at)
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_ticket_orders_event
    ON ticket_orders(event_name)
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_ticket_orders_email
    ON ticket_orders(customer_email)
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_ticket_orders_payment_status
    ON ticket_orders(payment_status)
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_expenses (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL,
        category TEXT NOT NULL,
        amount_cents INTEGER NOT NULL,
        notes TEXT,
        payment_method TEXT DEFAULT 'Other',
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_cash_revenue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL,
        category TEXT NOT NULL,
        amount_cents INTEGER NOT NULL,
        notes TEXT,
        quantity INTEGER DEFAULT 0,
        event_date TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)
    ensure_column("event_cash_revenue", "event_date", "TEXT")

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS business_revenue (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        category TEXT NOT NULL,
        amount_cents INTEGER NOT NULL,
        notes TEXT,
        revenue_date TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS business_expenses (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        category TEXT NOT NULL,
        amount_cents INTEGER NOT NULL,
        notes TEXT,
        expense_date TEXT,
        payment_method TEXT DEFAULT 'Other',
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)
    # Extra bookkeeping fields. Added only when missing, so older rows stay intact.
    ensure_column("event_expenses", "expense_date", "TEXT")
    ensure_column("event_expenses", "vendor", "TEXT")
    ensure_column("event_expenses", "receipt_filename", "TEXT")
    ensure_column("event_expenses", "receipt_original_name", "TEXT")
    ensure_column("business_expenses", "vendor", "TEXT")
    ensure_column("business_expenses", "receipt_filename", "TEXT")
    ensure_column("business_expenses", "receipt_original_name", "TEXT")

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_tickets (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        email TEXT NOT NULL,
        ticket_type TEXT NOT NULL,
        amount_cents INTEGER NOT NULL,
        ticket_id TEXT NOT NULL UNIQUE,
        status TEXT NOT NULL DEFAULT 'not_checked_in',
        payment_id TEXT NOT NULL UNIQUE,
        checkin_url TEXT NOT NULL,
        qr_url TEXT NOT NULL,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        checked_in_at TEXT
    )
    """)
    ensure_column("event_tickets", "ticket_email_sent_at", "TEXT")
    ensure_column("event_tickets", "event_name", "TEXT")
    ensure_column("event_tickets", "event_date", "TEXT")
    ensure_column("event_tickets", "free_shot_eligible", "INTEGER DEFAULT 0")
    ensure_column("event_tickets", "checked_in", "INTEGER DEFAULT 0")
    ensure_column("event_tickets", "checked_in_count", "INTEGER DEFAULT 0")

    # Refund tracking
    ensure_column("event_tickets", "refund_status", "TEXT DEFAULT 'Not Refunded'")
    ensure_column("event_tickets", "refunded_amount_cents", "INTEGER DEFAULT 0")
    ensure_column("event_tickets", "refund_reason", "TEXT")
    ensure_column("event_tickets", "square_refund_id", "TEXT")
    ensure_column("event_tickets", "refund_requested_at", "TEXT")
    ensure_column("event_tickets", "refunded_at", "TEXT")

    # Mixed-payment ticket email delivery tracking.
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS mixed_ticket_email_claims (
        ticket_id TEXT PRIMARY KEY,
        payment_id TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending'
            CHECK (status IN (
                'pending', 'sending', 'sent',
                'failed', 'needs_review'
            )),
        claim_token TEXT,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        claimed_at TEXT,
        sent_at TEXT,
        last_error TEXT,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_mixed_ticket_email_payment
    ON mixed_ticket_email_claims (payment_id, status)
    """)


    cursor.execute("""
    CREATE TABLE IF NOT EXISTS ticket_refunds (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        square_refund_id TEXT UNIQUE,
        idempotency_key TEXT NOT NULL UNIQUE,
        square_payment_id TEXT NOT NULL,
        event_name TEXT,
        customer_name TEXT,
        customer_email TEXT,
        amount_cents INTEGER NOT NULL,
        reason TEXT,
        status TEXT NOT NULL DEFAULT 'PENDING',
        ticket_ids_json TEXT NOT NULL,
        requested_by TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
        completed_at TEXT
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_ticket_refunds_payment
    ON ticket_refunds (square_payment_id, created_at)
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL UNIQUE,
        event_date TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'Upcoming',
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)
    ensure_column("events", "notes", "TEXT")

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_ticket_rules (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL,
        ticket_type TEXT NOT NULL,
        guests_per_ticket INTEGER NOT NULL DEFAULT 1,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    # Ensure current website events are available to the admin Events dashboard.
    # These inserts only fill missing setup/rules; owner-managed settings are not overwritten.
    admin_event_seeds = [
        ("Durham’s Hip Hop Legends: Butta Team Reunion", "2027-02-28", "Upcoming"),
        ("All-Women Battle of the DJs", "2026-10-25", "Upcoming"),
        ("The Friday Reset", "2026-10-16", "Upcoming"),
        ("Quiet Storm Live — Neo Soul Meets R&B", "2026-12-12", "Upcoming"),
        ("Battle of the DJs Part 4", "2026-11-22", "Upcoming"),
        ("The Saturday Spin — The Jukebox Takeover", "2026-11-21", "Upcoming"),
    ]

    for event_name, event_date, event_status in admin_event_seeds:
        cursor.execute(
            """
            INSERT INTO events (name, event_date, status)
            SELECT ?, ?, ?
            WHERE NOT EXISTS (
                SELECT 1
                FROM events
                WHERE name = ?
            )
            """,
            (event_name, event_date, event_status, event_name),
        )

    admin_ticket_rule_seeds = {
        "Durham’s Hip Hop Legends: Butta Team Reunion": [
            ("Early Bird", 1),
            ("General Admission", 1),
        ],
        "All-Women Battle of the DJs": [
            ("Early Bird", 1),
            ("General Admission", 1),
            ("Regular VIP Section", 6),
            ("Premium VIP Section", 6),
            ("DJ VIP Section", 6),
        ],
        "The Friday Reset": [
            ("General Admission", 1),
        ],
        "Battle of the DJs Part 4": [
            ("Early Bird", 1),
            ("General Admission", 1),
            ("Flash Sale General Admission", 1),
            ("VIP Booth", 6),
            ("Flash Sale VIP Booth", 6),
        ],
        "Quiet Storm Live — Neo Soul Meets R&B": [
            ("General Admission", 1),
            ("Couch Seating", 3),
            ("VIP Booth", 5),
            ("VIP Private Room Experience", 15),
        ],
        "The Saturday Spin — The Jukebox Takeover": [
            ("Flash Sale General Admission", 1),
            ("General Admission", 1),
        ],
    }

    for event_name, ticket_rules in admin_ticket_rule_seeds.items():
        for ticket_type, guests_per_ticket in ticket_rules:
            cursor.execute(
                """
                INSERT INTO event_ticket_rules (
                    event_name,
                    ticket_type,
                    guests_per_ticket
                )
                SELECT ?, ?, ?
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM event_ticket_rules
                    WHERE event_name = ?
                      AND ticket_type = ?
                )
                """,
                (
                    event_name,
                    ticket_type,
                    guests_per_ticket,
                    event_name,
                    ticket_type,
                ),
            )

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS event_square_mappings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL,
        square_item_name TEXT NOT NULL,
        ticket_type TEXT NOT NULL,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS eventbrite_event_mappings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT NOT NULL,
        eventbrite_event_id TEXT,
        eventbrite_event_name TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS contact_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source_lead_id INTEGER,
        category TEXT NOT NULL,
        name TEXT,
        email TEXT,
        phone TEXT,
        contact_type TEXT,
        details TEXT,
        status TEXT DEFAULT 'New',
        notes TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS message_replies (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        lead_id INTEGER NOT NULL,
        recipient_email TEXT NOT NULL,
        subject TEXT NOT NULL,
        reply_body TEXT NOT NULL,
        sent_by TEXT,
        delivery_status TEXT DEFAULT 'Sent',
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY (lead_id) REFERENCES leads(id)
    )
    """)

    cursor.execute("""
    CREATE INDEX IF NOT EXISTS idx_message_replies_lead
    ON message_replies (lead_id, created_at)
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS webhook_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source TEXT NOT NULL,
        event_id TEXT,
        event_type TEXT,
        note TEXT,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS attendees (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_name TEXT,
        name TEXT,
        customer_name TEXT,
        ticket_type TEXT,
        quantity INTEGER DEFAULT 1,
        checked_in_count INTEGER DEFAULT 0,
        status TEXT DEFAULT 'Not Checked In',
        created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
    """)
    ensure_column("attendees", "customer_name", "TEXT")
    ensure_column("attendees", "quantity", "INTEGER DEFAULT 1")
    ensure_column("attendees", "checked_in_count", "INTEGER DEFAULT 0")
    ensure_column("attendees", "created_at", "TEXT")
    cursor.execute(
        """
        UPDATE attendees
        SET customer_name = COALESCE(NULLIF(TRIM(customer_name), ''), name)
        WHERE COALESCE(TRIM(customer_name), '') = ''
        """
    )
    cursor.execute(
        """
        UPDATE attendees
        SET quantity = CASE
            WHEN quantity IS NULL OR quantity < 1 THEN 1
            ELSE quantity
        END
        """
    )
    cursor.execute(
        """
        UPDATE attendees
        SET checked_in_count = CASE
            WHEN checked_in_count IS NULL OR checked_in_count < 0 THEN
                CASE WHEN LOWER(COALESCE(status, '')) = 'checked in' THEN 1 ELSE 0 END
            WHEN checked_in_count > quantity THEN quantity
            ELSE checked_in_count
        END
        """
    )
    cursor.execute(
        """
        UPDATE attendees
        SET status = CASE
            WHEN checked_in_count <= 0 THEN 'Not Checked In'
            WHEN checked_in_count >= quantity THEN 'Checked In'
            ELSE 'Partially Checked In'
        END
        """
    )
    cursor.execute(
        """
        UPDATE attendees
        SET created_at = COALESCE(NULLIF(TRIM(created_at), ''), CURRENT_TIMESTAMP)
        WHERE created_at IS NULL OR TRIM(created_at) = ''
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS mass_email_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            category TEXT,
            subject TEXT,
            recipients_count INTEGER DEFAULT 0,
            attachments_count INTEGER DEFAULT 0,
            sent_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
        """
    )

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS email_campaigns (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            campaign_name TEXT NOT NULL,
            audience TEXT NOT NULL,
            individual_email TEXT,
            subject TEXT NOT NULL,
            preview_text TEXT,
            email_heading TEXT,
            body TEXT NOT NULL,
            button_text TEXT,
            button_url TEXT,
            image_filename TEXT,
            image_data BLOB,
            image_mimetype TEXT,
            status TEXT DEFAULT 'Draft',
            recipients_count INTEGER DEFAULT 0,
            sent_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
            sent_at TEXT
        )
        """
    )

    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS gallery_uploads (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_slug TEXT NOT NULL,
            original_filename TEXT,
            stored_filename TEXT NOT NULL UNIQUE,
            caption TEXT,
            sort_order INTEGER DEFAULT 0,
            is_visible INTEGER DEFAULT 1,
            is_cover INTEGER DEFAULT 0,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
        """
    )

    cursor.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_gallery_uploads_event
        ON gallery_uploads (
            event_slug,
            is_visible,
            sort_order,
            created_at
        )
        """
    )

    # SEED TICKETS
    tickets = [
        ("Durham’s Hip Hop Legends: Butta Team Reunion", "Early Bird", 15, 50),
        ("Durham’s Hip Hop Legends: Butta Team Reunion", "General Admission", 20, 150),
        ("Quiet Storm Live — Neo Soul Meets R&B", "VIP Private Room Experience", 350, 1),
        ("Battle of the DJs Part 4", "Flash Sale General Admission", 10, 340),
        ("Battle of the DJs Part 4", "Early Bird", 15, 30),
        ("Battle of the DJs Part 4", "General Admission", 18, 340),
        ("Battle of the DJs Part 4", "VIP Booth", 250, 3),
        ("Battle of the DJs", "Early Bird", 13, 30),
        ("Battle of the DJs", "General Admission", 18, 366),
        ("Battle of the DJs", "VIP Section", 175, 6),
        ("Battle of the DJs", "DJ VIP Section", 200, 3),
        ("Part 2 - The Quiet Storm Live", "Early Bird", 13, 30),
        ("Part 2 - The Quiet Storm Live", "General Admission", 18, 366),
        ("Part 2 - The Quiet Storm Live", "VIP Section", 175, 6),
        ("Part 2 - The Quiet Storm Live", "DJ VIP Section", 200, 3),
    ]

    for event, name, price, max_q in tickets:
        cursor.execute("""
        INSERT INTO ticket_types (event_name, ticket_name, price, max_quantity)
        SELECT ?, ?, ?, ?
        WHERE NOT EXISTS (
            SELECT 1 FROM ticket_types 
            WHERE event_name = ? AND ticket_name = ?
        )
        """, (event, name, price, max_q, event, name))

    # Older databases had split admissions out of this pool.
    # Put them back on the shared 340 general-admission tickets. There is no separate flash-sale cap.
    cursor.execute(
        """
        UPDATE ticket_types
        SET max_quantity = 340
        WHERE event_name = ?
          AND ticket_name = ?
          AND max_quantity = 315
        """,
        ("Battle of the DJs Part 4", "General Admission"),
    )

    seed_vip_signups_from_csv(cursor)

    # Ensure historical membership record exists on deploy.
    cursor.execute(
        """
        INSERT INTO leads (type, name, email, details, status, archived, archived_at, created_at)
        SELECT 'Membership Signup', 'Keeva Nichols', 'keevanichols@gmail.com',
               'Imported historical membership purchase', 'Active', 0, NULL, CURRENT_TIMESTAMP
        WHERE NOT EXISTS (
            SELECT 1 FROM leads
            WHERE type = 'Membership Signup'
              AND LOWER(COALESCE(email, '')) = 'keevanichols@gmail.com'
        )
        """
    )
    cursor.execute(
        """
        UPDATE leads
        SET name = 'Keeva Nichols',
            status = 'Active',
            archived = 0,
            archived_at = NULL
        WHERE type = 'Membership Signup'
          AND LOWER(COALESCE(email, '')) = 'keevanichols@gmail.com'
        """
    )

    cursor.execute(
        """
        INSERT INTO memberships (name, email, amount, status, source)
        SELECT 'Keeva Nichols', 'keevanichols@gmail.com', 10.0, 'Active', 'manual-import'
        WHERE NOT EXISTS (
            SELECT 1 FROM memberships
            WHERE LOWER(COALESCE(email, '')) = 'keevanichols@gmail.com'
        )
        """
    )
    cursor.execute(
        """
        UPDATE memberships
        SET name = 'Keeva Nichols',
            status = 'Active'
        WHERE LOWER(COALESCE(email, '')) = 'keevanichols@gmail.com'
        """
    )

    conn.commit()
    conn.close()

def purchase_ticket(event_name, ticket_name):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT sold, max_quantity
        FROM ticket_types
        WHERE event_name = ? AND ticket_name = ?
    """, (event_name, ticket_name))

    result = cursor.fetchone()

    if result:
        sold, max_q = result

        if sold < max_q:
            cursor.execute("""
                UPDATE ticket_types
                SET sold = sold + 1
                WHERE event_name = ? AND ticket_name = ?
            """, (event_name, ticket_name))

            conn.commit()
            print("✅ Ticket purchased")
        else:
            print("❌ SOLD OUT")

    conn.close()

app = Flask(__name__)
app.secret_key = (
    os.getenv("FLASK_SECRET_KEY", "").strip()
    or os.getenv("SECRET_KEY", "").strip()
    or secrets.token_hex(32)
)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.getenv("FLASK_ENV", "").strip().lower() == "production",
)


@app.template_filter("event_date_label")
def event_date_label(value):
    """Format YYYY-MM-DD as Friday, October 16, 2026."""
    if not value:
        return ""

    try:
        parsed_date = datetime.strptime(
            str(value).strip(),
            "%Y-%m-%d",
        )
        return (
            f"{parsed_date.strftime('%A, %B')} "
            f"{parsed_date.day}, "
            f"{parsed_date.year}"
        )
    except (TypeError, ValueError):
        return str(value).strip()

@app.errorhandler(500)
def handle_internal_server_error(err):
    try:
        failing_path = request.path or ""
    except Exception:
        failing_path = ""
    print(f"[error-500] path={failing_path} err={err}")
    traceback.print_exc()

    form_paths = {
        "/contact",
        "/vip",
        "/join-membership",
        "/dj-signup",
        "/vendor-signup",
        "/event-interest",
    }
    if failing_path in form_paths:
        return render_thank_you_safe(
            "SUBMISSION RECEIVED",
            "Thanks! We received your form and our team will follow up shortly.",
        )
    return ("Internal Server Error", 500)

init_db()   # ✅ AFTER function exists
# -------------------------
# EMAIL CONFIG
# -------------------------
SQUARE_SIGNATURE_KEY = os.getenv("SQUARE_SIGNATURE_KEY", "")
SQUARE_WEBHOOK_URL = os.getenv("SQUARE_WEBHOOK_URL", "")
SQUARE_ACCESS_TOKEN = os.getenv("SQUARE_ACCESS_TOKEN", "").strip()
# Live Render deploys should talk to the real Square account unless a
# sandbox was requested on purpose. A blank value used to mean sandbox,
# which made a production token fail quietly.
_square_env_raw = os.getenv("SQUARE_ENV", "").strip().lower()
if _square_env_raw in ("production", "prod", "live"):
    SQUARE_ENV = "production"
elif _square_env_raw in ("sandbox", "test"):
    SQUARE_ENV = "sandbox"
elif os.getenv("RENDER"):
    SQUARE_ENV = "production"
else:
    SQUARE_ENV = "sandbox"
if SQUARE_ENV == "sandbox":
    SQUARE_BASE_URL = "https://connect.squareupsandbox.com"
else:
    SQUARE_BASE_URL = "https://connect.squareup.com"
SQUARE_APPLICATION_ID = os.getenv("SQUARE_APPLICATION_ID", "")
SQUARE_LOCATION_ID = os.getenv("SQUARE_LOCATION_ID", "")
BASE_URL = "https://www.jukeboxloungenc.com"
STRICT_WEBHOOK_SIGNATURE = os.getenv("STRICT_WEBHOOK_SIGNATURE", "0") == "1"
SQUARE_SKIP_WEBHOOK_SIGNATURE = os.getenv("SQUARE_SKIP_WEBHOOK_SIGNATURE", "0") == "1"
IS_PRODUCTION = os.getenv("FLASK_ENV", "").lower() == "production"
MEMBERSHIP_AMOUNT_CENTS = int(os.getenv("SQUARE_MEMBERSHIP_AMOUNT_CENTS", "0") or "0")
# 0 means "keep paging until Square has no more results."
SQUARE_SYNC_LIMIT = int(os.getenv("SQUARE_SYNC_LIMIT", "0") or "0")
SQUARE_SYNC_BEGIN_TIME = os.getenv("SQUARE_SYNC_BEGIN_TIME", "2019-01-01T00:00:00Z").strip() or "2019-01-01T00:00:00Z"
SQUARE_AUTO_SYNC_MINUTES = int(os.getenv("SQUARE_AUTO_SYNC_MINUTES", "30") or "30")
SQUARE_API_VERSION = "2025-01-23"
EVENTBRITE_PRIVATE_TOKEN = os.getenv("EVENTBRITE_PRIVATE_TOKEN", "").strip()
EVENTBRITE_ORGANIZATION_ID = os.getenv("EVENTBRITE_ORGANIZATION_ID", "").strip()
EVENTBRITE_SYNC_LIMIT = int(os.getenv("EVENTBRITE_SYNC_LIMIT", "300") or "300")
EVENTBRITE_BASE_URL = "https://www.eventbriteapi.com/v3"

print(
    "[square-sync] startup "
    f"token={'yes' if SQUARE_ACCESS_TOKEN else 'no'} "
    f"env={SQUARE_ENV} "
    f"location={os.getenv('SQUARE_LOCATION_ID', '').strip() or 'all active locations'}"
, flush=True)

WEB_TICKET_TYPES = {
    "early_bird": {"label": "Early Bird", "amount_cents": 1300},
    "general_admission": {"label": "General Admission", "amount_cents": 1800},
    "vip_section": {"label": "VIP Section", "amount_cents": 17500},
    "dj_vip_section": {"label": "DJ VIP Section", "amount_cents": 20000},
}

SQUARE_TO_DB_MAP = {
    "Battle - Early Bird General": "Early Bird",
    "Battle - General": "General Admission",
    "Battle - Door": "General Admission",
    "Battle of the DJs - General Admissions": "General Admission",
    "Battle of the DJs - Early Bird": "Early Bird",
    "Battle of the DJs": "Early Bird",
    "Juneteenth Celebration - Early Bird": "Early Bird",
    "Battle - VIP": "VIP Section",
    "Battle - VIP DJ Section": "DJ VIP Section",
    "Battle Custom VIP": "Custom VIP",
    "Birthday VIP": "Custom VIP",
    "The Jukebox Circle Membership": "Jukebox Circle Membership",
}

DISPLAY_NAME_MAP = {
    "Early Bird": "Early Bird (Limited Discounted Entry)",
    "General Admission": "General Admission",
    "VIP Section": "VIP Section (Shaded Booth for 6)",
    "DJ VIP Section": "DJ VIP Section (Upper Deck Booth for 6)",
    "Jukebox Circle Membership": "Jukebox Circle Membership",
}

CANONICAL_TICKET_TYPES = {
    "Early Bird",
    "General Admission",
    "VIP Section",
    "DJ VIP Section",
    "Custom VIP",
}

TICKET_CAPACITY = {
    "Early Bird": 30,
    "General Admission": 366,
    "VIP Section": 6,
    "DJ VIP Section": 6,
    "Custom VIP": 6,
}


def extract_square_name(payment):
    note = (payment.get("note") or "").strip()
    reference_id = (payment.get("reference_id") or "").strip()
    receipt_number = (payment.get("receipt_number") or "").strip()
    blob = " ".join(part for part in (note, reference_id, receipt_number) if part)

    for square_name in SQUARE_TO_DB_MAP.keys():
        if square_name.lower() in blob.lower():
            return square_name
    return note or reference_id or receipt_number or ""


def canonical_ticket_type_from_payment(payment):
    square_name = extract_square_name(payment)
    mapped = SQUARE_TO_DB_MAP.get(square_name)
    if mapped in CANONICAL_TICKET_TYPES:
        return mapped
    return None


def normalize_event_name(value):
    # Do not auto-match old event names from Square notes.
    # Square sync should only import events that are explicitly created and mapped
    # in the dashboard Square Mapping section.
    return ""


def event_name_from_payment(payment):
    base_blob = " ".join(
        str(part).strip().lower()
        for part in (
            payment.get("note", ""),
            payment.get("reference_id", ""),
            payment.get("receipt_number", ""),
        )
        if part
    )
    order_blob = ""
    order_id = (payment.get("order_id") or "").strip()
    if order_id:
        order = square_retrieve_order(order_id)
        line_items = order.get("line_items", []) if isinstance(order, dict) else []
        order_blob = " ".join(str((item or {}).get("name", "")).strip().lower() for item in line_items if item)
    blob = f"{base_blob} {order_blob}".strip()
    mapped = normalize_event_name(blob)
    print("[event-map] source:", blob)
    print("[event-map] mapped:", mapped)
    return mapped


def map_ticket_from_payment(payment):
    amount_cents = int((payment.get("amount_money", {}) or {}).get("amount") or 0)
    print("TICKET MAP SOURCE NOTE:", payment.get("note"))
    print("TICKET MAP SOURCE AMOUNT:", amount_cents)
    mapped = map_ticket_from_amount(amount_cents)
    print("TICKET MAP RESULT:", mapped)
    return mapped


def map_ticket_from_amount(amount_cents):
    amount = int(amount_cents or 0)
    if amount == 1200:
        return "Early Bird"
    if amount == 1300:
        return "General Admission"
    if amount == 17500:
        return "VIP Section"
    if amount == 30000:
        return "DJ VIP Section"
    return None


def is_membership_payment_from_payment(payment, amount_cents, note_blob):
    square_name = extract_square_name(payment)
    mapped = SQUARE_TO_DB_MAP.get(square_name)
    if mapped == "Jukebox Circle Membership":
        return True
    blob = " ".join(
        str(part).strip().lower()
        for part in (
            payment.get("note", ""),
            payment.get("reference_id", ""),
            payment.get("receipt_number", ""),
            note_blob or "",
        )
        if part
    )
    return is_membership_payment(amount_cents, blob)

def send_email(subject, body, to_email):
    email_address = (
        os.getenv("EMAIL_ADDRESS", "").strip()
        or os.getenv("SMTP_EMAIL_ADDRESS", "").strip()
    )
    email_password = (
        os.getenv("EMAIL_PASSWORD", "").strip()
        or os.getenv("SMTP_EMAIL_PASSWORD", "").strip()
    )
    masked_pw = ("*" * 8) if email_password else "(missing)"
    print(f"SMTP CHECK: {email_address or '(missing)'} {masked_pw}")
    if not email_address or not email_password:
        print("Email failed: SMTP credentials missing at runtime")
        return False

    try:
        msg = MIMEText(body)
        msg["Subject"] = subject
        msg["From"] = email_address
        msg["To"] = to_email

        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=10) as smtp:
            smtp.login(email_address, email_password)
            smtp.send_message(msg)
        print("Email sent ✔")
        return True
    except Exception as e:
        print("Email failed:", e)
        return False


def send_email_with_attachments(subject, body, to_email, attachments=None, flyer_inline=None, cta_text="", cta_url="", require_gmail_api=False):
    email_address = (
        os.getenv("GMAIL_SENDER_EMAIL", "").strip()
        or os.getenv("EMAIL_ADDRESS", "").strip()
        or os.getenv("SMTP_EMAIL_ADDRESS", "").strip()
        or "thejukeboxloungenc@gmail.com"
    )

    try:
        msg = MIMEMultipart("mixed")
        msg["Subject"] = subject
        msg["From"] = email_address
        msg["To"] = to_email

        related_part = MIMEMultipart("related")
        alternative_part = MIMEMultipart("alternative")
        related_part.attach(alternative_part)

        # Keep a short plain-text fallback (clients should prefer HTML alternative).
        alternative_part.attach(MIMEText(body, "plain", "utf-8"))

        attachment_count = len(attachments or [])
        safe_cta_text = (cta_text or "").strip()
        safe_cta_url = (cta_url or "").strip()
        attachments_html = ""
        if attachment_count > 0:
            attachments_html = f"""
            <div style="margin-top:16px;padding:12px;border:1px solid rgba(212,175,55,0.25);border-radius:10px;background:#0c0c0c;color:#d9d9d9;">
              📎 {attachment_count} attachment(s) included with this email.
            </div>
            """

        flyer_html = ""
        flyer_cid = None
        if flyer_inline and flyer_inline.get("content"):
            flyer_cid = make_msgid(domain="jukeboxloungenc.com")[1:-1]
            flyer_html = f"""
            <div style="margin-top:14px;">
              <img src="cid:{flyer_cid}" alt="Flyer" style="max-width:100%;height:auto;border-radius:10px;border:1px solid rgba(212,175,55,0.3);" />
            </div>
            """

        cta_html = ""
        if safe_cta_text and safe_cta_url:
            cta_html = f"""
            <div style="margin-top:16px;">
              <a href="{safe_cta_url}" target="_blank" style="display:inline-block;padding:11px 16px;border-radius:8px;background:#D4AF37;color:#111;text-decoration:none;font-weight:700;">
                {safe_cta_text}
              </a>
            </div>
            """

        signature_html = """
        <br><br>
        <p style="color:#d9d9d9;line-height:1.6;">
          See you soon,<br>
          <strong style="color:#D4AF37;">The Jukebox Lounge NC</strong>
        </p>
        """
        html_body = f"""
        <html>
          <body style="margin:0;padding:22px;background:#0a1610;font-family:Arial,sans-serif;color:#fff;">
            <div style="max-width:640px;margin:0 auto;background:linear-gradient(160deg,#102217,#0d130f);border:1px solid rgba(212,175,55,0.55);border-radius:16px;overflow:hidden;box-shadow:0 10px 30px rgba(0,0,0,0.45);">
              <div style="padding:14px 18px;background:linear-gradient(120deg,#1f4d34,#123625 45%,#1b1b1b);border-bottom:1px solid rgba(212,175,55,0.35);text-align:center;">
                <img src="https://www.jukeboxloungenc.com/static/images/hero.jpg" alt="The Jukebox Lounge NC" style="width:120px;max-width:100%;height:auto;border-radius:8px;border:1px solid rgba(212,175,55,0.65);" />
              </div>
              <div style="padding:20px 22px;color:#f4efe2;line-height:1.7;">
                <p style="margin:0 0 12px;color:#ffe7a8;font-size:17px;font-weight:700;">Jukebox Lounge Update</p>
                <p style="margin:0;">{body.replace(chr(10), '<br>')}</p>
                {flyer_html}
                {cta_html}
                {attachments_html}
                {signature_html}
              </div>
              <div style="height:8px;background:linear-gradient(90deg,#D4AF37,#f2d06b,#D4AF37);"></div>
            </div>
          </body>
        </html>
        """
        alternative_part.attach(MIMEText(html_body, "html", "utf-8"))

        if flyer_cid:
            flyer_filename = (flyer_inline.get("filename") or "flyer.jpg").strip()
            flyer_content = flyer_inline.get("content") or b""
            flyer_mime = (flyer_inline.get("mimetype") or "image/jpeg").strip().lower()
            if "/" in flyer_mime:
                flyer_main, flyer_sub = flyer_mime.split("/", 1)
            else:
                flyer_main, flyer_sub = "image", "jpeg"
            if flyer_main == "image":
                img_part = MIMEImage(flyer_content, _subtype=flyer_sub)
            else:
                img_part = MIMEApplication(flyer_content, Name=flyer_filename)
            img_part.add_header("Content-ID", f"<{flyer_cid}>")
            img_part.add_header("Content-Disposition", f'inline; filename="{flyer_filename}"')
            related_part.attach(img_part)

        # Attach the composed related/alternative body first.
        msg.attach(related_part)

        for item in (attachments or []):
            filename = (item.get("filename") or "attachment").strip()
            content = item.get("content") or b""
            if not content:
                continue
            part = MIMEApplication(content, Name=filename)
            part["Content-Disposition"] = f'attachment; filename="{filename}"'
            msg.attach(part)

        if not send_via_gmail_api(msg):
            if require_gmail_api:
                print("Email failed: Gmail API send required but unavailable.")
                return False
            # Fallback only if Gmail API is not configured yet.
            email_password = (
                os.getenv("EMAIL_PASSWORD", "").strip()
                or os.getenv("SMTP_EMAIL_PASSWORD", "").strip()
            )
            if not email_password:
                print("Email failed: Gmail API and SMTP credentials missing.")
                return False
            with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
                smtp.login(email_address, email_password)
                smtp.send_message(msg)
        print(f"[mass-email] sent to {to_email} with {len(attachments or [])} attachments")
        return True
    except Exception as e:
        print("Email failed:", e)
        return False


@app.route("/admin/leads/mass-email-send", methods=["POST"])
@requires_auth
def mass_email_send_locked():
    # Safety lock: keep production stable by forcing Gmail compose workflow.
    return {"ok": False, "error": "Backend mass send is disabled. Use Open in Gmail from VIP/Membership logs."}, 200


def send_via_gmail_api(mime_msg):
    """
    Sends message through Gmail API using OAuth credentials.
    Env required:
      GMAIL_CLIENT_ID
      GMAIL_CLIENT_SECRET
      GMAIL_REFRESH_TOKEN
      GMAIL_SENDER_EMAIL (optional, defaults to me)
    """
    if not (GoogleCredentials and GoogleRequest and google_build):
        print("[gmail-api] google client libraries not installed.")
        return False

    client_id = os.getenv("GMAIL_CLIENT_ID", "").strip()
    client_secret = os.getenv("GMAIL_CLIENT_SECRET", "").strip()
    refresh_token = os.getenv("GMAIL_REFRESH_TOKEN", "").strip()
    if not client_id or not client_secret or not refresh_token:
        print("[gmail-api] missing OAuth env vars.")
        return False

    try:
        creds = GoogleCredentials(
            token=None,
            refresh_token=refresh_token,
            token_uri="https://oauth2.googleapis.com/token",
            client_id=client_id,
            client_secret=client_secret,
            scopes=["https://www.googleapis.com/auth/gmail.send"],
        )
        creds.refresh(GoogleRequest())
        service = google_build("gmail", "v1", credentials=creds, cache_discovery=False)
        raw_message = base64.urlsafe_b64encode(mime_msg.as_bytes()).decode("utf-8")
        service.users().messages().send(userId="me", body={"raw": raw_message}).execute()
        return True
    except Exception as exc:
        print("[gmail-api] send failed:", exc)
        return False


def merch_bcc_address():
    return (
        os.getenv("MERCH_BCC_EMAIL", "").strip()
        or os.getenv("ADMIN_NOTIFICATION_EMAIL", "").strip()
        or os.getenv("ADMIN_EMAIL", "").strip()
        or "thejukeboxloungenc@gmail.com"
    )


def send_html_email(subject, to_email, plain_body, html_body, bcc_email=None):
    email_address = (
        os.getenv("EMAIL_ADDRESS", "").strip()
        or os.getenv("SMTP_EMAIL_ADDRESS", "").strip()
    )
    email_password = (
        os.getenv("EMAIL_PASSWORD", "").strip()
        or os.getenv("SMTP_EMAIL_PASSWORD", "").strip()
    )
    if not email_address or not email_password:
        print("Email failed: SMTP credentials missing at runtime")
        return False

    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = email_address
        msg["To"] = to_email
        if bcc_email and bcc_email.lower() != (to_email or "").strip().lower():
            msg["Bcc"] = bcc_email
        msg.attach(MIMEText(plain_body, "plain"))
        msg.attach(MIMEText(html_body, "html"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
            smtp.login(email_address, email_password)
            smtp.send_message(msg)
        return True
    except Exception as e:
        print("Email failed:", e)
        return False



def send_merch_order_confirmation_email(order, items):
    import html as html_lib

    recipient = str(order.get("customer_email") or "").strip().lower()
    customer_name = str(order.get("customer_name") or "Guest").strip()
    order_number = str(order.get("order_number") or "").strip()

    if not recipient or not order_number:
        return False

    def money(cents):
        try:
            return f"${int(cents or 0) / 100:,.2f}"
        except (TypeError, ValueError):
            return "$0.00"

    fulfillment_method = str(
        order.get("fulfillment_method") or "pickup"
    ).strip().lower()

    fulfillment_label = (
        "Shipping"
        if fulfillment_method == "shipping"
        else "Local Pickup"
    )

    plain_item_lines = []
    html_item_rows = []

    for item in items or []:
        name = str(item.get("name") or "Merch Item").strip()
        color = str(item.get("color") or "").strip()
        size = str(item.get("size") or "").strip()

        try:
            quantity = max(1, int(item.get("quantity") or 1))
        except (TypeError, ValueError):
            quantity = 1

        try:
            unit_price_cents = int(item.get("unit_price_cents") or 0)
        except (TypeError, ValueError):
            unit_price_cents = 0

        line_total_cents = unit_price_cents * quantity

        plain_item_lines.append(
            f"{quantity} × {name} — {color}, {size} — "
            f"{money(line_total_cents)}"
        )

        html_item_rows.append(
            f"""
            <tr>
              <td style="padding:14px 8px;border-bottom:1px solid #292929;">
                <div style="font-size:15px;font-weight:700;color:#ffffff;">
                  {html_lib.escape(name)}
                </div>
                <div style="margin-top:5px;font-size:13px;color:#bdbdbd;">
                  {html_lib.escape(color)} · Size {html_lib.escape(size)}
                </div>
              </td>
              <td style="padding:14px 8px;border-bottom:1px solid #292929;text-align:center;color:#ffffff;">
                {quantity}
              </td>
              <td style="padding:14px 8px;border-bottom:1px solid #292929;text-align:right;color:#d4af37;font-weight:700;">
                {money(line_total_cents)}
              </td>
            </tr>
            """
        )

    shipping_address_plain = ""
    shipping_address_html = ""

    if fulfillment_method == "shipping":
        address_parts = [
            str(order.get("shipping_address_1") or "").strip(),
            str(order.get("shipping_address_2") or "").strip(),
            ", ".join(
                part
                for part in [
                    str(order.get("shipping_city") or "").strip(),
                    " ".join(
                        part
                        for part in [
                            str(order.get("shipping_state") or "").strip(),
                            str(order.get("shipping_zip") or "").strip(),
                        ]
                        if part
                    ),
                ]
                if part
            ),
        ]
        address_parts = [part for part in address_parts if part]

        shipping_address_plain = "\nShipping address:\n" + "\n".join(
            address_parts
        )

        shipping_address_html = (
            '<div style="margin-top:8px;color:#dddddd;line-height:1.6;">'
            + "<br>".join(
                html_lib.escape(part) for part in address_parts
            )
            + "</div>"
        )

    subtotal_cents = int(order.get("subtotal_cents") or 0)
    shipping_cents = int(order.get("shipping_cents") or 0)
    total_cents = int(order.get("total_cents") or 0)

    subject = f"Your Jukebox Lounge Order Is Confirmed — {order_number}"

    plain_body = (
        f"Hi {customer_name},\n\n"
        "Thank you for shopping with The Jukebox Lounge NC.\n"
        "Your payment was successful and your merch order is now being processed.\n\n"
        f"Order number: {order_number}\n"
        f"Fulfillment: {fulfillment_label}\n\n"
        "Order details:\n"
        + "\n".join(plain_item_lines)
        + "\n\n"
        f"Subtotal: {money(subtotal_cents)}\n"
        f"Shipping: {money(shipping_cents)}\n"
        f"Total: {money(total_cents)}\n"
        + shipping_address_plain
        + "\n\n"
        "All merchandise is made to order. Please allow 7–14 business days "
        "for production before shipping or pickup.\n\n"
        "The Jukebox Lounge NC\n"
        "Where Music, Culture, and Community Meet"
    )

    html_body = f"""
    <!doctype html>
    <html>
      <body style="margin:0;padding:0;background:#080808;font-family:Arial,Helvetica,sans-serif;color:#ffffff;">
        <div style="padding:28px 12px;background:#080808;">
          <div style="max-width:650px;margin:0 auto;background:#111111;border:1px solid #3b3217;border-radius:18px;overflow:hidden;">

            <div style="padding:30px 24px;text-align:center;background:linear-gradient(145deg,#191919,#080808);border-bottom:1px solid #3b3217;">
              <div style="font-size:12px;letter-spacing:4px;text-transform:uppercase;color:#d4af37;">
                The Jukebox Lounge NC
              </div>
              <h1 style="margin:12px 0 6px;font-family:Georgia,serif;font-size:30px;color:#ffffff;">
                Order Confirmed
              </h1>
              <p style="margin:0;color:#bdbdbd;font-size:14px;">
                Where Music, Culture, and Community Meet
              </p>
            </div>

            <div style="padding:28px 24px;">
              <p style="margin:0 0 14px;font-size:17px;line-height:1.6;color:#ffffff;">
                Hi {html_lib.escape(customer_name)},
              </p>

              <p style="margin:0 0 22px;font-size:15px;line-height:1.7;color:#d0d0d0;">
                Thank you for shopping with The Jukebox Lounge NC.
                Your payment was successful, and your merchandise order
                is now being processed.
              </p>

              <div style="padding:18px;background:#181818;border:1px solid #302a16;border-radius:12px;">
                <table role="presentation" style="width:100%;border-collapse:collapse;">
                  <tr>
                    <td style="padding:4px 0;color:#999999;font-size:13px;">
                      Order number
                    </td>
                    <td style="padding:4px 0;text-align:right;color:#d4af37;font-size:14px;font-weight:700;">
                      {html_lib.escape(order_number)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:4px 0;color:#999999;font-size:13px;">
                      Fulfillment
                    </td>
                    <td style="padding:4px 0;text-align:right;color:#ffffff;font-size:14px;">
                      {html_lib.escape(fulfillment_label)}
                    </td>
                  </tr>
                </table>
                {shipping_address_html}
              </div>

              <h2 style="margin:28px 0 10px;font-family:Georgia,serif;font-size:21px;color:#ffffff;">
                Your Order
              </h2>

              <table role="presentation" style="width:100%;border-collapse:collapse;">
                <thead>
                  <tr>
                    <th style="padding:10px 8px;text-align:left;border-bottom:1px solid #4a3e1b;color:#d4af37;font-size:12px;text-transform:uppercase;letter-spacing:1px;">
                      Item
                    </th>
                    <th style="padding:10px 8px;text-align:center;border-bottom:1px solid #4a3e1b;color:#d4af37;font-size:12px;text-transform:uppercase;letter-spacing:1px;">
                      Qty
                    </th>
                    <th style="padding:10px 8px;text-align:right;border-bottom:1px solid #4a3e1b;color:#d4af37;font-size:12px;text-transform:uppercase;letter-spacing:1px;">
                      Total
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {''.join(html_item_rows)}
                </tbody>
              </table>

              <div style="margin-top:18px;padding:18px;background:#181818;border-radius:12px;">
                <table role="presentation" style="width:100%;border-collapse:collapse;">
                  <tr>
                    <td style="padding:5px 0;color:#aaaaaa;">Subtotal</td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {money(subtotal_cents)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:5px 0;color:#aaaaaa;">Shipping</td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {money(shipping_cents)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding-top:12px;border-top:1px solid #353535;color:#ffffff;font-size:17px;font-weight:700;">
                      Order Total
                    </td>
                    <td style="padding-top:12px;border-top:1px solid #353535;text-align:right;color:#d4af37;font-size:20px;font-weight:700;">
                      {money(total_cents)}
                    </td>
                  </tr>
                </table>
              </div>

              <div style="margin-top:24px;padding:18px;border-left:3px solid #d4af37;background:#16140d;border-radius:8px;">
                <div style="font-size:14px;font-weight:700;color:#ffffff;">
                  Made to order
                </div>
                <div style="margin-top:5px;font-size:13px;line-height:1.6;color:#c7c7c7;">
                  Please allow 7–14 business days for production before
                  your order is shipped or ready for pickup.
                </div>
              </div>
            </div>

            <div style="padding:22px;text-align:center;background:#090909;border-top:1px solid #292929;">
              <div style="font-family:Georgia,serif;font-size:16px;color:#d4af37;">
                The Jukebox Lounge NC
              </div>
              <div style="margin-top:6px;font-size:12px;color:#777777;">
                Thank you for supporting the lounge.
              </div>
            </div>

          </div>
        </div>
      </body>
    </html>
    """

    return send_html_email(
        subject,
        recipient,
        plain_body,
        html_body,
        bcc_email=merch_bcc_address(),
    )


def send_merch_owner_notification_email(order, items):
    import html as html_lib

    admin_email = (
        os.getenv("ADMIN_NOTIFICATION_EMAIL", "").strip()
        or os.getenv("ADMIN_EMAIL", "").strip()
        or "thejukeboxloungenc@gmail.com"
    )

    order_number = str(order.get("order_number") or "").strip()
    customer_name = str(order.get("customer_name") or "Guest").strip()
    customer_email = str(order.get("customer_email") or "").strip()
    customer_phone = str(order.get("customer_phone") or "").strip()

    if not admin_email or not order_number:
        return False

    def money(cents):
        try:
            return f"${int(cents or 0) / 100:,.2f}"
        except (TypeError, ValueError):
            return "$0.00"

    fulfillment_method = str(
        order.get("fulfillment_method") or "pickup"
    ).strip().lower()

    fulfillment_label = (
        "Shipping"
        if fulfillment_method == "shipping"
        else "Local Pickup"
    )

    plain_item_lines = []
    html_item_rows = []

    for item in items or []:
        name = str(item.get("name") or "Merch Item").strip()
        color = str(item.get("color") or "").strip()
        size = str(item.get("size") or "").strip()

        try:
            quantity = max(1, int(item.get("quantity") or 1))
        except (TypeError, ValueError):
            quantity = 1

        try:
            unit_price_cents = int(item.get("unit_price_cents") or 0)
        except (TypeError, ValueError):
            unit_price_cents = 0

        line_total_cents = unit_price_cents * quantity

        plain_item_lines.append(
            f"{quantity} × {name} — {color}, {size} — "
            f"{money(line_total_cents)}"
        )

        html_item_rows.append(
            f"""
            <tr>
              <td style="padding:13px 8px;border-bottom:1px solid #303030;">
                <div style="font-size:15px;font-weight:700;color:#ffffff;">
                  {html_lib.escape(name)}
                </div>
                <div style="margin-top:5px;font-size:13px;color:#bdbdbd;">
                  {html_lib.escape(color)} · Size {html_lib.escape(size)}
                </div>
              </td>
              <td style="padding:13px 8px;border-bottom:1px solid #303030;text-align:center;color:#ffffff;">
                {quantity}
              </td>
              <td style="padding:13px 8px;border-bottom:1px solid #303030;text-align:right;color:#d4af37;font-weight:700;">
                {money(line_total_cents)}
              </td>
            </tr>
            """
        )

    address_parts = []

    if fulfillment_method == "shipping":
        address_parts = [
            str(order.get("shipping_address_1") or "").strip(),
            str(order.get("shipping_address_2") or "").strip(),
            ", ".join(
                part
                for part in [
                    str(order.get("shipping_city") or "").strip(),
                    " ".join(
                        part
                        for part in [
                            str(order.get("shipping_state") or "").strip(),
                            str(order.get("shipping_zip") or "").strip(),
                        ]
                        if part
                    ),
                ]
                if part
            ),
        ]
        address_parts = [part for part in address_parts if part]

    address_plain = (
        "\nShipping address:\n" + "\n".join(address_parts)
        if address_parts
        else ""
    )

    address_html = (
        "<br>".join(html_lib.escape(part) for part in address_parts)
        if address_parts
        else "Customer selected local pickup."
    )

    subtotal_cents = int(order.get("subtotal_cents") or 0)
    shipping_cents = int(order.get("shipping_cents") or 0)
    total_cents = int(order.get("total_cents") or 0)

    subject = f"New Merch Order Received — {order_number}"

    plain_body = (
        "A new paid merchandise order has been received.\n\n"
        f"Order number: {order_number}\n"
        f"Customer: {customer_name}\n"
        f"Email: {customer_email}\n"
        f"Phone: {customer_phone}\n"
        f"Fulfillment: {fulfillment_label}\n"
        + address_plain
        + "\n\nOrder details:\n"
        + "\n".join(plain_item_lines)
        + "\n\n"
        f"Subtotal: {money(subtotal_cents)}\n"
        f"Shipping: {money(shipping_cents)}\n"
        f"Total paid: {money(total_cents)}\n\n"
        "Order status: Processing"
    )

    html_body = f"""
    <!doctype html>
    <html>
      <body style="margin:0;padding:0;background:#080808;font-family:Arial,Helvetica,sans-serif;color:#ffffff;">
        <div style="padding:28px 12px;background:#080808;">
          <div style="max-width:650px;margin:0 auto;background:#111111;border:1px solid #3b3217;border-radius:18px;overflow:hidden;">

            <div style="padding:28px 24px;text-align:center;background:linear-gradient(145deg,#1b1b1b,#080808);border-bottom:1px solid #3b3217;">
              <div style="font-size:12px;letter-spacing:4px;text-transform:uppercase;color:#d4af37;">
                The Jukebox Lounge NC
              </div>
              <h1 style="margin:12px 0 6px;font-family:Georgia,serif;font-size:29px;color:#ffffff;">
                New Merch Order
              </h1>
              <p style="margin:0;color:#bdbdbd;font-size:14px;">
                Payment confirmed and ready for processing
              </p>
            </div>

            <div style="padding:28px 24px;">
              <div style="padding:18px;background:#181818;border:1px solid #302a16;border-radius:12px;">
                <table role="presentation" style="width:100%;border-collapse:collapse;">
                  <tr>
                    <td style="padding:5px 0;color:#999999;font-size:13px;">
                      Order number
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#d4af37;font-weight:700;">
                      {html_lib.escape(order_number)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:5px 0;color:#999999;font-size:13px;">
                      Customer
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {html_lib.escape(customer_name)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:5px 0;color:#999999;font-size:13px;">
                      Email
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {html_lib.escape(customer_email)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:5px 0;color:#999999;font-size:13px;">
                      Phone
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {html_lib.escape(customer_phone)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:5px 0;color:#999999;font-size:13px;">
                      Fulfillment
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {html_lib.escape(fulfillment_label)}
                    </td>
                  </tr>
                </table>
              </div>

              <div style="margin-top:18px;padding:16px;background:#151515;border-radius:10px;">
                <div style="font-size:12px;text-transform:uppercase;letter-spacing:1px;color:#d4af37;">
                  Fulfillment details
                </div>
                <div style="margin-top:8px;color:#dddddd;line-height:1.6;font-size:14px;">
                  {address_html}
                </div>
              </div>

              <h2 style="margin:28px 0 10px;font-family:Georgia,serif;font-size:21px;color:#ffffff;">
                Order Items
              </h2>

              <table role="presentation" style="width:100%;border-collapse:collapse;">
                <thead>
                  <tr>
                    <th style="padding:10px 8px;text-align:left;border-bottom:1px solid #4a3e1b;color:#d4af37;font-size:12px;text-transform:uppercase;letter-spacing:1px;">
                      Item
                    </th>
                    <th style="padding:10px 8px;text-align:center;border-bottom:1px solid #4a3e1b;color:#d4af37;font-size:12px;text-transform:uppercase;letter-spacing:1px;">
                      Qty
                    </th>
                    <th style="padding:10px 8px;text-align:right;border-bottom:1px solid #4a3e1b;color:#d4af37;font-size:12px;text-transform:uppercase;letter-spacing:1px;">
                      Total
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {''.join(html_item_rows)}
                </tbody>
              </table>

              <div style="margin-top:18px;padding:18px;background:#181818;border-radius:12px;">
                <table role="presentation" style="width:100%;border-collapse:collapse;">
                  <tr>
                    <td style="padding:5px 0;color:#aaaaaa;">Subtotal</td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {money(subtotal_cents)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding:5px 0;color:#aaaaaa;">Shipping</td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {money(shipping_cents)}
                    </td>
                  </tr>
                  <tr>
                    <td style="padding-top:12px;border-top:1px solid #353535;color:#ffffff;font-size:17px;font-weight:700;">
                      Total Paid
                    </td>
                    <td style="padding-top:12px;border-top:1px solid #353535;text-align:right;color:#d4af37;font-size:20px;font-weight:700;">
                      {money(total_cents)}
                    </td>
                  </tr>
                </table>
              </div>

              <div style="margin-top:24px;padding:18px;border-left:3px solid #d4af37;background:#16140d;border-radius:8px;">
                <div style="font-size:14px;font-weight:700;color:#ffffff;">
                  Next step
                </div>
                <div style="margin-top:5px;font-size:13px;line-height:1.6;color:#c7c7c7;">
                  Review the order details and begin production.
                  The current order status is Processing.
                </div>
              </div>
            </div>

            <div style="padding:20px;text-align:center;background:#090909;border-top:1px solid #292929;">
              <div style="font-family:Georgia,serif;font-size:16px;color:#d4af37;">
                The Jukebox Lounge NC
              </div>
            </div>

          </div>
        </div>
      </body>
    </html>
    """

    sent = send_html_email(
        subject,
        admin_email,
        plain_body,
        html_body,
    )

    if sent:
        print(f"[merch-owner-notify] sent to {admin_email}")
    else:
        print(f"[merch-owner-notify] failed to send to {admin_email}")

    return sent


def send_merch_status_update_email(order, items, status):
    import html as html_lib

    recipient = str(order.get("customer_email") or "").strip().lower()
    customer_name = str(order.get("customer_name") or "Customer").strip()
    order_number = str(order.get("order_number") or "").strip()

    if not recipient or not order_number:
        return False

    carrier = str(order.get("shipping_carrier") or "").strip()
    tracking_number = str(order.get("tracking_number") or "").strip()
    tracking_url = str(order.get("tracking_url") or "").strip()

    item_names = []

    for item in items or []:
        name = str(item.get("name") or "Merch Item").strip()

        try:
            quantity = max(1, int(item.get("quantity") or 1))
        except (TypeError, ValueError):
            quantity = 1

        item_names.append(
            f"{quantity} × {name}"
        )

    items_plain = "\n".join(item_names) or "Merchandise order"
    items_html = "<br>".join(
        html_lib.escape(item) for item in item_names
    ) or "Merchandise order"

    if status == "Ready for Pickup":
        subject = f"Your Merch Order Is Ready for Pickup — {order_number}"

        headline = "Your Order Is Ready"
        intro = (
            "Great news! Your Jukebox Lounge merchandise order is "
            "finished and ready for pickup."
        )

        status_details_plain = (
            "Please reply to this email or contact The Jukebox Lounge NC "
            "to coordinate your pickup."
        )

        status_details_html = """
          <div style="margin-top:18px;padding:18px;background:#16140d;border-left:3px solid #d4af37;border-radius:8px;">
            <strong style="color:#ffffff;">Pickup instructions</strong>
            <div style="margin-top:7px;color:#cccccc;line-height:1.6;">
              Please reply to this email or contact The Jukebox Lounge NC
              to coordinate your pickup.
            </div>
          </div>
        """

    elif status == "Shipped":
        subject = f"Your Merch Order Has Shipped — {order_number}"

        headline = "Your Order Has Shipped"
        intro = (
            "Your Jukebox Lounge merchandise is on the way."
        )

        tracking_lines = []

        if carrier:
            tracking_lines.append(f"Carrier: {carrier}")

        if tracking_number:
            tracking_lines.append(
                f"Tracking number: {tracking_number}"
            )

        if tracking_url:
            tracking_lines.append(
                f"Tracking link: {tracking_url}"
            )

        status_details_plain = (
            "\n".join(tracking_lines)
            if tracking_lines
            else "Tracking information was not provided."
        )

        tracking_html_parts = []

        if carrier:
            tracking_html_parts.append(
                f"<strong>Carrier:</strong> {html_lib.escape(carrier)}"
            )

        if tracking_number:
            tracking_html_parts.append(
                "<strong>Tracking number:</strong> "
                + html_lib.escape(tracking_number)
            )

        if tracking_url:
            safe_tracking_url = html_lib.escape(
                tracking_url,
                quote=True,
            )
            tracking_html_parts.append(
                f"""
                <a
                  href="{safe_tracking_url}"
                  style="display:inline-block;margin-top:12px;padding:11px 17px;background:#d4af37;color:#111111;text-decoration:none;border-radius:8px;font-weight:800;"
                >
                  Track Your Package
                </a>
                """
            )

        status_details_html = (
            """
            <div style="margin-top:18px;padding:18px;background:#16140d;border-left:3px solid #d4af37;border-radius:8px;line-height:1.8;color:#cccccc;">
            """
            + (
                "<br>".join(tracking_html_parts)
                if tracking_html_parts
                else "Tracking information was not provided."
            )
            + "</div>"
        )

    elif status == "Completed":
        subject = f"Thank You for Your Merch Order — {order_number}"

        headline = "Order Completed"
        intro = (
            "Your Jukebox Lounge merchandise order has been marked "
            "complete. Thank you for supporting the lounge."
        )

        status_details_plain = (
            "We hope you enjoy your merchandise and appreciate your support."
        )

        status_details_html = """
          <div style="margin-top:18px;padding:18px;background:#16140d;border-left:3px solid #d4af37;border-radius:8px;">
            <strong style="color:#ffffff;">Thank you for your support</strong>
            <div style="margin-top:7px;color:#cccccc;line-height:1.6;">
              We hope you enjoy your merchandise. Your support helps
              The Jukebox Lounge NC continue building community through
              music and culture.
            </div>
          </div>
        """

    else:
        return False

    plain_body = (
        f"Hi {customer_name},\n\n"
        f"{intro}\n\n"
        f"Order number: {order_number}\n"
        f"Order status: {status}\n\n"
        f"Items:\n{items_plain}\n\n"
        f"{status_details_plain}\n\n"
        "The Jukebox Lounge NC\n"
        "Where Music, Culture, and Community Meet"
    )

    html_body = f"""
    <!doctype html>
    <html>
      <body style="margin:0;padding:0;background:#080808;font-family:Arial,Helvetica,sans-serif;color:#ffffff;">
        <div style="padding:28px 12px;background:#080808;">
          <div style="max-width:640px;margin:0 auto;background:#111111;border:1px solid #3b3217;border-radius:18px;overflow:hidden;">

            <div style="padding:30px 24px;text-align:center;background:linear-gradient(145deg,#191919,#080808);border-bottom:1px solid #3b3217;">
              <div style="font-size:12px;letter-spacing:4px;text-transform:uppercase;color:#d4af37;">
                The Jukebox Lounge NC
              </div>

              <h1 style="margin:12px 0 6px;font-family:Georgia,serif;font-size:30px;color:#ffffff;">
                {html_lib.escape(headline)}
              </h1>

              <p style="margin:0;color:#bdbdbd;font-size:14px;">
                Where Music, Culture, and Community Meet
              </p>
            </div>

            <div style="padding:28px 24px;">
              <p style="margin:0 0 14px;font-size:17px;color:#ffffff;">
                Hi {html_lib.escape(customer_name)},
              </p>

              <p style="margin:0 0 22px;font-size:15px;line-height:1.7;color:#d0d0d0;">
                {html_lib.escape(intro)}
              </p>

              <div style="padding:18px;background:#181818;border:1px solid #302a16;border-radius:12px;">
                <table role="presentation" style="width:100%;border-collapse:collapse;">
                  <tr>
                    <td style="padding:5px 0;color:#999999;">
                      Order number
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#d4af37;font-weight:700;">
                      {html_lib.escape(order_number)}
                    </td>
                  </tr>

                  <tr>
                    <td style="padding:5px 0;color:#999999;">
                      Status
                    </td>
                    <td style="padding:5px 0;text-align:right;color:#ffffff;">
                      {html_lib.escape(status)}
                    </td>
                  </tr>
                </table>
              </div>

              <div style="margin-top:18px;padding:18px;background:#181818;border-radius:12px;">
                <div style="font-size:12px;text-transform:uppercase;letter-spacing:1px;color:#d4af37;">
                  Order Items
                </div>

                <div style="margin-top:9px;color:#ffffff;line-height:1.7;">
                  {items_html}
                </div>
              </div>

              {status_details_html}
            </div>

            <div style="padding:21px;text-align:center;background:#090909;border-top:1px solid #292929;">
              <div style="font-family:Georgia,serif;font-size:16px;color:#d4af37;">
                The Jukebox Lounge NC
              </div>
              <div style="margin-top:6px;font-size:12px;color:#777777;">
                Thank you for supporting the lounge.
              </div>
            </div>

          </div>
        </div>
      </body>
    </html>
    """

    return send_html_email(
        subject,
        recipient,
        plain_body,
        html_body,
    )

def send_membership_welcome_email(name, email):
    recipient = (email or "").strip()
    if not recipient:
        return False

    plain = (
        f"Hi {name or 'Member'},\n\n"
        "Welcome to The Jukebox Lounge Circle Membership.\n"
        "You’re now in line for curated invites, members-only updates, and premium experiences.\n\n"
        "Complete your membership checkout to activate full benefits.\n\n"
        "The Jukebox Lounge NC"
    )

    html = f"""
    <html>
      <body style="margin:0;padding:0;background:#070707;font-family:Arial,sans-serif;color:#fff;">
        <div style="max-width:620px;margin:24px auto;background:#101010;border:1px solid rgba(212,175,55,0.4);border-radius:14px;overflow:hidden;">
          <div style="padding:22px 24px;background:linear-gradient(135deg,#1d1d1d,#090909);border-bottom:1px solid rgba(212,175,55,0.25);text-align:center;">
            <img src="https://www.jukeboxloungenc.com/static/images/hero.jpg" alt="The Jukebox Lounge NC" style="max-width:100%;height:auto;border-radius:8px;" />
          </div>
          <div style="padding:26px 24px;">
            <h2 style="margin:0 0 10px;color:#D4AF37;letter-spacing:0.6px;">Welcome to Jukebox Circle Membership</h2>
            <p style="margin:0 0 12px;color:#f1f1f1;font-size:15px;">Hi {name or 'Member'},</p>
            <p style="margin:0 0 12px;color:#d9d9d9;line-height:1.6;">
              Thank you for joining. Your membership puts you at the front of the line for
              elevated events, insider updates, and premium member-only experiences.
            </p>
            <div style="margin:18px 0;padding:14px;border:1px solid rgba(212,175,55,0.3);border-radius:10px;background:#0c0c0c;">
              <p style="margin:0 0 8px;color:#D4AF37;font-weight:bold;">Member Perks</p>
              <p style="margin:0;color:#d9d9d9;line-height:1.6;">• Priority event updates<br>• Curated member announcements<br>• Exclusive membership experiences</p>
            </div>
            <p style="margin:14px 0 0;color:#d9d9d9;line-height:1.6;">
              Complete your checkout to activate your full membership benefits.
            </p>
            <p style="margin:18px 0 0;color:#D4AF37;font-weight:bold;">The Jukebox Lounge NC</p>
          </div>
        </div>
      </body>
    </html>
    """
    return send_html_email("Welcome to Jukebox Circle Membership", recipient, plain, html)


def send_ticket_email_once(cursor, ticket_id):
    cursor.execute(
        """
        SELECT name, email, ticket_type, ticket_id, checkin_url, qr_url, ticket_email_sent_at
        FROM event_tickets
        WHERE ticket_id = ?
        """,
        (ticket_id,),
    )
    row = cursor.fetchone()
    if not row:
        print(f"[ticket-email] ticket not found for ticket_id={ticket_id}")
        return False

    if row[6]:
        print(f"[ticket-email] already sent for ticket_id={ticket_id}")
        return True

    name, email, ticket_type, tid, checkin_url, qr_url, _sent_at = row
    body = (
        f"Hi {name},\n\n"
        f"Your Jukebox ticket is confirmed.\n\n"
        f"Ticket ID: {tid}\n"
        f"Ticket Type: {ticket_type}\n"
        f"Check-In Link: {checkin_url}\n"
        f"QR Code: {qr_url}\n\n"
        "Please keep this email for entry."
    )
    delivered = send_email("Your Jukebox Ticket", body, email)
    if delivered:
        cursor.execute(
            """
            UPDATE event_tickets
            SET ticket_email_sent_at = CURRENT_TIMESTAMP
            WHERE ticket_id = ?
            """,
            (ticket_id,),
        )
        print(f"[ticket-email] sent and marked for ticket_id={ticket_id}")
    else:
        print(f"[ticket-email] failed for ticket_id={ticket_id}")
    return delivered


def send_tickets_email_bundle(cursor, payment_id, customer_email, event_title="The Jukebox Lounge NC", event_date=None):
    pid = (payment_id or "").strip()
    recipient = (customer_email or "").strip().lower()
    if not pid or not recipient:
        return False

    cursor.execute(
        """
        SELECT ticket_id, ticket_type
        FROM event_tickets
        WHERE (payment_id = ? OR payment_id LIKE ?)
          AND (ticket_email_sent_at IS NULL OR ticket_email_sent_at = '')
        ORDER BY ticket_id ASC
        """,
        (pid, f"{pid}:%"),
    )
    rows = cursor.fetchall()
    if not rows:
        return True

    print("SENDING TICKETS TO:", recipient)
    print("QR COUNT:", len(rows))

    email_address = (
        os.getenv("EMAIL_ADDRESS", "").strip()
        or os.getenv("SMTP_EMAIL_ADDRESS", "").strip()
    )
    email_password = (
        os.getenv("EMAIL_PASSWORD", "").strip()
        or os.getenv("SMTP_EMAIL_PASSWORD", "").strip()
    )
    if not email_address or not email_password:
        print("[ticket-email-bundle] missing SMTP credentials")
        return False

    event_date_label = ""

    if event_date:
        try:
            event_date_label = datetime.strptime(
                str(event_date).strip(),
                "%Y-%m-%d",
            ).strftime("%A, %B %-d, %Y")
        except (TypeError, ValueError):
            event_date_label = str(event_date).strip()

    sections = []
    ticket_ids = []
    for ticket_id, ticket_type in rows:
        ticket_ids.append(ticket_id)
        qr_url = f"https://www.jukeboxloungenc.com/qr/{ticket_id}"
        sections.append(
            f"""
            <div style="margin-bottom:24px;padding:14px;border:1px solid #ddd;border-radius:8px;">
              <p><strong>Ticket ID:</strong> {ticket_id}</p>
              <p><strong>Ticket Type:</strong> {ticket_type}</p>
              <img src="{qr_url}" width="250" alt="QR for {ticket_id}" />
            </div>
            """
        )

    html_body = f"""
    <html>
      <body style="font-family:Arial,sans-serif;color:#111;">
        <h2>{event_title}</h2>
        {
            f'<p><strong>Event Date:</strong> {event_date_label}</p>'
            if event_date_label
            else ''
        }
        <p>Thank you for your purchase. Your tickets are below.</p>
        {''.join(sections)}
      </body>
    </html>
    """

    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = "Your Jukebox Lounge Tickets"
        msg["From"] = email_address
        msg["To"] = recipient
        msg.attach(MIMEText("Your tickets are attached in HTML format.", "plain"))
        msg.attach(MIMEText(html_body, "html"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
            smtp.login(email_address, email_password)
            smtp.sendmail(email_address, [recipient], msg.as_string())

        for ticket_id in ticket_ids:
            cursor.execute(
                """
                UPDATE event_tickets
                SET ticket_email_sent_at = CURRENT_TIMESTAMP
                WHERE ticket_id = ?
                """,
                (ticket_id,),
            )
        return True
    except Exception as e:
        print("[ticket-email-bundle] failed:", e)
        return False


def send_tickets_email_for_customer(email, tickets, subject="Your Jukebox Lounge QR Tickets"):
    recipient = (email or "").strip().lower()
    if not recipient or not tickets:
        return False

    print("SENDING TO:", recipient)
    print("TICKETS:", [t.get("ticket_id") for t in tickets])

    email_address = (
        os.getenv("EMAIL_ADDRESS", "").strip()
        or os.getenv("SMTP_EMAIL_ADDRESS", "").strip()
    )
    email_password = (
        os.getenv("EMAIL_PASSWORD", "").strip()
        or os.getenv("SMTP_EMAIL_PASSWORD", "").strip()
    )
    if not email_address or not email_password:
        print("[resend-email] missing SMTP credentials")
        return False

    sections = []
    for t in tickets:
        ticket_id = t.get("ticket_id")
        ticket_type = t.get("ticket_type", "")
        qr_url = t.get("qr_url") or f"https://www.jukeboxloungenc.com/qr/{ticket_id}"
        sections.append(
            f"""
            <div style="margin-bottom:24px;padding:14px;border:1px solid #ddd;border-radius:8px;">
              <p><strong>Ticket ID:</strong> {ticket_id}</p>
              <p><strong>Ticket Type:</strong> {ticket_type}</p>
              <img src="{qr_url}" width="250" alt="QR for {ticket_id}" />
            </div>
            """
        )

    html_body = f"""
    <html>
      <body style="font-family:Arial,sans-serif;color:#111;">
        <h2>The Jukebox Lounge NC</h2>
        <p>Thank you for your support. Your ticket QR codes are below.</p>
        {''.join(sections)}
      </body>
    </html>
    """
    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = email_address
        msg["To"] = recipient
        msg.attach(MIMEText("Your tickets are attached in HTML format.", "plain"))
        msg.attach(MIMEText(html_body, "html"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
            smtp.login(email_address, email_password)
            smtp.sendmail(email_address, [recipient], msg.as_string())
        return True
    except Exception as e:
        print("[resend-email] failed:", e)
        return False


LEAD_STATUS_MAP = {
    "DJ Application": ("New", "Contacted", "Booked", "Declined"),
    "Vendor Application": ("New", "Contacted", "Booked", "Declined"),
    "Contact Message": ("New", "Replied", "Closed"),
    "Event Suggestion": ("New", "Replied", "Closed"),
    "VIP Signup": ("Active", "Inactive"),
    "Membership Signup": ("Active", "Inactive"),
}


def lead_category(lead_type):
    t = (lead_type or "").strip().lower()
    if "dj" in t or "band" in t:
        return "DJ Application"
    if "vendor" in t:
        return "Vendor Application"
    if "vip" in t:
        return "VIP Signup"
    if "membership" in t:
        return "Membership Signup"
    if "event suggestion" in t or "event idea" in t:
        return "Event Suggestion"
    return "Contact Message"


def normalize_lead_status(lead_type, status=None):
    category = lead_category(lead_type)
    allowed = LEAD_STATUS_MAP.get(category, ("New",))
    if category == "Contact Message" and (status or "").strip().lower() == "responded":
        status = "Replied"
    if status in allowed:
        return status
    return allowed[0]


def lead_is_archived_status(status):
    s = (status or "").strip().lower()
    return s in ("closed", "declined")


def notify_admin_new_lead(lead_type, name, email, status, details=""):
    try:
        admin_email = (
            os.getenv("ADMIN_NOTIFICATION_EMAIL", "").strip()
            or os.getenv("ADMIN_EMAIL", "").strip()
            or "thejukeboxloungenc@gmail.com"
        )
        is_partnership = (
            lead_type == "Contact Message"
            and (details or "").strip().startswith("Partnership Inquiry")
        )

        subject = (
            "New Partnership Inquiry Received"
            if is_partnership
            else "New Contact Message Received"
        )

        body = (
            f"Message Type: {'Partnership Inquiry' if is_partnership else 'General Contact Message'}\n"
            f"Name: {name}\n"
            f"Email: {email}\n"
            f"Status: {status}\n"
            f"Details:\n{details}\n"
        )
        sent = send_email(subject, body, admin_email)
        if sent:
            print(f"[lead-notify] sent to {admin_email}")
        else:
            print(f"[lead-notify] failed to send to {admin_email}")
    except Exception as exc:
        print("[lead-notify] failed:", exc)


def create_lead_record(lead_type, name, email, details, status=None):
    status_value = normalize_lead_status(lead_type, status)
    archived = 1 if lead_is_archived_status(status_value) else 0
    clean_name = (name or "").strip()
    clean_email = (email or "").strip().lower()
    clean_details = (details or "").strip()

    try:
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()

        try:
            cursor.execute(
                """
                INSERT INTO leads (type, name, email, details, status, archived, archived_at)
                VALUES (?, ?, ?, ?, ?, ?, CASE WHEN ? = 1 THEN CURRENT_TIMESTAMP ELSE NULL END)
                """,
                (
                    lead_type,
                    clean_name,
                    clean_email,
                    clean_details,
                    status_value,
                    archived,
                    archived,
                ),
            )
        except sqlite3.OperationalError as exc:
            # Backward-compatible fallback for local DBs that do not have archive columns yet.
            print("[lead-save] schema fallback:", exc)
            cursor.execute(
                """
                INSERT INTO leads (type, name, email, details, status)
                VALUES (?, ?, ?, ?, ?)
                """,
                (lead_type, clean_name, clean_email, clean_details, status_value),
            )

        conn.commit()
        conn.close()
    except Exception as exc:
        print("[lead-save] failed:", exc)
        traceback.print_exc()
        return False

    # Only general messages and partnership inquiries should trigger admin email notifications.
    should_notify = lead_type == "Contact Message"

    if should_notify:
        try:
            notify_admin_new_lead(
                lead_type,
                clean_name,
                clean_email,
                status_value,
                clean_details,
            )
        except Exception as exc:
            print("[lead-notify] non-fatal error:", exc)

    return True


def verify_square_signature(req):
    # Signature bypass is permitted only for explicitly configured local tests.
    if (
        SQUARE_SKIP_WEBHOOK_SIGNATURE
        and not IS_PRODUCTION
        and not os.getenv("RENDER")
        and os.getenv("FLASK_DEBUG", "0") == "1"
    ):
        return True

    signature = req.headers.get("x-square-hmacsha256-signature", "")
    if not signature or not SQUARE_SIGNATURE_KEY or not SQUARE_WEBHOOK_URL:
        return False

    body = req.get_data(as_text=True)
    payload = f"{SQUARE_WEBHOOK_URL}{body}".encode("utf-8")
    digest = hmac.new(
        SQUARE_SIGNATURE_KEY.encode("utf-8"),
        payload,
        hashlib.sha256,
    ).digest()
    expected_signature = base64.b64encode(digest).decode("utf-8")
    return hmac.compare_digest(expected_signature, signature)


def square_base_url():
    return SQUARE_BASE_URL


def public_square_script_url():
    return "https://sandbox.web.squarecdn.com/v1/square.js" if SQUARE_ENV == "sandbox" else "https://web.squarecdn.com/v1/square.js"


def generate_ticket(payment_id, index=0):
    base = (payment_id or "").strip()[:12]
    return f"TICKET_{base}_{int(index) + 1}"


def create_event_ticket_id(payment_id=None):
    pid = (payment_id or "").strip()
    if pid:
        return generate_ticket(pid, 0)
    return f"TICKET_{secrets.token_hex(8).upper()}"


def qr_image_url(checkin_url):
    encoded = urllib.parse.quote(checkin_url, safe="")
    return f"https://api.qrserver.com/v1/create-qr-code/?size=260x260&data={encoded}"


def external_base_url(req):
    forwarded_proto = (req.headers.get("X-Forwarded-Proto") or "").split(",")[0].strip()
    forwarded_host = (req.headers.get("X-Forwarded-Host") or "").split(",")[0].strip()
    if forwarded_proto and forwarded_host:
        return f"{forwarded_proto}://{forwarded_host}".rstrip("/")
    return req.url_root.rstrip("/")


def parse_square_payment(webhook_payload):
    payment = webhook_payload.get("data", {}).get("object", {}).get("payment", {}) or {}
    payment_id = (payment.get("id") or "").strip()
    amount_cents = int(payment.get("amount_money", {}).get("amount") or 0)
    note_parts = [
        payment.get("note", ""),
        payment.get("reference_id", ""),
        payment.get("receipt_number", ""),
    ]
    note_blob = " ".join(part for part in note_parts if part).lower()
    email = (payment.get("buyer_email_address") or "").strip()
    status = (payment.get("status") or "").strip().upper()
    return payment, payment_id, amount_cents, note_blob, email, status


def create_ticket_from_square_payment(cursor, payment, amount_cents, email, selected_items=None):
    if square_payment_recorded_as_door_revenue(cursor, payment.get("id")):
        return []

    if find_website_ticket_order(cursor, payment):
        print("[ticket-create] Website payment reserved for website fulfillment")

    classification_note = " ".join(
        str(payment.get(key) or "").strip().lower()
        for key in ("note", "reference_id", "receipt_number")
    )

    payment_kind, _ = classify_square_payment(
        cursor, payment, amount_cents, classification_note
    )

    if payment_kind in ("membership", "membership_review") or (
        payment_kind == "ignored_test" and selected_items is None
    ):
        return []

        return []

    print("[ticket-create] called")
    payment_id = (payment.get("id") or "").strip()
    event_name = normalize_event_name(event_name_from_payment(payment))
    # Do not default unknown Square payments to Battle of the DJs.
    # If Square cannot map the line item/payment to an event, skip it instead of mislabeling it.
    if not event_name:
        event_name = ""
    if not payment_id:
        print("[ticket-create] skip insert: missing payment_id")
        return []

    # Prevent duplicate fulfillment across historical payment references.
    cursor.execute(
        """
        SELECT 1 FROM event_tickets
        WHERE payment_id = ?
           OR SUBSTR(payment_id, 1, LENGTH(?) + 1) = ? || ':'
        LIMIT 1
        """,
        (payment_id, payment_id, payment_id),
    )

    if cursor.fetchone():
        if selected_items is not None:
            raise ValueError("Existing tickets for mixed Square payment")

        print(f"[ticket-create] Payment already recorded: {payment_id}")
        return []

    billing = payment.get("billing_address", {}) or {}
    first_name = (billing.get("first_name") or "").strip()
    last_name = (billing.get("last_name") or "").strip()
    full_name = f"{first_name} {last_name}".strip() or "Guest"
    buyer_email = (email or "").strip() or "no-email@example.com"

    base_url = BASE_URL
    print("QR BASE URL:", BASE_URL)
    created_ticket_ids = []
    paid_at = (payment.get("created_at") or payment.get("updated_at") or "").strip() or None

    if selected_items is None:
        order = square_retrieve_order((payment.get("order_id") or "").strip())
        line_items = order.get("line_items", []) if isinstance(order, dict) else []
    else:
        line_items = selected_items
        if not line_items:
            return []

    if line_items:
        next_index = 0
        for item in line_items:
            if selected_items is not None:
                mapping = square_mapping_for_mixed_line_item(cursor, item)
            else:
                mapping = square_mapping_for_line_item(cursor, item, payment)
            line_event_name = event_name

            if mapping:
                ticket_name = (mapping.get("ticket_type") or "").strip()
                line_event_name = (mapping.get("event_name") or event_name or "").strip()
                print(f"[ticket-create] mapped by Square setup: {mapping}")
            else:
                ticket_name = line_item_ticket_name(item)

            if selected_items is not None:
                if not mapping or not mapping.get("event_name") or not ticket_name:
                    raise ValueError("Mixed payment requires explicit ticket mapping")

            if not ticket_name:
                continue

            quantity = parse_line_item_quantity(item)
            total_money = ((item or {}).get("total_money", {}) or {}).get("amount")
            base_money = ((item or {}).get("base_price_money", {}) or {}).get("amount")
            try:
                unit_amount_cents = int(total_money) // max(1, quantity)
            except Exception:
                try:
                    unit_amount_cents = int(base_money)
                except Exception:
                    unit_amount_cents = int(amount_cents or 0) // max(1, quantity)

            remainder_cents = 0

            if selected_items is not None:
                raw_quantity = str(item.get("quantity", "")).strip()

                if not raw_quantity.isdigit() or int(raw_quantity) != quantity or quantity < 1:
                    raise ValueError("Invalid mixed-payment ticket quantity")

                if type(total_money) is not int or total_money < 0:
                    raise ValueError("Invalid mixed-payment ticket amount")

                unit_amount_cents, remainder_cents = divmod(
                    total_money, quantity
                )

            if not line_event_name:
                print(f"[ticket-create] unmapped line item saved for payment {payment_id}")
                log_unmapped_square_payment(
                    cursor,
                    payment,
                    unit_amount_cents,
                    buyer_email,
                    "Missing event mapping",
                    item,
                )
                continue

            print(f"Creating {quantity} tickets for payment {payment_id}")
            for unit_index in range(quantity):
                ticket_amount_cents = unit_amount_cents + (
                    1 if unit_index < remainder_cents else 0
                )
                ticket_id = generate_ticket(payment_id, next_index)
                payment_ref = f"{payment_id}:{next_index}"
                next_index += 1

                cursor.execute("SELECT 1 FROM event_tickets WHERE ticket_id = ?", (ticket_id,))
                if cursor.fetchone():
                    if selected_items is not None:
                        raise ValueError("Duplicate mixed-payment ticket")
                    continue

                checkin_url = f"{base_url}/checkin/{ticket_id}"
                qr_url = f"{base_url}/qr/{ticket_id}"
                print("QR GENERATED:", qr_url)
                try:
                    print("CREATING TICKET:", ticket_id)
                    print("EMAIL:", buyer_email.lower())
                    print("PAYMENT:", payment_id)
                    cursor.execute(
                        """
                        INSERT INTO event_tickets (
                            name, email, ticket_type, amount_cents, ticket_id, status,
                            payment_id, checkin_url, qr_url, event_name, checked_in, created_at
                        ) VALUES (?, ?, ?, ?, ?, 'not_checked_in', ?, ?, ?, ?, 0, COALESCE(?, CURRENT_TIMESTAMP))
                        """,
                        (
                            full_name,
                            buyer_email.lower(),
                            ticket_name,
                            int(ticket_amount_cents or 0),
                            ticket_id,
                            payment_ref,
                            checkin_url,
                            qr_url,
                            line_event_name,
                            paid_at,
                        ),
                    )
                    created_ticket_ids.append(ticket_id)
                except Exception as exc:
                    print(f"[ticket-create] insert failed: {exc}")
                    if selected_items is not None:
                        raise

        if created_ticket_ids:
            if selected_items is None:
                cursor.connection.commit()
            print(f"[ticket-create] insert success ticket_ids={created_ticket_ids}")
            return created_ticket_ids

    if selected_items is not None:
        return created_ticket_ids

    payment_mapping = square_mapping_for_payment(cursor, payment)

    if payment_mapping:
        event_name = (payment_mapping.get("event_name") or event_name or "").strip()
        ticket_name = (payment_mapping.get("ticket_type") or "").strip()
        print(f"[ticket-create] mapped payment by Square setup: {payment_mapping}")
    else:
        ticket_name = parse_ticket_from_note(payment.get("note")) or unnamed_square_door_ticket_name(payment, amount_cents) or map_ticket_from_amount(amount_cents)

    print(f"[ticket-create] payment_id={payment_id} amount_cents={amount_cents} mapped_ticket={ticket_name} event_name={event_name}")
    if not ticket_name:
        print("[ticket-create] skip insert: missing ticket mapping")
        return []

    if not event_name:
        print("[ticket-create] unmapped payment saved: missing event mapping")
        log_unmapped_square_payment(cursor, payment, amount_cents, buyer_email, "Missing event mapping", None)
        return []
    quantity = extract_quantity_from_payment(payment)
    unit_amount_cents = int(amount_cents or 0) // max(1, quantity)
    print(f"Creating {quantity} tickets for payment {payment_id}")
    created = []
    for i in range(quantity):
        ticket_id = generate_ticket(payment_id, i)
        cursor.execute("SELECT 1 FROM event_tickets WHERE ticket_id = ?", (ticket_id,))
        if cursor.fetchone():
            continue
        checkin_url = f"{base_url}/checkin/{ticket_id}"
        qr_url = f"{base_url}/qr/{ticket_id}"
        print("QR GENERATED:", qr_url)
        try:
            print("CREATING TICKET:", ticket_id)
            print("EMAIL:", buyer_email.lower())
            print("PAYMENT:", payment_id)
            cursor.execute(
                """
                INSERT INTO event_tickets (
                    name, email, ticket_type, amount_cents, ticket_id, status,
                    payment_id, checkin_url, qr_url, event_name, checked_in, created_at
                ) VALUES (?, ?, ?, ?, ?, 'not_checked_in', ?, ?, ?, ?, 0, COALESCE(?, CURRENT_TIMESTAMP))
                """,
                (
                    full_name,
                    buyer_email.lower(),
                    ticket_name,
                    int(unit_amount_cents or 0),
                    ticket_id,
                    f"{payment_id}:{i}",
                    checkin_url,
                    qr_url,
                    event_name,
                    paid_at,
                ),
            )
            created.append(ticket_id)
        except Exception as exc:
            print(f"[ticket-create] insert failed: {exc}")
    if created:
        cursor.connection.commit()
        print(f"[ticket-create] insert success ticket_ids={created}")
    return created



def square_payment_recorded_as_door_revenue(cursor, payment_id):
    payment_id = str(payment_id or "").strip().split(":", 1)[0]

    if not payment_id:
        return False

    cursor.execute("""
        SELECT notes
        FROM event_cash_revenue
        WHERE LOWER(category) LIKE 'door%'
          AND notes IS NOT NULL
          AND INSTR(notes, ?) > 0
    """, (payment_id,))

    markers = (
        "Reclassified Square door payment " + payment_id,
    )

    for row in cursor.fetchall():
        notes = str(row[0] or "")

        for marker in markers:
            if notes == marker or notes.startswith(marker + ";"):
                return True

    return False


def recover_missing_tickets(cursor):
    created_total = 0
    cursor.execute(
        """
        SELECT payment_id
        FROM square_payment_log
        WHERE LOWER(category) = 'ticket'
        ORDER BY created_at DESC
        """
    )
    payment_rows = cursor.fetchall()
    for (logged_payment_id,) in payment_rows:
        if not logged_payment_id:
            continue
        payment_id = str(logged_payment_id).split(":", 1)[0].strip()
        if not payment_id:
            continue
        cursor.execute(
            "SELECT COUNT(*) FROM event_tickets WHERE payment_id = ? OR payment_id LIKE ?",
            (payment_id, f"{payment_id}:%"),
        )
        existing_count = int(cursor.fetchone()[0] or 0)
        if existing_count > 0:
            continue

        if square_payment_recorded_as_door_revenue(cursor, payment_id):
            continue

        payment = square_retrieve_payment(payment_id)
        if not payment:
            continue
        status = (payment.get("status") or "").strip().upper()
        if status != "COMPLETED":
            continue
        amount_cents = int(payment.get("amount_money", {}).get("amount") or 0)
        email = (payment.get("buyer_email_address") or "").strip()
        if find_website_ticket_order(cursor, payment):
            continue

        mixed_result = process_mixed_square_payment(
            cursor, payment, amount_cents, email
        )

        if mixed_result is not None:
            if mixed_result["status"] == "duplicate":
                log_unmapped_square_payment(
                    cursor, payment, amount_cents, email,
                    reason="Mixed payment: Existing payment requires recovery review"
                )
            continue

        created = create_ticket_from_square_payment(cursor, payment, amount_cents, email) or []
        created_total += len(created)
    return created_total


def load_customer_tickets(cursor, include_checked_in=False, target_email=None):
    where = ["LOWER(TRIM(COALESCE(status, ''))) NOT IN ('voided', 'cancelled', 'canceled') AND LOWER(TRIM(COALESCE(refund_status, ''))) NOT IN ('refund pending', 'pending', 'refunded', 'partially refunded')"]
    params = []
    if not include_checked_in:
        where.append("COALESCE(checked_in, 0) = 0 AND COALESCE(status, 'not_checked_in') != 'checked_in'")
    if target_email:
        where.append("LOWER(email) = ?")
        params.append(target_email.lower())
    where_clause = ("WHERE " + " AND ".join(where)) if where else ""
    cursor.execute(
        f"""
        SELECT email, ticket_id, ticket_type, qr_url, payment_id
        FROM event_tickets
        {where_clause}
        ORDER BY email ASC, id ASC
        """,
        tuple(params),
    )
    rows = cursor.fetchall()
    grouped = {}
    for email, ticket_id, ticket_type, qr_url, payment_id in rows:
        email_key = (email or "").strip().lower()
        if not email_key or not ticket_id:
            continue
        grouped.setdefault(email_key, []).append(
            {
                "ticket_id": ticket_id,
                "ticket_type": ticket_type,
                "qr_url": qr_url or f"https://www.jukeboxloungenc.com/qr/{ticket_id}",
                "payment_id": payment_id,
            }
        )
    return grouped





def log_unmapped_square_payment(cursor, payment, amount_cents, email="", reason="Missing event mapping", item=None):
    payment = payment or {}
    item = item or {}
    payment_id = (payment.get("id") or "").strip()
    if not payment_id:
        return

    line_uid = (item.get("uid") or "payment").strip()
    cursor.execute(
        """
        INSERT OR IGNORE INTO square_unmapped_payments (
            payment_id,
            line_uid,
            amount_cents,
            email,
            reason,
            item_name,
            variation_name,
            catalog_object_id,
            variation_catalog_object_id,
            receipt_number
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            payment_id,
            line_uid,
            int(amount_cents or 0),
            (email or payment.get("buyer_email_address") or "").strip().lower(),
            reason,
            (item.get("name") or "").strip(),
            (item.get("variation_name") or "").strip(),
            (item.get("catalog_object_id") or "").strip(),
            (item.get("variation_catalog_object_id") or "").strip(),
            (payment.get("receipt_number") or "").strip(),
        ),
    )


def find_website_ticket_order(cursor, payment):
    payment_id = str(payment.get("id") or "").strip()
    order_id = str(payment.get("order_id") or "").strip()

    if not payment_id and not order_id:
        return None

    cursor.execute("""
        SELECT *
        FROM ticket_orders
        WHERE (
            (? <> '' AND square_payment_id = ?)
            OR
            (? <> '' AND square_order_id = ?)
        )
        ORDER BY id
        LIMIT 2
    """, (payment_id, payment_id, order_id, order_id))

    rows = cursor.fetchall()

    if len(rows) > 1:
        raise ValueError("Conflicting website ticket orders")

    if not rows:
        return None

    return dict(zip(
        [column[0] for column in cursor.description],
        rows[0]
    ))


def already_logged_payment(cursor, payment_id):
    if not payment_id:
        return False
    cursor.execute("SELECT 1 FROM square_payment_log WHERE payment_id = ?", (payment_id,))
    return cursor.fetchone() is not None


def square_tip_cents(payment):
    payment = payment or {}
    try:
        tip = max(0, int(
            (payment.get("tip_money") or {}).get("amount") or 0
        ))
        principal = max(0, int(
            (payment.get("amount_money") or {}).get("amount") or 0
        ))
        total = int(
            (payment.get("total_money") or {}).get("amount")
            or (principal + tip)
        )
        refunded = max(0, int(
            (payment.get("refunded_money") or {}).get("amount") or 0
        ))

        if total > 0 and refunded >= total:
            return 0

        return tip
    except (TypeError, ValueError):
        return 0


def log_square_payment(cursor, payment_id, category, amount_cents, tip_cents=0):
    cursor.execute(
        """
        INSERT INTO square_payment_log (payment_id, category, amount_cents, tip_cents)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(payment_id) DO UPDATE SET
            category = excluded.category,
            amount_cents = excluded.amount_cents,
            tip_cents = excluded.tip_cents
        """,
        (payment_id, category, amount_cents, tip_cents),
    )


def verify_website_payment_total(ticket_order, payment, square_order=None):
    order_id = str(ticket_order.get("square_order_id") or "").strip()
    payment_id = str(payment.get("id") or "").strip()

    if not order_id or not payment_id:
        raise ValueError("Missing Square order or payment ID")

    if payment.get("order_id") != order_id:
        raise ValueError("Payment does not belong to website order")

    if (
        (payment.get("refunded_money") or {}).get("amount", 0) != 0
        or payment.get("refund_ids")
    ):
        raise ValueError("Refunded payment requires fulfillment review")

    recorded_id = str(ticket_order.get("square_payment_id") or "").strip()

    if recorded_id and recorded_id != payment_id:
        raise ValueError("Website order already has another payment")

    # Retrieve fresh information unless already verified by the caller.
    if square_order is None:
        _square_order_cache.pop(order_id, None)
        square_order = square_retrieve_order(order_id)

    order = square_order or {}

    total = order.get("total_money") or {}
    amount = payment.get("amount_money") or {}
    tenders = order.get("tenders") or []

    failures = []

    if order.get("state") not in ("OPEN", "COMPLETED"):
        failures.append("order_state=" + str(order.get("state")))

    if payment.get("status") != "COMPLETED":
        failures.append("payment_status=" + str(payment.get("status")))

    if total.get("currency") != "USD":
        failures.append("order_currency_mismatch")

    if amount.get("currency") != "USD":
        failures.append("payment_currency_mismatch")

    if type(total.get("amount")) is not int or total["amount"] <= 0:
        failures.append("invalid_order_total")

    if total.get("amount") != amount.get("amount"):
        failures.append("payment_total_mismatch")

    if len(tenders) != 1:
        failures.append("tender_count=" + str(len(tenders)))
    elif tenders[0].get("payment_id") != payment_id:
        failures.append("tender_payment_mismatch")

    if failures:
        print(
            "[website-payment-validation]",
            ticket_order.get("order_number"),
            ", ".join(failures),
            flush=True,
        )
        raise ValueError("Website payment requires reconciliation")

    return True


def retrieve_verified_website_order(ticket_order, payment):
    order_id = str(ticket_order.get("square_order_id") or "").strip()
    payment_id = str(payment.get("id") or "").strip()

    if (
        not order_id
        or not payment_id
        or payment.get("order_id") != order_id
        or payment.get("status") != "COMPLETED"
    ):
        raise ValueError("Invalid website payment reference")

    for attempt in range(3):
        _square_order_cache.pop(order_id, None)
        order = square_retrieve_order(order_id) or {}

        try:
            verify_website_payment_total(
                ticket_order, payment, order
            )
            return order

        except ValueError:
            temporary = (
                not order
                or order.get("state") == "OPEN"
            )

            if not temporary or attempt == 2:
                raise

            print(
                "[website-payment-retry]",
                ticket_order.get("order_number"),
                "attempt", attempt + 1,
                flush=True,
            )

            time.sleep(2)


def create_tickets_from_ticket_order(cursor, ticket_order, payment, square_order=None):
    """
    Convert one paid website ticket order into individual event_tickets rows.

    This function is idempotent: reopening the confirmation page will not
    duplicate tickets that were already created for the Square payment.
    """
    if not ticket_order or not payment:
        raise ValueError("Missing website ticket fulfillment data")

    payment_id = str(payment.get("id") or "").strip()
    event_name = str(ticket_order.get("event_name") or "").strip()
    event_date = str(ticket_order.get("event_date") or "").strip()
    customer_name = str(
        ticket_order.get("customer_name") or "Guest"
    ).strip()
    customer_email = str(
        ticket_order.get("customer_email") or ""
    ).strip().lower()

    if not payment_id or not event_name or not customer_email:
        raise ValueError("Missing website ticket fulfillment data")

    try:
        selected_tickets = json.loads(
            ticket_order.get("tickets_json") or "[]"
        )
    except (TypeError, ValueError):
        selected_tickets = []

    if not isinstance(selected_tickets, list) or not selected_tickets:
        raise ValueError("Missing website ticket fulfillment data")


    payment_amount = (payment.get("amount_money") or {}).get("amount")
    currency = (payment.get("amount_money") or {}).get("currency")

    if (
        type(payment_amount) is not int
        or payment_amount < 0
        or currency != "USD"
        or str(payment.get("status") or "").upper() != "COMPLETED"
    ):
        raise ValueError("Invalid completed website payment amount")

    verify_website_payment_total(ticket_order, payment, square_order)

    quoted_prices = []

    for selected in selected_tickets:
        quantity = int(selected.get("quantity") or 0)
        price = int(selected.get("unit_price_cents") or 0)

        if quantity < 1 or price < 0:
            raise ValueError("Invalid website ticket selection")

        quoted_prices.extend([price] * quantity)

    quoted_total = sum(quoted_prices)

    if not quoted_prices:
        raise ValueError("Website order has no valid tickets")

    if payment_amount > quoted_total:
        raise ValueError("Website payment exceeds quoted ticket subtotal")

    if quoted_total:
        allocated_prices = [
            payment_amount * price // quoted_total
            for price in quoted_prices
        ]

        remaining = payment_amount - sum(allocated_prices)

        ranked = sorted(
            range(len(quoted_prices)),
            key=lambda i: (
                payment_amount * quoted_prices[i] % quoted_total
            ),
            reverse=True
        )

        for i in ranked[:remaining]:
            allocated_prices[i] += 1
    else:
        allocated_prices = [0] * len(quoted_prices)

    assert sum(allocated_prices) == payment_amount

    free_shot_count = 0

    if event_name == "The Friday Reset" and event_date:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM event_tickets
            WHERE event_name = ?
              AND event_date = ?
              AND COALESCE(free_shot_eligible, 0) = 1
            """,
            (event_name, event_date),
        )
        free_shot_count = int(cursor.fetchone()[0] or 0)

    created_ticket_ids = []
    ticket_index = 0

    for selected in selected_tickets:
        if not isinstance(selected, dict):
            continue

        ticket_type = str(selected.get("name") or "").strip()

        try:
            quantity = int(selected.get("quantity") or 0)
        except (TypeError, ValueError):
            quantity = 0

        try:
            unit_price_cents = int(
                selected.get("unit_price_cents") or 0
            )
        except (TypeError, ValueError):
            unit_price_cents = 0

        if not ticket_type or quantity < 1:
            continue

        for _ in range(quantity):
            ticket_id = generate_ticket(payment_id, ticket_index)
            payment_reference = f"{payment_id}:{ticket_index}"
            ticket_index += 1

            cursor.execute(
                """
                SELECT ticket_id
                FROM event_tickets
                WHERE ticket_id = ?
                   OR payment_id = ?
                LIMIT 1
                """,
                (ticket_id, payment_reference),
            )

            existing = cursor.fetchone()

            if existing:
                continue

            checkin_url = f"{BASE_URL}/checkin/{ticket_id}"
            qr_url = f"{BASE_URL}/qr/{ticket_id}"

            free_shot_eligible = 0

            if (
                event_name == "The Friday Reset"
                and event_date
                and free_shot_count < 30
            ):
                free_shot_eligible = 1


            cursor.execute(
                """
                INSERT INTO event_tickets (
                    name,
                    email,
                    ticket_type,
                    amount_cents,
                    ticket_id,
                    status,
                    payment_id,
                    checkin_url,
                    qr_url,
                    event_name,
                    event_date,
                    free_shot_eligible,
                    checked_in,
                    checked_in_count
                )
                VALUES (
                    ?, ?, ?, ?, ?, 'not_checked_in',
                    ?, ?, ?, ?, ?, ?, 0, 0
                )
                """,
                (
                    customer_name,
                    customer_email,
                    ticket_type,
                    allocated_prices[ticket_index - 1],
                    ticket_id,
                    payment_reference,
                    checkin_url,
                    qr_url,
                    event_name,
                    event_date,
                    free_shot_eligible,
                ),
            )

            created_ticket_ids.append(ticket_id)

            if free_shot_eligible:
                free_shot_count += 1

    cursor.execute("""
        SELECT COUNT(*), COALESCE(SUM(amount_cents), 0)
        FROM event_tickets
        WHERE payment_id = ?
           OR payment_id LIKE ?
    """, (payment_id, f"{payment_id}:%"))

    recorded_count, recorded_amount = cursor.fetchone()

    if (
        recorded_count != len(quoted_prices)
        or recorded_amount != payment_amount
    ):
        raise ValueError("Website ticket fulfillment totals do not match")

    log_square_payment(
        cursor, payment_id, "ticket",
        payment_amount, square_tip_cents(payment)
    )

    return created_ticket_ids


def apply_ticket_sale_from_square(cursor, payment):
    # Source-of-truth lock: sold counters are derived from event_tickets rows only.
    return False


def is_membership_payment(amount_cents, note_blob):
    membership_terms = ("membership", "member", "circle")
    return any(term in (note_blob or "") for term in membership_terms)


class SquareMembershipConflict(Exception):
    """A Square payment has conflicting membership ownership."""


def apply_membership_from_square(cursor, payment, amount_cents, note_blob, email):
    if square_payment_recorded_as_door_revenue(cursor, payment.get("id")):
        return False

    if find_website_ticket_order(cursor, payment):
        return False

    # Membership revenue represents money actually collected.
    # Failed, pending, or canceled Square attempts must never create
    # membership payment history or reactivate a membership.
    if str(payment.get("status") or "").strip().upper() != "COMPLETED":
        return False

    category, _ = classify_square_payment(
        cursor, payment, amount_cents, note_blob
    )

    if category != "membership":
        return False

    payment_id = (payment.get("id") or "").strip()
    amount_dollars = round((int(amount_cents or 0) / 100.0), 2)
    clean_email = (email or "").strip().lower()

    name = (
        payment.get("billing_address", {}).get("first_name")
        or payment.get("shipping_address", {}).get("first_name")
        or "Member"
    )

    paid_at = (
        payment.get("created_at")
        or payment.get("updated_at")
        or ""
    )

    if not clean_email:
        clean_email = f"unknown-{payment_id}@square-payment.local" if payment_id else "unknown@square-payment.local"

    square_customer_id = str(payment.get("customer_id") or "").strip()

    # Find the existing Square-backed membership even if it is currently
    # Payment Issue or Inactive. A successful renewal should reactivate
    # the same row instead of creating a duplicate membership.
    cursor.execute(
        """
        SELECT id, name, membership_group, started_at
        FROM memberships
        WHERE source = 'square'
          AND (
                (
                    ? <> ''
                    AND square_customer_id = ?
                )
                OR LOWER(COALESCE(email, '')) = ?
              )
        ORDER BY
            CASE
                WHEN ? <> ''
                     AND square_customer_id = ? THEN 0
                ELSE 1
            END,
            CASE
                WHEN LOWER(COALESCE(status, '')) = 'active' THEN 0
                ELSE 1
            END,
            id
        LIMIT 1
        """,
        (
            square_customer_id,
            square_customer_id,
            clean_email,
            square_customer_id,
            square_customer_id,
        ),
    )
    existing_member = cursor.fetchone()

    # Check both ownership records before changing a membership.
    cursor.execute(
        "SELECT membership_id FROM membership_payments WHERE payment_id = ?",
        (payment_id,),
    )
    history_row = cursor.fetchone()

    cursor.execute(
        "SELECT id FROM memberships WHERE payment_id = ?",
        (payment_id,),
    )
    owner_row = cursor.fetchone()

    history_owner = history_row[0] if history_row else None
    payment_owner = owner_row[0] if owner_row else None

    if history_owner is not None and payment_owner is not None:
        if history_owner != payment_owner:
            raise SquareMembershipConflict(
                f"Payment {payment_id} has conflicting ownership: "
                f"history={history_owner}, membership={payment_owner}"
            )

    if history_owner is not None:
        # The payment was recorded previously, even if its Square log is missing.
        return True

    if payment_owner is not None:
        if not existing_member or existing_member[0] != payment_owner:
            raise SquareMembershipConflict(
                f"Payment {payment_id} belongs to membership {payment_owner}"
            )

    if existing_member:
        membership_id = existing_member[0]

        cursor.execute(
            "SELECT last_payment_at FROM memberships WHERE id = ?",
            (membership_id,),
        )
        last_payment_row = cursor.fetchone()
        last_paid_at = last_payment_row[0] if last_payment_row else None

        def normalized_payment_time(value):
            if not value:
                return None
            try:
                from datetime import timezone
                parsed = datetime.fromisoformat(
                    str(value).strip().replace("Z", "+00:00")
                )
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return parsed.astimezone(timezone.utc)
            except (TypeError, ValueError):
                return None

        incoming_time = normalized_payment_time(paid_at)
        previous_time = normalized_payment_time(last_paid_at)

        if incoming_time and previous_time and incoming_time < previous_time:
            # Preserve the current renewal while recording older revenue.
            cursor.execute(
                '''
                INSERT OR IGNORE INTO membership_payments (
                    membership_id, name, email, amount, amount_cents,
                    payment_id, source, paid_at
                )
                VALUES (?, ?, ?, ?, ?, ?, 'square',
                        COALESCE(NULLIF(?, ''), CURRENT_TIMESTAMP))
                ''',
                (
                    membership_id, name, clean_email, amount_dollars,
                    amount_cents, payment_id, paid_at,
                ),
            )
            return True

        existing_name = (existing_member[1] or "").strip()

        if existing_name and existing_name.lower() != "member":
            final_name = existing_name
        else:
            final_name = name

        cursor.execute(
            """
            UPDATE memberships
            SET name = ?,
                amount = ?,
                status = 'Active',
                payment_id = ?,
                source = 'square',
                square_customer_id = COALESCE(NULLIF(?, ''), square_customer_id),
                last_payment_at = COALESCE(NULLIF(?, ''), CURRENT_TIMESTAMP),
                started_at = COALESCE(started_at, COALESCE(NULLIF(?, ''), CURRENT_TIMESTAMP)),
                membership_status_updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (
                final_name,
                amount_dollars,
                payment_id,
                square_customer_id,
                paid_at,
                paid_at,
                membership_id,
            ),
        )
    else:
        cursor.execute(
            """
            INSERT INTO memberships (
                name,
                email,
                amount,
                status,
                payment_id,
                source,
                membership_group,
                started_at,
                last_payment_at
            )
            VALUES (?, ?, ?, 'Active', ?, 'square', 'Circle', COALESCE(NULLIF(?, ''), CURRENT_TIMESTAMP), COALESCE(NULLIF(?, ''), CURRENT_TIMESTAMP))
            """,
            (name, clean_email, amount_dollars, payment_id, paid_at, paid_at),
        )
        membership_id = cursor.lastrowid

    # Save the payment separately for revenue history.
    # This preserves recurring monthly payments without duplicating the member.
    cursor.execute(
        """
        INSERT OR IGNORE INTO membership_payments (
            membership_id,
            name,
            email,
            amount,
            amount_cents,
            payment_id,
            source,
            paid_at
        )
        VALUES (?, ?, ?, ?, ?, ?, 'square', COALESCE(NULLIF(?, ''), CURRENT_TIMESTAMP))
        """,
        (membership_id, name, clean_email, amount_dollars, amount_cents, payment_id, paid_at),
    )

    return True



def classify_square_payment(cursor, payment, amount_cents, note_blob):
    if int(amount_cents or 0) == 100:
        return "ignored_test", None

    # Prefer Square order line item names over amount-only guessing.
    order = square_retrieve_order((payment.get("order_id") or "").strip())
    line_items = order.get("line_items", []) if isinstance(order, dict) else []
    membership_names = {
        "the jukebox circle membership",
        "jukebox circle membership",
    }

    item_names = [
        str(item.get("name") or "").strip().lower()
        for item in line_items
    ]

    if any(name in membership_names for name in item_names):
        if all(name in membership_names for name in item_names):
            return "membership", None
        return "membership_review", None

    mapped_payment = square_mapping_for_payment(cursor, payment)
    if mapped_payment:
        return "ticket", mapped_payment.get("ticket_type")

    for item in line_items:
        ticket_name = line_item_ticket_name(item)
        if ticket_name:
            return "ticket", ticket_name

    if any(item_names):
        return "unmatched", None

    if is_membership_payment_from_payment(payment, amount_cents, note_blob):
        return "membership", None

    # Manual Square door sales sometimes have no item name.
    ticket_name = unnamed_square_door_ticket_name(payment, amount_cents)
    if ticket_name:
        return "ticket", ticket_name

    # Fallback for older/simple payments where item names are not available.
    ticket_name = map_ticket_from_amount(amount_cents)
    if ticket_name:
        return "ticket", ticket_name

    return "unmatched", None


_square_order_cache = {}
_square_sync_guard = threading.Lock()


def square_log(message):
    print(f"[square-sync] {message}", flush=True)


def square_clear_order_cache():
    _square_order_cache.clear()


def square_api_get(path, params=None):
    """GET a Square endpoint. Returns (payload, error_message)."""
    if not SQUARE_ACCESS_TOKEN:
        return None, (
            "Square is not connected. Add SQUARE_ACCESS_TOKEN on Render, "
            "and set SQUARE_ENV to production for the live account."
        )

    try:
        response = requests.get(
            f"{square_base_url()}{path}",
            headers={
                "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
                "Square-Version": SQUARE_API_VERSION,
                "Content-Type": "application/json",
            },
            params=params or {},
            timeout=30,
        )
    except requests.RequestException as exc:
        square_log(f"could not reach Square for {path}: {exc}")
        return None, "Could not reach Square. Try Sync Square again in a few minutes."

    try:
        payload = response.json()
    except ValueError:
        payload = {}

    if response.ok:
        return payload, ""

    errors = payload.get("errors") or []
    detail = ""
    if errors and isinstance(errors[0], dict):
        detail = (errors[0].get("detail") or errors[0].get("code") or "").strip()
    square_log(f"Square HTTP {response.status_code} on {path}: {detail or 'no detail'}")
    if response.status_code in (401, 403):
        return None, (
            "Square rejected the access token. Check SQUARE_ACCESS_TOKEN, "
            "and set SQUARE_ENV to production for the live account."
        )
    return None, detail or f"Square returned an error ({response.status_code})."


def square_configured_location_ids():
    many = os.getenv("SQUARE_LOCATION_IDS", "").strip()
    if many:
        return [part.strip() for part in many.split(",") if part.strip()]
    single = os.getenv("SQUARE_LOCATION_ID", "").strip()
    if single:
        return [single]
    return []


def square_location_ids():
    configured = square_configured_location_ids()
    if configured:
        return configured, ""

    payload, error = square_api_get("/v2/locations")
    if error:
        return [], error

    ids = []
    for location in payload.get("locations") or []:
        if (location.get("status") or "ACTIVE").upper() != "ACTIVE":
            continue
        location_id = (location.get("id") or "").strip()
        if location_id:
            ids.append(location_id)
    square_log(f"using {len(ids)} active Square location(s)")
    return ids, ""


def square_collect_pages(path, params, list_key, limit=None):
    """Page through a Square list endpoint until the cursor runs out."""
    collected = []
    cursor = None
    pages = 0

    while True:
        page_params = dict(params)
        page_params["limit"] = 100
        if cursor:
            page_params["cursor"] = cursor

        payload, error = square_api_get(path, page_params)
        if error:
            return collected, error

        page_rows = payload.get(list_key) or []
        collected.extend(page_rows)
        pages += 1
        square_log(f"{path} page {pages}: {len(page_rows)} {list_key}")

        if limit and len(collected) >= limit:
            return collected[:limit], ""

        cursor = (payload.get("cursor") or "").strip()
        if not cursor or not page_rows:
            return collected, ""


def square_list_payments(begin_time, location_ids=None, limit=None):
    """Return every completed-window payment, paging through each location."""
    targets = list(location_ids or [])
    if not targets:
        targets = [None]

    collected = []
    seen = set()

    for location_id in targets:
        params = {
            "sort_order": "ASC",
            "begin_time": begin_time,
        }
        if location_id:
            params["location_id"] = location_id

        page_rows, error = square_collect_pages(
            "/v2/payments",
            params,
            "payments",
            limit=None if not limit else max(0, limit - len(collected)),
        )
        if error and not page_rows:
            return collected, error

        for payment in page_rows:
            payment_id = (payment.get("id") or "").strip()
            if not payment_id or payment_id in seen:
                continue
            seen.add(payment_id)
            collected.append(payment)
            if limit and len(collected) >= limit:
                return collected, error or ""

        if error:
            return collected, error

    return collected, ""


def square_list_refunds(begin_time, location_ids=None):
    targets = list(location_ids or [])
    if not targets:
        targets = [None]

    collected = []
    seen = set()

    for location_id in targets:
        params = {
            "sort_order": "ASC",
            "begin_time": begin_time,
        }
        if location_id:
            params["location_id"] = location_id

        page_rows, error = square_collect_pages("/v2/refunds", params, "refunds")
        if error and not page_rows:
            return collected, error

        for refund in page_rows:
            refund_id = (refund.get("id") or "").strip()
            if not refund_id or refund_id in seen:
                continue
            seen.add(refund_id)
            collected.append(refund)

        if error:
            return collected, error

    return collected, ""


def square_retrieve_order(order_id):
    if not SQUARE_ACCESS_TOKEN or not order_id:
        return {}

    cached_order = _square_order_cache.get(order_id)

    if cached_order and cached_order.get("state") == "COMPLETED":
        return cached_order

    _square_order_cache.pop(order_id, None)

    endpoint = f"{square_base_url()}/v2/orders/{order_id}"
    req = urlrequest.Request(
        endpoint,
        headers={
            "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
            "Square-Version": "2024-11-20",
            "Content-Type": "application/json",
        },
        method="GET",
    )

    try:
        with urlrequest.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            order = payload.get("order", {}) or {}
            if order.get("state") == "COMPLETED":
                _square_order_cache[order_id] = order
            return order
    except urlerror.HTTPError as exc:
        square_log(f"order {order_id} HTTP {exc.code}")
    except Exception as exc:
        square_log(f"order {order_id} error: {exc}")
    return {}


def square_retrieve_payment(payment_id):
    if not SQUARE_ACCESS_TOKEN or not payment_id:
        return {}

    endpoint = f"{square_base_url()}/v2/payments/{payment_id}"
    req = urlrequest.Request(
        endpoint,
        headers={
            "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
            "Square-Version": "2024-11-20",
            "Content-Type": "application/json",
        },
        method="GET",
    )
    try:
        with urlrequest.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return payload.get("payment", {}) or {}
    except Exception as exc:
        print("Square retrieve payment error:", exc)
    return {}


def square_retrieve_customer(customer_id):
    customer_id = str(customer_id or "").strip()

    if not SQUARE_ACCESS_TOKEN or not customer_id:
        return {}

    endpoint = f"{square_base_url()}/v2/customers/{urllib.parse.quote(customer_id)}"

    req = urlrequest.Request(
        endpoint,
        headers={
            "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
            "Square-Version": "2026-09-16",
            "Content-Type": "application/json",
        },
        method="GET",
    )

    try:
        with urlrequest.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return payload.get("customer", {}) or {}
    except urlerror.HTTPError as exc:
        print("Square retrieve customer HTTP error:", exc.code)
    except Exception as exc:
        print("Square retrieve customer error:", exc)

    return {}


def square_retrieve_subscription(subscription_id):
    subscription_id = str(subscription_id or "").strip()

    if not SQUARE_ACCESS_TOKEN or not subscription_id:
        return {}

    endpoint = (
        f"{square_base_url()}/v2/subscriptions/"
        f"{urllib.parse.quote(subscription_id)}"
    )

    req = urlrequest.Request(
        endpoint,
        headers={
            "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
            "Square-Version": "2026-09-16",
            "Content-Type": "application/json",
        },
        method="GET",
    )

    try:
        with urlrequest.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return payload.get("subscription", {}) or {}
    except urlerror.HTTPError as exc:
        print("Square retrieve subscription HTTP error:", exc.code)
    except Exception as exc:
        print("Square retrieve subscription error:", exc)

    return {}


def apply_square_membership_lifecycle(
    cursor,
    event_type,
    subscription=None,
    invoice=None,
    customer=None,
):
    """
    Match a Square subscription/invoice event to an existing Square-backed
    membership and apply the appropriate local membership status.
    """

    subscription = subscription or {}
    invoice = invoice or {}

    subscription_id = str(
        subscription.get("id")
        or invoice.get("subscription_id")
        or ""
    ).strip()

    customer_id = str(
        subscription.get("customer_id")
        or invoice.get("primary_recipient", {}).get("customer_id")
        or ""
    ).strip()

    square_subscription_status = str(
        subscription.get("status") or ""
    ).strip().upper()

    local_status = None

    if event_type == "invoice.scheduled_charge_failed":
        local_status = "Payment Issue"

    elif event_type == "invoice.payment_made":
        local_status = "Active"

    elif event_type in ("subscription.created", "subscription.updated"):
        if square_subscription_status in ("CANCELED", "DEACTIVATED"):
            local_status = "Inactive"
        elif square_subscription_status == "ACTIVE":
            local_status = "Active"

    membership_id = None

    # 1. Exact Square subscription ID.
    if subscription_id:
        cursor.execute(
            """
            SELECT id
            FROM memberships
            WHERE source = 'square'
              AND square_subscription_id = ?
            ORDER BY id
            LIMIT 1
            """,
            (subscription_id,),
        )
        row = cursor.fetchone()
        if row:
            membership_id = row[0]

    # 2. Exact Square customer ID.
    if membership_id is None and customer_id:
        cursor.execute(
            """
            SELECT id
            FROM memberships
            WHERE source = 'square'
              AND square_customer_id = ?
            ORDER BY id
            LIMIT 1
            """,
            (customer_id,),
        )
        row = cursor.fetchone()
        if row:
            membership_id = row[0]

    # 3. Existing legacy Square membership matched by customer email.
    if customer is None:
        customer = square_retrieve_customer(customer_id) if customer_id else {}

    customer_email = str(
        (customer or {}).get("email_address") or ""
    ).strip().lower()

    if membership_id is None and customer_email:
        cursor.execute(
            """
            SELECT id
            FROM memberships
            WHERE source = 'square'
              AND LOWER(TRIM(COALESCE(email, ''))) = ?
            ORDER BY
                CASE
                    WHEN LOWER(COALESCE(status, '')) = 'active' THEN 0
                    ELSE 1
                END,
                id
            LIMIT 1
            """,
            (customer_email,),
        )
        row = cursor.fetchone()
        if row:
            membership_id = row[0]

    if membership_id is None:
        return {
            "matched": False,
            "membership_id": None,
            "subscription_id": subscription_id,
            "customer_id": customer_id,
            "customer_email": customer_email,
            "square_status": square_subscription_status,
            "local_status": None,
        }

    cursor.execute(
        """
        UPDATE memberships
        SET square_customer_id =
                COALESCE(NULLIF(?, ''), square_customer_id),
            square_subscription_id =
                COALESCE(NULLIF(?, ''), square_subscription_id),
            square_subscription_status =
                COALESCE(NULLIF(?, ''), square_subscription_status),
            status = COALESCE(?, status),
            membership_status_updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (
            customer_id,
            subscription_id,
            square_subscription_status,
            local_status,
            membership_id,
        ),
    )

    return {
        "matched": True,
        "membership_id": membership_id,
        "subscription_id": subscription_id,
        "customer_id": customer_id,
        "customer_email": customer_email,
        "square_status": square_subscription_status,
        "local_status": local_status,
    }


def square_search_subscriptions(limit=100):
    if not SQUARE_ACCESS_TOKEN:
        return []

    endpoint = f"{square_base_url()}/v2/subscriptions/search"

    body = {
        "limit": min(max(int(limit or 100), 1), 200),
    }

    req = urlrequest.Request(
        endpoint,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
            "Square-Version": "2026-09-16",
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with urlrequest.urlopen(req, timeout=25) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return payload.get("subscriptions", []) or []
    except urlerror.HTTPError as exc:
        print("Square search subscriptions HTTP error:", exc.code)
    except Exception as exc:
        print("Square search subscriptions error:", exc)

    return []


def reconcile_square_membership_subscriptions(cursor, apply_status=False):
    """
    Match Square subscriptions to existing Square-backed memberships.

    Safe first-pass behavior:
    - Match by an already-linked Square subscription/customer ID first.
    - Otherwise retrieve the Square customer and match by email.
    - Preserve the existing membership_group.
    - Never attach Square subscriptions to manual-entry memberships.
    - Status changes are disabled unless apply_status=True.
    """

    subscriptions = square_search_subscriptions(limit=200)

    summary = {
        "seen": len(subscriptions),
        "matched": 0,
        "unmatched": 0,
        "status_updated": 0,
        "details": [],
    }

    for subscription in subscriptions:
        subscription_id = str(subscription.get("id") or "").strip()
        customer_id = str(subscription.get("customer_id") or "").strip()
        square_status = str(subscription.get("status") or "").strip().upper()

        if not subscription_id:
            continue

        customer = square_retrieve_customer(customer_id) if customer_id else {}

        customer_email = str(
            customer.get("email_address")
            or ""
        ).strip().lower()

        customer_name = " ".join(
            part.strip()
            for part in (
                str(customer.get("given_name") or ""),
                str(customer.get("family_name") or ""),
            )
            if part.strip()
        )

        # Prefer an existing Square ID link.
        cursor.execute(
            """
            SELECT id, name, email, status, membership_group, source
            FROM memberships
            WHERE source = 'square'
              AND (
                    square_subscription_id = ?
                    OR (
                        ? <> ''
                        AND square_customer_id = ?
                    )
                  )
            ORDER BY id
            LIMIT 1
            """,
            (subscription_id, customer_id, customer_id),
        )
        member = cursor.fetchone()

        # Existing records predate subscription IDs, so fall back to email.
        if not member and customer_email:
            cursor.execute(
                """
                SELECT id, name, email, status, membership_group, source
                FROM memberships
                WHERE source = 'square'
                  AND LOWER(TRIM(COALESCE(email, ''))) = ?
                ORDER BY
                    CASE
                        WHEN LOWER(COALESCE(status, '')) = 'active' THEN 0
                        ELSE 1
                    END,
                    id
                LIMIT 1
                """,
                (customer_email,),
            )
            member = cursor.fetchone()

        if not member:
            summary["unmatched"] += 1
            summary["details"].append(
                {
                    "subscription_id": subscription_id,
                    "customer_id": customer_id,
                    "email": customer_email,
                    "name": customer_name,
                    "square_status": square_status,
                    "result": "unmatched",
                }
            )
            continue

        membership_id = member[0]
        existing_name = str(member[1] or "").strip()

        final_name = (
            existing_name
            if existing_name and existing_name.lower() != "member"
            else customer_name or existing_name or "Member"
        )

        cursor.execute(
            """
            UPDATE memberships
            SET square_customer_id = ?,
                square_subscription_id = ?,
                square_subscription_status = ?,
                name = ?,
                membership_status_updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
            """,
            (
                customer_id or None,
                subscription_id,
                square_status or None,
                final_name,
                membership_id,
            ),
        )

        summary["matched"] += 1

        if apply_status:
            local_status = None

            if square_status in ("CANCELED", "DEACTIVATED"):
                local_status = "Inactive"
            elif square_status == "ACTIVE":
                local_status = "Active"

            if local_status:
                cursor.execute(
                    """
                    UPDATE memberships
                    SET status = ?,
                        membership_status_updated_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                    """,
                    (local_status, membership_id),
                )
                summary["status_updated"] += 1

        summary["details"].append(
            {
                "membership_id": membership_id,
                "subscription_id": subscription_id,
                "customer_id": customer_id,
                "email": customer_email,
                "name": final_name,
                "membership_group": member[4],
                "local_status": member[3],
                "square_status": square_status,
                "result": "matched",
            }
        )

    return summary


def square_list_payment_refunds(payment_id):
    payment_id = str(payment_id or "").strip()

    if not SQUARE_ACCESS_TOKEN or not payment_id:
        return []

    endpoint = f"{square_base_url()}/v2/refunds"
    refunds = []
    cursor = None

    for _ in range(10):
        params = {
            "payment_id": payment_id,
            "limit": 100,
        }

        if cursor:
            params["cursor"] = cursor

        try:
            response = requests.get(
                endpoint,
                headers={
                    "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
                    "Square-Version": "2026-05-20",
                    "Content-Type": "application/json",
                },
                params=params,
                timeout=25,
            )
        except requests.RequestException as exc:
            print("[square-refund-sync] connection error:", exc)
            return []

        try:
            response_data = response.json()
        except ValueError:
            response_data = {}

        if not response.ok:
            print(
                "[square-refund-sync] API error:",
                response.status_code,
                response_data,
            )
            return []

        page_refunds = response_data.get("refunds") or []

        refunds.extend(
            refund
            for refund in page_refunds
            if str(refund.get("payment_id") or "").strip() == payment_id
        )

        cursor = str(response_data.get("cursor") or "").strip()

        if not cursor:
            break

    return refunds


def square_refund_payment(
    payment_id,
    amount_cents,
    reason="Ticket refund",
    idempotency_key=None,
):
    payment_id = (payment_id or "").strip()

    try:
        amount_cents = int(amount_cents or 0)
    except (TypeError, ValueError):
        amount_cents = 0

    if not SQUARE_ACCESS_TOKEN:
        return {
            "ok": False,
            "error": "Square access token is missing.",
        }

    if not payment_id:
        return {
            "ok": False,
            "error": "Square payment ID is missing.",
        }

    if amount_cents <= 0:
        return {
            "ok": False,
            "error": "Refund amount must be greater than zero.",
        }

    refund_key = (
        (idempotency_key or "").strip()
        or f"ticket-refund-{secrets.token_hex(16)}"
    )

    payload = {
        "idempotency_key": refund_key,
        "payment_id": payment_id,
        "amount_money": {
            "amount": amount_cents,
            "currency": "USD",
        },
        "reason": (reason or "Ticket refund").strip()[:192],
    }

    endpoint = f"{square_base_url()}/v2/refunds"

    try:
        response = requests.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
                "Square-Version": "2026-07-15",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=25,
        )
    except requests.RequestException as exc:
        print("[square-refund] connection error:", exc)
        return {
            "ok": False,
            "error": "Square could not be reached. No refund was submitted.",
        }

    try:
        response_data = response.json()
    except ValueError:
        response_data = {}

    if not response.ok:
        print(
            "[square-refund] API error:",
            response.status_code,
            response_data,
        )

        errors = response_data.get("errors") or []
        error_message = (
            errors[0].get("detail")
            if errors and isinstance(errors[0], dict)
            else "Square could not process the refund."
        )

        return {
            "ok": False,
            "error": error_message,
            "status_code": response.status_code,
        }

    refund = response_data.get("refund") or {}

    return {
        "ok": True,
        "refund": refund,
        "refund_id": (refund.get("id") or "").strip(),
        "status": (refund.get("status") or "PENDING").strip().upper(),
        "amount_cents": int(
            ((refund.get("amount_money") or {}).get("amount"))
            or amount_cents
        ),
        "idempotency_key": refund_key,
    }


def parse_line_item_quantity(item):
    raw = (item or {}).get("quantity", 1)
    try:
        qty = int(str(raw))
    except Exception:
        qty = 1
    return max(1, qty)


def line_item_ticket_name(item):
    name = ((item or {}).get("name") or "").strip()
    mapped = SQUARE_TO_DB_MAP.get(name, name)
    if mapped in CANONICAL_TICKET_TYPES:
        return mapped
    return None


def square_mapping_candidates_for_line_item(item, payment=None):
    payment = payment or {}
    item = item or {}

    candidates = [
        item.get("name"),
        item.get("variation_name"),
        item.get("catalog_object_id"),
        item.get("variation_catalog_object_id"),
        item.get("uid"),
        payment.get("reference_id"),
        payment.get("note"),
        payment.get("receipt_number"),
    ]

    variation = item.get("variation") or {}
    if isinstance(variation, dict):
        candidates.extend([
            variation.get("name"),
            variation.get("id"),
            variation.get("catalog_object_id"),
        ])

    return {
        str(value).strip().lower()
        for value in candidates
        if value is not None and str(value).strip()
    }


def square_mapping_for_line_item(cursor, item, payment=None):
    candidates = square_mapping_candidates_for_line_item(item, payment)

    if not candidates:
        return None

    cursor.execute("""
        SELECT event_name, square_item_name, ticket_type
        FROM event_square_mappings
    """)
    mappings = cursor.fetchall()

    for mapping in mappings:
        try:
            mapped_identifier = (mapping["square_item_name"] or "").strip().lower()
            event_name = mapping["event_name"]
            ticket_type = mapping["ticket_type"]
        except Exception:
            mapped_identifier = (mapping[1] or "").strip().lower()
            event_name = mapping[0]
            ticket_type = mapping[2]

        if mapped_identifier and mapped_identifier in candidates:
            return {
                "event_name": event_name,
                "ticket_type": ticket_type,
                "matched_identifier": mapped_identifier,
            }

    return None


def square_mapping_for_mixed_line_item(cursor, item):
    candidates = square_mapping_candidates_for_line_item(item)

    if not candidates:
        return None

    cursor.execute("""
        SELECT event_name, square_item_name, ticket_type
        FROM event_square_mappings
    """)

    matches = set()

    for row in cursor.fetchall():
        event_name = (row[0] or "").strip()
        identifier = (row[1] or "").strip().lower()
        ticket_type = (row[2] or "").strip()

        if identifier and identifier in candidates:
            if not event_name or not ticket_type:
                raise ValueError("Incomplete mixed-payment ticket mapping")

            matches.add((event_name, ticket_type))

    if len(matches) > 1:
        raise ValueError("Conflicting mixed-payment ticket mappings")

    if not matches:
        return None

    event_name, ticket_type = next(iter(matches))

    return {
        "event_name": event_name,
        "ticket_type": ticket_type,
    }


def square_mapping_for_payment(cursor, payment):
    payment = payment or {}

    order = square_retrieve_order((payment.get("order_id") or "").strip())
    line_items = order.get("line_items", []) if isinstance(order, dict) else []

    for item in line_items:
        mapping = square_mapping_for_line_item(cursor, item, payment)
        if mapping:
            return mapping

    payment_candidates = {
        str(value).strip().lower()
        for value in [
            payment.get("reference_id"),
            payment.get("note"),
            payment.get("receipt_number"),
        ]
        if value is not None and str(value).strip()
    }

    if payment_candidates:
        cursor.execute("""
            SELECT event_name, square_item_name, ticket_type
            FROM event_square_mappings
        """)

        for mapping in cursor.fetchall():
            try:
                mapped_identifier = (mapping["square_item_name"] or "").strip().lower()
                event_name = mapping["event_name"]
                ticket_type = mapping["ticket_type"]
            except Exception:
                mapped_identifier = (mapping[1] or "").strip().lower()
                event_name = mapping[0]
                ticket_type = mapping[2]

            if mapped_identifier and mapped_identifier in payment_candidates:
                return {
                    "event_name": event_name,
                    "ticket_type": ticket_type,
                    "matched_identifier": mapped_identifier,
                }

    return None


def parse_qty_from_note(note):
    raw = str(note or "")
    if "qty:" not in raw:
        return 1
    try:
        value = raw.split("qty:", 1)[1].split(";", 1)[0].strip()
        qty = int(value)
        return max(1, qty)
    except Exception:
        return 1


def parse_ticket_from_note(note):
    raw = str(note or "")
    if "ticket:" not in raw:
        return None
    try:
        value = raw.split("ticket:", 1)[1].split(";", 1)[0].strip()
    except Exception:
        value = ""
    mapped = SQUARE_TO_DB_MAP.get(value, value)
    if mapped in CANONICAL_TICKET_TYPES:
        return mapped
    return None


def unnamed_square_door_quantity(payment, amount_cents):
    """
    Manual Square door sales sometimes have no item name.
    Treat unnamed $20/$40 completed card payments as door General Admission tickets.
    """
    amount = int(amount_cents or 0)
    if amount not in (2000, 4000):
        return 0

    if (payment.get("source_type") or "").upper() != "CARD":
        return 0

    order = square_retrieve_order((payment.get("order_id") or "").strip())
    line_items = order.get("line_items", []) if isinstance(order, dict) else []
    if not line_items:
        return 0

    has_named_item = any(((item or {}).get("name") or "").strip() for item in line_items)
    if has_named_item:
        return 0

    return max(1, amount // 2000)


def unnamed_square_door_ticket_name(payment, amount_cents):
    if unnamed_square_door_quantity(payment, amount_cents):
        return "General Admission"
    return None


def extract_quantity_from_payment(payment):
    # 1) Direct quantity field (if upstream provided)
    raw = (payment or {}).get("quantity", None)
    if raw not in (None, ""):
        try:
            return max(1, int(str(raw)))
        except Exception:
            pass

    amount_cents = int(((payment or {}).get("amount_money", {}) or {}).get("amount") or 0)
    unnamed_door_qty = unnamed_square_door_quantity(payment or {}, amount_cents)
    if unnamed_door_qty:
        return unnamed_door_qty

    # 2) Sum Square order line item quantities when available
    order = square_retrieve_order((payment or {}).get("order_id", ""))
    line_items = order.get("line_items", []) if isinstance(order, dict) else []
    if line_items:
        total = 0
        for item in line_items:
            total += parse_line_item_quantity(item)
        if total > 0:
            return total

    # 3) qty:<n> encoded in note fallback
    return parse_qty_from_note((payment or {}).get("note"))



def square_line_item_is_merch(item, catalog_names):
    import re

    name = ((item or {}).get("name") or "").strip().lower()

    if not name:
        return False

    hints = ("shirt", "tee", "t-shirt", "tshirt", "hoodie", "merch")

    if any(re.search(r"\b" + re.escape(hint) + r"\b", name) for hint in hints):
        return True

    return any(product_name and product_name in name for product_name in catalog_names)


def square_payment_is_merch(payment):
    order = square_retrieve_order((payment.get("order_id") or "").strip())
    line_items = order.get("line_items", []) if isinstance(order, dict) else []

    if not line_items:
        return False

    catalog_names = []
    try:
        catalog_names = [
            item["name"].strip().lower()
            for item in get_merch_catalog()
            if item.get("name")
        ]
    except Exception:
        catalog_names = []

    return any(
        square_line_item_is_merch(item, catalog_names)
        for item in line_items
    )


def record_square_merch_order(cursor, payment, amount_cents, email, selected_items=None):
    """Save a Square shirt sale once. Re-syncing the same payment does not add another order."""
    payment_id = (payment.get("id") or "").strip()
    if not payment_id:
        return False

    cursor.execute(
        "SELECT id FROM merch_orders WHERE square_payment_id = ?",
        (payment_id,),
    )
    if cursor.fetchone():
        return False

    if selected_items is None:
        order = square_retrieve_order((payment.get("order_id") or "").strip())
        line_items = order.get("line_items", []) if isinstance(order, dict) else []
    else:
        line_items = selected_items
        if not line_items:
            return False
    cart = []
    for item in line_items:
        name = ((item or {}).get("name") or "Shirt").strip()
        quantity = parse_line_item_quantity(item)
        total_money = ((item or {}).get("total_money") or {}).get("amount")
        try:
            line_cents = int(total_money)
        except (TypeError, ValueError):
            line_cents = 0
        cart.append({
            "name": name,
            "quantity": quantity,
            "price_cents": line_cents,
        })

    if not cart:
        cart.append({
            "name": "Square merchandise",
            "quantity": 1,
            "price_cents": int(amount_cents or 0),
        })

    billing = payment.get("billing_address") or {}
    name = " ".join(
        part for part in (
            (billing.get("first_name") or "").strip(),
            (billing.get("last_name") or "").strip(),
        ) if part
    ) or "Square customer"
    buyer_email = (email or payment.get("buyer_email_address") or "").strip().lower() or "no-email@example.com"
    paid_at = (payment.get("created_at") or "").strip() or None
    order_number = f"SQ-{payment_id[-10:]}"

    cursor.execute(
        """
        INSERT INTO merch_orders (
            order_number, customer_name, customer_email, fulfillment_method,
            cart_json, subtotal_cents, shipping_cents, tax_cents, total_cents,
            square_payment_id, payment_status, order_status, paid_at,
            manual_payment_method, manual_payment_notes, created_at
        ) VALUES (?, ?, ?, 'Pickup', ?, ?, 0, 0, ?, ?, 'paid', 'New', ?, 'Square', 'Imported from Square', COALESCE(?, CURRENT_TIMESTAMP))
        """,
        (
            order_number,
            name,
            buyer_email,
            json.dumps(cart),
            int(amount_cents or 0),
            int(amount_cents or 0),
            payment_id,
            paid_at,
            paid_at,
        ),
    )
    square_log(f"saved merch order {order_number} for payment {payment_id}")
    return True


def process_mixed_square_payment(cursor, payment, amount_cents, email, dry_run=False):
    payment_id = (payment.get("id") or "").strip()

    order_id = (payment.get("order_id") or "").strip()
    order = square_retrieve_order(order_id)
    items = order.get("line_items", []) if isinstance(order, dict) else []

    if (
        order_id
        and not items
        and order.get("state") == "COMPLETED"
        and amount_cents == 0
        and (payment.get("amount_money") or {}).get("amount") == 0
        and (payment.get("tip_money") or {}).get("amount", 0) == 0
    ):
        return {"status": "duplicate"}

    if order_id and not items:
        raise RuntimeError(
            f"Square order {order_id} has unavailable line items; "
            "payment classification deferred"
        )

    membership_names = {
        "the jukebox circle membership",
        "jukebox circle membership",
    }

    membership_items = [
        str(item.get("name") or "").strip().lower()
        in membership_names
        for item in items
    ]

    if any(membership_items) and not all(membership_items):
        if not dry_run:
            log_unmapped_square_payment(
                cursor, payment, amount_cents, email,
                "Mixed membership payment requires manual review"
            )
        return {"status": "review"}

    catalog_names = [
        item["name"].strip().lower()
        for item in get_merch_catalog()
        if item.get("name")
    ]

    merch_items = []
    ticket_items = []

    for item in items:
        if square_line_item_is_merch(item, catalog_names):
            merch_items.append(item)
        else:
            ticket_items.append(item)

    if not merch_items or not ticket_items:
        return None

    if not payment_id:
        raise ValueError("Missing mixed-payment ID")

    cursor.execute("SAVEPOINT mixed_square_payment")

    try:
        if already_logged_payment(cursor, payment_id):
            cursor.execute("RELEASE SAVEPOINT mixed_square_payment")
            return {"status": "duplicate"}

        cursor.execute("""
            SELECT 1 FROM merch_orders
            WHERE square_payment_id = ?
        """, (payment_id,))

        if cursor.fetchone():
            raise ValueError("Existing merchandise allocation")

        cursor.execute("""
            SELECT 1 FROM event_tickets
            WHERE payment_id = ?
               OR substr(payment_id, 1, length(?) + 1) = ? || ':'
        """, (payment_id, payment_id, payment_id))

        if cursor.fetchone():
            raise ValueError("Existing ticket allocation")

        def item_amount(item):
            amount = (item.get("total_money") or {}).get("amount")
            quantity = str(item.get("quantity", "")).strip()

            if type(amount) is not int or amount < 0:
                raise ValueError("Invalid line-item amount")

            if not quantity.isdigit() or int(quantity) < 1:
                raise ValueError("Invalid line-item quantity")

            return amount

        merch_cents = sum(item_amount(item) for item in merch_items)
        ticket_cents = sum(item_amount(item) for item in ticket_items)

        if merch_cents + ticket_cents != amount_cents:
            raise ValueError("Line-item totals do not match payment")

        for item in merch_items:
            if square_mapping_for_mixed_line_item(cursor, item):
                raise ValueError("Item matches both merchandise and ticket")

        for item in ticket_items:
            if not square_mapping_for_mixed_line_item(cursor, item):
                raise ValueError("Unknown non-merchandise item")

        if dry_run:
            cursor.execute("RELEASE SAVEPOINT mixed_square_payment")
            return {
                "status": "processed",
                "merch_cents": merch_cents,
                "ticket_cents": ticket_cents,
                "ticket_ids": [],
            }

        saved = record_square_merch_order(
            cursor, payment, merch_cents, email,
            selected_items=merch_items
        )

        if not saved:
            raise ValueError("Merchandise allocation failed")

        ticket_ids = create_ticket_from_square_payment(
            cursor, payment, ticket_cents, email,
            selected_items=ticket_items
        )

        expected_quantity = sum(
            int(item["quantity"]) for item in ticket_items
        )

        if len(ticket_ids) != expected_quantity:
            raise ValueError("Ticket allocation incomplete")

        tip_cents = int(
            (payment.get("tip_money") or {}).get("amount") or 0
        )

        log_square_payment(
            cursor, payment_id, "mixed",
            amount_cents, tip_cents
        )

        cursor.execute("RELEASE SAVEPOINT mixed_square_payment")

        return {
            "status": "processed",
            "merch_cents": merch_cents,
            "ticket_cents": ticket_cents,
            "ticket_ids": ticket_ids,
        }

    except Exception as exc:
        cursor.execute("ROLLBACK TO SAVEPOINT mixed_square_payment")
        cursor.execute("RELEASE SAVEPOINT mixed_square_payment")

        if not isinstance(exc, ValueError):
            raise

        if not dry_run:
            log_unmapped_square_payment(
                cursor, payment, amount_cents, email,
                "Mixed payment: " + str(exc)
            )

        return {"status": "review"}


def apply_square_refund_to_merch(cursor, refund):

    mixed_payment_id = str(
        (refund or {}).get("payment_id") or ""
    ).strip()

    if mixed_payment_id and square_payment_requires_mixed_refund_review(
        cursor, mixed_payment_id
    ):
        return False

    payment_id = str((refund or {}).get("payment_id") or "").strip()
    status = str((refund or {}).get("status") or "").strip().upper()
    amount_cents = int((((refund or {}).get("amount_money") or {}).get("amount")) or 0)
    if not payment_id or status != "COMPLETED" or amount_cents <= 0:
        return False

    cursor.execute(
        """
        SELECT id, total_cents, payment_status
        FROM merch_orders
        WHERE square_payment_id = ?
        """,
        (payment_id,),
    )
    row = cursor.fetchone()
    if not row:
        return False

    current_status = str(row[2] or "").strip().lower()
    if current_status == "refunded":
        return False
    if amount_cents < int(row[1] or 0):
        return False

    cursor.execute(
        "UPDATE merch_orders SET payment_status = 'Refunded' WHERE id = ?",
        (row[0],),
    )
    square_log(f"marked merch payment {payment_id} refunded")
    return True


def read_square_sync_state():
    empty = {
        "last_attempt_at": "",
        "last_success_at": "",
        "last_success_label": "",
        "last_error": "",
        "last_summary": "",
        "payments_seen": 0,
        "payments_imported": 0,
    }
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM square_sync_state WHERE id = 1").fetchone()
        conn.close()
    except sqlite3.Error:
        return empty
    if not row:
        return empty
    raw_success = row["last_success_at"] or ""
    friendly = raw_success
    try:
        stamped = datetime.strptime(raw_success.replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
        friendly = stamped.strftime("%b %d, %Y at %H:%M UTC")
    except ValueError:
        pass
    return {
        "last_attempt_at": row["last_attempt_at"] or "",
        "last_success_at": raw_success,
        "last_success_label": friendly,
        "last_error": row["last_error"] or "",
        "last_summary": row["last_summary"] or "",
        "payments_seen": int(row["payments_seen"] or 0),
        "payments_imported": int(row["payments_imported"] or 0),
    }


def write_square_sync_state(success, error_message, summary):
    now = datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
    summary_text = (
        f"Seen {summary.get('total_seen', 0)}, "
        f"new {summary.get('processed', 0)}, "
        f"already saved {summary.get('duplicates', 0)}, "
        f"need a match {summary.get('unmatched', 0)}, "
        f"membership conflicts {summary.get('membership_conflicts', 0)}, "
        f"refunds {summary.get('refunds', 0)}."
    )
    try:
        conn = sqlite3.connect(DB_PATH)
        previous = conn.execute(
            "SELECT last_success_at FROM square_sync_state WHERE id = 1"
        ).fetchone()
        last_success = previous[0] if previous and previous[0] else None
        if success:
            last_success = now
        conn.execute(
            """
            INSERT INTO square_sync_state (
                id, last_attempt_at, last_success_at, last_error, last_summary,
                payments_seen, payments_imported
            ) VALUES (1, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                last_attempt_at = excluded.last_attempt_at,
                last_success_at = excluded.last_success_at,
                last_error = excluded.last_error,
                last_summary = excluded.last_summary,
                payments_seen = excluded.payments_seen,
                payments_imported = excluded.payments_imported
            """,
            (
                now,
                last_success,
                "" if success else (error_message or "Square sync failed."),
                summary_text,
                int(summary.get("total_seen") or 0),
                int(summary.get("processed") or 0),
            ),
        )
        conn.commit()
        conn.close()
    except sqlite3.Error as exc:
        square_log(f"could not save sync status: {exc}")


def square_sync_begin_time(full_history):
    if full_history:
        return SQUARE_SYNC_BEGIN_TIME
    state = read_square_sync_state()
    last_success = coerce_record_date(state.get("last_success_at"))
    if not last_success:
        return SQUARE_SYNC_BEGIN_TIME
    start = last_success - timedelta(days=3)
    return start.strftime("%Y-%m-%dT00:00:00Z")


def ensure_membership_columns(cursor):
    """Add the membership columns Square sync writes, including on an older database."""
    membership_columns = {
        "email": "TEXT",
        "amount": "REAL",
        "status": "TEXT",
        "name": "TEXT",
        "payment_id": "TEXT",
        "source": "TEXT",
        "membership_group": "TEXT",
        "started_at": "TEXT",
        "last_payment_at": "TEXT",
        "square_customer_id": "TEXT",
        "square_subscription_id": "TEXT",
        "square_subscription_status": "TEXT",
        "membership_status_updated_at": "TEXT",
    }
    payment_columns = {
        "membership_id": "INTEGER",
        "name": "TEXT",
        "email": "TEXT",
        "amount": "REAL",
        "amount_cents": "INTEGER",
        "payment_id": "TEXT",
        "source": "TEXT",
        "paid_at": "TEXT",
        "created_at": "TEXT",
    }
    cursor.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'memberships'"
    )
    if cursor.fetchone():
        cursor.execute("PRAGMA table_info(memberships)")
        existing = {row[1] for row in cursor.fetchall()}
        for column_name, column_type in membership_columns.items():
            if column_name not in existing:
                cursor.execute(
                    f"ALTER TABLE memberships ADD COLUMN {column_name} {column_type}"
                )
    cursor.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'membership_payments'"
    )
    if cursor.fetchone():
        cursor.execute("PRAGMA table_info(membership_payments)")
        existing = {row[1] for row in cursor.fetchall()}
        for column_name, column_type in payment_columns.items():
            if column_name not in existing:
                cursor.execute(
                    f"ALTER TABLE membership_payments ADD COLUMN {column_name} {column_type}"
                )


def recover_paid_website_order(cursor, website_order, payment):
    payment_id = payment["id"]
    amount = payment["amount_money"]["amount"]
    expected = int(website_order.get("total_ticket_quantity") or 0)

    if expected < 1:
        raise ValueError("Invalid website ticket quantity")

    if int((payment.get("refunded_money") or {}).get("amount") or 0):
        raise ValueError("Refunded payment requires review")

    if payment.get("refund_ids"):
        raise ValueError("Payment has refunds requiring review")

    if str(website_order.get("order_status") or "").lower() not in (
        "new", "confirmed"
    ):
        raise ValueError("Website order status requires review")

    verify_website_payment_total(website_order, payment)

    cursor.execute("""
        SELECT category FROM square_payment_log
        WHERE payment_id = ?
    """, (payment_id,))

    logged = cursor.fetchone()

    if logged and logged[0] != "ticket":
        raise ValueError("Conflicting payment classification")

    if square_payment_recorded_as_door_revenue(cursor, payment_id):
        raise ValueError("Payment already recorded as door revenue")

    cursor.execute("""
        SELECT COUNT(*) FROM event_tickets
        WHERE payment_id = ? OR payment_id LIKE ?
    """, (payment_id, payment_id + ":%"))

    if cursor.fetchone()[0]:
        raise ValueError("Existing tickets require reconciliation")

    # Initially restrict automatic recovery to Quiet Storm GA orders.
    if website_order.get("event_name") != "Quiet Storm Live — Neo Soul Meets R&B":
        raise ValueError("Event requires fulfillment review")

    selections = json.loads(website_order.get("tickets_json") or "[]")

    if not selections or any(
        item.get("name") != "General Admission"
        for item in selections
    ):
        raise ValueError("Reserved seating requires fulfillment review")

    created = create_tickets_from_ticket_order(
        cursor, website_order, payment
    )

    cursor.execute("""
        SELECT COUNT(*), COALESCE(SUM(amount_cents), 0)
        FROM event_tickets
        WHERE payment_id = ? OR payment_id LIKE ?
    """, (payment_id, payment_id + ":%"))

    count, total = cursor.fetchone()

    if count != expected or total != amount:
        raise ValueError("Recovered ticket totals do not match payment")

    cursor.execute("""
        UPDATE ticket_orders
        SET square_payment_id = ?,
            payment_status = 'Paid',
            order_status = 'Confirmed',
            paid_at = COALESCE(paid_at, CURRENT_TIMESTAMP),
            tickets_created_at = COALESCE(
                tickets_created_at, CURRENT_TIMESTAMP
            )
        WHERE id = ?
    """, (payment_id, website_order["id"]))

    if cursor.rowcount != 1:
        raise ValueError("Website order update failed")

    return created


def sync_square_payments(limit=0, full_resync=False, include_diagnostics=False, dry_run=False, full_history=None, reason="manual"):
    square_clear_order_cache()
    if full_history is None:
        full_history = bool(full_resync) or not read_square_sync_state().get("last_success_at")

    counts = {
        "processed": 0,
        "tickets": 0,
        "memberships": 0,
        "merch": 0,
        "duplicates": 0,
        "unmatched": 0,
        "membership_conflicts": 0,
        "refunds": 0,
        "skipped": 0,
        "total_seen": 0,
        "details": [],
        "error": "",
        "status": "ok",
    }

    if not SQUARE_ACCESS_TOKEN:
        counts["error"] = (
            "Square is not connected. Add SQUARE_ACCESS_TOKEN on Render, "
            "and set SQUARE_ENV to production for the live account."
        )
        counts["status"] = "error"
        square_log(counts["error"])
        if not dry_run:
            write_square_sync_state(False, counts["error"], counts)
        return counts

    location_ids, location_error = square_location_ids()
    if location_error and not location_ids:
        counts["error"] = location_error
        counts["status"] = "error"
        if not dry_run:
            write_square_sync_state(False, location_error, counts)
        return counts

    begin_time = square_sync_begin_time(full_history)
    page_limit = int(limit or 0) or None
    square_log(
        f"start reason={reason} env={SQUARE_ENV} "
        f"history={'full' if full_history else 'recent'} "
        f"begin={begin_time} locations={','.join(location_ids) if location_ids else 'all'}"
    )

    payments, list_error = square_list_payments(begin_time, location_ids, page_limit)
    counts["total_seen"] = len(payments)
    if list_error and not payments:
        counts["error"] = list_error
        counts["status"] = "error"
        if not dry_run:
            write_square_sync_state(False, list_error, counts)
        return counts

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    if dry_run:
        cursor.execute("PRAGMA query_only = ON")
    else:
        ensure_membership_columns(cursor)

    for payment in payments:
      if not dry_run and conn.in_transaction:
          conn.commit()

      try:
        payment_id = (payment.get("id") or "").strip()
        if not payment_id:
            continue

        status = (payment.get("status") or "").strip().upper()
        if status != "COMPLETED":
            continue

        amount_cents = int(payment.get("amount_money", {}).get("amount") or 0)

        website_order = find_website_ticket_order(cursor, payment)

        if website_order and str(
            website_order.get("payment_status") or ""
        ).strip().lower() == "awaiting payment":

            if dry_run:
                counts["unmatched"] += 1
                continue

            conn.execute("BEGIN IMMEDIATE")

            website_order = find_website_ticket_order(cursor, payment)

            if not website_order:
                raise ValueError("Website order disappeared")

            if str(
                website_order.get("payment_status") or ""
            ).strip().lower() == "paid":
                conn.commit()
                counts["duplicates"] += 1
                continue

            if str(
                website_order.get("payment_status") or ""
            ).strip().lower() != "awaiting payment":
                raise ValueError("Website order status changed")

            recovered = recover_paid_website_order(
                cursor, website_order, payment
            )

            conn.commit()

            counts["processed"] += 1
            counts["tickets"] += 1

            square_log(
                f"Recovered website order "
                f"{website_order['order_number']}: "
                f"{len(recovered)} tickets"
            )

            continue

        if already_logged_payment(cursor, payment_id):
            if not dry_run:
                cursor.execute(
                    """
                    UPDATE square_payment_log
                    SET amount_cents = ?, tip_cents = ?
                    WHERE payment_id = ?
                    """,
                    (amount_cents, square_tip_cents(payment), payment_id),
                )
            counts["duplicates"] += 1
            continue
        note_blob = " ".join(
            str(part).strip().lower()
            for part in (
                payment.get("note", ""),
                payment.get("reference_id", ""),
                payment.get("receipt_number", ""),
            )
            if part
        )
        email = (payment.get("buyer_email_address") or "").strip()

        website_order = find_website_ticket_order(cursor, payment)

        if website_order:
            existing_payment = str(
                website_order.get("square_payment_id") or ""
            ).strip()

            if existing_payment and existing_payment != payment_id:
                raise ValueError(
                    "Website order has a different recorded payment"
                )

            if not dry_run:
                cursor.execute("""
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE payment_id = ?
                       OR payment_id LIKE ?
                """, (payment_id, f"{payment_id}:%"))

                existing_count = int(cursor.fetchone()[0] or 0)
                expected_count = int(
                    website_order.get("total_ticket_quantity") or 0
                )

                if (
                    expected_count < 1
                    or existing_count != expected_count
                    or str(
                        website_order.get("payment_status") or ""
                    ).lower() != "paid"
                ):
                    log_unmapped_square_payment(
                        cursor, payment, amount_cents, email,
                        "Website order requires fulfillment review",
                        None
                    )
                    counts["unmatched"] += 1
                    continue

                log_square_payment(
                    cursor, payment_id, "ticket",
                    amount_cents, square_tip_cents(payment)
                )
                conn.commit()

            counts["duplicates"] += 1
            continue

        mixed_result = process_mixed_square_payment(
            cursor, payment, amount_cents, email,
            dry_run=dry_run
        )

        if mixed_result is not None:
            mixed_status = mixed_result["status"]

            if not dry_run:
                conn.commit()

            if mixed_status == "processed":
                counts["processed"] += 1
                counts["merch"] += 1
                counts["tickets"] += 1
            elif mixed_status == "duplicate":
                counts["duplicates"] += 1
            elif mixed_status == "review":
                counts["unmatched"] += 1

            if include_diagnostics and len(counts["details"]) < 120:
                counts["details"].append({
                    "payment_id": payment_id,
                    "amount_cents": amount_cents,
                    "category": "mixed",
                    "status": mixed_status,
                    "merch_cents": mixed_result.get("merch_cents", 0),
                    "ticket_cents": mixed_result.get("ticket_cents", 0),
                    "email": email,
                })

            continue

        if square_payment_is_merch(payment):
            kind, ticket_name = "merch", None
        else:
            kind, ticket_name = classify_square_payment(cursor, payment, amount_cents, note_blob)
        ticket_hit = False
        membership_hit = False
        ticket_created = False
        merch_hit = False

        if kind == "ignored_test":
            continue

        if kind == "merch":
            if dry_run:
                merch_hit = True
            else:
                merch_hit = record_square_merch_order(cursor, payment, amount_cents, email)
        elif kind in ("ticket", "unmatched"):
            if dry_run:
                ticket_created = (kind == "ticket")
                ticket_hit = (kind == "ticket")
            else:
                created_ticket_id = create_ticket_from_square_payment(cursor, payment, amount_cents, email)
                ticket_created = bool(created_ticket_id)
                if kind == "ticket":
                    ticket_hit = apply_ticket_sale_from_square(cursor, payment)
        elif kind == "membership":
            if dry_run:
                membership_hit = True
            else:
                try:
                    membership_hit = apply_membership_from_square(
                        cursor, payment, amount_cents, note_blob, email
                    )
                except SquareMembershipConflict as exc:
                    counts["membership_conflicts"] += 1
                    square_log(f"Membership conflict: {exc}")
                    if include_diagnostics and len(counts["details"]) < 120:
                        counts["details"].append({
                            "payment_id": payment_id,
                            "category": "membership_conflict",
                            "reason": str(exc),
                        })
                    continue

        if ticket_hit or membership_hit or ticket_created or merch_hit:
            if merch_hit:
                logged_category = "merch"
            elif ticket_hit or ticket_created:
                logged_category = "ticket"
            else:
                logged_category = "membership"
            if not dry_run:
                log_square_payment(
                    cursor,
                    payment_id,
                    logged_category,
                    amount_cents,
                    square_tip_cents(payment),
                )
            counts["processed"] += 1
            counts["tickets"] += 1 if (ticket_hit or ticket_created) else 0
            counts["memberships"] += 1 if membership_hit else 0
            counts["merch"] += 1 if merch_hit else 0
            if include_diagnostics and len(counts["details"]) < 120:
                counts["details"].append(
                    {
                        "payment_id": payment_id,
                        "amount_cents": amount_cents,
                        "category": logged_category,
                        "ticket_name": ticket_name,
                        "note": note_blob[:180],
                        "email": email,
                    }
                )
        else:
            counts["unmatched"] += 1
            if not dry_run:
                log_unmapped_square_payment(
                    cursor,
                    payment,
                    amount_cents,
                    email,
                    (
                        "Mixed membership payment requires manual review"
                        if kind == "membership_review"
                        else "Could not match this Square payment to an event, membership, or shirt"
                    ),
                    None,
                )
            if include_diagnostics and len(counts["details"]) < 120:
                counts["details"].append(
                    {
                        "payment_id": payment_id,
                        "amount_cents": amount_cents,
                        "category": "unmatched",
                        "ticket_name": ticket_name,
                        "note": note_blob[:180],
                        "email": email,
                    }
                )
      except Exception as exc:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        payment_id = (payment.get("id") or "").strip()
        message = f"{payment_id or 'unknown payment'}: {exc}"
        counts["skipped"] += 1
        square_log(f"skipped payment {message}")
        if len(counts["error"]) < 500:
            counts["error"] = (
                f"{counts['error']} {message}".strip()
                if counts["error"]
                else f"{counts['skipped']} Square payment(s) were skipped so the rest of the sync could finish. {message}"
            )
        counts["status"] = "error"

      if not dry_run and counts["total_seen"] and (counts["processed"] + counts["duplicates"] + counts["unmatched"] + counts["skipped"]) % 25 == 0:
        conn.commit()

    if not dry_run and conn.in_transaction:
        conn.commit()

    refunds, refund_error = square_list_refunds(begin_time, location_ids)
    for refund in refunds:
        if (refund.get("status") or "").strip().upper() != "COMPLETED":
            continue
        if dry_run:
            counts["refunds"] += 1
            continue
        if conn.in_transaction:
            conn.commit()

        try:
            result = sync_square_refund_webhook(cursor, refund, event_type="refund.updated")
            if apply_square_refund_to_merch(cursor, refund) or (result or {}).get("status") == "COMPLETED":
                counts["refunds"] += 1
        except Exception as exc:
            conn.rollback()
            counts["status"] = "error"
            counts["error"] = (
                f"{counts['error']} Refund {refund.get('id')} failed: {exc}"
            ).strip()
            square_log(f"refund {refund.get('id')} failed: {exc}")

    if not dry_run:
        try:
            refresh_membership_statuses(cursor)
            conn.commit()
        except Exception as exc:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            counts["status"] = "error"
            counts["error"] = f"{counts['error']} Membership status update failed: {exc}".strip()
            square_log(counts["error"])
    conn.close()

    if list_error or refund_error:
        counts["error"] = list_error or refund_error
        counts["status"] = "error"
        square_log(f"finished with error: {counts['error']}")
    else:
        square_log(
            f"finished seen={counts['total_seen']} new={counts['processed']} "
            f"duplicates={counts['duplicates']} unmatched={counts['unmatched']} "
            f"refunds={counts['refunds']}"
        )

    if not dry_run:
        write_square_sync_state(counts["status"] == "ok", counts["error"], counts)
    return counts


def maybe_start_square_sync(reason="dashboard"):
    """Keep Square sales fresh without making the owner wait on the page."""
    if not SQUARE_ACCESS_TOKEN or SQUARE_AUTO_SYNC_MINUTES < 0:
        return
    if not _square_sync_guard.acquire(blocking=False):
        return

    state = read_square_sync_state()
    last_success = coerce_record_date(state.get("last_success_at"))
    if last_success and SQUARE_AUTO_SYNC_MINUTES == 0:
        _square_sync_guard.release()
        return
    if last_success:
        age_minutes = (datetime.utcnow().date() - last_success).days * 24 * 60
        # coerce_record_date drops the clock, so also compare the raw timestamp when possible.
        try:
            stamped = datetime.strptime(state["last_success_at"].replace("Z", ""), "%Y-%m-%dT%H:%M:%S")
            age_minutes = (datetime.utcnow() - stamped).total_seconds() / 60
        except (ValueError, TypeError):
            pass
        if age_minutes < SQUARE_AUTO_SYNC_MINUTES:
            _square_sync_guard.release()
            return

    full_history = not bool(state.get("last_success_at"))

    def runner():
        try:
            sync_square_payments(full_history=full_history, reason=reason)
        except Exception as exc:
            square_log(f"background sync failed: {exc}")
            traceback.print_exc()
        finally:
            _square_sync_guard.release()

    threading.Thread(target=runner, name="square-sync", daemon=True).start()
    square_log(f"background sync queued ({'full history' if full_history else 'recent sales'})")

# -------------------------
# EVENTS DATA
# -------------------------
FRIDAY_RESET_TIMEZONE = ZoneInfo("America/New_York")

FRIDAY_RESET_START_DATE = date(2026, 10, 16)
FRIDAY_RESET_CALENDAR_MONTHS = 12

FRIDAY_RESET_ADDITIONAL_DATES = {
    "2026-11-06",
    "2026-11-20",
}

FRIDAY_RESET_EXCLUDED_DATES = {
    "2026-11-13",
    "2026-11-27",
    "2026-12-25",
}


def build_friday_reset_occurrences():
    """Generate every-other-Friday dates for the rolling event calendar."""
    today = datetime.now(FRIDAY_RESET_TIMEZONE).date()

    calendar_start = min(today, FRIDAY_RESET_START_DATE)
    calendar_end = date(2026, 11, 20)

    occurrence_date = FRIDAY_RESET_START_DATE
    occurrences = []

    while occurrence_date <= calendar_end:
        date_value = occurrence_date.isoformat()

        if (
            occurrence_date >= calendar_start
            and date_value not in FRIDAY_RESET_EXCLUDED_DATES
        ):
            occurrences.append({
                "date": date_value,
                "label": (
                    f"{occurrence_date.strftime('%A, %B')} "
                    f"{occurrence_date.day}, "
                    f"{occurrence_date.year}"
                ),
            })

        occurrence_date += timedelta(days=14)

    for extra_date in sorted(FRIDAY_RESET_ADDITIONAL_DATES):
        extra = date.fromisoformat(extra_date)

        if calendar_start <= extra <= calendar_end:
            occurrences.append({
                "date": extra_date,
                "label": f"{extra.strftime('%A, %B')} {extra.day}, {extra.year}",
            })

    occurrences.sort(key=lambda item: item["date"])
    return occurrences


FRIDAY_RESET_OCCURRENCES = build_friday_reset_occurrences()


def get_available_friday_reset_occurrences(now=None):
    """
    Return the Friday Reset dates currently available for online purchase.

    Only one event month is released at a time. The next month's dates
    become available after the final Friday Reset in the currently released
    month has ended at 1:00 AM the following day.
    """
    if now is None:
        now = datetime.now(FRIDAY_RESET_TIMEZONE)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=FRIDAY_RESET_TIMEZONE)
    else:
        now = now.astimezone(FRIDAY_RESET_TIMEZONE)

    occurrences = [
        occurrence
        for occurrence in FRIDAY_RESET_OCCURRENCES
        if occurrence["date"] not in FRIDAY_RESET_EXCLUDED_DATES
    ]

    if not occurrences:
        return []

    occurrences_by_month = {}

    for occurrence in occurrences:
        occurrence_date = datetime.strptime(
            occurrence["date"],
            "%Y-%m-%d",
        ).date()

        month_key = (
            occurrence_date.year,
            occurrence_date.month,
        )

        occurrences_by_month.setdefault(
            month_key,
            [],
        ).append(occurrence)

    month_keys = sorted(occurrences_by_month)
    active_month_index = 0

    for index, month_key in enumerate(month_keys[:-1]):
        month_occurrences = occurrences_by_month[month_key]

        final_date = max(
            datetime.strptime(
                item["date"],
                "%Y-%m-%d",
            ).date()
            for item in month_occurrences
        )

        final_event_end = datetime(
            final_date.year,
            final_date.month,
            final_date.day,
            1,
            0,
            tzinfo=FRIDAY_RESET_TIMEZONE,
        ) + timedelta(days=1)

        if now >= final_event_end:
            active_month_index = index + 1
        else:
            break

    active_month = month_keys[active_month_index]

    return [
        occurrence
        for occurrence in occurrences_by_month[active_month]
        if datetime.strptime(
            occurrence["date"],
            "%Y-%m-%d",
        ).date() >= now.date()
    ]


events_data = [
    {
        "id": 1,
        "name": "Battle of the DJs",
        "status": "past",
        "flyer": "images/flyer-part1.jpg",
        "description": """Step into an elevated indoor/outdoor experience at Battle of the DJs — where top talent goes head-to-head, delivering high-energy sets and unforgettable vibes all night long. Expect great music, curated energy, and a crowd that knows how to move.

In the event of unfavorable weather conditions, the experience will be rescheduled. All tickets will remain valid for the new date, with options available for transfer or refund.

This is an exclusive 30+ event. Valid government-issued ID is required for entry. Guests who do not meet the age requirement will be denied entry at the door. No refunds will be issued.""",
        "ticket_link": "https://square.link/u/Y9p9XqJo?src=sheet",
        "event_datetime": "Sunday, May 17, 2026",
        "location": "923 East Main Street, Durham, NC (Kore)",
        "time": "3:00 PM - 8:00 PM",
        "doors": "3:00 PM",
        "ticket_label": "Multiple Ticket Options",
        "map_link": "https://www.google.com/maps/search/?api=1&query=923+East+Main+Street+Durham+NC",
        "description_long": """Step into an elevated indoor/outdoor experience at Battle of the DJs — where top talent goes head-to-head, delivering high-energy sets and unforgettable vibes all night long. Expect great music, curated energy, and a crowd that knows how to move.

In the event of unfavorable weather conditions, the experience will be rescheduled. All tickets will remain valid for the new date, with options available for transfer or refund.

This is an exclusive 30+ event. Valid government-issued ID is required for entry. Guests who do not meet the age requirement will be denied entry at the door. No refunds will be issued.""",
        "early_link": "https://square.link/u/tad1OGER",
        "ga_link": "https://square.link/u/Q20QaK53",
        "vip_link": "https://square.link/u/2stAPuXv",
        "booth_link": "https://square.link/u/TsOHYIEp",

        "tickets": {
            "early": {"price": 13, "sold": 0, "size": 1},
            "ga": {"price": 18, "sold": 0, "size": 366},
            "vip": {"price": 175, "sold": 0, "size": 1},
            "booth": {"price": 200, "sold": 0, "size": 6}
        }
    },
    {
        "id": 2,
        "name": "The Quiet Storm Live",
        "status": "past",
        "flyer": "/static/images/flyer-part2.jpg",
        "description": "The Intimate R&B Experience",
        "ticket_link": "https://square.link/u/p4eAdd8g",
        "event_datetime": "Thursday, June 11, 2026",
        "location": "345 Blackwell St, Durham, NC (ALOFT Durham Downtown)",
        "time": "7:00 PM - 9:00 PM",
        "doors": "6:30 PM",
        "ticket_label": "General Admission",
        "map_link": "https://www.google.com/maps/search/?api=1&query=345+Blackwell+St+Durham+NC",
        "early_link": "https://square.link/u/p4eAdd8g",
        "ga_link": "https://square.link/u/wd0IDb7U",
        "vip_link": "https://square.link/u/p4eAdd8g",
        "booth_link": "https://square.link/u/p4eAdd8g",
        "tickets": {
            "early": {"price": 13, "sold": 0, "size": 1},
            "ga": {"price": 18, "sold": 0, "size": 1},
            "vip": {"price": 175, "sold": 0, "size": 1},
            "booth": {"price": 200, "sold": 0, "size": 6}
        }
    },
    {
        "id": 3,
        "name": "Juneteenth Celebration",
        "status": "past",
        "flyer": "/static/images/flyer-juneteenth-finale.png",
        "description": "The Jukebox Lounge NC presents Grown & Sexy: Melanin — the official finale of our 3-Part Grand Opening Series and Juneteenth Weekend Celebration. Join us June 20th at West End Social for a classy 30+ experience celebrating culture, confidence, music, and all shades of beautiful. Dressy casual to upscale attire encouraged. No athletic wear or ball caps.",
        "ticket_link": "https://square.link/u/51KF7WKE",
        "event_datetime": "June 20, 2026",
        "location": "West End Social",
        "time": "8:00 PM - Late",
        "doors": "8:00 PM",
        "ticket_label": "Grown & Sexy",
        "map_link": "https://www.google.com/maps/search/?api=1&query=West+End+Social",
        "early_link": "https://square.link/u/51KF7WKE",
        "ga_link": "https://square.link/u/51KF7WKE",
        "vip_link": "https://square.link/u/51KF7WKE",
        "booth_link": "https://square.link/u/51KF7WKE",
        "tickets": {
            "early": {"price": 35, "sold": 0, "size": 100},
            "ga": {"price": 35, "sold": 0, "size": 100},
            "vip": {"price": 35, "sold": 0, "size": 100},
            "booth": {"price": 35, "sold": 0, "size": 100}
        }
    },
    {
        "id": 4,
        "name": "Battle of the DJs Part Two",
        "status": "past",
        "flyer": "/static/images/battle-of-the-djs-part-2.png",
        "description": """The battle continues. Four DJs will go head-to-head across three high-energy rounds for one championship title. Expect live mixes, crowd interaction, great food, and the grown Jukebox Lounge energy that made the original Battle of the DJs unforgettable.

This is an exclusive 30+ event. Valid government-issued ID is required for entry.""",
        "description_long": """The battle continues. Four DJs will go head-to-head across three high-energy rounds for one championship title. Expect live mixes, crowd interaction, great food, and the grown Jukebox Lounge energy that made the original Battle of the DJs unforgettable.

Hosted by DJ Fatz “The Governor,” the ultimate DJ showdown returns to Kore Durham. The crowd will help decide who earns the championship title.

This is an exclusive 30+ event. Valid government-issued ID is required for entry.""",
        "ticket_link": "https://square.link/u/X7vdfLd9",
        "event_datetime": "Sunday, August 16, 2026",
        "location": "Kore Durham — 923 E Main St, Durham, NC 27701",
        "time": "3:00 PM",
        "doors": "3:00 PM",
        "ticket_label": "Multiple Ticket Options",
        "map_link": "https://www.google.com/maps/search/?api=1&query=923+E+Main+St+Durham+NC+27701",
        "early_link": "https://square.link/u/6052Tmh1",
        "ga_link": "https://square.link/u/X7vdfLd9",
        "vip_link": "https://square.link/u/Xf1QyzWc",
        "booth_link": "https://square.link/u/hsWDctxi",
        "tickets_coming_soon": False,
        "tickets": {
            "early": {"price": 15, "sold": 0, "size": 30},
            "ga": {"price": 18, "sold": 0, "size": 298},
            "vip": {"price": 200, "sold": 0, "size": 6},
            "booth": {"price": 200, "sold": 0, "size": 6}
        }
    },
    {
        "id": 5,
        "name": "All-Women Battle of the DJs",
        "status": "past",
        "flyer": "/static/images/battlep3.png",
        "description": """The ladies are taking the stage for an all-women edition of Battle of the DJs. Four talented women will go head-to-head, bringing real skill, real passion, and real representation to the Jukebox Lounge stage.

Four women. One stage. Only one will be crowned.""",
        "description_long": """The Jukebox Lounge NC presents the All-Women Battle of the DJs — a special showcase celebrating women behind the decks.

Four talented women will take the stage and go head-to-head with real skill, real passion, and real representation. Only one will be crowned.

Scorpio season is lit as we also celebrate birthday weekend with two queens. Come ready for great music, high energy, and another unforgettable Jukebox Lounge experience.""",
        "ticket_link": "",
        "event_datetime": "Sunday, October 25, 2026",
        "location": "Kore Durham — 923 E Main St, Durham, NC 27701",
        "time": "3:00 PM",
        "doors": "3:00 PM",
        "ticket_label": "Multiple Ticket Options",
        "map_link": "https://www.google.com/maps/search/?api=1&query=923+E+Main+St+Durham+NC+27701",
        "early_link": "",
        "ga_link": "",
        "vip_link": "",
        "booth_link": "",
        "tickets_coming_soon": False,
        "tickets": {
            "early": {"price": 15, "sold": 0, "size": 30},
            "ga": {"price": 18, "sold": 0, "size": 298},
            "vip": {"price": 200, "sold": 0, "size": 4},
            "premium_vip": {"price": 250, "sold": 0, "size": 3},
            "booth": {"price": 225, "sold": 0, "size": 3}
        }
    },

    {
        "id": 6,
        "name": "The Friday Reset",
        "status": "past",
        "flyer": "/static/images/friday-reset.png",
        "description": """The Jukebox Lounge NC + The Situation present The Friday Reset — a grown, laid-back Friday night link-up to clock out, chill, and vibe out after the workweek.

Join us every other Friday from 8:00 PM–1:00 AM with music by Legendary DJ Ease. Ages 30+.""",
        "description_long": """The Jukebox Lounge NC + The Situation are linking up for The Friday Reset — a grown, laid-back Friday night experience created for you to clock out, chill, and vibe out after the workweek.

Legendary DJ Ease brings the music every event. The Friday Reset happens every other Friday from 8:00 PM–1:00 AM at The Situation in Durham.

Advance tickets are $10 online. Admission at the door is $10. The first 30 qualifying admissions for each event receive a complimentary shot.

Ages 30+.""",
        "ticket_link": "",
        "event_datetime": "Every Other Friday",
        "location": "The Situation — 2102 Angier Ave, Durham, NC 27703",
        "time": "8:00 PM–1:00 AM",
        "doors": "8:00 PM",
        "ticket_label": "$10 Advance • $10 Door",
        "map_link": "https://www.google.com/maps/search/?api=1&query=2102+Angier+Ave+Durham+NC+27703",
        "early_link": "",
        "ga_link": "",
        "vip_link": "",
        "booth_link": "",
        "tickets_coming_soon": False,
        "recurring": True,
        "ticket_capacity_per_date": 150,
        "free_shot_limit_per_date": 30,
        "occurrences": FRIDAY_RESET_OCCURRENCES,
        "excluded_occurrences": sorted(
            FRIDAY_RESET_EXCLUDED_DATES
        ),
        "tickets": {
            "ga": {"price": 10, "sold": 0, "size": 150}
        }
    },


    {
        "id": 7,
        "name": "Quiet Storm Live — Neo Soul Meets R&B",
        "status": "past",
        "flyer": "/static/images/quiet-storm-december-2026.jpg",
        "description": """The Jukebox Lounge NC presents Quiet Storm Live at Pour & Sip Social Lounge — an intimate, grown-and-sexy evening of live Neo Soul and R&B featuring Jenelle 4Real and Devin D, with live music by Vibe Band Muzik.""",
        "description_long": """Experience an intimate evening of soulful sounds, smooth R&B, and unforgettable live music.

The Jukebox Lounge NC presents Quiet Storm Live, featuring Jenelle 4Real and Devin D, backed by Vibe Band Muzik, at Pour & Sip Social Lounge in Durham.

Whether you're planning a date night, coming with friends, or simply looking to unwind, enjoy a grown-and-sexy atmosphere filled with live music and great vibes.

General Admission Presale: $20.
Two couch seating sections are available for $125 each, accommodating up to three guests per section.

The exclusive VIP booth ($150, accommodating up to five guests) is SOLD OUT.
The VIP Private Room Experience is $350 total for up to 15 guests, with a dedicated staffing crew and a great view of the live band.

Limited availability. Secure your tickets early!""",
        "ticket_link": "",
        "event_datetime": "Saturday, December 12, 2026",
        "location": "Pour & Sip Social Lounge — 701 W Main St, Ste 123, Durham, NC 27701",
        "time": "Doors 7:00 PM • Show 8:00 PM",
        "doors": "7:00 PM",
        "ticket_label": "$20 Presale • $125 Couch Seating • $150 VIP Booth • $350 VIP Private Room",
        "map_link": "https://www.google.com/maps/search/?api=1&query=701+W+Main+St%2C+Ste+123%2C+Durham%2C+NC+27701",
        "early_link": "",
        "ga_link": "",
        "vip_link": "",
        "booth_link": "",
        "tickets_coming_soon": False,
        "tickets": {
            "ga": {"price": 20, "sold": 0, "size": 75},
            "vip": {"price": 150, "sold": 0, "size": 1},
            "couch": {"price": 125, "sold": 0, "size": 2},
            "private_room": {"price": 350, "sold": 0, "size": 1}
        }
    },


    {
        "id": 8,
        "name": "Battle of the DJs Part 4",
        "status": "past",
        "flyer": "/static/images/battle-part4.png",
        "description": (
            "Jukebox Lounge NC presents Battle of the DJs Part 4 — "
            "All-Women Edition! Get ready for an exciting DJ showdown "
            "celebrating talented women behind the decks."
        ),
        "description_long": (
            "Battle of the DJs returns for Part 4 — All-Women Edition! "
            "Join Jukebox Lounge NC for an unforgettable celebration "
            "of music, talent, and competition at The Pickleback "
            "in Durham, North Carolina.\n\n"
            "Flash Sale GA: $10 | "
            "Early Bird: $15 | General Admission: $18 | "
            "VIP Booths: $250 | Admission at the door: $20."
        ),
        "ticket_link": "",
        "event_datetime": "Sunday, November 22, 2026",
        "location": "The Pickleback — Durham, NC",
        "time": "3:00 PM – 8:00 PM",
        "doors": "3:00 PM",
        "ticket_label": "$10 GA Flash Sale • $175 VIP Flash Sale • $15 Early Bird • $18 GA • $250 VIP Booth",
        "map_link": "https://www.google.com/maps/search/?api=1&query=The+Pickleback+Durham+NC",
        "early_link": "",
        "ga_link": "",
        "vip_link": "",
        "booth_link": "",
        "tickets_coming_soon": False,
        "ticket_capacity": 388,
        "tickets": {
            "early": {"price": 15, "sold": 0, "size": 30},
            "flash_ga": {"price": 10, "sold": 0, "size": 340},
            "ga": {"price": 18, "sold": 0, "size": 340},
            "flash_vip": {"price": 175, "sold": 0, "size": 3},
            "vip": {"price": 250, "sold": 0, "size": 3}
        }
    },


    {
        "id": 9,
        "name": "The Saturday Spin — The Jukebox Takeover",
        "status": "past",
        "flyer": "/static/images/saturday-spin.png",
        "description": (
            "Jukebox Lounge NC presents The Saturday Spin — "
            "The Jukebox Takeover! Join us at Kore Durham "
            "for a night of music and grown-folks vibes. Ages 30+."
        ),
        "description_long": (
            "The Saturday Spin — The Jukebox Takeover is taking over "
            "Kore Durham on Saturday, November 21!\n\n"
            "General Admission: $10. Limited to 60 paid tickets.\n\n"
            "Jukebox members enjoy free admission all night. "
            "Complimentary Yeyo Tequila until 10 PM, as advertised. "
            "Ages 30 and up."
        ),
        "ticket_link": "",
        "event_datetime": "Saturday, November 21, 2026",
        "location": "Kore Durham — Durham, NC",
        "time": "9:00 PM",
        "doors": "9:00 PM",
        "ticket_label": "$5 Flash Sale • $10 General Admission",
        "map_link": "https://www.google.com/maps/search/?api=1&query=Kore+Durham+NC",
        "early_link": "",
        "ga_link": "",
        "vip_link": "",
        "booth_link": "",
        "tickets_coming_soon": False,
        "ticket_capacity": 60,
        "tickets": {
            "flash_ga": {"price": 5, "sold": 0, "size": 60},
            "ga": {"price": 10, "sold": 0, "size": 60}
        }
    },


    {'id': 10,
     'name': 'Durham’s Hip Hop Legends: Butta Team Reunion',
     'status': 'upcoming',
     'flyer': '/static/images/butta-team-reunion.png',
     'description': 'Honoring the Culture. Celebrating the Legends. Join The Jukebox Lounge NC for a '
                    'historic Butta Team Reunion celebrating Durham’s hip-hop heritage and closing out '
                    'Black History Month.',
     'description_long': 'Honoring the Culture. Celebrating the Legends.\n'
                         '\n'
                         'The Jukebox Lounge NC proudly presents Durham’s Hip Hop Legends: Butta Team '
                         'Reunion — a special celebration closing out Black History Month and honoring '
                         'the pioneers who helped shape Durham’s hip-hop culture.\n'
                         '\n'
                         'From their beginnings in 1995 to their influential years on WNCU 90.7 with '
                         '“Straight from the Crate,” the world-famous Butta Team has left a lasting '
                         'mark on the Bull City’s music scene.\n'
                         '\n'
                         'Their influence extends far beyond Durham, with Skaz Digga serving as the DJ '
                         'for legendary hip-hop icon Big Daddy Kane and Bro Rab serving as the DJ for '
                         "the iconic hip-hop duo Kid 'n Play. Their accomplishments are a testament to "
                         'the talent, influence, and rich musical legacy rooted in the Bull City.\n'
                         '\n'
                         'Join Scotty Rock, Lil B, Skaz Digga, Bro Rab, Mike Nice, and Courtney C for '
                         'a historic reunion celebrating more than three decades of music, culture, '
                         'community, and legacy.\n'
                         '\n'
                         'Whether you grew up listening to the Butta Team or are discovering their '
                         'influence for the first time, come celebrate the legends who helped put '
                         'Durham hip-hop on the map.\n'
                         '\n'
                         'One City. One Culture. One Legendary Reunion.\n'
                         '\n'
                         'Be part of history as we close out Black History Month with an unforgettable '
                         'celebration of Durham’s hip-hop heritage.\n'
                         '\n'
                         'Secure your tickets today. Limited Early Bird tickets are available, and '
                         'additional event details will be announced soon.',
     'ticket_link': '',
     'event_datetime': 'Sunday, February 28, 2027',
     'location': 'Pour & Sip Social Lounge — 701 W Main St, Ste 123, Durham, NC 27701',
     'time': 'Time TBA',
     'doors': 'TBA',
     'ticket_label': '$15 Early Bird • $20 General Admission',
     'map_link': 'https://www.google.com/maps/search/?api=1&query=701+W+Main+St%2C+Ste+123%2C+Durham%2C+NC+27701',
     'early_link': '',
     'ga_link': '',
     'vip_link': '',
     'booth_link': '',
     'tickets_coming_soon': False,
     'ticket_capacity': 200,
     'tickets': {'early': {'price': 15, 'sold': 0, 'size': 50},
                 'ga': {'price': 20, 'sold': 0, 'size': 150}}},
]



@app.context_processor
def inject_square_sync_status():
    return {
        "square_connected": bool(SQUARE_ACCESS_TOKEN),
        "square_env_label": "live account" if SQUARE_ENV == "production" else "sandbox test account",
        "square_sync": read_square_sync_state(),
        "auth_role": (session.get("auth_role") or "").strip().lower(),
    }


@app.route("/dashboard")
@requires_auth
def dashboard():
    maybe_start_square_sync("dashboard")
    return admin_dashboard_redesign()


def public_event_record(event_name):
    target = (event_name or "").strip().lower()
    if not target:
        return None

    for event in events_data:
        if (event.get("name") or "").strip().lower() == target:
            return event

    return None


def next_friday_reset_date():
    today_value = date.today().isoformat()

    for occurrence in FRIDAY_RESET_OCCURRENCES:
        occurrence_date = (occurrence.get("date") or "").strip()

        if not occurrence_date or occurrence_date < today_value:
            continue

        if occurrence_date in FRIDAY_RESET_EXCLUDED_DATES:
            continue

        return occurrence_date

    return ""


def get_live_dashboard_data(include_past=False):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    def one(query, params=(), default=0):
        cur.execute(query, params)
        row = cur.fetchone()
        if not row:
            return default
        value = row[0]
        return value if value is not None else default

    vip_signups = int(one("""
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'VIP Signup'
          AND COALESCE(archived, 0) = 0
    """))

    membership_signups = int(one("""
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'Membership Signup'
          AND COALESCE(archived, 0) = 0
    """))

    active_memberships = int(one("""
        SELECT COUNT(*)
        FROM memberships
        WHERE LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(amount, 0) > 0
    """))

    contact_messages = int(one("""
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'Contact Message'
          AND COALESCE(archived, 0) = 0
    """))

    vendor_applications = int(one("""
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'Vendor Application'
          AND COALESCE(archived, 0) = 0
    """))

    dj_applications = int(one("""
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'DJ Application'
          AND COALESCE(archived, 0) = 0
    """))

    event_suggestions = int(one("""
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'Event Suggestion'
          AND COALESCE(archived, 0) = 0
    """))

    online_tickets_sold = int(one("""
        SELECT COUNT(*)
        FROM event_tickets
        WHERE LOWER(TRIM(COALESCE(status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded')
    """))

    cash_tickets_sold = int(one("""
        SELECT COALESCE(SUM(quantity), 0)
        FROM event_cash_revenue
        WHERE LOWER(COALESCE(category, '')) LIKE '%cash%'
           OR LOWER(COALESCE(category, '')) LIKE '%door%'
    """, default=0))

    total_tickets_sold = online_tickets_sold + cash_tickets_sold

    vip_tickets = int(one("""
        SELECT COUNT(*)
        FROM event_tickets
        WHERE LOWER(ticket_type) LIKE '%vip%'
          AND LOWER(TRIM(COALESCE(status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded')
    """))

    single_tickets = max(total_tickets_sold - vip_tickets, 0)

    estimated_attendance = int(one("""
        SELECT SUM(
            COALESCE(etr.guests_per_ticket, 1)
        )
        FROM event_tickets et
        LEFT JOIN event_ticket_rules etr
          ON LOWER(TRIM(et.event_name)) = LOWER(TRIM(etr.event_name))
         AND LOWER(TRIM(et.ticket_type)) = LOWER(TRIM(etr.ticket_type))
        WHERE LOWER(TRIM(COALESCE(et.status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(et.refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded')
    """, default=0)) + cash_tickets_sold

    checked_in = int(one("""
        SELECT SUM(
            CASE
                WHEN COALESCE(et.checked_in, 0) = 1
                  OR LOWER(COALESCE(et.status, '')) IN ('checked_in', 'checked in', 'used')
                THEN COALESCE(etr.guests_per_ticket, 1)
                ELSE 0
            END
        )
        FROM event_tickets et
        LEFT JOIN event_ticket_rules etr
          ON LOWER(TRIM(et.event_name)) = LOWER(TRIM(etr.event_name))
         AND LOWER(TRIM(et.ticket_type)) = LOWER(TRIM(etr.ticket_type))
        WHERE LOWER(TRIM(COALESCE(et.status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(et.refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded')
    """, default=0))

    online_ticket_revenue = float(one("""
        SELECT SUM(
            MAX(
                COALESCE(amount_cents, 0)
                - COALESCE(refunded_amount_cents, 0),
                0
            )
        ) / 100.0
        FROM event_tickets
    """, default=0.0))

    cash_ticket_revenue = float(one("""
        SELECT COALESCE(SUM(amount_cents), 0) / 100.0
        FROM event_cash_revenue
        WHERE
            LOWER(COALESCE(category, '')) <> 'comp'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%donation%'
            AND LOWER(COALESCE(notes, '')) NOT LIKE '%donation%'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%vendor%'
            AND LOWER(COALESCE(notes, '')) NOT LIKE '%vendor%'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%sponsor%'
            AND LOWER(COALESCE(notes, '')) NOT LIKE '%sponsor%'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%other%'
            AND (
                LOWER(COALESCE(category, '')) LIKE '%cash%'
                OR LOWER(COALESCE(category, '')) LIKE '%door%'
                OR LOWER(COALESCE(category, '')) LIKE '%ticket%'
                OR LOWER(COALESCE(notes, '')) LIKE '%door%'
                OR LOWER(COALESCE(notes, '')) LIKE '%ticket%'
                OR COALESCE(quantity, 0) > 0
            )
    """, default=0.0))

    donation_revenue = float(one("""
        SELECT COALESCE(SUM(amount_cents), 0) / 100.0
        FROM event_cash_revenue
        WHERE LOWER(COALESCE(category, '')) LIKE '%donation%'
           OR LOWER(COALESCE(notes, '')) LIKE '%donation%'
    """, default=0.0))

    total_manual_revenue = float(one("""
        SELECT COALESCE(SUM(amount_cents), 0) / 100.0
        FROM event_cash_revenue
        WHERE LOWER(COALESCE(category, '')) <> 'comp'
    """, default=0.0))

    other_manual_revenue = max(
        total_manual_revenue - cash_ticket_revenue - donation_revenue,
        0.0,
    )

    ticket_revenue = online_ticket_revenue + cash_ticket_revenue

    membership_revenue = float(one("""
        SELECT COALESCE(SUM(amount_cents), 0) / 100.0
        FROM membership_payments
        WHERE COALESCE(amount_cents, 0) > 0
    """, default=0.0))

    merch_revenue = float(one("""
        SELECT COALESCE(SUM(total_cents), 0) / 100.0
        FROM merch_orders
        WHERE LOWER(TRIM(COALESCE(payment_status, ''))) = 'paid'
    """, default=0.0))

    cur.execute("""
        SELECT cart_json
        FROM merch_orders
        WHERE LOWER(TRIM(COALESCE(payment_status, ''))) = 'paid'
    """)

    merch_shirts_sold = 0

    for merch_row in cur.fetchall():
        try:
            merch_items = json.loads(merch_row["cart_json"] or "[]")
        except (TypeError, ValueError, json.JSONDecodeError):
            merch_items = []

        for merch_item in merch_items:
            try:
                merch_shirts_sold += max(
                    int(merch_item.get("quantity") or 0),
                    0,
                )
            except (TypeError, ValueError, AttributeError):
                continue

    square_logged_revenue = float(one("""
        SELECT SUM(COALESCE(amount_cents, 0)) / 100.0
        FROM square_payment_log
    """, default=0.0))

    tips_other_revenue = float(one("""
        SELECT COALESCE(SUM(tip_cents), 0) / 100.0
        FROM square_payment_log
    """, default=0.0)) + other_manual_revenue

    total_revenue = (
        ticket_revenue
        + membership_revenue
        + merch_revenue
    )

    square_total_collected = (
        total_revenue
        + donation_revenue
        + tips_other_revenue
    )

    cur.execute("""
        WITH classified_tickets AS (
            SELECT
                et.*,
                CASE
                    WHEN LOWER(COALESCE(et.payment_id, '')) LIKE 'eventbrite:%'
                         AND COALESCE(et.event_name, '') = 'Battle of the DJs'
                        THEN 'Eventbrite'

                    WHEN LOWER(TRIM(COALESCE(et.ticket_type, ''))) = 'general admission'
                         AND COALESCE(et.amount_cents, 0) = 2000
                         AND COALESCE(et.event_name, '') = 'Battle of the DJs'
                        THEN 'Door - Square'

                    ELSE COALESCE(et.ticket_type, 'Ticket')
                END AS display_ticket_type
            FROM event_tickets et

        )
        SELECT
            COALESCE(ct.event_name, 'Unknown') AS event_name,
            ct.display_ticket_type AS ticket_type,
            SUM(CASE WHEN LOWER(TRIM(COALESCE(ct.status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(ct.refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded') THEN 1 ELSE 0 END) AS quantity,
            SUM(
                MAX(
                    COALESCE(ct.amount_cents, 0)
                    - COALESCE(ct.refunded_amount_cents, 0),
                    0
                )
            ) / 100.0 AS revenue,
            SUM(CASE WHEN LOWER(TRIM(COALESCE(ct.status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(ct.refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded') THEN COALESCE(etr.guests_per_ticket, 1) ELSE 0 END) AS estimated_attendance
        FROM classified_tickets ct
        LEFT JOIN event_ticket_rules etr
          ON LOWER(TRIM(ct.event_name)) = LOWER(TRIM(etr.event_name))
         AND LOWER(TRIM(ct.ticket_type)) = LOWER(TRIM(etr.ticket_type))
        GROUP BY
            COALESCE(ct.event_name, 'Unknown'),
            ct.display_ticket_type
        ORDER BY event_name, ticket_type
    """)
    event_rows = cur.fetchall()

    cur.execute("""
        SELECT name, event_date, status
        FROM events
        ORDER BY event_date
    """)
    event_setup_rows = [dict(row) for row in cur.fetchall()]

    events_map = {}
    for row in event_rows:
        event_name = normalize_dashboard_event_name(
            row["event_name"]
        )
        events_map.setdefault(event_name, {
            "name": event_name,
            "tickets": [],
            "total_tickets_sold": 0,
            "estimated_attendance": 0,
            "total_revenue": 0.0,
        })
        ticket = {
            "name": row["ticket_type"],
            "quantity": int(row["quantity"] or 0),
            "estimated_attendance": int(row["estimated_attendance"] or row["quantity"] or 0),
            "price": 0,
            "revenue": float(row["revenue"] or 0),
        }
        events_map[event_name]["tickets"].append(ticket)
        events_map[event_name]["total_tickets_sold"] += ticket["quantity"]
        events_map[event_name]["estimated_attendance"] += ticket["estimated_attendance"]
        events_map[event_name]["total_revenue"] += ticket["revenue"]

    cur.execute("""
        SELECT COALESCE(event_name, 'Unknown') AS event_name,
               CASE
                 WHEN LOWER(COALESCE(payment_id, '')) LIKE 'eventbrite:%'
                   THEN 'Eventbrite'
                 WHEN LOWER(COALESCE(ticket_type, '')) = 'general admission'
                      AND COALESCE(amount_cents, 0) = 2000
                      AND COALESCE(event_name, '') = 'Battle of the DJs'
                   THEN 'Door - Square'
                 ELSE COALESCE(ticket_type, 'Ticket') || ' - Square'
               END AS source_name,
               SUM(CASE WHEN LOWER(TRIM(COALESCE(status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded') THEN 1 ELSE 0 END) AS quantity,
               SUM(
                   MAX(
                       COALESCE(amount_cents, 0)
                       - COALESCE(refunded_amount_cents, 0),
                       0
                   )
               ) / 100.0 AS revenue
        FROM event_tickets
        WHERE UPPER(COALESCE(payment_id, ''))
              NOT LIKE 'MANUAL_%'

        GROUP BY COALESCE(event_name, 'Unknown'), source_name
        ORDER BY event_name, source_name
    """)
    source_rows = cur.fetchall()

    for row in source_rows:
        event_name = normalize_dashboard_event_name(
            row["event_name"]
        )
        if event_name not in events_map:
            continue

        events_map[event_name].setdefault("revenue_sources", [])
        events_map[event_name]["revenue_sources"].append({
            "name": row["source_name"],
            "quantity": int(row["quantity"] or 0),
            "revenue": float(row["revenue"] or 0),
        })

    for event in events_map.values():
        event.setdefault("revenue_sources", [])

    # Merge ticket rules with 0 sold into the live event map.
    # This makes Edit Setup ticket types appear even before sales come in.
    cur.execute("""
        SELECT event_name, ticket_type, guests_per_ticket
        FROM event_ticket_rules
        ORDER BY event_name, ticket_type
    """)
    setup_ticket_rules = cur.fetchall()

    for rule in setup_ticket_rules:
        rule_event_name = normalize_dashboard_event_name(
            rule["event_name"]
        )
        rule_ticket_type = (rule["ticket_type"] or "General Admission").strip()

        if not rule_event_name or not rule_ticket_type:
            continue

        event_record = events_map.setdefault(rule_event_name, {
            "name": rule_event_name,
            "tickets": [],
            "total_tickets_sold": 0,
            "estimated_attendance": 0,
            "total_revenue": 0.0,
        })

        existing_ticket_names = {
            (ticket.get("name") or "").strip().lower()
            for ticket in event_record.get("tickets", [])
        }

        if rule_ticket_type.lower() not in existing_ticket_names:
            event_record["tickets"].append({
                "name": rule_ticket_type,
                "quantity": 0,
                "estimated_attendance": 0,
                "price": 0,
                "revenue": 0.0,
                "guests_per_ticket": int(rule["guests_per_ticket"] or 1),
            })

    for setup_event in event_setup_rows:
        setup_name = normalize_dashboard_event_name(
            setup_event.get("name")
        )

        if not setup_name:
            continue

        setup_status = (setup_event.get("status") or "Upcoming").strip()
        setup_date = (setup_event.get("event_date") or "").strip()
        automatic_status = automatic_event_status(
            setup_date,
            setup_status,
            setup_name,
        )

        event_record = events_map.setdefault(setup_name, {
            "name": setup_name,
            "tickets": [],
            "total_tickets_sold": 0,
            "estimated_attendance": 0,
            "total_revenue": 0.0,
        })

        event_record["date"] = setup_date or event_record.get("date") or "Upcoming"
        event_record["status_label"] = automatic_status
        event_record["badge_class"] = event_badge_class(automatic_status)
        event_record["is_past"] = automatic_status.lower() == "past"

        public_event = public_event_record(setup_name)
        if public_event:
            event_record["website_schedule"] = public_event.get("event_datetime") or ""
            event_record["public_url"] = url_for(
                "event_detail",
                event_name=public_event["name"],
            )
        else:
            event_record["website_schedule"] = ""
            event_record["public_url"] = ""

        if (
            setup_name.lower() == "the friday reset"
            and automatic_status == "Upcoming"
        ):
            next_date = next_friday_reset_date()
            if next_date:
                event_record["date"] = next_date

    for event_record in events_map.values():
        event_name = event_record.get("name") or ""
        event_record["display_name"] = event_name
        if event_name.lower() == "the friday reset":
            if event_record.get("date"):
                event_record["display_name"] = f"The Friday Reset — {event_record['date']}"
            continue
        public_event = public_event_record(event_name)
        if not public_event and event_name.lower() == "battle of the djs part 2":
            public_event = public_event_record("Battle of the DJs Part Two")
        if not public_event:
            continue
        has_future_date = False
        event_day = coerce_record_date(event_record.get("date"))
        if event_day and event_day >= date.today():
            has_future_date = True
        if (public_event.get("status") or "").lower() == "past" and not has_future_date:
            event_record["status_label"] = "Completed"
            event_record["badge_class"] = event_badge_class("Completed")
            event_record["is_past"] = True
            event_record["public_url"] = url_for(
                "event_detail",
                event_name=public_event["name"],
            )

    events = [
        event
        for event in events_map.values()
        if include_past or not event.get("is_past")
    ]

    conn.close()

    metrics = {
        "single_tickets": single_tickets,
        "total_tickets_sold": total_tickets_sold,
        "vip_tickets": vip_tickets,
        "estimated_attendance": estimated_attendance,
        "checked_in": checked_in,
        "ticket_revenue": ticket_revenue,
        "active_memberships": active_memberships,
        "membership_signups": membership_signups,
        "membership_revenue": membership_revenue,
        "merch_revenue": merch_revenue,
        "merch_shirts_sold": merch_shirts_sold,
        "donation_revenue": donation_revenue,
        "tips_other_revenue": tips_other_revenue,
        "total_revenue": total_revenue,
        "square_total_collected": square_total_collected,
        "square_logged_revenue": square_logged_revenue,
        "vip_signups": vip_signups,
        "contact_messages": contact_messages,
        "event_suggestions": event_suggestions,
        "vendor_applications": vendor_applications,
        "dj_applications": dj_applications,
    }

    dashboard_preview_summary = {
        "upcoming_events_count": len(events),
        "door_sales_count": 0,
        "door_sales_total": 0,
        "door_sales_cash": 0,
        "door_sales_square": 0,
    }

    return metrics, events, dashboard_preview_summary



# -------------------------
# EVENTBRITE SYNC
# -------------------------
def eventbrite_get(path):
    if not EVENTBRITE_PRIVATE_TOKEN:
        return {}

    req = urlrequest.Request(
        f"{EVENTBRITE_BASE_URL}{path}",
        headers={
            "Authorization": f"Bearer {EVENTBRITE_PRIVATE_TOKEN}",
            "Content-Type": "application/json",
        },
        method="GET",
    )

    try:
        with urlrequest.urlopen(req, timeout=20) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urlerror.HTTPError as exc:
        print("Eventbrite HTTP error:", exc.code)
        try:
            print(exc.read().decode("utf-8"))
        except Exception:
            pass
    except Exception as exc:
        print("Eventbrite error:", exc)

    return {}


def normalize_eventbrite_event_name(name):
    raw = (name or "").strip().lower()

    # Match the specific event before the generic Battle of the DJs name.
    # "battle of the djs" is also inside "Battle of the DJs Part 4".
    if "friday reset" in raw:
        return "The Friday Reset"
    if "saturday spin" in raw or "jukebox takeover" in raw:
        return "The Saturday Spin — The Jukebox Takeover"
    if "part 4" in raw or "part four" in raw:
        return "Battle of the DJs Part 4"
    if "part two" in raw or "part 2" in raw:
        return "Battle of the DJs Part Two"
    if "all-women" in raw or "all women" in raw:
        return "All-Women Battle of the DJs"
    if "battle of the djs" in raw:
        return "Battle of the DJs"
    if "quiet storm" in raw and "neo soul" in raw:
        return "Quiet Storm Live — Neo Soul Meets R&B"
    if "quiet storm" in raw:
        return "The Quiet Storm Live"
    if "juneteenth" in raw:
        return "Juneteenth Celebration"

    return (name or "Eventbrite Event").strip()


def normalize_eventbrite_ticket_type(name):
    raw = (name or "").strip().lower()

    if "vip" in raw:
        return "VIP Section"
    if "early" in raw:
        return "Early Bird"
    if "general" in raw or "admission" in raw:
        return "General Admission"
    if "door" in raw:
        return "General Admission"

    return (name or "General Admission").strip()


def eventbrite_list_events(limit=300):
    if not EVENTBRITE_PRIVATE_TOKEN or not EVENTBRITE_ORGANIZATION_ID:
        return []

    events = []
    page = 1

    while len(events) < limit:
        payload = eventbrite_get(
            f"/organizations/{EVENTBRITE_ORGANIZATION_ID}/events/?order_by=start_desc&status=all&page={page}"
        )

        page_events = payload.get("events", []) or []
        events.extend(page_events)

        pagination = payload.get("pagination", {}) or {}
        if not pagination.get("has_more_items"):
            break

        page += 1

    return events[:limit]


def eventbrite_list_attendees(event_id, limit=300):
    attendees = []
    page = 1

    while len(attendees) < limit:
        payload = eventbrite_get(f"/events/{event_id}/attendees/?page={page}")
        page_attendees = payload.get("attendees", []) or []
        attendees.extend(page_attendees)

        pagination = payload.get("pagination", {}) or {}
        if not pagination.get("has_more_items"):
            break

        page += 1

    return attendees[:limit]


def eventbrite_sync_attendees(dry_run=True, include_details=True):
    events = eventbrite_list_events(limit=EVENTBRITE_SYNC_LIMIT)

    summary = {
        "events_seen": len(events),
        "attendees_seen": 0,
        "processed": 0,
        "duplicates": 0,
        "skipped": 0,
        "tickets": 0,
        "revenue": 0.0,
        "details": [],
    }

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        SELECT event_name, eventbrite_event_id, eventbrite_event_name
        FROM eventbrite_event_mappings
    """)
    eventbrite_mappings = cursor.fetchall()

    eventbrite_event_id_map = {}
    eventbrite_event_name_map = {}

    for mapped_event_name, mapped_event_id, mapped_eventbrite_name in eventbrite_mappings:
        clean_event_name = (mapped_event_name or "").strip()
        clean_event_id = (mapped_event_id or "").strip()
        clean_eventbrite_name = (mapped_eventbrite_name or "").strip().lower()

        if clean_event_name and clean_event_id:
            eventbrite_event_id_map[clean_event_id] = clean_event_name

        if clean_event_name and clean_eventbrite_name:
            eventbrite_event_name_map[clean_eventbrite_name] = clean_event_name

    has_eventbrite_mappings = bool(eventbrite_event_id_map or eventbrite_event_name_map)

    for event in events:
        event_id = (event.get("id") or "").strip()
        raw_event_name = ((event.get("name") or {}).get("text") or "").strip()
        raw_event_key = raw_event_name.lower()

        if event_id in eventbrite_event_id_map:
            event_name = eventbrite_event_id_map[event_id]
        elif raw_event_key in eventbrite_event_name_map:
            event_name = eventbrite_event_name_map[raw_event_key]
        elif has_eventbrite_mappings:
            summary["skipped"] += 1
            if include_details and len(summary["details"]) < 150:
                summary["details"].append({
                    "event_id": event_id,
                    "event_name": raw_event_name,
                    "category": "skipped_unmapped_eventbrite_event",
                })
            continue
        else:
            event_name = normalize_eventbrite_event_name(raw_event_name)

        if not event_id:
            continue

        attendees = eventbrite_list_attendees(event_id, limit=EVENTBRITE_SYNC_LIMIT)

        for attendee in attendees:
            summary["attendees_seen"] += 1

            attendee_id = (attendee.get("id") or "").strip()
            attendee_status = (attendee.get("status") or "").strip().lower()

            if not attendee_id:
                summary["skipped"] += 1
                continue

            # Count active tickets only.
            if attendee_status not in ("attending", "checked in"):
                summary["skipped"] += 1
                continue

            payment_id = f"eventbrite:{attendee_id}"
            ticket_id = f"EVENTBRITE_{attendee_id}"

            cursor.execute("SELECT 1 FROM event_tickets WHERE payment_id = ? OR ticket_id = ?", (payment_id, ticket_id))
            if cursor.fetchone():
                summary["duplicates"] += 1
                continue

            ticket_type = normalize_eventbrite_ticket_type(attendee.get("ticket_class_name"))
            profile = attendee.get("profile", {}) or {}
            name = (profile.get("name") or attendee.get("name") or "Eventbrite Guest").strip()
            email = (profile.get("email") or attendee.get("email") or "no-email@example.com").strip().lower()

            costs = attendee.get("costs", {}) or {}
            gross = costs.get("gross", {}) or {}
            amount_cents = int(gross.get("value") or 0)

            checked_in = 1 if attendee_status == "checked in" or attendee.get("checked_in") else 0
            status = "checked_in" if checked_in else "not_checked_in"

            checkin_url = f"{BASE_URL}/checkin/{ticket_id}"
            qr_url = f"{BASE_URL}/qr/{ticket_id}"

            if not dry_run:
                cursor.execute(
                    """
                    INSERT INTO event_tickets (
                        name, email, ticket_type, amount_cents, ticket_id, status,
                        payment_id, checkin_url, qr_url, event_name, checked_in
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        name,
                        email,
                        ticket_type,
                        amount_cents,
                        ticket_id,
                        status,
                        payment_id,
                        checkin_url,
                        qr_url,
                        event_name,
                        checked_in,
                    ),
                )

            summary["processed"] += 1
            summary["tickets"] += 1
            summary["revenue"] += amount_cents / 100.0

            if include_details and len(summary["details"]) < 150:
                summary["details"].append(
                    {
                        "event_id": event_id,
                        "event_name": event_name,
                        "attendee_id": attendee_id,
                        "order_id": attendee.get("order_id"),
                        "status": attendee.get("status"),
                        "ticket_type": ticket_type,
                        "name": name,
                        "email": email,
                        "amount_cents": amount_cents,
                    }
                )

    if not dry_run:
        conn.commit()

    conn.close()
    summary["revenue"] = round(summary["revenue"], 2)
    return summary


@app.route("/eventbrite-sync-report")
@requires_auth
def eventbrite_sync_report():
    summary = eventbrite_sync_attendees(dry_run=True, include_details=True)
    return {
        "status": "ok",
        "mode": "report",
        **summary,
    }, 200


@app.route("/eventbrite-sync", methods=["POST"])
@requires_auth
def eventbrite_sync():
    summary = eventbrite_sync_attendees(dry_run=False, include_details=True)
    return {
        "status": "ok",
        "mode": "incremental",
        **summary,
    }, 200








@app.route("/admin/unmapped-square", methods=["GET", "POST"])
@requires_auth
def admin_unmapped_square():
    from html import escape

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS square_unmapped_payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            payment_id TEXT NOT NULL,
            line_uid TEXT,
            amount_cents INTEGER DEFAULT 0,
            email TEXT,
            reason TEXT,
            item_name TEXT,
            variation_name TEXT,
            catalog_object_id TEXT,
            variation_catalog_object_id TEXT,
            receipt_number TEXT,
            status TEXT DEFAULT 'Unmapped',
            resolved_event_name TEXT,
            resolved_ticket_type TEXT,
            resolved_at TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(payment_id, line_uid)
        )
    """)
    conn.commit()

    if request.method == "POST":
        unmapped_id = (request.form.get("unmapped_id") or "").strip()
        submitted_event_name = (request.form.get("event_name") or "").strip()
        cur.execute("""
            SELECT name
            FROM events
            WHERE name IS NOT NULL
              AND TRIM(name) <> ''
            ORDER BY event_date DESC, name ASC
        """)
        event_name_choices = {
            (row["name"] or "").strip(): (row["name"] or "").strip()
            for row in cur.fetchall()
            if (row["name"] or "").strip()
        }
        event_name = event_name_choices.get(submitted_event_name, "")
        ticket_type = (request.form.get("ticket_type") or "").strip()

        guest_name = (request.form.get("guest_name") or "Guest").strip()
        guest_email = (request.form.get("guest_email") or "").strip().lower()

        if unmapped_id and event_name and ticket_type:
            cur.execute("""
                SELECT *
                FROM square_unmapped_payments
                WHERE id = ?
                  AND LOWER(COALESCE(status, '')) = 'unmapped'
            """, (unmapped_id,))
            row = cur.fetchone()

            if row and not (row["reason"] or "").startswith("Mixed payment:"):
                payment_id = row["payment_id"]
                line_uid = row["line_uid"] or "manual"
                amount_cents = int(row["amount_cents"] or 0)
                email = (guest_email or row["email"] or "no-email@example.com").strip().lower()
                name = guest_name or "Guest"
                ticket_id = generate_ticket(payment_id, row["id"])
                payment_ref = f"{payment_id}:{line_uid}:{row['id']}"
                checkin_url = f"{BASE_URL}/checkin/{ticket_id}"
                qr_url = f"{BASE_URL}/qr/{ticket_id}"

                cur.execute("SELECT 1 FROM event_tickets WHERE ticket_id = ? OR payment_id = ?", (ticket_id, payment_ref))
                exists = cur.fetchone()

                if not exists:
                    cur.execute("""
                        INSERT INTO event_tickets (
                            name, email, ticket_type, amount_cents, ticket_id, status,
                            payment_id, checkin_url, qr_url, event_name, checked_in
                        ) VALUES (?, ?, ?, ?, ?, 'not_checked_in', ?, ?, ?, ?, 0)
                    """, (
                        name,
                        email,
                        ticket_type,
                        amount_cents,
                        ticket_id,
                        payment_ref,
                        checkin_url,
                        qr_url,
                        event_name,
                    ))

                cur.execute("""
                    UPDATE square_unmapped_payments
                    SET status = 'Resolved',
                        resolved_event_name = ?,
                        resolved_ticket_type = ?,
                        resolved_at = CURRENT_TIMESTAMP
                    WHERE id = ?
                """, (event_name, ticket_type, unmapped_id))

                conn.commit()

        conn.close()
        return redirect("/admin/unmapped-square")

    cur.execute("""
        SELECT *
        FROM square_unmapped_payments
        WHERE LOWER(COALESCE(status, '')) = 'unmapped'
        ORDER BY created_at DESC, id DESC
    """)
    rows = cur.fetchall()

    cur.execute("""
        SELECT COUNT(*) AS resolved_count
        FROM square_unmapped_payments
        WHERE LOWER(COALESCE(status, '')) = 'resolved'
    """)
    resolved_count = int((cur.fetchone() or {"resolved_count": 0})["resolved_count"] or 0)

    cur.execute("""
        SELECT name
        FROM events
        WHERE name IS NOT NULL
          AND TRIM(name) <> ''
        ORDER BY event_date DESC, name ASC
    """)
    event_options = [
        (row["name"] or "").strip()
        for row in cur.fetchall()
        if (row["name"] or "").strip()
    ]

    cur.execute("""
        SELECT DISTINCT ticket_type
        FROM event_ticket_rules
        WHERE ticket_type IS NOT NULL
          AND TRIM(ticket_type) <> ''
        ORDER BY ticket_type ASC
    """)
    ticket_options = [
        (row["ticket_type"] or "").strip()
        for row in cur.fetchall()
        if (row["ticket_type"] or "").strip()
    ] or ["Early Bird", "General Admission", "VIP Section", "Custom VIP"]

    conn.close()

    logo_url = url_for("static", filename="images/logo-home-new.png")
    css_url = url_for("static", filename="dashboard-redesign.css")

    rows_html = ""

    if not rows:
        rows_html = """
          <div class="section-panel">
            <div class="section-heading">
              <div>
                <p class="eyebrow">All Clear</p>
                <h3>No unmapped tickets right now.</h3>
                <p>Any future Square payments that cannot be matched to an event will appear here instead of being added to the wrong event.</p>
              </div>
            </div>
          </div>
        """
    else:
        table_rows = ""

        for row in rows:
            item_label = row["item_name"] or row["catalog_object_id"] or "Unknown item"
            amount = f"${(int(row['amount_cents'] or 0) / 100):.2f}"

            event_select = "<select name='event_name' required><option value='' disabled selected>Select event</option>" + "".join(
                f"<option value='{escape(event, quote=True)}'>{escape(event)}</option>" for event in event_options
            ) + "</select>"

            ticket_select = "<select name='ticket_type' required><option value='' disabled selected>Select ticket type</option>" + "".join(
                f"<option value='{escape(ticket, quote=True)}'>{escape(ticket)}</option>" for ticket in ticket_options
            ) + "</select>"

            if (row["reason"] or "").startswith("Mixed payment:"):
                table_rows += f"""
                  <tr>
                    <td>
                      <strong>{escape(row['payment_id'] or '')}</strong>
                      <p>{escape(row['reason'] or '')}</p>
                    </td>
                    <td>Mixed Square payment</td>
                    <td>{amount}</td>
                    <td>{escape(row['email'] or '')}</td>
                    <td>Manual reconciliation required</td>
                  </tr>
                """
                continue

            table_rows += f"""
              <tr>
                <td>
                  <strong>{escape(row['payment_id'] or '')}</strong><br>
                  <span class="muted">Receipt: {escape(row['receipt_number'] or '')}</span><br>
                  <span class="muted">Reason: {escape(row['reason'] or '')}</span>
                </td>
                <td>
                  {escape(item_label)}<br>
                  <span class="muted">Variation: {escape(row['variation_name'] or '')}</span><br>
                  <span class="muted">Catalog ID: {escape(row['catalog_object_id'] or '')}</span>
                </td>
                <td>{amount}</td>
                <td>{escape(row['email'] or '')}</td>
                <td>
                  <form method="POST" class="unmapped-resolve-form">
                    <input type="hidden" name="unmapped_id" value="{row['id']}">
                    <input type="text" name="guest_name" placeholder="Guest name" required>
                    <input type="email" name="guest_email" value="{escape(row['email'] or '', quote=True)}" placeholder="Guest email">
                    {event_select}
                    {ticket_select}
                    <button class="btn primary" type="submit">Create Ticket</button>
                  </form>
                </td>
              </tr>
            """

        rows_html = f"""
          <section class="section-panel">
            <div class="section-heading">
              <div>
                <p class="eyebrow">Review Needed</p>
                <h3>Unmapped Square Tickets</h3>
                <p>Choose the correct event and ticket type, then create the ticket.</p>
              </div>
            </div>

            <div class="table-wrap">
              <table class="unmapped-table">
                <thead>
                  <tr>
                    <th>Payment</th>
                    <th>Square Item</th>
                    <th>Amount</th>
                    <th>Email</th>
                    <th>Resolve</th>
                  </tr>
                </thead>
                <tbody>
                  {table_rows}
                </tbody>
              </table>
            </div>
          </section>
        """

    page = f"""
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Jukebox Lounge NC | Unmapped Tickets</title>
  <link rel="stylesheet" href="{css_url}">
  <style>
    .unmapped-table {{
      width: 100%;
      border-collapse: collapse;
    }}

    .unmapped-table th,
    .unmapped-table td {{
      padding: 14px 12px;
      border-bottom: 1px solid rgba(214, 178, 94, 0.16);
      text-align: left;
      vertical-align: top;
    }}

    .unmapped-table th {{
      color: var(--gold);
      font-size: 0.78rem;
      text-transform: uppercase;
      letter-spacing: 0.08em;
    }}

    .unmapped-resolve-form {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      align-items: center;
    }}

    .unmapped-resolve-form select,
    .unmapped-resolve-form input {{
      background: rgba(255,255,255,0.06);
      color: var(--cream);
      border: 1px solid rgba(214, 178, 94, 0.3);
      border-radius: 999px;
      padding: 10px 12px;
    }}

    .unmapped-resolve-form input::placeholder {{
      color: rgba(245, 240, 223, 0.55);
    }}

    .table-wrap {{
      overflow-x: auto;
    }}
  </style>
</head>
<body>
  <div class="dashboard-shell">
    __DASHBOARD_SIDEBAR__

    <main class="main-content" id="top">
      <header class="topbar">
        <div>
          <p class="eyebrow">Square Mapping Queue</p>
          <h2>Unmatched Tickets</h2>
          <p class="subtext">Review Square payments that did not clearly match an event before they become tickets.</p>
        </div>

        <div class="topbar-actions">

          <a class="btn primary" href="/dashboard/events">Events</a>
        </div>
      </header>

      <section class="stats-grid">
        <div class="stat-card">
          <p>Needs Review</p>
          <h3>{len(rows)}</h3>
          <span>Unmapped Square items</span>
        </div>

        <div class="stat-card">
          <p>Resolved</p>
          <h3>{resolved_count}</h3>
          <span>Manually mapped tickets</span>
        </div>

        <div class="stat-card">
          <p>Queue Status</p>
          <h3>Clear</h3>
          <span>No tickets currently need review</span>
        </div>
      </section>

      {rows_html}
    </main>
  </div>
</body>
</html>
"""
    sidebar_html = render_template("partials/dashboard_sidebar.html")
    return page.replace("__DASHBOARD_SIDEBAR__", sidebar_html)




# -------------------------
# HOME
# -------------------------


@app.route("/scrapbook-wall")
def scrapbook_wall():
    scrapbook_uploads = load_uploaded_gallery_images("scrapbook")

    return render_template(
        "scrapbook_wall.html",
        scrapbook_uploads=scrapbook_uploads,
    )


@app.route("/scrapbook")
def scrapbook():
    scrapbook_uploads = load_uploaded_gallery_images("scrapbook")

    return render_template(
        "scrapbook.html",
        scrapbook_uploads=scrapbook_uploads,
    )

@app.route("/")
def home():
    return render_template("index.html")

@app.route("/dashboard-old")
@requires_auth
def dashboard_old():
    return redirect(url_for("dashboard"))

@app.route("/bookkeeping")
@requires_auth
def bookkeeping():
    # The old bookkeeping page used sample numbers and its template is gone.
    # Send people to the live revenue page instead of showing an error.
    return redirect("/dashboard/revenue")


# -------------------------
# EVENTS
# -------------------------
@app.route("/events")
def events():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    # -------------------------
    # VOTES (SAFE)
    # -------------------------
    try:
        cursor.execute("""
            SELECT event_name, votes
            FROM event_votes
            ORDER BY votes DESC
        """)
        event_votes = cursor.fetchall()
    except Exception as e:
        print("VOTES ERROR:", e)
        event_votes = []

    conn.close()

    # -------------------------
    # EVENTS (USE PYTHON DATA ONLY)
    # -------------------------
    # Feature upcoming events in the requested order.
    featured_names = [
        "The Friday Reset",
        "The Saturday Spin — The Jukebox Takeover",
        "Battle of the DJs Part 4",
        "Quiet Storm Live — Neo Soul Meets R&B",
    ]
    featured = [
        event
        for name in featured_names
        for event in events_data
        if event.get("name") == name
    ]
    events_list = featured + [
        event
        for event in events_data
        if event.get("name") not in featured_names
    ]

    past_events = [
        event for event in events_list
        if event.get("status") == "past"
    ]

    def past_event_sort_date(event):
        if event.get("name") == "The Friday Reset":
            return FRIDAY_RESET_START_DATE

        event_date = event.get("event_datetime", "").strip()

        for date_format in (
            "%A, %B %d, %Y",
            "%B %d, %Y",
            "%Y-%m-%d",
        ):
            try:
                return datetime.strptime(event_date, date_format).date()
            except ValueError:
                continue

        return date.max

    past_events.sort(key=past_event_sort_date)

    per_page = 6
    total_pages = max(1, (len(past_events) + per_page - 1) // per_page)
    past_page = request.args.get("past_page", 1, type=int)
    past_page = max(1, min(past_page, total_pages))

    start = (past_page - 1) * per_page
    paginated_past_events = past_events[start:start + per_page]

    return render_template(
        "events.html",
        events=events_list,
        past_events=paginated_past_events,
        past_page=past_page,
        total_past_pages=total_pages,
        event_votes=event_votes,
        vinyl_options=[
            "Grown and Sexy Ball",
            "Line Dancing",
            "Afrobeats",
            "Live Bands",
            "Open Mic"
        ]
    )


# -------------------------

# PUBLIC FORM SPAM PROTECTION
SPAM_KEYWORDS = (
    "seo", "backlink", "backlinks", "rank higher", "google ranking",
    "casino", "crypto", "bitcoin", "loan", "viagra", "cialis",
    "adult traffic", "telegram", "whatsapp marketing", "forex",
    "investment opportunity", "make money fast"
)

def is_valid_email_address(value):
    value = (value or "").strip()
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", value))

def is_public_form_spam(required_fields=None, email_field="email"):
    """
    Shared protection for public website forms.
    Returns True when a submission should be silently rejected.
    """
    required_fields = required_fields or []

    # Honeypot: real visitors will not fill this out.
    honeypot = (
        request.form.get("website")
        or request.form.get("company_website")
        or request.form.get("business_website")
        or ""
    ).strip()
    if honeypot:
        print("[spam-block] honeypot filled")
        return True

    # Minimum time check: bots often submit instantly.
    started_at = (request.form.get("form_started_at") or "").strip()
    if started_at:
        try:
            elapsed = time.time() - float(started_at)
            if elapsed < 3:
                print(f"[spam-block] submitted too fast: {elapsed:.2f}s")
                return True
        except ValueError:
            print("[spam-block] invalid form_started_at")
            return True

    # Backend required field validation.
    for field in required_fields:
        if not (request.form.get(field) or "").strip():
            print(f"[spam-block] missing required field: {field}")
            return True

    # Backend email validation.
    email = (request.form.get(email_field) or "").strip()
    if email_field and email and not is_valid_email_address(email):
        print("[spam-block] invalid email")
        return True

    # Spam keyword filter.
    combined = " ".join(str(v or "") for v in request.form.values()).lower()
    if any(word in combined for word in SPAM_KEYWORDS):
        print("[spam-block] spam keyword detected")
        return True

    return False

def blocked_form_redirect(default="/"):
    return redirect(request.referrer or default)

# CONTACT (FULLY WORKING)
# -------------------------
@app.route("/contact", methods=["GET", "POST"])
def contact():
    if request.method == "POST":
        try:
            name = request.form.get("name")
            email = request.form.get("email")
            message = request.form.get("message")
            create_lead_record("Contact Message", name, email, message, "New")
        except Exception as exc:
            print("[contact] submit failed:", exc)
            traceback.print_exc()
        return render_template(
            "form_thank_you.html",
            page_title="Message Received",
            kicker="Message Received",
            heading="Thank You for Reaching Out",
            message=(
                "Your message has been sent successfully. "
                "The Jukebox Lounge NC team will review it and follow up with you shortly."
            ),
            feature_heading="We’ll Be in Touch",
            feature_message=(
                "We appreciate you taking the time to connect with us. "
                "Our team will respond as soon as possible."
            ),
            primary_url="/contact",
            primary_text="Back to Contact",
            secondary_url="/",
            secondary_text="Return Home",
        )

    return render_template("contact.html")


@app.route("/checkin")
@requires_roles("admin", "manager", "door")
def checkin_page():
    message = request.args.get("msg", "").strip()
    role = (session.get("auth_role") or "").strip().lower()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()


    cursor.execute("""
        SELECT event_name
        FROM (
            SELECT TRIM(event_name) AS event_name
            FROM attendees
            WHERE event_name IS NOT NULL
              AND TRIM(event_name) != ''

            UNION

            SELECT TRIM(event_name) AS event_name
            FROM event_tickets
            WHERE event_name IS NOT NULL
              AND TRIM(event_name) != ''
        )
        ORDER BY event_name COLLATE NOCASE
    """)
    available_events = [row["event_name"] for row in cursor.fetchall()]

    requested_event = request.args.get("event")
    if requested_event is not None:
        requested_event = requested_event.strip()
        if requested_event in available_events:
            session["checkin_event"] = requested_event
        else:
            session.pop("checkin_event", None)

    selected_event = session.get("checkin_event", "")
    if selected_event not in available_events:
        selected_event = ""
        session.pop("checkin_event", None)

    if "event" not in request.args and not selected_event:
        cursor.execute(
            """
            SELECT name, event_date
            FROM events
            WHERE name IS NOT NULL AND TRIM(name) <> ''
            """
        )
        today = date.today()
        dated = []
        for row in cursor.fetchall():
            event_name = (row["name"] or "").strip()
            event_day = parse_event_date_value(row["event_date"])
            if event_name in available_events and event_day:
                dated.append((event_name, event_day))
        for event_name, event_day in dated:
            if event_day == today:
                selected_event = event_name
                break
        if not selected_event:
            upcoming = sorted(
                (item for item in dated if item[1] >= today),
                key=lambda item: item[1],
            )
            if upcoming:
                selected_event = upcoming[0][0]
        if selected_event:
            session["checkin_event"] = selected_event

    if selected_event == "Quiet Storm Live — Neo Soul Meets R&B":
        cursor.execute("""
            SELECT et.ticket_id AS id,
                   et.event_name,
                   et.name,
                   et.email AS customer_email,
                   et.ticket_type,
                   MAX(1, COALESCE(etr.guests_per_ticket, 1)) AS quantity,
                   CASE
                       WHEN et.checked_in = 1
                       THEN MAX(1, COALESCE(etr.guests_per_ticket, 1))
                       ELSE COALESCE(et.checked_in_count, 0)
                   END AS checked_in_count,
                   et.status
            FROM event_tickets et
            LEFT JOIN event_ticket_rules etr
              ON LOWER(TRIM(et.event_name)) = LOWER(TRIM(etr.event_name))
             AND LOWER(TRIM(et.ticket_type)) = LOWER(TRIM(etr.ticket_type))
            WHERE TRIM(et.event_name) = ?
              AND LOWER(TRIM(COALESCE(et.status, '')))
                  NOT IN ('voided', 'cancelled', 'canceled')
              AND LOWER(TRIM(COALESCE(et.refund_status, '')))
                  NOT IN ('refund pending', 'pending', 'refunded', 'partially refunded')
            ORDER BY et.name COLLATE NOCASE, et.id
        """, (selected_event,))
        grouped = {}

        for row in cursor.fetchall():
            item = dict(row)
            key = (
                str(item.get("name") or "").strip().lower(),
                str(item.get("ticket_type") or "").strip().lower(),
                str(item.get("customer_email") or "").strip().lower(),
            )

            if key not in grouped:
                grouped[key] = dict(
                    item,
                    source="event_tickets",
                    ticket_ids=[],
                    quantity=0,
                    checked_in_count=0,
                )

            group = grouped[key]
            group["ticket_ids"].append(item["id"])
            group["quantity"] += int(item["quantity"])
            group["checked_in_count"] += min(
                int(item["quantity"]),
                max(0, int(item["checked_in_count"] or 0)),
            )

        attendees = list(grouped.values())
    elif role == "door" and not selected_event:
        attendees = []
    elif selected_event:
        cursor.execute("""
            SELECT
                id,
                event_name,
                COALESCE(NULLIF(TRIM(customer_name), ''), name) AS name,
                ticket_type,
                quantity,
                checked_in_count,
                status
            FROM attendees
            WHERE TRIM(event_name) = ?
            ORDER BY COALESCE(NULLIF(TRIM(customer_name), ''), name) COLLATE NOCASE ASC
        """, (selected_event,))
        attendees = cursor.fetchall()
    else:
        cursor.execute("""
            SELECT
                id,
                event_name,
                COALESCE(NULLIF(TRIM(customer_name), ''), name) AS name,
                ticket_type,
                quantity,
                checked_in_count,
                status
            FROM attendees
            ORDER BY COALESCE(NULLIF(TRIM(customer_name), ''), name) COLLATE NOCASE ASC
        """)
        attendees = cursor.fetchall()

    conn.close()

    normalized_attendees = []
    for row in attendees:
        item = dict(row)
        ticket_type = (item.get("ticket_type") or "").strip()
        quantity = max(1, int(item.get("quantity") or 1))
        checked_in_count = max(0, int(item.get("checked_in_count") or 0))

        if item.get("source") != "event_tickets" and "vip" in ticket_type.lower() and quantity < 6:
            quantity = 6

        checked_in_count = min(checked_in_count, quantity)
        if checked_in_count <= 0:
            status = "Not Checked In"
        elif checked_in_count >= quantity:
            status = "Checked In"
        else:
            status = "Partially Checked In"

        item["quantity"] = quantity
        item["checked_in_count"] = checked_in_count
        item["status"] = status
        normalized_attendees.append(item)

    def guest_name_key(item):
        raw_name = (item.get("name") or "").strip()
        if "," in raw_name:
            last_name, first_name = raw_name.split(",", 1)
        else:
            parts = raw_name.split()
            if len(parts) >= 2:
                last_name = parts[-1]
                first_name = " ".join(parts[:-1])
            else:
                last_name = raw_name
                first_name = ""
        return (last_name.strip().lower(), first_name.strip().lower(), raw_name.lower())

    normalized_attendees.sort(key=guest_name_key)

    return render_template(
        "checkin.html",
        attendees=normalized_attendees,
        available_events=available_events,
        selected_event=selected_event,
        message=message,
    )

@app.route("/checkin/add", methods=["POST"])
@requires_roles("admin", "manager")
def add_attendee_manual():
    event_name = (request.form.get("event_name") or "").strip() or "Battle of the DJs"
    customer_name = (request.form.get("customer_name") or "").strip()
    ticket_type = (request.form.get("ticket_type") or "").strip()
    raw_quantity = (request.form.get("quantity") or "1").strip()

    if not customer_name or not ticket_type:
        return redirect("/checkin?msg=Name and ticket type are required.")

    try:
        quantity = int(float(raw_quantity))
    except Exception:
        quantity = 1
    if quantity < 1:
        quantity = 1
    if "vip" in ticket_type.lower() and quantity < 6:
        quantity = 6

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO attendees (event_name, name, customer_name, ticket_type, quantity, checked_in_count, status)
        VALUES (?, ?, ?, ?, ?, 0, 'Not Checked In')
        """,
        (event_name, customer_name, customer_name, ticket_type, quantity),
    )
    conn.commit()
    conn.close()
    return redirect("/checkin?msg=Ticket added successfully.")


@app.route("/checkin-edit/<int:id>", methods=["POST"])
@requires_roles("admin", "manager")
def edit_checkin_attendee(id):
    event_name = (request.form.get("event_name") or "").strip()
    customer_name = (request.form.get("customer_name") or "").strip()
    ticket_type = (request.form.get("ticket_type") or "").strip()
    raw_quantity = (request.form.get("quantity") or "1").strip()

    if not event_name or not customer_name or not ticket_type:
        return {"ok": False, "error": "missing_required_fields"}, 400

    try:
        quantity = int(float(raw_quantity))
    except Exception:
        return {"ok": False, "error": "invalid_quantity"}, 400

    quantity = max(1, quantity)

    if "vip" in ticket_type.lower() and quantity < 6:
        quantity = 6

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT checked_in_count
        FROM attendees
        WHERE id = ?
        """,
        (id,),
    )
    row = cursor.fetchone()

    if not row:
        conn.close()
        return {"ok": False, "error": "not_found"}, 404

    checked_in_count = max(0, int(row[0] or 0))
    checked_in_count = min(checked_in_count, quantity)

    if checked_in_count <= 0:
        status = "Not Checked In"
    elif checked_in_count >= quantity:
        status = "Checked In"
    else:
        status = "Partially Checked In"

    cursor.execute(
        """
        UPDATE attendees
        SET event_name = ?,
            name = ?,
            customer_name = ?,
            ticket_type = ?,
            quantity = ?,
            checked_in_count = ?,
            status = ?
        WHERE id = ?
        """,
        (
            event_name,
            customer_name,
            customer_name,
            ticket_type,
            quantity,
            checked_in_count,
            status,
            id,
        ),
    )

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "id": id,
        "event_name": event_name,
        "customer_name": customer_name,
        "ticket_type": ticket_type,
        "quantity": quantity,
        "checked_in_count": checked_in_count,
        "status": status,
    }


@app.route("/checkin-delete/<int:id>", methods=["POST"])
@requires_roles("admin", "manager")
def delete_checkin_attendee(id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        "DELETE FROM attendees WHERE id = ?",
        (id,),
    )
    deleted = cursor.rowcount

    conn.commit()
    conn.close()

    if not deleted:
        return {"ok": False, "error": "not_found"}, 404

    return {"ok": True, "id": id}


@app.route("/checkin/<int:id>")
@requires_roles("admin", "manager", "door")
def checkin_attendee(id):
    if not door_can_checkin_attendee(id):
        return "Selected event does not match this attendee.", 403
    update_attendee_checkin_count(id, 1)
    return redirect("/checkin")


@app.route("/reset-checkin/<int:id>")
@requires_roles("admin", "manager", "door")
def reset_checkin(id):
    if not door_can_checkin_attendee(id):
        return "Selected event does not match this attendee.", 403
    update_attendee_checkin_count(id, -1)
    return redirect("/checkin")


def door_can_checkin_attendee(attendee_id):
    """Allow Door Staff to update only attendees in their selected event."""
    if (session.get("auth_role") or "").strip().lower() != "door":
        return True

    selected_event = (session.get("checkin_event") or "").strip()
    if not selected_event:
        return False

    conn = sqlite3.connect(DB_PATH)
    try:
        row = conn.execute(
            "SELECT event_name FROM attendees WHERE id = ?",
            (attendee_id,),
        ).fetchone()
        return bool(row and str(row[0] or "").strip() == selected_event)
    finally:
        conn.close()


def update_attendee_checkin_count(attendee_id, delta):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT quantity, checked_in_count, ticket_type
        FROM attendees
        WHERE id = ?
        """,
        (attendee_id,),
    )
    row = cursor.fetchone()
    if not row:
        conn.close()
        return None

    quantity = max(1, int(row[0] or 1))
    checked_in_count = max(0, int(row[1] or 0))
    ticket_type = str(row[2] or "").strip()
    if "vip" in ticket_type.lower() and quantity < 6:
        quantity = 6

    next_count = checked_in_count + int(delta)
    if next_count < 0:
        next_count = 0
    if next_count > quantity:
        next_count = quantity

    if next_count <= 0:
        status = "Not Checked In"
    elif next_count >= quantity:
        status = "Checked In"
    else:
        status = "Partially Checked In"

    cursor.execute(
        """
        UPDATE attendees
        SET quantity = ?,
            checked_in_count = ?,
            status = ?
        WHERE id = ?
        """,
        (quantity, next_count, status, attendee_id),
    )
    conn.commit()
    conn.close()
    return {"id": attendee_id, "quantity": quantity, "checked_in_count": next_count, "status": status}


@app.route("/checkin-action/<int:id>", methods=["POST"])
@requires_roles("admin", "manager", "door")
def checkin_action(id):
    action = (request.form.get("action") or "").strip().lower()
    delta = 1 if action == "checkin" else -1 if action == "undo" else 0
    if delta == 0:
        return {"ok": False, "error": "invalid_action"}, 400
    if not door_can_checkin_attendee(id):
        return {"ok": False, "error": "wrong_event_or_no_selection"}, 403

    updated = update_attendee_checkin_count(id, delta)
    if not updated:
        return {"ok": False, "error": "not_found"}, 404
    return {"ok": True, **updated}


def enforce_vip_group_capacity(cursor):
    cursor.execute(
        """
        UPDATE attendees
        SET quantity = 6
        WHERE UPPER(COALESCE(ticket_type, '')) LIKE '%VIP%'
          AND COALESCE(quantity, 1) < 6
        """
    )
    cursor.execute(
        """
        UPDATE attendees
        SET status = CASE
            WHEN COALESCE(checked_in_count, 0) <= 0 THEN 'Not Checked In'
            WHEN COALESCE(checked_in_count, 0) >= COALESCE(quantity, 1) THEN 'Checked In'
            ELSE 'Partially Checked In'
        END
        WHERE UPPER(COALESCE(ticket_type, '')) LIKE '%VIP%'
        """
    )


@app.route("/debug-attendees", methods=["GET"], strict_slashes=False)
@app.route("/debug_attendees", methods=["GET"], strict_slashes=False)
def debug_attendees():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    enforce_vip_group_capacity(cursor)
    conn.commit()
    cursor.execute("SELECT * FROM attendees")
    rows = [dict(row) for row in cursor.fetchall()]
    conn.close()
    return {"status": "ok", "count": len(rows), "rows": rows}


@app.route("/admin/storage-status")
@requires_auth
def admin_storage_status():
    db_abspath = os.path.abspath(DB_PATH)
    exists = os.path.exists(db_abspath)
    writable = os.access(os.path.dirname(db_abspath) or ".", os.W_OK)
    return {
        "db_path": DB_PATH,
        "db_abspath": db_abspath,
        "exists": exists,
        "parent_writable": writable,
        "note": "If db_path points to local ephemeral filesystem on Render, data can reset on deploy."
    }, 200


@app.route("/upload-attendees", methods=["POST"])
@requires_roles("admin", "manager")
def upload_attendees():
    event_name = "Battle of the DJs"
    file = request.files.get("attendee_csv")

    if not file or not file.filename.lower().endswith(".csv"):
        return redirect("/checkin?msg=Please upload a valid CSV file.")

    raw = file.read()
    if not raw:
        return redirect("/checkin?msg=CSV file is empty.")

    text = raw.decode("utf-8-sig", errors="ignore")
    reader = csv.DictReader(io.StringIO(text))

    inserted = 0
    skipped = 0
    skipped_missing_name = 0
    skipped_missing_ticket_type = 0

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    for row in reader:
        if not row:
            skipped += 1
            print("[upload-attendees] skip: empty row")
            continue

        name = ((row.get("Order Name") or row.get("Recipient Name") or "")).strip()
        email = ((row.get("Recipient Email") or "")).strip()
        ticket_type = ((row.get("Item Name") or "")).strip()
        raw_quantity = str(row.get("Item Quantity") or "1").strip()

        if not name:
            skipped += 1
            skipped_missing_name += 1
            print("[upload-attendees] skip: missing name")
            continue

        if not ticket_type:
            skipped += 1
            skipped_missing_ticket_type += 1
            print(f"[upload-attendees] skip: missing ticket_type for name={name} email={email}")
            continue

        try:
            quantity = int(float(raw_quantity))
        except Exception:
            quantity = 1
        if quantity < 1:
            quantity = 1
        if "vip" in ticket_type.lower() and quantity < 6:
            quantity = 6

        cursor.execute(
            """
            SELECT id
            FROM attendees
            WHERE LOWER(COALESCE(event_name, '')) = LOWER(?)
              AND LOWER(COALESCE(customer_name, name, '')) = LOWER(?)
              AND LOWER(COALESCE(ticket_type, '')) = LOWER(?)
              AND COALESCE(quantity, 1) = ?
            LIMIT 1
            """,
            (event_name, name, ticket_type, quantity),
        )
        if cursor.fetchone():
            skipped += 1
            print(f"[upload-attendees] skip: duplicate row for {name} | {ticket_type} | qty={quantity}")
            continue

        cursor.execute(
            """
            INSERT INTO attendees (
                event_name,
                name,
                customer_name,
                ticket_type,
                quantity,
                checked_in_count,
                status
            )
            VALUES (?, ?, ?, ?, ?, 0, 'Not Checked In')
            """,
            (event_name, name, name, ticket_type, quantity),
        )
        inserted += 1
        print(f"[upload-attendees] insert: {name} | {email} | {ticket_type} | qty={quantity}")

    conn.commit()
    conn.close()

    print(f"[upload-attendees] inserted={inserted}")
    print(f"[upload-attendees] skipped={skipped}")
    print(f"[upload-attendees] skipped_missing_name={skipped_missing_name}")
    print(f"[upload-attendees] skipped_missing_ticket_type={skipped_missing_ticket_type}")

    return redirect(f"/checkin?msg=Attendees Imported Successfully ({inserted} added, {skipped} skipped).")


@app.route('/debug-csv', methods=['GET', 'POST'])
def debug_csv():

    if request.method == 'GET':
        return '''
        <form method="POST" enctype="multipart/form-data">
            <input type="file" name="file">
            <button type="submit">Upload CSV for Debug</button>
        </form>
        '''

    import csv
    import sqlite3

    file = request.files['file']
    decoded = file.read().decode('utf-8').splitlines()
    reader = csv.DictReader(decoded)

    first_row = next(reader)

    return {
        "columns": list(first_row.keys()),
        "sample_row": first_row
    }


@app.route("/admin/import-vip", methods=["GET", "POST"])
@requires_auth
def import_vip():
    if request.method == "GET":
        return """
        <html>
          <body style="font-family:Arial;background:#0b0b0b;color:#f2f2f2;padding:24px;">
            <h2 style="color:#D4AF37;">Temporary VIP Import</h2>
            <p>Upload your exported VIP CSV or ZIP file (contains subscribed_email_audience_*.csv).</p>
            <form method="POST" enctype="multipart/form-data">
              <input type="file" name="file" accept=".csv,.zip" required>
              <button type="submit">Import VIP List</button>
            </form>
          </body>
        </html>
        """

    file = request.files.get("file")
    if not file or not file.filename:
        return {"ok": False, "error": "No file uploaded"}, 400

    filename = file.filename.lower()
    raw = file.read()
    if not raw:
        return {"ok": False, "error": "Empty file"}, 400

    csv_text = ""
    if filename.endswith(".zip"):
        import zipfile
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
            if not csv_names:
                return {"ok": False, "error": "No CSV found in zip"}, 400
            csv_text = zf.read(csv_names[0]).decode("utf-8-sig", errors="ignore")
    else:
        csv_text = raw.decode("utf-8-sig", errors="ignore")

    rows = list(csv.DictReader(io.StringIO(csv_text)))
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    inserted = 0
    skipped = 0

    for row in rows:
        email = (row.get("Email Address") or "").strip().lower()
        name = (row.get("First Name") or "").strip() or "VIP Member"
        phone = (row.get("Phone Number") or "").strip()
        if not email:
            skipped += 1
            continue

        cursor.execute(
            """
            SELECT 1 FROM leads
            WHERE LOWER(COALESCE(email, '')) = ?
              AND type = 'VIP Signup'
            LIMIT 1
            """,
            (email,),
        )
        if cursor.fetchone():
            skipped += 1
            continue

        details = f"Phone: {phone}" if phone else "Phone: "
        cursor.execute(
            """
            INSERT INTO leads (type, name, email, details, status, archived, archived_at, created_at)
            VALUES ('VIP Signup', ?, ?, ?, 'Active', 0, NULL, CURRENT_TIMESTAMP)
            """,
            (name, email, details),
        )
        inserted += 1

    conn.commit()
    cursor.execute("SELECT COUNT(*) FROM leads WHERE type='VIP Signup' AND status='Active'")
    active_total = cursor.fetchone()[0]
    conn.close()

    return {
        "ok": True,
        "inserted": inserted,
        "skipped": skipped,
        "active_vip_total": active_total,
        "note": "Temporary endpoint: remove /admin/import-vip after successful upload."
    }


# -------------------------
# MEMBERSHIP PAGE
# -------------------------
@app.route("/membership")
def membership():
    return render_template("membership.html")

# -------------------------
# DONATION PAGE
# -------------------------
@app.route("/donate")
def donate():
    return render_template("donate.html")

# -------------------------
# ABOUT PAGE
# -------------------------
@app.route("/about")
def about():
    return render_template("about.html")

# -------------------------
# GALLERY PAGE
# -------------------------

GALLERY_EVENT_OPTIONS = {
    "battle-of-the-djs": "Battle of the DJs",
    "battle-of-the-djs-part-two": "Battle of the DJs Part Two",
    "quiet-storm": "The Quiet Storm Live",
    "juneteenth-celebration": "Juneteenth Celebration",
    "scrapbook": "The Jukebox Scrapbook",
}

GALLERY_PUBLIC_PATHS = {
    "battle-of-the-djs": "/gallery/battle-of-the-djs",
    "battle-of-the-djs-part-two": "/gallery/battle-of-the-djs-part-two",
    "quiet-storm": "/gallery/quiet-storm",
    "juneteenth-celebration": "/gallery/juneteenth-celebration",
    "scrapbook": "/scrapbook",
}


def gallery_image_extension_allowed(filename):
    filename = (filename or "").strip()

    if "." not in filename:
        return False

    extension = filename.rsplit(".", 1)[1].lower()
    return extension in GALLERY_ALLOWED_IMAGE_EXTENSIONS


def load_uploaded_gallery_images(event_slug, include_hidden=False):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    query = """
        SELECT
            id,
            event_slug,
            original_filename,
            stored_filename,
            caption,
            sort_order,
            is_visible,
            is_cover,
            created_at
        FROM gallery_uploads
        WHERE event_slug = ?
    """

    params = [event_slug]

    if not include_hidden:
        query += " AND is_visible = 1"

    query += """
        ORDER BY
            is_cover DESC,
            sort_order ASC,
            created_at ASC,
            id ASC
    """

    cursor.execute(query, params)
    rows = [dict(row) for row in cursor.fetchall()]
    conn.close()

    for row in rows:
        row["url"] = url_for(
            "uploaded_gallery_file",
            filename=row["stored_filename"],
        )

    return rows


@app.route("/dashboard/gallery", methods=["GET", "POST"])
@requires_auth
def dashboard_gallery_manager():
    message = (request.args.get("msg") or "").strip()
    error = (request.args.get("error") or "").strip()

    if request.method == "POST":
        event_slug = (request.form.get("event_slug") or "").strip()
        caption = (request.form.get("caption") or "").strip()
        sort_order_raw = (request.form.get("sort_order") or "0").strip()
        uploaded_files = request.files.getlist("gallery_images")

        if event_slug not in GALLERY_EVENT_OPTIONS:
            return redirect(
                url_for(
                    "dashboard_gallery_manager",
                    error="Please select a valid event.",
                )
            )

        try:
            sort_order = int(sort_order_raw or 0)
        except ValueError:
            sort_order = 0

        valid_files = [
            item
            for item in uploaded_files
            if item and (item.filename or "").strip()
        ]

        if not valid_files:
            return redirect(
                url_for(
                    "dashboard_gallery_manager",
                    error="Please select at least one image.",
                )
            )

        saved_count = 0
        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()

        try:
            for position, uploaded_file in enumerate(valid_files):
                original_filename = secure_filename(
                    uploaded_file.filename or ""
                )

                if not original_filename:
                    continue

                if not gallery_image_extension_allowed(original_filename):
                    continue

                image_data = uploaded_file.read()

                if not image_data:
                    continue

                if len(image_data) > GALLERY_MAX_FILE_SIZE:
                    continue

                extension = original_filename.rsplit(".", 1)[1].lower()
                stored_filename = (
                    f"{event_slug}-"
                    f"{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-"
                    f"{secrets.token_hex(6)}."
                    f"{extension}"
                )

                destination = os.path.join(
                    GALLERY_UPLOAD_DIR,
                    stored_filename,
                )

                with open(destination, "wb") as output_file:
                    output_file.write(image_data)

                cursor.execute(
                    """
                    INSERT INTO gallery_uploads (
                        event_slug,
                        original_filename,
                        stored_filename,
                        caption,
                        sort_order,
                        is_visible,
                        is_cover,
                        created_at,
                        updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, 1, 0,
                            CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                    """,
                    (
                        event_slug,
                        original_filename,
                        stored_filename,
                        caption,
                        sort_order + position,
                    ),
                )

                saved_count += 1

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        finally:
            conn.close()

        if saved_count <= 0:
            return redirect(
                url_for(
                    "dashboard_gallery_manager",
                    error=(
                        "No images were uploaded. Use JPG, JPEG, PNG, "
                        "or WEBP files smaller than 12 MB."
                    ),
                )
            )

        return redirect(
            url_for(
                "dashboard_gallery_manager",
                msg=f"{saved_count} image(s) uploaded successfully.",
            )
        )

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT
            id,
            event_slug,
            original_filename,
            stored_filename,
            caption,
            sort_order,
            is_visible,
            is_cover,
            created_at
        FROM gallery_uploads
        ORDER BY
            event_slug ASC,
            is_cover DESC,
            sort_order ASC,
            created_at DESC,
            id DESC
        """
    )

    uploads = [dict(row) for row in cursor.fetchall()]
    conn.close()

    for upload in uploads:
        upload["event_name"] = GALLERY_EVENT_OPTIONS.get(
            upload["event_slug"],
            upload["event_slug"],
        )
        upload["url"] = url_for(
            "uploaded_gallery_file",
            filename=upload["stored_filename"],
        )

    return render_template(
        "gallery_manager.html",
        event_options=GALLERY_EVENT_OPTIONS,
        gallery_public_paths=GALLERY_PUBLIC_PATHS,
        uploads=uploads,
        message=message,
        error=error,
    )


@app.route("/dashboard/gallery/<int:upload_id>/update", methods=["POST"])
@requires_auth
def dashboard_gallery_update(upload_id):
    caption = (request.form.get("caption") or "").strip()
    sort_order_raw = (request.form.get("sort_order") or "0").strip()

    try:
        sort_order = int(sort_order_raw or 0)
    except ValueError:
        sort_order = 0

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE gallery_uploads
        SET caption = ?,
            sort_order = ?,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (caption, sort_order, upload_id),
    )

    conn.commit()
    conn.close()

    return redirect(
        url_for(
            "dashboard_gallery_manager",
            msg="Gallery item updated.",
        )
    )


@app.route("/dashboard/gallery/<int:upload_id>/visibility", methods=["POST"])
@requires_auth
def dashboard_gallery_visibility(upload_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE gallery_uploads
        SET is_visible = CASE
                WHEN is_visible = 1 THEN 0
                ELSE 1
            END,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (upload_id,),
    )

    conn.commit()
    conn.close()

    return redirect(
        url_for(
            "dashboard_gallery_manager",
            msg="Gallery visibility updated.",
        )
    )


@app.route("/dashboard/gallery/<int:upload_id>/cover", methods=["POST"])
@requires_auth
def dashboard_gallery_cover(upload_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT event_slug
        FROM gallery_uploads
        WHERE id = ?
        """,
        (upload_id,),
    )
    row = cursor.fetchone()

    if not row:
        conn.close()
        return redirect(
            url_for(
                "dashboard_gallery_manager",
                error="Gallery item not found.",
            )
        )

    event_slug = row[0]

    cursor.execute(
        """
        UPDATE gallery_uploads
        SET is_cover = 0,
            updated_at = CURRENT_TIMESTAMP
        WHERE event_slug = ?
        """,
        (event_slug,),
    )

    cursor.execute(
        """
        UPDATE gallery_uploads
        SET is_cover = 1,
            is_visible = 1,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (upload_id,),
    )

    conn.commit()
    conn.close()

    return redirect(
        url_for(
            "dashboard_gallery_manager",
            msg="Cover photo updated.",
        )
    )


@app.route("/dashboard/gallery/<int:upload_id>/delete", methods=["POST"])
@requires_auth
def dashboard_gallery_delete(upload_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT stored_filename
        FROM gallery_uploads
        WHERE id = ?
        """,
        (upload_id,),
    )
    row = cursor.fetchone()

    if not row:
        conn.close()
        return redirect(
            url_for(
                "dashboard_gallery_manager",
                error="Gallery item not found.",
            )
        )

    stored_filename = row[0]

    cursor.execute(
        """
        DELETE FROM gallery_uploads
        WHERE id = ?
        """,
        (upload_id,),
    )

    conn.commit()
    conn.close()

    file_path = os.path.join(
        GALLERY_UPLOAD_DIR,
        stored_filename,
    )

    if os.path.isfile(file_path):
        os.remove(file_path)

    return redirect(
        url_for(
            "dashboard_gallery_manager",
            msg="Gallery item deleted.",
        )
    )


@app.route("/gallery-uploads/<path:filename>")
def uploaded_gallery_file(filename):
    return send_from_directory(
        GALLERY_UPLOAD_DIR,
        filename,
        conditional=True,
    )


def load_event_gallery(folder_name, video_folder_name=None):
    gallery_dir = os.path.join(app.static_folder, "images", folder_name)
    images = []

    if os.path.isdir(gallery_dir):
        images = sorted([
            f"images/{folder_name}/{name}"
            for name in os.listdir(gallery_dir)
            if name.lower().endswith((".jpg", ".jpeg", ".png", ".webp"))
        ])

    video_folder_name = video_folder_name or folder_name
    video_dir = os.path.join(app.static_folder, "images", video_folder_name)
    videos = []

    if os.path.isdir(video_dir):
        videos = sorted([
            f"images/{video_folder_name}/{name}"
            for name in os.listdir(video_dir)
            if name.lower().endswith((".mov", ".mp4", ".webm"))
        ])

    return images, videos


@app.route("/gallery/battle-of-the-djs")
def gallery_battle_of_the_djs():
    images, videos = load_event_gallery(
        "battle-of-the-djs-gallery",
        "battle of the djs"
    )
    uploaded_images = load_uploaded_gallery_images("battle-of-the-djs")

    return render_template(
        "gallery_event.html",
        title="Battle of the DJs",
        subtitle="Grand Opening Series — Part 1",
        images=images,
        uploaded_images=uploaded_images,
        videos=videos,
        recap_paragraphs=[
            "Battle of the DJs launched the Grand Opening Series with four DJs, three rounds, and an unforgettable night of music, competition, and community.",
            "Guests experienced curated sets, crowd interaction, local talent, and the grown energy that would define The Jukebox Lounge NC."
        ],
        highlights=[
            "🎧 Four DJs",
            "🔥 Three Rounds",
            "🏆 One Winner",
            "📸 Opening-Night Memories",
            "🤝 Community"
        ]
    )


@app.route("/gallery/battle-of-the-djs-part-two")
def gallery_battle_of_the_djs_part_two():
    images, videos = load_event_gallery(
        "battle-of-the-djs-part-two-gallery",
        "battle-of-the-djs-part-two-videos",
    )
    uploaded_images = load_uploaded_gallery_images(
        "battle-of-the-djs-part-two"
    )

    return render_template(
        "gallery_event.html",
        title="Battle of the DJs Part Two",
        subtitle="The Battle Continued",
        images=images,
        uploaded_images=uploaded_images,
        videos=videos,
        recap_paragraphs=[
            "Battle of the DJs Part Two brought the competition back with another high-energy afternoon of music, crowd interaction, and Bull City energy.",
            "Four DJs went head-to-head across multiple rounds while guests enjoyed the full Jukebox Lounge NC experience at Kore Durham."
        ],
        highlights=[
            "🎧 Four DJs",
            "🔥 Live DJ Battle",
            "🏆 Championship Energy",
            "📸 Event Memories",
            "🤝 Bull City Community",
        ],
    )


@app.route("/gallery/quiet-storm")
def gallery_quiet_storm():
    images, videos = load_event_gallery("quiet-storm-gallery")
    uploaded_images = load_uploaded_gallery_images("quiet-storm")

    return render_template(
        "gallery_event.html",
        title="The Quiet Storm Live",
        subtitle="Grand Opening Series — Part 2",
        images=images,
        uploaded_images=uploaded_images,
        videos=videos,
        recap_paragraphs=[
            "The Quiet Storm Live continued the Grand Opening Series with an intimate evening of live R&B, smooth vocals, and soulful energy.",
            "The experience brought guests together for a grown atmosphere centered around timeless music, meaningful moments, and the sound of Devin D."
        ],
        highlights=[
            "🎤 Live Vocals",
            "🎶 Classic R&B",
            "✨ Intimate Atmosphere",
            "📸 Soulful Moments",
            "🥂 Grown Energy"
        ]
    )


@app.route("/gallery/juneteenth-celebration")
def gallery_juneteenth_celebration():
    images, videos = load_event_gallery("juneteenth-celebration-gallery")
    uploaded_images = load_uploaded_gallery_images("juneteenth-celebration")

    return render_template(
        "gallery_event.html",
        title="Juneteenth Celebration",
        subtitle="Grand Opening Series — Finale",
        images=images,
        uploaded_images=uploaded_images,
        videos=videos,
        recap_paragraphs=[
            "The Juneteenth Celebration completed the Grand Opening Series with a night honoring culture, confidence, community, and all shades of beautiful.",
            "The Grown & Sexy finale brought the three-part launch to a close with elevated style, feel-good music, and memorable moments at West End Social."
        ],
        highlights=[
            "✊🏾 Culture",
            "✨ Confidence",
            "🎶 Feel-Good Music",
            "📸 Finale Memories",
            "🤎 Community"
        ]
    )


@app.route("/gallery")
def gallery():
    return render_template("gallery.html")


# -------------------------
# SPONSORS PAGE
# -------------------------
@app.route("/sponsors")
def sponsors():
    return render_template("sponsors.html")

# -------------------------
# MERCH PAGE
# -------------------------
def get_merch_catalog():
    return [
        {
            "id": "bull-city-nights",
            "name": "Bull City Nights",
            "description": (
                "A Bull City-inspired Jukebox Lounge tee featuring a small "
                "left-chest print and a bold full-back Durham design."
            ),
            "colors": [
                {
                    "name": "Black",
                    "slug": "black",
                    "image": "images/merch/bull-city-nights-black.png",
                },
            ],
            "sizes": [
                {"name": "Small", "value": "S", "price": 30.00},
                {"name": "Medium", "value": "M", "price": 30.00},
                {"name": "Large", "value": "L", "price": 35.00},
                {"name": "XL", "value": "XL", "price": 35.00},
                {"name": "2XL", "value": "2XL", "price": 40.00},

                {"name": "3XL", "value": "3XL", "price": 45.00},

                {"name": "4XL", "value": "4XL", "price": 45.00},
            ],
            "starting_price": 30.00,
            "production_time": "7–14 business days",
            "details": [
                "Small left-chest print",
                "Large full-back print",
                "Regular cotton T-shirt",
                "Made to order",
            ],
        },
        {
            "id": "good-vibes-lounge",
            "name": "Good Vibes Lounge",
            "description": (
                "Bring the lounge energy wherever you go. Good Vibes Lounge "
                "features a clean chest design and a bold full-back graphic "
                "inspired by music, community, and the atmosphere of "
                "The Jukebox Lounge NC."
            ),
            "colors": [
                {
                    "name": "White",
                    "slug": "white",
                    "image": "images/merch/good-vibes-lounge-white.png",
                },
                {
                    "name": "Black",
                    "slug": "black",
                    "image": "images/merch/good-vibes-lounge-black.png",
                },
            ],
            "sizes": [
                {"name": "Small", "value": "S", "price": 30.00},
                {"name": "Medium", "value": "M", "price": 30.00},
                {"name": "Large", "value": "L", "price": 35.00},
                {"name": "XL", "value": "XL", "price": 35.00},
                {"name": "2XL", "value": "2XL", "price": 40.00},

                {"name": "3XL", "value": "3XL", "price": 45.00},

                {"name": "4XL", "value": "4XL", "price": 45.00},
            ],
            "starting_price": 30.00,
            "production_time": "7–14 business days",
            "details": [
                "Small front-chest print",
                "Large full-back print",
                "Regular cotton T-shirt",
                "Made to order",
            ],
        },
        {
            "id": "bull-city-legacy",
            "name": "Bull City Legacy",
            "description": (
                "A tribute to Durham roots and Bull City pride. Bull City "
                "Legacy features a clean front-chest design and a bold "
                "full-back graphic celebrating the community and culture "
                "behind The Jukebox Lounge NC."
            ),
            "colors": [
                {
                    "name": "Sand",
                    "slug": "sand",
                    "image": "images/merch/bull-city-legacy-sand.png",
                },
                {
                    "name": "White",
                    "slug": "white",
                    "image": "images/merch/bull-city-legacy-white.png",
                },
            ],
            "sizes": [
                {"name": "Small", "value": "S", "price": 30.00},
                {"name": "Medium", "value": "M", "price": 30.00},
                {"name": "Large", "value": "L", "price": 35.00},
                {"name": "XL", "value": "XL", "price": 35.00},
                {"name": "2XL", "value": "2XL", "price": 40.00},

                {"name": "3XL", "value": "3XL", "price": 45.00},

                {"name": "4XL", "value": "4XL", "price": 45.00},
            ],
            "starting_price": 30.00,
            "production_time": "7–14 business days",
            "details": [
                "Small front-chest print",
                "Large full-back print",
                "Regular cotton T-shirt",
                "Made to order",
            ],
        },
        {
            "id": "never-gets-old",
            "name": "Never Gets Old",
            "description": (
                "A timeless tribute to the music and memories that never go "
                "out of style. Never Gets Old features a clean front-chest "
                "design and a bold full-back graphic inspired by vinyl, "
                "good music, and The Jukebox Lounge NC experience."
            ),
            "colors": [
                {
                    "name": "Military Green",
                    "slug": "military-green",
                    "image": "images/merch/never-gets-old-military-green.png",
                },
                {
                    "name": "Black",
                    "slug": "black",
                    "image": "images/merch/never-gets-old-black.png",
                },
            ],
            "sizes": [
                {"name": "Small", "value": "S", "price": 30.00},
                {"name": "Medium", "value": "M", "price": 30.00},
                {"name": "Large", "value": "L", "price": 35.00},
                {"name": "XL", "value": "XL", "price": 35.00},
                {"name": "2XL", "value": "2XL", "price": 40.00},

                {"name": "3XL", "value": "3XL", "price": 45.00},

                {"name": "4XL", "value": "4XL", "price": 45.00},
            ],
            "starting_price": 30.00,
            "production_time": "7–14 business days",
            "details": [
                "Small front-chest print",
                "Large full-back print",
                "Regular cotton T-shirt",
                "Made to order",
            ],
        },
        {
            "id": "bull-city-made",
            "name": "Bull City Made",
            "description": (
                "Bull City Made celebrates Durham roots with a clean "
                "front-chest design and a bold full-back graphic inspired "
                "by Bull City culture, community, and The Jukebox Lounge NC."
            ),
            "colors": [
                {
                    "name": "Sand",
                    "slug": "sand",
                    "image": "images/merch/bull-city-made-sand.png",
                },
                {
                    "name": "White",
                    "slug": "white",
                    "image": "images/merch/bull-city-made-white.png",
                },
            ],
            "sizes": [
                {"name": "Small", "value": "S", "price": 30.00},
                {"name": "Medium", "value": "M", "price": 30.00},
                {"name": "Large", "value": "L", "price": 35.00},
                {"name": "XL", "value": "XL", "price": 35.00},
                {"name": "2XL", "value": "2XL", "price": 40.00},

                {"name": "3XL", "value": "3XL", "price": 45.00},

                {"name": "4XL", "value": "4XL", "price": 45.00},
            ],
            "starting_price": 30.00,
            "production_time": "7–14 business days",
            "details": [
                "Small front-chest print",
                "Large full-back print",
                "Regular cotton T-shirt",
                "Made to order",
            ],
        },
        {
            "id": "after-dark-jukebox",
            "name": "After Dark Jukebox",
            "description": (
                "After Dark Jukebox brings a bold late-night lounge feel "
                "with a full front graphic and matching full-back print "
                "inspired by music, nightlife, and The Jukebox Lounge NC."
            ),
            "colors": [
                {
                    "name": "Black",
                    "slug": "black",
                    "image": "images/merch/after-dark-jukebox-black.png",
                },
                {
                    "name": "Sand",
                    "slug": "sand",
                    "image": "images/merch/after-dark-jukebox-sand.png",
                },
            ],
            "sizes": [
                {"name": "Small", "value": "S", "price": 35.00},
                {"name": "Medium", "value": "M", "price": 35.00},
                {"name": "Large", "value": "L", "price": 40.00},
                {"name": "XL", "value": "XL", "price": 40.00},
                {"name": "2XL", "value": "2XL", "price": 45.00},

                {"name": "3XL", "value": "3XL", "price": 45.00},

                {"name": "4XL", "value": "4XL", "price": 45.00},
            ],
            "starting_price": 35.00,
            "production_time": "7–14 business days",
            "details": [
                "Full front print",
                "Full back print",
                "Regular cotton T-shirt",
                "Made to order",
            ],
        },
    ]


@app.route("/merch")
def merch():
    return render_template(
        "merch.html",
        merch_items=get_merch_catalog(),
    )


@app.route("/merch/<product_id>")
def merch_product(product_id):
    product = next(
        (
            item
            for item in get_merch_catalog()
            if item["id"] == product_id
        ),
        None,
    )

    if not product:
        return redirect("/merch")

    return render_template(
        "merch_product.html",
        product=product,
    )


# -------------------------
# MERCH CHECKOUT
# -------------------------
@app.route("/merch/checkout", methods=["GET"])
def merch_checkout_page():
    return render_template("merch_checkout.html")


@app.route("/merch/order-complete")
def merch_order_complete():
    order_number = str(
        request.args.get("order_number") or ""
    ).strip()

    order = None
    items = []

    if order_number:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute(
            """
            SELECT *
            FROM merch_orders
            WHERE order_number = ?
            LIMIT 1
            """,
            (order_number,),
        )

        row = cursor.fetchone()

        if row:
            order = dict(row)

            try:
                items = json.loads(order.get("cart_json") or "[]")
            except (TypeError, ValueError):
                items = []

            square_order_id = str(
                order.get("square_order_id") or ""
            ).strip()

            if square_order_id:
                square_order = square_retrieve_order(square_order_id) or {}
                tenders = square_order.get("tenders") or []

                payment_id = ""

                for tender in tenders:
                    candidate = str(
                        tender.get("payment_id") or ""
                    ).strip()

                    if candidate:
                        payment_id = candidate
                        break

                if payment_id:
                    payment = square_retrieve_payment(payment_id) or {}
                    square_payment_status = str(
                        payment.get("status") or ""
                    ).upper()

                    if square_payment_status == "COMPLETED":
                        cursor.execute(
                            """
                            UPDATE merch_orders
                            SET
                                square_payment_id = ?,
                                payment_status = 'Paid',
                                order_status = 'Processing',
                                paid_at = COALESCE(
                                    paid_at,
                                    CURRENT_TIMESTAMP
                                )
                            WHERE order_number = ?
                            """,
                            (payment_id, order_number),
                        )
                        conn.commit()

                        order["square_payment_id"] = payment_id
                        order["payment_status"] = "Paid"
                        order["order_status"] = "Processing"

                        if not order.get("confirmation_email_sent_at"):
                            email_sent = send_merch_order_confirmation_email(
                                order,
                                items,
                            )

                            if email_sent:
                                cursor.execute(
                                    """
                                    UPDATE merch_orders
                                    SET confirmation_email_sent_at =
                                        CURRENT_TIMESTAMP
                                    WHERE order_number = ?
                                      AND confirmation_email_sent_at IS NULL
                                    """,
                                    (order_number,),
                                )
                                conn.commit()
                                order["confirmation_email_sent_at"] = (
                                    datetime.now().isoformat()
                                )

                        if not order.get("owner_notification_sent_at"):
                            owner_email_sent = (
                                send_merch_owner_notification_email(
                                    order,
                                    items,
                                )
                            )

                            if owner_email_sent:
                                cursor.execute(
                                    """
                                    UPDATE merch_orders
                                    SET owner_notification_sent_at =
                                        CURRENT_TIMESTAMP
                                    WHERE order_number = ?
                                      AND owner_notification_sent_at IS NULL
                                    """,
                                    (order_number,),
                                )
                                conn.commit()
                                order["owner_notification_sent_at"] = (
                                    datetime.now().isoformat()
                                )

        conn.close()

    return render_template(
        "merch_order_complete.html",
        order=order,
        items=items,
    )


@app.route("/merch/checkout", methods=["POST"])
def merch_checkout():
    payload = request.get_json(silent=True) or {}

    customer_name = str(payload.get("customer_name") or "").strip()
    customer_email = str(payload.get("customer_email") or "").strip().lower()
    customer_phone = str(payload.get("customer_phone") or "").strip()

    phone_digits = re.sub(r"\D", "", customer_phone)

    if len(phone_digits) == 10:
        square_customer_phone = f"+1{phone_digits}"
    elif len(phone_digits) == 11 and phone_digits.startswith("1"):
        square_customer_phone = f"+{phone_digits}"
    elif customer_phone.startswith("+") and 10 <= len(phone_digits) <= 15:
        square_customer_phone = f"+{phone_digits}"
    else:
        return {
            "success": False,
            "error": "Please enter a valid 10-digit phone number.",
        }, 400

    fulfillment_method = str(
        payload.get("fulfillment_method") or "pickup"
    ).strip().lower()
    cart = payload.get("cart") or []

    if not customer_name or not customer_email or not customer_phone:
        return {
            "success": False,
            "error": "Please complete your name, email, and phone number.",
        }, 400

    if fulfillment_method not in {"pickup", "shipping"}:
        return {
            "success": False,
            "error": "Please select pickup or shipping.",
        }, 400

    if not isinstance(cart, list) or not cart:
        return {
            "success": False,
            "error": "Your shopping cart is empty.",
        }, 400

    merch_catalog = {
        "bull-city-nights": {
            "name": "Bull City Nights",
            "colors": {
                "Black",
            },
            "sizes": {
                "S": 3000,
                "M": 3000,
                "L": 3500,
                "XL": 3500,
                "2XL": 4000,

                "3XL": 4500,

                "4XL": 4500,
            },
        },
        "good-vibes-lounge": {
            "name": "Good Vibes Lounge",
            "colors": {
                "Black",
                "White",
            },
            "sizes": {
                "S": 3000,
                "M": 3000,
                "L": 3500,
                "XL": 3500,
                "2XL": 4000,

                "3XL": 4500,

                "4XL": 4500,
            },
        },
        "bull-city-legacy": {
            "name": "Bull City Legacy",
            "colors": {
                "Sand",
                "White",
            },
            "sizes": {
                "S": 3000,
                "M": 3000,
                "L": 3500,
                "XL": 3500,
                "2XL": 4000,

                "3XL": 4500,

                "4XL": 4500,
            },
        },

        "never-gets-old": {
            "name": "Never Gets Old",
            "colors": {
                "Military Green",
                "Black",
            },
            "sizes": {
                "S": 3000,
                "M": 3000,
                "L": 3500,
                "XL": 3500,
                "2XL": 4000,

                "3XL": 4500,

                "4XL": 4500,
            },
        },

        "bull-city-made": {
            "name": "Bull City Made",
            "colors": {
                "Sand",
                "White",
            },
            "sizes": {
                "S": 3000,
                "M": 3000,
                "L": 3500,
                "XL": 3500,
                "2XL": 4000,

                "3XL": 4500,

                "4XL": 4500,
            },
        },

        "after-dark-jukebox": {
            "name": "After Dark Jukebox",
            "colors": {
                "Black",
                "Sand",
            },
            "sizes": {
                "S": 3500,
                "M": 3500,
                "L": 4000,
                "XL": 4000,
                "2XL": 4500,

                "3XL": 4500,

                "4XL": 4500,
            },
        },

    }

    validated_items = []
    subtotal_cents = 0

    for raw_item in cart:
        if not isinstance(raw_item, dict):
            return {
                "success": False,
                "error": "An item in your cart is invalid.",
            }, 400

        product_id = str(raw_item.get("productId") or "").strip()
        color = str(raw_item.get("color") or "").strip()
        size = str(raw_item.get("size") or "").strip().upper()

        try:
            quantity = int(raw_item.get("quantity") or 1)
        except (TypeError, ValueError):
            quantity = 1

        product = merch_catalog.get(product_id)

        if not product:
            return {
                "success": False,
                "error": "A product in your cart is no longer available.",
            }, 400

        if color not in product["colors"]:
            return {
                "success": False,
                "error": f"{color or 'The selected color'} is unavailable.",
            }, 400

        if size not in product["sizes"]:
            return {
                "success": False,
                "error": f"{size or 'The selected size'} is unavailable.",
            }, 400

        if quantity < 1 or quantity > 10:
            return {
                "success": False,
                "error": "Item quantities must be between 1 and 10.",
            }, 400

        unit_price_cents = product["sizes"][size]
        subtotal_cents += unit_price_cents * quantity

        validated_items.append({
            "product_id": product_id,
            "name": product["name"],
            "color": color,
            "size": size,
            "quantity": quantity,
            "unit_price_cents": unit_price_cents,
        })

    shipping_cents = 895 if fulfillment_method == "shipping" else 0

    shipping_address_1 = str(
        payload.get("shipping_address_1") or ""
    ).strip()
    shipping_address_2 = str(
        payload.get("shipping_address_2") or ""
    ).strip()
    shipping_city = str(payload.get("shipping_city") or "").strip()
    shipping_state = str(
        payload.get("shipping_state") or ""
    ).strip().upper()
    shipping_zip = str(payload.get("shipping_zip") or "").strip()

    if fulfillment_method == "shipping":
        if not all([
            shipping_address_1,
            shipping_city,
            shipping_state,
            shipping_zip,
        ]):
            return {
                "success": False,
                "error": "Please complete the shipping address.",
            }, 400

    if not SQUARE_ACCESS_TOKEN or not SQUARE_LOCATION_ID:
        return {
            "success": False,
            "error": "Square checkout is not configured.",
        }, 503

    order_number = (
        f"JBL-MERCH-{datetime.now().strftime('%Y%m%d')}-"
        f"{secrets.token_hex(3).upper()}"
    )

    cart_json = json.dumps(validated_items, separators=(",", ":"))

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    try:
        cursor.execute(
            """
            INSERT INTO merch_orders (
                order_number,
                customer_name,
                customer_email,
                customer_phone,
                fulfillment_method,
                shipping_address_1,
                shipping_address_2,
                shipping_city,
                shipping_state,
                shipping_zip,
                cart_json,
                subtotal_cents,
                shipping_cents,
                tax_cents,
                total_cents,
                payment_status,
                order_status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 'Pending', 'New')
            """,
            (
                order_number,
                customer_name,
                customer_email,
                customer_phone,
                fulfillment_method,
                shipping_address_1,
                shipping_address_2,
                shipping_city,
                shipping_state,
                shipping_zip,
                cart_json,
                subtotal_cents,
                shipping_cents,
                subtotal_cents + shipping_cents,
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        conn.close()
        traceback.print_exc()
        return {
            "success": False,
            "error": "We could not save your order. Please try again.",
        }, 500

    square_line_items = []

    for item in validated_items:
        square_line_items.append({
            "name": item["name"],
            "variation_name": f'{item["color"]} / {item["size"]}',
            "quantity": str(item["quantity"]),
            "base_price_money": {
                "amount": item["unit_price_cents"],
                "currency": "USD",
            },
            "note": (
                f'Color: {item["color"]}; '
                f'Size: {item["size"]}; '
                f'Order: {order_number}'
            ),
        })

    square_payload = {
        "idempotency_key": secrets.token_hex(16),
        "description": f"Jukebox Lounge merch order {order_number}",
        "order": {
            "location_id": SQUARE_LOCATION_ID,
            "reference_id": order_number,
            "line_items": square_line_items,
            "pricing_options": {
                "auto_apply_taxes": True,
            },
        },
        "checkout_options": {
            "allow_tipping": False,
            "redirect_url": (
                (
                    request.url_root.rstrip("/")
                    if SQUARE_ENV == "sandbox"
                    else BASE_URL
                )
                + "/merch/order-complete"
                + f"?order_number={urllib.parse.quote(order_number)}"
            ),
            "ask_for_shipping_address": (
                fulfillment_method == "shipping"
            ),
        },
        "pre_populated_data": {
            "buyer_email": customer_email,
            "buyer_phone_number": square_customer_phone,
        },
        "payment_note": f"Merch Order {order_number}",
    }

    if fulfillment_method == "shipping":
        square_payload["checkout_options"]["shipping_fee"] = {
            "name": "Flat-Rate Shipping",
            "charge": {
                "amount": shipping_cents,
                "currency": "USD",
            },
        }

        square_payload["pre_populated_data"]["buyer_address"] = {
            "address_line_1": shipping_address_1,
            "address_line_2": shipping_address_2,
            "locality": shipping_city,
            "administrative_district_level_1": shipping_state,
            "postal_code": shipping_zip,
            "country": "US",
        }

    endpoint = (
        f"{square_base_url()}/v2/online-checkout/payment-links"
    )

    try:
        square_response = requests.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
                "Square-Version": "2026-07-15",
                "Content-Type": "application/json",
            },
            json=square_payload,
            timeout=25,
        )
    except requests.RequestException:
        cursor.execute(
            """
            UPDATE merch_orders
            SET payment_status = 'Checkout Error'
            WHERE order_number = ?
            """,
            (order_number,),
        )
        if event["name"] == "The Saturday Spin — The Jukebox Takeover":
            cursor.execute("""
                UPDATE saturday_spin_reservations
                SET status = 'Released',
                    updated_at = CURRENT_TIMESTAMP
                WHERE order_number = ?
                  AND status = 'Held'
            """, (order_number,))

        conn.commit()
        conn.close()
        traceback.print_exc()

        return {
            "success": False,
            "error": "Square could not be reached. Please try again.",
        }, 502

    try:
        square_data = square_response.json()
    except ValueError:
        square_data = {}

    if not square_response.ok:
        cursor.execute(
            """
            UPDATE merch_orders
            SET payment_status = 'Checkout Error'
            WHERE order_number = ?
            """,
            (order_number,),
        )
        if event["name"] == "The Saturday Spin — The Jukebox Takeover":
            cursor.execute("""
                UPDATE saturday_spin_reservations
                SET status = 'Released',
                    updated_at = CURRENT_TIMESTAMP
                WHERE order_number = ?
                  AND status = 'Held'
            """, (order_number,))

        conn.commit()
        conn.close()

        print(
            "[merch-square-error]",
            square_response.status_code,
            square_data,
        )

        errors = square_data.get("errors") or []
        error_message = (
            errors[0].get("detail")
            if errors and isinstance(errors[0], dict)
            else "Square could not create the payment page."
        )

        return {
            "success": False,
            "error": error_message,
        }, 502

    payment_link = square_data.get("payment_link") or {}
    checkout_url = (
        payment_link.get("long_url")
        or payment_link.get("url")
        or ""
    )
    square_order_id = str(payment_link.get("order_id") or "")
    square_payment_link_id = str(payment_link.get("id") or "")

    related_orders = (
        (square_data.get("related_resources") or {}).get("orders")
        or []
    )
    square_order = related_orders[0] if related_orders else {}

    tax_cents = int(
        ((square_order.get("total_tax_money") or {}).get("amount"))
        or 0
    )
    total_cents = int(
        ((square_order.get("total_money") or {}).get("amount"))
        or subtotal_cents + shipping_cents + tax_cents
    )

    cursor.execute(
        """
        UPDATE merch_orders
        SET
            square_order_id = ?,
            square_payment_link_id = ?,
            square_payment_url = ?,
            tax_cents = ?,
            total_cents = ?,
            payment_status = 'Awaiting Payment'
        WHERE order_number = ?
        """,
        (
            square_order_id,
            square_payment_link_id,
            checkout_url,
            tax_cents,
            total_cents,
            order_number,
        ),
    )
    conn.commit()
    conn.close()

    if not checkout_url:
        return {
            "success": False,
            "error": "Square did not return a checkout URL.",
        }, 502

    return {
        "success": True,
        "checkout_url": checkout_url,
        "order_number": order_number,
    }


# -------------------------
# JOIN MEMBERSHIP
# -------------------------
@app.route("/join-membership", methods=["POST"])
def join_membership():
    try:
        name = request.form.get("name")
        email = request.form.get("email")
        create_lead_record("Membership Signup", name, email, "Waiting for payment", "Active")
        send_membership_welcome_email(name, email)
    except Exception as exc:
        print("[join-membership] submit failed:", exc)
        traceback.print_exc()

    return redirect("https://square.link/u/fgiSNspy")




def claim_mixed_ticket_email(cursor, payment_id, ticket_id):
    import uuid

    token = uuid.uuid4().hex

    cursor.execute("""
        INSERT OR IGNORE INTO mixed_ticket_email_claims
            (ticket_id, payment_id, status)
        VALUES (?, ?, 'pending')
    """, (ticket_id, payment_id))

    cursor.execute("""
        UPDATE mixed_ticket_email_claims
        SET status = 'sending',
            claim_token = ?,
            attempt_count = attempt_count + 1,
            claimed_at = CURRENT_TIMESTAMP,
            updated_at = CURRENT_TIMESTAMP,
            last_error = NULL
        WHERE ticket_id = ?
          AND payment_id = ?
          AND status IN ('pending', 'failed')
          AND EXISTS (
              SELECT 1 FROM event_tickets
              WHERE ticket_id = ?
                AND COALESCE(ticket_email_sent_at, '') = ''
          )
    """, (token, ticket_id, payment_id, ticket_id))

    return token if cursor.rowcount == 1 else None



def finish_mixed_ticket_email(cursor, ticket_id, token,
                              status, error=None):
    if status not in ("sent", "failed", "needs_review"):
        raise ValueError("Invalid email delivery status")

    cursor.execute("""
        UPDATE mixed_ticket_email_claims
        SET status = ?,
            claim_token = NULL,
            last_error = ?,
            sent_at = CASE
                WHEN ? = 'sent' THEN CURRENT_TIMESTAMP
                ELSE sent_at
            END,
            updated_at = CURRENT_TIMESTAMP
        WHERE ticket_id = ?
          AND claim_token = ?
          AND status = 'sending'
    """, (status, error, status, ticket_id, token))

    if cursor.rowcount != 1:
        return False

    if status == "sent":
        cursor.execute("""
            UPDATE event_tickets
            SET ticket_email_sent_at = COALESCE(
                NULLIF(ticket_email_sent_at, ''),
                CURRENT_TIMESTAMP
            )
            WHERE ticket_id = ?
        """, (ticket_id,))

        if cursor.rowcount != 1:
            raise RuntimeError("Ticket missing during email finalization")

    return True


def send_website_ticket_email(cursor, payment_id, customer_email,
                              event_title, event_date=None):
    conn = cursor.connection
    claims = []

    try:
        conn.execute("BEGIN IMMEDIATE")

        cursor.execute("""
            SELECT ticket_id, ticket_email_sent_at,
                   COALESCE(refunded_amount_cents, 0),
                   LOWER(COALESCE(refund_status, 'Not Refunded')),
                   LOWER(COALESCE(status, ''))
            FROM event_tickets
            WHERE payment_id = ?
               OR substr(payment_id, 1, length(?) + 1) = ? || ':'
        """, (payment_id, payment_id, payment_id))

        rows = cursor.fetchall()

        if not rows or any(
            row[2] != 0
            or row[3] != "not refunded"
            or row[4] not in ("not_checked_in", "checked_in")
            for row in rows
        ):
            conn.rollback()
            return False

        for ticket_id, sent_at, _, _, _ in rows:
            if sent_at:
                continue

            token = claim_mixed_ticket_email(
                cursor, payment_id, ticket_id
            )

            if not token:
                conn.rollback()
                return False

            claims.append((ticket_id, token))

        conn.commit()

    except Exception:
        conn.rollback()
        raise

    if not claims:
        return True

    try:
        delivered = send_tickets_email_bundle(
            cursor, payment_id, customer_email,
            event_title, event_date
        )
    except Exception:
        delivered = False
        traceback.print_exc()

    try:
        if not delivered:
            conn.rollback()

        for ticket_id, token in claims:
            if not finish_mixed_ticket_email(
                cursor, ticket_id, token,
                "sent" if delivered else "needs_review",
                None if delivered else "Email delivery not confirmed"
            ):
                raise RuntimeError("Website email claim finalization failed")

        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return delivered


def send_mixed_payment_tickets(cursor, payment_id):
    payment_id = (payment_id or "").strip()

    if not payment_id:
        return False

    cursor.execute("""
        SELECT 1 FROM square_payment_log
        WHERE payment_id = ? AND category = 'mixed'
    """, (payment_id,))

    if not cursor.fetchone():
        return False

    cursor.execute("""
        SELECT ticket_id, email, event_name
        FROM event_tickets
        WHERE (
            payment_id = ?
            OR substr(payment_id, 1, length(?) + 1) = ? || ':'
        )
        AND COALESCE(ticket_email_sent_at, '') = ''
        AND LOWER(COALESCE(status, '')) = 'not_checked_in'
        AND COALESCE(checked_in, 0) = 0
        AND COALESCE(refunded_amount_cents, 0) = 0
        AND LOWER(COALESCE(refund_status, 'Not Refunded')) = 'not refunded'
    """, (payment_id, payment_id, payment_id))

    rows = cursor.fetchall()
    today = datetime.now(ZoneInfo("America/New_York")).date()
    all_sent = True

    for ticket_id, email, event_name in rows:
        recipient = (email or "").strip().lower()
        event_name = (event_name or "").strip()

        if (
            not recipient
            or "@" not in recipient
            or recipient.endswith("@example.com")
            or not event_name
            or event_name.lower() in RECURRING_DASHBOARD_EVENTS
        ):
            all_sent = False
            continue

        cursor.execute("""
            SELECT event_date FROM events
            WHERE LOWER(TRIM(name)) = LOWER(TRIM(?))
        """, (event_name,))

        event_rows = cursor.fetchall()

        if len(event_rows) != 1:
            all_sent = False
            continue

        event_day = parse_event_date_value(event_rows[0][0])

        if not event_day or event_day < today:
            all_sent = False
            continue

        # Reserve delivery in a short database transaction.
        conn = cursor.connection
        conn.execute("BEGIN IMMEDIATE")

        try:
            cursor.execute("""
                SELECT 1 FROM square_unmapped_payments
                WHERE payment_id = ?
                  AND substr(line_uid, 1, 7) = 'refund:'
                  AND LOWER(COALESCE(status, '')) = 'unmapped'
                  AND UPPER(COALESCE(variation_name, ''))
                      NOT IN ('FAILED', 'REJECTED')
            """, (payment_id,))

            if cursor.fetchone():
                conn.rollback()
                all_sent = False
                continue

            token = claim_mixed_ticket_email(
                cursor, payment_id, ticket_id
            )

            if not token:
                conn.rollback()
                all_sent = False
                continue

            cursor.execute("""
                SELECT name, email, ticket_type, ticket_id,
                       checkin_url, qr_url
                FROM event_tickets
                WHERE ticket_id = ?
                  AND LOWER(COALESCE(status, '')) = 'not_checked_in'
                  AND COALESCE(checked_in, 0) = 0
                  AND COALESCE(refunded_amount_cents, 0) = 0
                  AND LOWER(COALESCE(refund_status, 'Not Refunded'))
                      = 'not refunded'
            """, (ticket_id,))

            ticket = cursor.fetchone()

            if not ticket:
                conn.rollback()
                all_sent = False
                continue

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        # Contact Gmail only after releasing the write lock.
        name, address, ticket_type, tid, checkin_url, qr_url = ticket

        body = (
            f"Hi {name},\n\n"
            f"Your Jukebox ticket is confirmed.\n\n"
            f"Ticket ID: {tid}\n"
            f"Ticket Type: {ticket_type}\n"
            f"Check-In Link: {checkin_url}\n"
            f"QR Code: {qr_url}\n\n"
            "Please keep this email for entry."
        )

        try:
            delivered = send_email(
                "Your Jukebox Ticket", body, address
            )
        except Exception:
            delivered = False

        # Record the outcome in a separate transaction.
        try:
            conn.execute("BEGIN IMMEDIATE")

            finalized = finish_mixed_ticket_email(
                cursor,
                ticket_id,
                token,
                "sent" if delivered else "needs_review",
                None if delivered else "SMTP delivery not confirmed"
            )

            if not finalized:
                raise RuntimeError("Email claim could not be finalized")

            conn.commit()

        except Exception:
            conn.rollback()
            raise

        if not delivered:
            all_sent = False

    return all_sent


def square_payment_requires_mixed_refund_review(cursor, payment_id):
    cursor.execute("""
        SELECT 1 FROM square_payment_log
        WHERE payment_id = ? AND category = 'mixed'
    """, (payment_id,))

    if cursor.fetchone():
        return True

    cursor.execute("""
        SELECT 1 FROM square_unmapped_payments
        WHERE payment_id = ?
          AND reason LIKE 'Mixed payment:%'
          AND LOWER(COALESCE(status, '')) = 'unmapped'
    """, (payment_id,))

    return cursor.fetchone() is not None


def sync_square_refund_webhook(cursor, refund, event_type="refund.updated"):
    """
    Sync one Square refund webhook into Jukebox ticket/refund records.

    Safe behavior:
    - Completed refunds are matched to tickets only when the refunded amount
      maps to exactly one combination of unrefunded tickets.
    - Ambiguous partial refunds are logged as NEEDS_REVIEW instead of guessing.
    - Pending refunds are logged but do not lock individual tickets yet.
    - Duplicate webhook deliveries update the existing refund log.
    """

    from itertools import combinations

    refund = refund or {}

    square_refund_id = str(refund.get("id") or "").strip()
    square_payment_id = str(refund.get("payment_id") or "").strip()
    square_status = str(refund.get("status") or "PENDING").strip().upper()
    reason = str(
        refund.get("reason")
        or "Refund processed directly in Square"
    ).strip()

    amount_cents = int(
        ((refund.get("amount_money") or {}).get("amount"))
        or 0
    )

    if not square_refund_id or not square_payment_id or amount_cents <= 0:
        return {
            "ok": False,
            "status": "IGNORED",
            "message": "Refund webhook was missing required refund data.",
        }

    if square_payment_requires_mixed_refund_review(
        cursor, square_payment_id
    ):
        refund_uid = "refund:" + square_refund_id

        review_reason = (
            f"Mixed payment: Refund {square_status} — "
            "requires manual reconciliation"
        )

        cursor.execute("""
            INSERT INTO square_unmapped_payments (
                payment_id,
                line_uid,
                amount_cents,
                reason,
                item_name,
                variation_name
            )
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(payment_id, line_uid) DO UPDATE SET
                amount_cents = excluded.amount_cents,
                reason = excluded.reason,
                variation_name = excluded.variation_name
            WHERE LOWER(COALESCE(
                square_unmapped_payments.status, ''
            )) = 'unmapped'
            AND (
                square_unmapped_payments.variation_name
                    NOT IN ('COMPLETED', 'FAILED', 'REJECTED')
                OR square_unmapped_payments.variation_name IS NULL
                OR square_unmapped_payments.variation_name
                    = excluded.variation_name
            )
        """, (
            square_payment_id,
            refund_uid,
            amount_cents,
            review_reason,
            "Square Mixed-Payment Refund",
            square_status,
        ))

        return {
            "ok": False,
            "status": "NEEDS_REVIEW",
            "message": "Mixed-payment refund requires manual reconciliation.",
        }

    cursor.execute(
        """
        SELECT
            id,
            name,
            email,
            ticket_type,
            amount_cents,
            ticket_id,
            payment_id,
            event_name,
            checked_in,
            status,
            COALESCE(refund_status, 'Not Refunded') AS refund_status,
            square_refund_id
        FROM event_tickets
        WHERE payment_id = ?
           OR payment_id LIKE ?
        ORDER BY id
        """,
        (
            square_payment_id,
            f"{square_payment_id}:%",
        ),
    )

    tickets = [dict(row) for row in cursor.fetchall()]

    if not tickets:
        return {
            "ok": False,
            "status": "UNMATCHED",
            "message": "No Jukebox tickets matched this Square payment.",
        }

    # If this refund was already matched earlier, preserve those ticket links.
    cursor.execute(
        """
        SELECT ticket_ids_json
        FROM ticket_refunds
        WHERE square_refund_id = ?
        LIMIT 1
        """,
        (square_refund_id,),
    )

    existing_refund_row = cursor.fetchone()
    existing_public_ids = []

    if existing_refund_row:
        try:
            existing_public_ids = json.loads(
                existing_refund_row[0] or "[]"
            )
        except (TypeError, ValueError, json.JSONDecodeError):
            existing_public_ids = []

    selected_tickets = []

    if existing_public_ids:
        existing_set = {
            str(value or "").strip()
            for value in existing_public_ids
            if str(value or "").strip()
        }

        selected_tickets = [
            ticket
            for ticket in tickets
            if str(ticket.get("ticket_id") or "").strip()
            in existing_set
        ]

    if not selected_tickets and square_status == "COMPLETED":
        refundable_tickets = []

        for ticket in tickets:
            refund_status = str(
                ticket.get("refund_status") or "Not Refunded"
            ).strip().lower()

            linked_refund_id = str(
                ticket.get("square_refund_id") or ""
            ).strip()

            # Allow tickets already linked to this same Square refund,
            # but exclude tickets finalized by another refund.
            if (
                refund_status in {
                    "refunded",
                    "partially refunded",
                }
                and linked_refund_id != square_refund_id
            ):
                continue

            refundable_tickets.append(ticket)

        matching_combinations = []

        # Search for ticket combinations whose values equal the refund.
        # Stop once we know the match is ambiguous.
        for size in range(1, len(refundable_tickets) + 1):
            for combo in combinations(refundable_tickets, size):
                combo_total = sum(
                    max(0, int(ticket.get("amount_cents") or 0))
                    for ticket in combo
                )

                if combo_total == amount_cents:
                    matching_combinations.append(list(combo))

                    if len(matching_combinations) > 1:
                        break

            if len(matching_combinations) > 1:
                break

        if len(matching_combinations) == 1:
            selected_tickets = matching_combinations[0]

    if square_status == "COMPLETED":
        if not selected_tickets:
            log_status = "NEEDS_REVIEW"
        else:
            log_status = "COMPLETED"
    elif square_status == "PENDING":
        log_status = "PENDING"
    elif square_status in {"FAILED", "REJECTED"}:
        log_status = square_status
    else:
        log_status = square_status or "PENDING"

    selected_public_ids = [
        str(ticket.get("ticket_id") or "").strip()
        for ticket in selected_tickets
        if str(ticket.get("ticket_id") or "").strip()
    ]

    if selected_tickets and square_status == "COMPLETED":
        selected_database_ids = [
            int(ticket["id"])
            for ticket in selected_tickets
        ]

        placeholders = ",".join(
            ["?"] * len(selected_database_ids)
        )

        cursor.execute(
            f"""
            UPDATE event_tickets
            SET
                refund_status = 'Refunded',
                refunded_amount_cents = MAX(COALESCE(amount_cents, 0), 0),
                refund_reason = ?,
                square_refund_id = ?,
                refund_requested_at = COALESCE(
                    refund_requested_at,
                    CURRENT_TIMESTAMP
                ),
                refunded_at = CURRENT_TIMESTAMP
            WHERE id IN ({placeholders})
            """,
            (
                reason,
                square_refund_id,
                *selected_database_ids,
            ),
        )

    event_name = str(
        tickets[0].get("event_name") or ""
    ).strip()

    customer_name = str(
        tickets[0].get("name") or ""
    ).strip()

    customer_email = str(
        tickets[0].get("email") or ""
    ).strip().lower()

    webhook_key = f"square-webhook-refund-{square_refund_id}"

    cursor.execute(
        """
        SELECT id
        FROM ticket_refunds
        WHERE square_refund_id = ?
        LIMIT 1
        """,
        (square_refund_id,),
    )

    existing_log = cursor.fetchone()

    completed_at = (
        datetime.now().isoformat(timespec="seconds")
        if log_status == "COMPLETED"
        else None
    )

    if existing_log:
        cursor.execute(
            """
            UPDATE ticket_refunds
            SET
                amount_cents = ?,
                reason = ?,
                status = ?,
                ticket_ids_json = ?,
                updated_at = CURRENT_TIMESTAMP,
                completed_at = ?
            WHERE square_refund_id = ?
            """,
            (
                amount_cents,
                reason,
                log_status,
                json.dumps(selected_public_ids),
                completed_at,
                square_refund_id,
            ),
        )
    else:
        cursor.execute(
            """
            INSERT INTO ticket_refunds (
                square_refund_id,
                idempotency_key,
                square_payment_id,
                event_name,
                customer_name,
                customer_email,
                amount_cents,
                reason,
                status,
                ticket_ids_json,
                requested_by,
                created_at,
                updated_at,
                completed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?)
            """,
            (
                square_refund_id,
                webhook_key,
                square_payment_id,
                event_name,
                customer_name,
                customer_email,
                amount_cents,
                reason,
                log_status,
                json.dumps(selected_public_ids),
                "Square Webhook",
                completed_at,
            ),
        )

    if log_status == "NEEDS_REVIEW":
        return {
            "ok": True,
            "status": "NEEDS_REVIEW",
            "refund_id": square_refund_id,
            "payment_id": square_payment_id,
            "amount_cents": amount_cents,
            "ticket_ids": [],
            "message": (
                "Square refund was recorded but could not be matched "
                "to one unique ticket combination."
            ),
        }

    return {
        "ok": True,
        "status": log_status,
        "refund_id": square_refund_id,
        "payment_id": square_payment_id,
        "amount_cents": amount_cents,
        "ticket_ids": selected_public_ids,
        "message": (
            "Square refund synchronized successfully."
            if log_status == "COMPLETED"
            else f"Square refund status recorded: {log_status}."
        ),
    }


# -------------------------
# WEBHOOK
# -------------------------
@app.route("/webhook/square", methods=["POST"], strict_slashes=False)
@app.route("/square-webhook", methods=["POST"], strict_slashes=False)
def square_webhook():
    print("[square-webhook] received", flush=True)

    raw_body = request.get_data(as_text=True)
    print("[headers]:", dict(request.headers))
    print("[body]:", raw_body)

    data = request.get_json(silent=True) or {}
    event_id = (data.get("event_id") or data.get("id") or "").strip()
    event_type = (data.get("type") or "").strip()

    print("EVENT TYPE:", event_type)

    if not verify_square_signature(request):
        print("[square-webhook] Rejected invalid or missing signature")
        return "invalid signature", 403

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    if event_type in ("refund.created", "refund.updated"):
        refund = (
            data.get("data", {})
            .get("object", {})
            .get("refund", {})
            or {}
        )

        refund_id = str(
            refund.get("id") or ""
        ).strip()

        refund_payment_id = str(
            refund.get("payment_id") or ""
        ).strip()

        refund_status = str(
            refund.get("status") or ""
        ).strip().upper()

        cursor.execute(
            """
            INSERT INTO webhook_logs (
                source,
                event_id,
                event_type,
                note
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                "square",
                event_id,
                event_type,
                (
                    f"refund_id={refund_id} "
                    f"payment_id={refund_payment_id} "
                    f"status={refund_status}"
                ),
            ),
        )

        try:
            result = sync_square_refund_webhook(
                cursor,
                refund,
                event_type=event_type,
            )

            conn.commit()

            print(
                "[square-refund-webhook]",
                result,
            )

            conn.close()
            return "ok", 200

        except Exception as exc:
            conn.rollback()
            conn.close()

            print(
                "❌ SQUARE REFUND WEBHOOK FAILED:",
                exc,
            )
            traceback.print_exc()

            return "refund sync failed", 500

    # Square membership subscription lifecycle events.
    # Handle these before payment parsing because subscription/invoice
    # webhook payloads are not payment-shaped events.
    if event_type in (
        "subscription.created",
        "subscription.updated",
        "invoice.scheduled_charge_failed",
        "invoice.payment_made",
    ):
        event_object = (
            data.get("data", {})
            .get("object", {})
            or {}
        )

        subscription = event_object.get("subscription", {}) or {}
        invoice = event_object.get("invoice", {}) or {}

        subscription_id = str(
            subscription.get("id")
            or invoice.get("subscription_id")
            or ""
        ).strip()

        # Only subscription-generated invoices should affect membership.
        if event_type in (
            "invoice.scheduled_charge_failed",
            "invoice.payment_made",
        ) and not subscription_id:
            result_note = (
                "membership_invoice_ignored "
                "reason=no_subscription_id"
            )

        else:
            # Invoice events identify the related subscription. Retrieve it
            # so customer/status information comes directly from Square.
            if not subscription and subscription_id:
                subscription = square_retrieve_subscription(subscription_id)

            result = apply_square_membership_lifecycle(
                cursor,
                event_type,
                subscription=subscription,
                invoice=invoice,
            )

            if result["matched"]:
                result_note = (
                    f"membership_id={result['membership_id']} "
                    f"subscription_id={result['subscription_id']} "
                    f"square_status={result['square_status']} "
                    f"local_status={result['local_status'] or 'unchanged'}"
                )
            else:
                result_note = (
                    "membership_not_matched "
                    f"subscription_id={result['subscription_id']} "
                    f"customer_id={result['customer_id']} "
                    f"email={result['customer_email']}"
                )

        cursor.execute(
            """
            INSERT INTO webhook_logs (
                source,
                event_id,
                event_type,
                note
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                "square",
                event_id,
                event_type,
                result_note,
            ),
        )

        conn.commit()
        conn.close()

        print("[square-membership-webhook]", result_note)
        return "ok", 200

    payment, payment_id, amount_cents, note_blob, email, status = parse_square_payment(data)
    is_duplicate_payment = already_logged_payment(cursor, payment_id) if payment_id else False
    square_name = extract_square_name(payment)
    mapped_ticket_type = SQUARE_TO_DB_MAP.get(square_name, square_name)
    debug_quantity = extract_quantity_from_payment(payment)
    debug_ticket_type = parse_ticket_from_note(payment.get("note")) or map_ticket_from_amount(amount_cents)

    print("DEBUG STATUS:", status)
    print("DEBUG PAYMENT ID:", payment_id)
    print("DEBUG AMOUNT:", amount_cents)
    print("DEBUG EMAIL:", email)
    print("DEBUG DUPLICATE PAYMENT:", is_duplicate_payment)
    print("DEBUG SQUARE ITEM NAME:", square_name)
    print("DEBUG MAPPED TICKET TYPE:", mapped_ticket_type)
    print("PAYMENT RECEIVED:", payment_id)
    print("EMAIL:", email)
    print("TICKET TYPE:", debug_ticket_type)
    print("QUANTITY:", debug_quantity)

    cursor.execute(
        """
        INSERT INTO webhook_logs (source, event_id, event_type, note)
        VALUES (?, ?, ?, ?)
        """,
        ("square", event_id, event_type, f"status={status} payment_id={payment_id}"),
    )

    # Website checkout orders must use their saved ticket selections and
    # event date, rather than the legacy Square line-item ticket mapper.
    if (
        payment_id
        and status == "COMPLETED"
        and event_type in ("payment.updated", "payment.created")
    ):
        square_order_id = str(payment.get("order_id") or "").strip()
        if square_order_id:
            cursor.execute(
                """
                SELECT *
                FROM ticket_orders
                WHERE square_order_id = ?
                LIMIT 1
                """,
                (square_order_id,),
            )
            website_row = cursor.fetchone()
            if website_row:
                website_order = dict(website_row)
                order_number = website_order["order_number"]
                reservation_tables = {
                    "Battle of the DJs Part 4": "part4_ticket_reservations",
                    "The Saturday Spin — The Jukebox Takeover": "saturday_spin_reservations",
                    "The Friday Reset": "friday_reset_reservations",
                    "Quiet Storm Live — Neo Soul Meets R&B": "quiet_storm_room_reservations",
                    "Durham’s Hip Hop Legends: Butta Team Reunion": "butta_team_reservations",
                }
                try:
                    # Release the webhook log transaction before
                    # contacting Square or waiting for verification.
                    conn.commit()

                    payment = square_retrieve_payment(payment_id) or {}

                    if payment.get("id") != payment_id:
                        raise ValueError("Current Square payment unavailable")

                    verified_order = retrieve_verified_website_order(
                        website_order, payment
                    )

                    cursor.execute("BEGIN IMMEDIATE")
                    cursor.execute(
                        "SELECT * FROM ticket_orders WHERE order_number = ?",
                        (order_number,),
                    )
                    current_order = cursor.fetchone()

                    if current_order is None:
                        raise ValueError("Website ticket order not found")

                    website_order = dict(current_order)

                    created_ids = create_tickets_from_ticket_order(
                        cursor, website_order, payment,
                        square_order=verified_order
                    )
                    cursor.execute(
                        """
                        UPDATE ticket_orders
                        SET square_payment_id = ?,
                            payment_status = 'Paid',
                            order_status = 'Confirmed',
                            paid_at = COALESCE(paid_at, CURRENT_TIMESTAMP),
                            tickets_created_at = COALESCE(
                                tickets_created_at, CURRENT_TIMESTAMP
                            )
                        WHERE order_number = ?
                        """,
                        (payment_id, order_number),
                    )
                    reservation_table = reservation_tables.get(
                        website_order["event_name"]
                    )
                    if reservation_table:
                        cursor.execute(
                            f"""
                            UPDATE {reservation_table}
                            SET status = 'Paid',
                                updated_at = CURRENT_TIMESTAMP
                            WHERE order_number = ?
                              AND status = 'Held'
                            """,
                            (order_number,),
                        )
                    conn.commit()
                except Exception:
                    conn.rollback()
                    conn.close()
                    traceback.print_exc()
                    return "website ticket fulfillment failed", 500

                if not website_order.get("confirmation_email_sent_at"):
                    try:
                        email_sent = send_website_ticket_email(
                            cursor,
                            payment_id,
                            website_order["customer_email"],
                            website_order["event_name"],
                            website_order.get("event_date"),
                        )
                        if email_sent:
                            cursor.execute(
                                """
                                UPDATE ticket_orders
                                SET confirmation_email_sent_at =
                                    COALESCE(
                                        confirmation_email_sent_at,
                                        CURRENT_TIMESTAMP
                                    )
                                WHERE order_number = ?
                                """,
                                (order_number,),
                            )
                            conn.commit()
                    except Exception:
                        traceback.print_exc()

                conn.close()
                print(
                    "[square-webhook] Website order fulfilled:",
                    order_number,
                    "new tickets:",
                    len(created_ids),
                )
                return "ok", 200

    # Mixed Square payments must not enter legacy ticket processing.
    if (
        payment_id
        and status == "COMPLETED"
        and event_type in ("payment.updated", "payment.created")
    ):
        try:
            if is_duplicate_payment:
                cursor.execute("""
                    SELECT category FROM square_payment_log
                    WHERE payment_id = ?
                """, (payment_id,))
                existing = cursor.fetchone()

                mixed_result = (
                    {"status": "duplicate"}
                    if existing and existing[0] == "mixed"
                    else None
                )
            else:
                mixed_result = process_mixed_square_payment(
                    cursor, payment, amount_cents, email
                )

            if mixed_result is not None:
                conn.commit()

                if mixed_result["status"] in ("processed", "duplicate"):
                    try:
                        email_sent = send_mixed_payment_tickets(
                            cursor, payment_id
                        )
                        conn.commit()

                        if not email_sent:
                            square_log(
                                f"Mixed payment {payment_id}: "
                                "Ticket email pending or requires review"
                            )
                    except Exception:
                        conn.rollback()
                        traceback.print_exc()

                conn.close()
                square_log(
                    f"Mixed webhook payment {payment_id}: "
                    f"{mixed_result['status']}"
                )
                return "ok", 200

        except Exception:
            conn.rollback()
            conn.close()
            traceback.print_exc()
            return "mixed payment processing failed", 500

    ticket_ids = []
    print("REACHED TICKET LOGIC")
    print("STATUS:", status)
    print("EVENT:", event_type)

    if not payment_id:
        print("Missing payment_id; skipping ticket create.")
    elif status == "COMPLETED" and event_type in ("payment.updated", "payment.created"):
        print("CREATING TICKET")
        try:
            ticket_ids = create_ticket_from_square_payment(cursor, payment, amount_cents, email) or []
        except Exception as exc:
            print("❌ TICKET INSERT FAILED:", exc)
            ticket_ids = []
        print("TICKET IDS:", ticket_ids)
        print("TICKETS CREATED:", len(ticket_ids))
        if ticket_ids:
            print("SENDING EMAIL")
            send_tickets_email_bundle(cursor, payment_id, email, event_name_from_payment(payment))
    else:
        print("Ticket condition not met.")

    ticket_hit = apply_ticket_sale_from_square(cursor, payment)
    membership_hit = False

    if (
        payment_id
        and not is_duplicate_payment
        and not ticket_ids
        and not ticket_hit
        and status == "COMPLETED"
        and event_type in ("payment.updated", "payment.created")
    ):
        membership_hit = apply_membership_from_square(
            cursor, payment, amount_cents, note_blob, email
        )

    if payment_id and not is_duplicate_payment and (ticket_hit or membership_hit or ticket_ids):
        log_square_payment(
            cursor, payment_id,
            "membership" if membership_hit else "ticket",
            amount_cents, square_tip_cents(payment)
        )
        conn.commit()
        conn.close()
        return "ok", 200

    if payment_id and is_duplicate_payment:
        conn.commit()
        conn.close()
        return "duplicate", 200

    conn.commit()
    conn.close()
    print("=== WEBHOOK END ===")
    return "ignored", 200
@app.route("/dj-signup", methods=["GET", "POST"])
def dj_signup():

    if request.method == "POST":
        try:
            name = request.form.get("name")
            brand = request.form.get("brand")
            email = request.form.get("email")
            phone = request.form.get("phone")
            performer_type = request.form.get("type")
            genre = request.form.get("genre")
            links = request.form.get("links")
            rate = request.form.get("rate")
            comments = request.form.get("comments")

            details = f"""
            Brand: {brand}
            Phone: {phone}
            Type: {performer_type}
            Genre: {genre}
            Links: {links}
            Rate: {rate}
            Comments: {comments}
            """

            create_lead_record("DJ Application", name, email, details, "New")
        except Exception as exc:
            print("[dj-signup] submit failed:", exc)
            traceback.print_exc()

        return render_template(
            "form_thank_you.html",
            page_title="DJ Application Received",
            kicker="Application Received",
            heading="Your Sound Is in the Mix",
            message=(
                "Your DJ or band application has been submitted successfully. "
                "Our team will review your information, links, and performance details."
            ),
            feature_heading="What Happens Next",
            feature_message=(
                "If your sound is a good fit for an upcoming Jukebox Lounge NC event, "
                "our team will reach out using the contact information you provided."
            ),
            primary_url="/dj-signup",
            primary_text="Back to DJ Application",
            secondary_url="/events",
            secondary_text="Explore Events",
        )

    return render_template("dj_signup.html")


@app.route("/vendor-signup", methods=["GET", "POST"])
def vendor_signup():
    if request.method == "POST":
        if is_public_form_spam(required_fields=["name", "email"]):
            return blocked_form_redirect("/vendor-signup")

        try:
            name = request.form.get("name")
            business = request.form.get("business")
            email = request.form.get("email")
            phone = request.form.get("phone")
            vendor_type = request.form.get("vendor_type")
            products = request.form.get("products")
            links = request.form.get("links")
            setup = request.form.get("setup")
            comments = request.form.get("comments")

            details = f"""
            Business: {business}
            Phone: {phone}
            Vendor Type: {vendor_type}
            Products/Services: {products}
            Links: {links}
            Setup Needs: {setup}
            Comments: {comments}
            """
            create_lead_record("Vendor Application", name, email, details, "New")
        except Exception as exc:
            print("[vendor-signup] submit failed:", exc)
            traceback.print_exc()

        return render_template(
            "form_thank_you.html",
            page_title="Vendor Application Received",
            kicker="Application Received",
            heading="Your Brand Is on Our Radar",
            message=(
                "Your vendor application has been submitted successfully. "
                "Our team will review your business, products, services, and setup needs."
            ),
            feature_heading="What Happens Next",
            feature_message=(
                "If your business is a good fit for an upcoming Jukebox Lounge NC event, "
                "our team will contact you using the information you provided."
            ),
            primary_url="/vendor-signup",
            primary_text="Back to Vendor Application",
            secondary_url="/events",
            secondary_text="Explore Events",
        )

    return render_template("vendor_signup.html")

@app.route("/partnership-inquiry", methods=["GET", "POST"])
def partnership_inquiry():
    if request.method == "POST":
        if is_public_form_spam(
            required_fields=["name", "business", "email", "phone", "partnership_level", "goals"]
        ):
            return blocked_form_redirect("/partnership-inquiry")

        try:
            name = (request.form.get("name") or "").strip()
            business = (request.form.get("business") or "").strip()
            email = (request.form.get("email") or "").strip()
            phone = (request.form.get("phone") or "").strip()
            organization_type = (request.form.get("organization_type") or "").strip()
            partnership_level = (request.form.get("partnership_level") or "").strip()
            links = (request.form.get("links") or "").strip()
            goals = (request.form.get("goals") or "").strip()
            comments = (request.form.get("comments") or "").strip()

            details = f"""
Partnership Inquiry

Business / Organization: {business}
Phone: {phone}
Organization Type: {organization_type}
Partnership Interest: {partnership_level}
Website / Social Media: {links}

Partnership Goals:
{goals}

Additional Information:
{comments}
"""

            create_lead_record(
                "Contact Message",
                name,
                email,
                details,
                "New",
            )

        except Exception as exc:
            print("[partnership-inquiry] submit failed:", exc)
            traceback.print_exc()

        return render_template("partnership_thank_you.html")

    return render_template("partnership.html")


@app.route("/vip", methods=["POST"])
def vip_signup():
    name = request.form.get("name")
    email = request.form.get("email")
    phone = request.form.get("phone")

    details = f"""
    Phone: {phone}
    """

    try:
        create_lead_record("VIP Signup", name, email, details, "Active")
    except Exception as exc:
        print("[vip-signup] submit failed:", exc)
        traceback.print_exc()

    welcome_plain = (
        f"Hi {name or 'VIP Member'},\n\n"
        "Welcome to The Jukebox Lounge VIP Email List.\n"
        "You now have access to exclusive drops, early announcements, and curated experiences.\n\n"
        "Stay tuned — we have something special lined up.\n\n"
        "See you soon,\n"
        "The Jukebox Lounge NC"
    )

    welcome_html = f"""
    <html>
      <body style="margin:0;padding:0;background:#070707;font-family:Arial,sans-serif;color:#fff;">
        <div style="max-width:620px;margin:24px auto;background:#111;border:1px solid rgba(212,175,55,0.4);border-radius:14px;overflow:hidden;">
          <div style="padding:22px 24px;background:linear-gradient(135deg,#1a1a1a,#0a0a0a);border-bottom:1px solid rgba(212,175,55,0.25);text-align:center;">
            <img src="https://www.jukeboxloungenc.com/static/images/hero.jpg" alt="The Jukebox Lounge NC" style="max-width:100%;height:auto;border-radius:8px;" />
          </div>
          <div style="padding:26px 24px;">
            <h2 style="margin:0 0 10px;color:#D4AF37;letter-spacing:0.6px;">Welcome to the VIP Email List</h2>
            <p style="margin:0 0 12px;color:#f1f1f1;font-size:15px;">Hi {name or 'VIP Member'},</p>
            <p style="margin:0 0 12px;color:#d9d9d9;line-height:1.6;">
              You are officially in. As a VIP member, you’ll get first access to exclusive drops, event updates,
              and elevated experiences from The Jukebox Lounge NC.
            </p>
            <div style="margin:18px 0;padding:14px;border:1px solid rgba(212,175,55,0.3);border-radius:10px;background:#0c0c0c;">
              <p style="margin:0 0 8px;color:#D4AF37;font-weight:bold;">What to expect:</p>
              <p style="margin:0;color:#d9d9d9;line-height:1.6;">• Early access to tickets<br>• VIP-only announcements<br>• Curated nights and premium vibes</p>
            </div>
            <p style="margin:14px 0 0;color:#d9d9d9;line-height:1.6;">
              Stay ready — your next invite is coming soon.
            </p>
            <p style="margin:18px 0 0;color:#d9d9d9;line-height:1.6;">
              See you soon,<br>
              The Jukebox Lounge NC
            </p>
            <p style="margin:18px 0 0;color:#D4AF37;font-weight:bold;">The Jukebox Lounge NC</p>
          </div>
        </div>
      </body>
    </html>
    """

    send_ok = False
    recipient = (email or "").strip()
    if recipient:
        try:
            send_ok = send_html_email(
                "Welcome to The Jukebox Lounge VIP List",
                recipient,
                welcome_plain,
                welcome_html,
            )
        except Exception as exc:
            print("[vip-signup] welcome email failed:", exc)
            traceback.print_exc()
    print(f"[vip-welcome] recipient={recipient or '(missing)'} sent={send_ok}")

    return render_template(
        "form_thank_you.html",
        page_title="VIP List Confirmation",
        kicker="You’re on the List",
        heading="Welcome to the VIP Email List",
        message=(
            "Your VIP signup is complete. You’ll now be among the first to hear "
            "about ticket drops, special offers, lounge news, and exclusive experiences."
        ),
        feature_heading="Watch Your Inbox",
        feature_message=(
            "We’ll send updates to the email address you provided whenever there’s "
            "something worth knowing."
        ),
        primary_url="/events",
        primary_text="Explore Upcoming Events",
        secondary_url="/",
        secondary_text="Return Home",
    )

@app.route("/event-interest", methods=["POST"])
def event_interest():
    try:
        raw_name = (request.form.get("event_name") or "").strip()

        if not raw_name:
            return redirect("/events")

        event_name = clean_event_name(raw_name)

        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute(
            """
            INSERT INTO event_requests (event_name, status)
            VALUES (?, 'New')
            """,
            (event_name,),
        )
        conn.commit()
        conn.close()

        create_lead_record(
            "Event Suggestion",
            "Website Event Idea",
            "",
            event_name,
            "New",
        )
    except Exception as exc:
        print("[event-interest] submit failed:", exc)
        traceback.print_exc()

    return render_template(
        "event_suggestion_thank_you.html",
        event_name=event_name if "event_name" in locals() else "",
    )
@app.route("/vote-event", methods=["POST"])
def vote_event():
    event_name = request.form.get("event_name")

    # 🔥 normalize EVERYTHING
    event_name = event_name.strip().lower()

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        UPDATE event_votes
        SET votes = votes + 1
        WHERE LOWER(event_name) = ?
    """, (event_name,))

    conn.commit()
    conn.close()

    return redirect("/events")
@app.route("/complete-request/<int:id>", methods=["POST"])
@requires_auth
def complete_request(id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE event_requests
        SET status = 'Completed',
            archived = 1,
            archived_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (id,),
    )

    conn.commit()
    conn.close()

    return redirect("/events")


@app.route("/update-event-request/<int:id>", methods=["POST"])
@requires_auth
def update_event_request(id):
    new_status = (request.form.get("status") or "New").strip().title()
    if new_status not in ("New", "Completed"):
        new_status = "New"

    archived = 1 if new_status == "Completed" else 0
    archived_at_expr = "CURRENT_TIMESTAMP" if archived == 1 else "NULL"

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        f"""
        UPDATE event_requests
        SET status = ?,
            archived = ?,
            archived_at = {archived_at_expr}
        WHERE id = ?
        """,
        (new_status, archived, id),
    )
    conn.commit()
    conn.close()
    return redirect("/events")

@app.route("/buy-ticket", methods=["POST"])
def buy_ticket():
    event_name = request.form.get("event_name")
    ticket_name = request.form.get("ticket_name")

    purchase_ticket(event_name, ticket_name)

    return redirect("/events")

from urllib.parse import unquote

# Shared deadline for Jukebox November Flash Sales.
# Sale remains active through November 19, 2026, 11:59 PM Eastern.
FLASH_SALE_CUTOFF = datetime(
    2026, 11, 20, 0, 0,
    tzinfo=ZoneInfo("America/New_York"),
)

def flash_sale_active():
    now = datetime.now(ZoneInfo("America/New_York"))
    return now < FLASH_SALE_CUTOFF


def build_event_ticket_catalog(event, event_date=None):
    """
    Build the server-authoritative ticket catalog for an event.

    Prices and capacity come from the existing event configuration, while
    current sold totals prefer ticket_types and fall back to event_tickets.
    """
    if not event:
        return []

    canonical_tickets = [
        {
            "key": "early",
            "name": "Early Bird",
            "display_name": "Early Bird",
            "description": (
                "Early-access admission to the event while this ticket level "
                "remains available."
            ),
        },
        {
            "key": "ga",
            "name": "General Admission",
            "display_name": "General Admission",
            "description": (
                "General admission access to the full event experience."
            ),
        },
        {
            "key": "vip",
            "name": "VIP Section",
            "display_name": "VIP Section",
            "description": (
                "Reserved VIP section for up to six guests."
            ),
        },
        {
            "key": "booth",
            "name": "DJ VIP Section",
            "display_name": "DJ VIP Section",
            "description": (
                "Reserved section behind the DJ for up to six guests."
            ),
        },
    ]

    if event.get("name") == "Durham’s Hip Hop Legends: Butta Team Reunion":
        canonical_tickets = [
            {
                "key": "early",
                "name": "Early Bird",
                "display_name": "Early Bird",
                "description": "Limited discounted admission for one guest.",
            },
            {
                "key": "ga",
                "name": "General Admission",
                "display_name": "General Admission",
                "description": "General admission for one guest.",
            },
        ]

    # Battle of the DJs Part 4 — online ticket sales are closed.
    # Door admission is $20, payable at the venue only.
    if event.get("name") == "Battle of the DJs Part 4":
        canonical_tickets = []

    # Saturday Spin — $5 Flash Sale and regular $10 admission.
    # The $5 ticket stays on the page after the deadline so guests can see it ended.
    if event.get("name") == "The Saturday Spin — The Jukebox Takeover":
        canonical_tickets = [
            {
                "key": "flash_ga",
                "name": "Flash Sale General Admission",
                "display_name": "Flash Sale GA — $5",
                "flash_price": 5.00,
                "description": (
                    "Special $5 admission for Saturday, November 21. "
                    "Offer ends tonight, November 19, at 11:59 PM Eastern."
                ),
            },
            {
                "key": "ga",
                "name": "General Admission",
                "display_name": "General Admission",
                "description": "$10 admission for one guest. Ages 30+.",
            },
        ]

    # Quiet Storm Live ticket configuration.
    if event.get("name") == "Quiet Storm Live — Neo Soul Meets R&B":
        canonical_tickets = [
            {
                "key": "ga",
                "name": "General Admission",
                "display_name": "General Admission Presale",
                "description": "$20 presale admission.",
            },
            {
                "key": "couch",
                "name": "Couch Seating",
                "display_name": "Couch Seating — Up to 3 Guests",
                "description": (
                    "Elevate your Quiet Storm experience with reserved couch seating "
                    "for you and your crew! Enjoy an intimate, comfortable atmosphere "
                    "while soaking in the smooth sounds of live Neo Soul and R&B. "
                    "Each section accommodates up to 3 guests for $125 total, "
                    "with only 2 exclusive sections available."
                ),
            },
            {
                "key": "vip",
                "name": "VIP Booth",
                "display_name": "VIP Booth — Up to 5 Guests",
                "description": (
                    "$150 total for one reserved booth "
                    "accommodating up to five guests."
                ),
            },
            {
                "key": "private_room",
                "name": "VIP Private Room Experience",
                "display_name": "VIP Private Room Experience — Up to 15 Guests",
                "description": 'Elevate your Quiet Storm experience with an exclusive private room for you and your guests. Enjoy comfortable seating for up to 15 guests, a dedicated staffing crew, and an exceptional view of the live band while indulging in an intimate evening of Neo Soul and R&B.',
            },
        ]

    # Friday Reset $5 Flash Sale — November 20 only.
    # Kept visible after the deadline, but checkout will not sell it.
    if event.get("name") == "The Friday Reset":
        canonical_tickets = []
        if event_date == "2026-11-20":
            canonical_tickets = [
                {
                    "key": "flash_ga",
                    "name": "Flash Sale General Admission",
                    "display_name": "Flash Sale GA — $5",
                    "flash_price": 5.00,
                    "description": (
                        "Special $5 admission for Friday, November 20. "
                        "Offer ends tonight, November 19, at 11:59 PM Eastern."
                    ),
                },
            ]

    # Friday Reset regular admission remains available on every date.
    if event.get("name") == "The Friday Reset":
        canonical_tickets.append({
            "key": "ga",
            "name": "General Admission",
            "display_name": "Advance Admission",
            "description": (
                "$10 advance admission for your selected Friday. "
                "Admission at the door is $10."
            ),
        })

    # The All-Women Battle uses three distinct VIP section levels.
    if event.get("name") == "All-Women Battle of the DJs":
        canonical_tickets = [
            canonical_tickets[0],
            canonical_tickets[1],
            {
                "key": "vip",
                "name": "Regular VIP Section",
                "display_name": "Regular VIP Section",
                "description": (
                    "Shaded reserved VIP seating along the side of the lawn "
                    "for up to six guests."
                ),
            },
            {
                "key": "premium_vip",
                "name": "Premium VIP Section",
                "display_name": "Premium VIP Section",
                "description": (
                    "One of our most requested shaded VIP locations with a "
                    "prime view of the event for up to six guests."
                ),
            },
            {
                "key": "booth",
                "name": "DJ VIP Section",
                "display_name": "DJ VIP Section",
                "description": (
                    "Shaded reserved seating positioned around the DJ area "
                    "for up to six guests."
                ),
            },
        ]

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    catalog = []

    try:
        for ticket in canonical_tickets:
            config = (
                (event.get("tickets") or {}).get(ticket["key"], {})
                or {}
            )

            price_cents = int(
                round(
                    float(
                        ticket.get("flash_price")
                        if ticket.get("flash_price") is not None
                        else config.get("price", 0) or 0
                    ) * 100
                )
            )
            capacity = int(config.get("size", 0) or 0)
            sold = 0

            cursor.execute(
                """
                SELECT
                    COALESCE(max_quantity, 0),
                    COALESCE(price, 0)
                FROM ticket_types
                WHERE event_name = ?
                  AND ticket_name = ?
                LIMIT 1
                """,
                (event["name"], ticket["name"]),
            )
            inventory_row = cursor.fetchone()

            if inventory_row:
                capacity = int(inventory_row[0] or capacity or 0)

                database_price = float(inventory_row[1] or 0)
                if database_price > 0 and event.get("name") != "The Friday Reset":
                    price_cents = int(round(database_price * 100))

            if event.get("name") == "The Friday Reset":
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE ticket_type = ?
                      AND COALESCE(event_name, '') = ?
                      AND COALESCE(event_date, '') = ?
                      AND UPPER(COALESCE(payment_id, ''))
                          NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, ''))
                          NOT LIKE 'TEST_%'
                    """,
                    (
                        ticket["name"],
                        event["name"],
                        str(event_date or "").strip(),
                    ),
                )
            else:
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE ticket_type = ?
                      AND COALESCE(event_name, '') = ?
                      AND UPPER(COALESCE(payment_id, ''))
                          NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, ''))
                          NOT LIKE 'TEST_%'
                    """,
                    (ticket["name"], event["name"]),
                )
            sold = int(cursor.fetchone()[0] or 0)

            active_reservations = 0

            if event["name"] == "Durham’s Hip Hop Legends: Butta Team Reunion":
                cursor.execute("""
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM butta_team_reservations
                    WHERE ticket_type = ?
                      AND status = 'Held'
                """, (ticket["key"],))
                active_reservations = int(cursor.fetchone()[0] or 0)

            if (
                event["name"] == "Quiet Storm Live — Neo Soul Meets R&B"
                and ticket["key"] == "private_room"
            ):
                cursor.execute("""
                    SELECT COUNT(*)
                    FROM quiet_storm_room_reservations
                    WHERE status = 'Held'
                """)
                active_reservations = int(cursor.fetchone()[0] or 0)

            if event.get("name") in (
                "Battle of the DJs Part 4",
                "The Saturday Spin — The Jukebox Takeover",
            ):
                reservation_table = (
                    "part4_ticket_reservations"
                    if event["name"] == "Battle of the DJs Part 4"
                    else "saturday_spin_reservations"
                )
                cursor.execute(
                    f"""
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM {reservation_table}
                    WHERE ticket_type = ?
                      AND status = 'Held'
                    """,
                    (ticket["key"],),
                )
                active_reservations = int(cursor.fetchone()[0] or 0)

            if event.get("name") == "The Friday Reset":
                # Both ticket prices share the same capacity per date.
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND event_date = ?
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                    """,
                    (event["name"], str(event_date or "").strip()),
                )
                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute(
                    """
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM friday_reset_reservations
                    WHERE event_date = ?
                      AND status = 'Held'
                    """,
                    (str(event_date or "").strip(),),
                )
                active_reservations = int(cursor.fetchone()[0] or 0)
                capacity = int(event["ticket_capacity_per_date"])

            if event.get("name") == "The Saturday Spin — The Jukebox Takeover":
                # Flash Sale and regular GA share the same 60 admissions.
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND ticket_type IN (
                          'General Admission',
                          'Flash Sale General Admission'
                      )
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                    """,
                    (event["name"],),
                )
                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute(
                    """
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM saturday_spin_reservations
                    WHERE ticket_type IN ('ga', 'flash_ga')
                      AND status = 'Held'
                    """
                )
                active_reservations = int(cursor.fetchone()[0] or 0)
                capacity = int(event["ticket_capacity"])

            if (
                event.get("name") == "Battle of the DJs Part 4"
                and ticket["key"] in ("flash_ga", "ga")
            ):
                # Both GA prices share one pool of 340 admissions.
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND ticket_type IN (
                          'General Admission',
                          'Flash Sale General Admission'
                      )
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                    """,
                    (event["name"],),
                )
                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute(
                    """
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM part4_ticket_reservations
                    WHERE ticket_type IN ('ga', 'flash_ga')
                      AND status = 'Held'
                    """
                )
                active_reservations = int(cursor.fetchone()[0] or 0)
                capacity = 340

            if (
                event.get("name") == "Battle of the DJs Part 4"
                and ticket["key"] in ("flash_vip", "vip")
            ):
                # Both VIP prices share the same three physical booths.
                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND ticket_type IN (
                          'VIP Booth',
                          'Flash Sale VIP Booth'
                      )
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                    """,
                    (event["name"],),
                )
                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute(
                    """
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM part4_ticket_reservations
                    WHERE ticket_type IN ('vip', 'flash_vip')
                      AND status = 'Held'
                    """
                )
                active_reservations = int(cursor.fetchone()[0] or 0)

                capacity = 3

            remaining = max(0, capacity - sold - active_reservations)

            if event["name"] == "Quiet Storm Live — Neo Soul Meets R&B" and ticket["key"] == "vip":
                remaining = 0

            if (
                event.get("name") in (
                    "Battle of the DJs Part Two",
                    "All-Women Battle of the DJs",
                )
                and ticket["name"] == "Early Bird"
            ):
                remaining = 0

            sale_ended = (
                ticket.get("key") in ("flash_ga", "flash_vip")
                and not flash_sale_active()
            )
            catalog.append({
                **ticket,
                "price_cents": price_cents,
                "price": round(price_cents / 100, 2),
                "capacity": capacity,
                "sold": sold,
                "remaining": remaining,
                "sold_out": capacity > 0 and remaining <= 0,
                "almost_gone": 0 < remaining <= 5,
                "max_per_order": min(10, remaining) if remaining else 0,
                "sale_ended": sale_ended,
            })
    finally:
        conn.close()

    return catalog


@app.route("/tickets/order-complete")
def ticket_order_complete():
    order_number = str(
        request.args.get("order_number") or ""
    ).strip()

    ticket_order = None
    selected_tickets = []
    created_tickets = []
    payment_confirmed = False

    if order_number:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()

        cursor.execute(
            """
            SELECT *
            FROM ticket_orders
            WHERE order_number = ?
            LIMIT 1
            """,
            (order_number,),
        )

        row = cursor.fetchone()

        if row:
            ticket_order = dict(row)

            try:
                selected_tickets = json.loads(
                    ticket_order.get("tickets_json") or "[]"
                )
            except (TypeError, ValueError):
                selected_tickets = []

            square_order_id = str(
                ticket_order.get("square_order_id") or ""
            ).strip()

            if square_order_id:
                square_order = square_retrieve_order(
                    square_order_id
                ) or {}

                tenders = square_order.get("tenders") or []
                payment_id = ""

                for tender in tenders:
                    candidate = str(
                        tender.get("payment_id") or ""
                    ).strip()

                    if candidate:
                        payment_id = candidate
                        break

                if payment_id:
                    payment = square_retrieve_payment(payment_id) or {}
                    square_payment_status = str(
                        payment.get("status") or ""
                    ).upper()

                    if square_payment_status == "COMPLETED":
                        try:
                            verified_order = retrieve_verified_website_order(
                                ticket_order, payment
                            )

                            cursor.execute("BEGIN IMMEDIATE")
                            cursor.execute(
                                "SELECT * FROM ticket_orders WHERE order_number = ?",
                                (order_number,),
                            )
                            current_order = cursor.fetchone()

                            if current_order is None:
                                raise ValueError("Website ticket order not found")

                            ticket_order = dict(current_order)

                            created_ticket_ids = create_tickets_from_ticket_order(
                                cursor, ticket_order, payment,
                                square_order=verified_order
                            )
                        except Exception:
                            conn.rollback()
                            conn.close()
                            traceback.print_exc()
                            return render_template(
                                "ticket_order_complete.html",
                                order=ticket_order,
                                selected_tickets=selected_tickets,
                                created_tickets=[],
                                payment_confirmed=False,
                                confirmation_pending=True,
                            ), 503

                        payment_confirmed = True

                        cursor.execute(
                            """
                            UPDATE ticket_orders
                            SET
                                square_payment_id = ?,
                                payment_status = 'Paid',
                                order_status = 'Confirmed',
                                paid_at = COALESCE(
                                    paid_at,
                                    CURRENT_TIMESTAMP
                                )
                            WHERE order_number = ?
                            """,
                            (payment_id, order_number),
                        )

                        ticket_order["square_payment_id"] = payment_id
                        ticket_order["payment_status"] = "Paid"
                        ticket_order["order_status"] = "Confirmed"

                        # Part 4: convert held inventory to paid inventory
                        # in the same transaction as ticket creation.
                        if ticket_order.get("event_name") in (
                            "Battle of the DJs Part 4",
                            "The Saturday Spin — The Jukebox Takeover",
                            "The Friday Reset",
                            "Quiet Storm Live — Neo Soul Meets R&B",
                            "Durham’s Hip Hop Legends: Butta Team Reunion",
                        ):
                            reservation_table = {
                                "Battle of the DJs Part 4": "part4_ticket_reservations",
                                "The Saturday Spin — The Jukebox Takeover": "saturday_spin_reservations",
                                "The Friday Reset": "friday_reset_reservations",
                                "Quiet Storm Live — Neo Soul Meets R&B": "quiet_storm_room_reservations",
                                "Durham’s Hip Hop Legends: Butta Team Reunion": "butta_team_reservations",
                            }[ticket_order["event_name"]]
                            cursor.execute(
                                f"""
                                UPDATE {reservation_table}
                                SET status = 'Paid',
                                    updated_at = CURRENT_TIMESTAMP
                                WHERE order_number = ?
                                  AND status = 'Held'
                                """,
                                (order_number,),
                            )

                        cursor.execute(
                            """
                            SELECT
                                ticket_id,
                                ticket_type,
                                qr_url,
                                checkin_url
                            FROM event_tickets
                            WHERE payment_id = ?
                               OR payment_id LIKE ?
                            ORDER BY id
                            """,
                            (payment_id, f"{payment_id}:%"),
                        )

                        created_tickets = [
                            {
                                "ticket_id": ticket_row[0],
                                "ticket_type": ticket_row[1],
                                "qr_url": ticket_row[2],
                                "checkin_url": ticket_row[3],
                            }
                            for ticket_row in cursor.fetchall()
                        ]

                        if created_tickets:
                            cursor.execute(
                                """
                                UPDATE ticket_orders
                                SET tickets_created_at = COALESCE(
                                    tickets_created_at,
                                    CURRENT_TIMESTAMP
                                )
                                WHERE order_number = ?
                                """,
                                (order_number,),
                            )

                        conn.commit()

                        if not ticket_order.get(
                            "confirmation_email_sent_at"
                        ):
                            try:
                                email_sent = send_website_ticket_email(
                                    cursor,
                                    payment_id,
                                    ticket_order.get("customer_email"),
                                    ticket_order.get("event_name")
                                    or "The Jukebox Lounge NC",
                                    ticket_order.get("event_date"),
                                )
                            except Exception:
                                conn.rollback()
                                email_sent = False
                                traceback.print_exc()

                            if email_sent:
                                cursor.execute(
                                    """
                                    UPDATE ticket_orders
                                    SET confirmation_email_sent_at =
                                        CURRENT_TIMESTAMP
                                    WHERE order_number = ?
                                      AND confirmation_email_sent_at IS NULL
                                    """,
                                    (order_number,),
                                )
                                conn.commit()

                                ticket_order[
                                    "confirmation_email_sent_at"
                                ] = datetime.now().isoformat()

                        if created_ticket_ids:
                            print(
                                "[ticket-order-complete] created tickets:",
                                created_ticket_ids,
                            )

        conn.close()

    return render_template(
        "ticket_order_complete.html",
        order=ticket_order,
        selected_tickets=selected_tickets,
        created_tickets=created_tickets,
        payment_confirmed=payment_confirmed,
    )


# Automatic online ticket sales cutoff for All-Women Battle.
ALL_WOMEN_SALES_CUTOFF = datetime(
    2026, 10, 25, 14, 0,
    tzinfo=ZoneInfo("America/New_York")
)

def all_women_online_sales_closed(event):
    return (
        event.get("name") == "All-Women Battle of the DJs"
        and datetime.now(ZoneInfo("America/New_York"))
        >= ALL_WOMEN_SALES_CUTOFF
    )

def quiet_storm_online_sales_closed(event):
    return event.get("name") == "Quiet Storm Live — Neo Soul Meets R&B"


@app.route("/tickets/checkout/<path:event_name>", methods=["POST"])
def ticket_checkout_create(event_name):
    payload = request.get_json(silent=True) or {}

    decoded_event_name = urllib.parse.unquote(event_name).strip().lower()

    event = next(
        (
            item
            for item in events_data
            if item["name"].strip().lower() == decoded_event_name
        ),
        None,
    )

    if not event:
        return {
            "success": False,
            "error": "This event could not be found.",
        }, 404

    if str(event.get("status") or "").lower() != "upcoming":
        return {
            "success": False,
            "error": "Online ticket sales are not available for this event.",
        }, 400

    if quiet_storm_online_sales_closed(event):
        return {
            "success": False,
            "error": "Online ticket sales are closed.",
        }, 400

    if all_women_online_sales_closed(event):
        return {
            "success": False,
            "error": "Online sales are closed. Tickets are available at the door.",
        }, 400

    if event.get("tickets_coming_soon"):
        return {
            "success": False,
            "error": "Tickets for this event are not available yet.",
        }, 400

    customer_name = str(payload.get("customer_name") or "").strip()
    customer_email = str(
        payload.get("customer_email") or ""
    ).strip().lower()
    customer_phone = str(payload.get("customer_phone") or "").strip()
    requested_tickets = payload.get("tickets") or []

    if not customer_name or not customer_email or not customer_phone:
        return {
            "success": False,
            "error": "Please complete your name, email, and phone number.",
        }, 400

    phone_digits = re.sub(r"\D", "", customer_phone)

    if len(phone_digits) == 10:
        square_customer_phone = f"+1{phone_digits}"
    elif len(phone_digits) == 11 and phone_digits.startswith("1"):
        square_customer_phone = f"+{phone_digits}"
    elif customer_phone.startswith("+") and 10 <= len(phone_digits) <= 15:
        square_customer_phone = f"+{phone_digits}"
    else:
        return {
            "success": False,
            "error": "Please enter a valid 10-digit phone number.",
        }, 400

    if not isinstance(requested_tickets, list):
        return {
            "success": False,
            "error": "The selected tickets are invalid.",
        }, 400

    selected_event_date = None
    selected_occurrence = None

    if event["name"] == "The Friday Reset":
        selected_event_date = str(
            payload.get("event_date") or ""
        ).strip()

        available_occurrences = (
            get_available_friday_reset_occurrences()
        )

        selected_occurrence = next(
            (
                occurrence
                for occurrence in available_occurrences
                if occurrence["date"] == selected_event_date
            ),
            None,
        )

        if not selected_occurrence:
            return {
                "success": False,
                "error": (
                    "That Friday Reset date is not currently "
                    "available for purchase."
                ),
            }, 400

    server_catalog = build_event_ticket_catalog(
        event,
        selected_event_date,
    )
    catalog_by_key = {
        ticket["key"]: ticket
        for ticket in server_catalog
    }

    validated_tickets = []
    subtotal_cents = 0
    total_ticket_quantity = 0

    # Part 4: reject duplicate ticket types before processing checkout.
    if event["name"] in (
        "Battle of the DJs Part 4",
        "Durham’s Hip Hop Legends: Butta Team Reunion",
    ):
        seen_ticket_keys = set()

        for requested in requested_tickets:
            if not isinstance(requested, dict):
                continue

            ticket_key = str(requested.get("key") or "").strip()

            if not ticket_key:
                continue

            if ticket_key in seen_ticket_keys:
                return {
                    "success": False,
                    "error": (
                        "Each ticket type may only appear once "
                        "in your order."
                    ),
                }, 400

            seen_ticket_keys.add(ticket_key)

    for requested in requested_tickets:
        if not isinstance(requested, dict):
            continue

        ticket_key = str(requested.get("key") or "").strip()

        try:
            quantity = int(requested.get("quantity") or 0)
        except (TypeError, ValueError):
            quantity = 0

        if quantity <= 0:
            continue

        ticket = catalog_by_key.get(ticket_key)

        if not ticket:
            return {
                "success": False,
                "error": "One of the selected ticket types is unavailable.",
            }, 400

        if ticket.get("sale_ended"):
            return {
                "success": False,
                "error": "The flash sale has ended.",
            }, 400

        if ticket["sold_out"] or ticket["remaining"] < quantity:
            return {
                "success": False,
                "error": (
                    f'Only {ticket["remaining"]} '
                    f'{ticket["display_name"]} ticket(s) remain.'
                ),
            }, 409

        if quantity > ticket["max_per_order"]:
            return {
                "success": False,
                "error": (
                    f'You may select up to {ticket["max_per_order"]} '
                    f'{ticket["display_name"]} ticket(s) in one order.'
                ),
            }, 400

        line_total_cents = ticket["price_cents"] * quantity
        subtotal_cents += line_total_cents
        total_ticket_quantity += quantity

        validated_tickets.append({
            "key": ticket["key"],
            "name": ticket["name"],
            "display_name": ticket["display_name"],
            "quantity": quantity,
            "unit_price_cents": ticket["price_cents"],
            "line_total_cents": line_total_cents,
        })

    if not validated_tickets or total_ticket_quantity < 1:
        return {
            "success": False,
            "error": "Please select at least one ticket.",
        }, 400

    if total_ticket_quantity > 10:
        return {
            "success": False,
            "error": "A maximum of 10 tickets may be purchased per order.",
        }, 400

    if not SQUARE_ACCESS_TOKEN or not SQUARE_LOCATION_ID:
        return {
            "success": False,
            "error": "Square checkout is not configured.",
        }, 503

    order_number = (
        f"JBL-TICKET-{datetime.now().strftime('%Y%m%d')}-"
        f"{secrets.token_hex(3).upper()}"
    )

    tickets_json = json.dumps(
        validated_tickets,
        separators=(",", ":"),
    )

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    try:
        if event["name"] == "Durham’s Hip Hop Legends: Butta Team Reunion":
            cursor.execute("BEGIN IMMEDIATE")

            for ticket in validated_tickets:
                cursor.execute("""
                    SELECT max_quantity
                    FROM ticket_types
                    WHERE event_name = ?
                      AND ticket_name = ?
                    LIMIT 1
                """, (event["name"], ticket["name"]))

                capacity_row = cursor.fetchone()
                if capacity_row is None:
                    raise ValueError("Ticket inventory is unavailable.")

                capacity = int(capacity_row[0] or 0)

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND ticket_type = ?
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                """, (event["name"], ticket["name"]))

                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute("""
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM butta_team_reservations
                    WHERE ticket_type = ?
                      AND status = 'Held'
                """, (ticket["key"],))

                held = int(cursor.fetchone()[0] or 0)
                remaining = max(0, capacity - sold - held)

                if ticket["quantity"] > remaining:
                    raise ValueError(
                        f'Only {remaining} {ticket["display_name"]} ticket(s) remain.'
                    )

                cursor.execute("""
                    INSERT INTO butta_team_reservations
                        (order_number, ticket_type, quantity, status)
                    VALUES (?, ?, ?, 'Held')
                """, (order_number, ticket["key"], ticket["quantity"]))

        if event["name"] == "Quiet Storm Live — Neo Soul Meets R&B":
            room_requested = sum(
                ticket["quantity"]
                for ticket in validated_tickets
                if ticket["key"] == "private_room"
            )

            if room_requested:
                cursor.execute("BEGIN IMMEDIATE")

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND ticket_type = ?
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                """, (event["name"], "VIP Private Room Experience"))

                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM quiet_storm_room_reservations
                    WHERE status = 'Held'
                """)

                held = int(cursor.fetchone()[0] or 0)

                if room_requested != 1 or sold + held >= 1:
                    raise ValueError("The VIP Private Room is no longer available.")

                cursor.execute("""
                    INSERT INTO quiet_storm_room_reservations
                        (order_number, quantity, status)
                    VALUES (?, 1, 'Held')
                """, (order_number,))

        if event["name"] in (
            "Battle of the DJs Part 4",
            "The Saturday Spin — The Jukebox Takeover",
            "The Friday Reset",
        ):
            reservation_table = {
                "Battle of the DJs Part 4": "part4_ticket_reservations",
                "The Saturday Spin — The Jukebox Takeover": "saturday_spin_reservations",
                "The Friday Reset": "friday_reset_reservations",
                "Quiet Storm Live — Neo Soul Meets R&B": "quiet_storm_room_reservations",
                "Durham’s Hip Hop Legends: Butta Team Reunion": "butta_team_reservations",
            }[event["name"]]
            cursor.execute("BEGIN IMMEDIATE")


            if event["name"] == "The Friday Reset":
                if not selected_event_date:
                    raise ValueError("Please select a Friday Reset date.")

                if any(
                    ticket["key"] == "flash_ga"
                    for ticket in validated_tickets
                ) and (
                    selected_event_date != "2026-11-20"
                    or not flash_sale_active()
                ):
                    raise ValueError("The Friday Reset Flash Sale has ended.")

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND event_date = ?
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                    """,
                    (event["name"], selected_event_date),
                )
                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute(
                    """
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM friday_reset_reservations
                    WHERE event_date = ?
                      AND status = 'Held'
                    """,
                    (selected_event_date,),
                )
                held = int(cursor.fetchone()[0] or 0)

                capacity = int(event["ticket_capacity_per_date"])
                remaining = max(0, capacity - sold - held)

                if total_ticket_quantity > remaining:
                    raise ValueError(
                        f"Only {remaining} Friday Reset admission(s) remain "
                        "for this date."
                    )

                for ticket in validated_tickets:
                    cursor.execute(
                        """
                        INSERT INTO friday_reset_reservations (
                            order_number, event_date, ticket_type,
                            quantity, status
                        )
                        VALUES (?, ?, ?, ?, 'Held')
                        """,
                        (
                            order_number,
                            selected_event_date,
                            ticket["key"],
                            ticket["quantity"],
                        ),
                    )
            elif event["name"] == "The Saturday Spin — The Jukebox Takeover":
                if any(
                    ticket["key"] == "flash_ga"
                    for ticket in validated_tickets
                ) and not flash_sale_active():
                    raise ValueError("The Saturday Spin Flash Sale has ended.")

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM event_tickets
                    WHERE event_name = ?
                      AND ticket_type IN (
                          'General Admission',
                          'Flash Sale General Admission'
                      )
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                      AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                    """,
                    (event["name"],),
                )
                sold = int(cursor.fetchone()[0] or 0)

                cursor.execute(
                    """
                    SELECT COALESCE(SUM(quantity), 0)
                    FROM saturday_spin_reservations
                    WHERE ticket_type IN ('ga', 'flash_ga')
                      AND status = 'Held'
                    """
                )
                held = int(cursor.fetchone()[0] or 0)

                remaining = max(0, int(event["ticket_capacity"]) - sold - held)

                if total_ticket_quantity > remaining:
                    raise ValueError(
                        f"Only {remaining} Saturday Spin admission(s) remain."
                    )

                for ticket in validated_tickets:
                    cursor.execute(
                        """
                        INSERT INTO saturday_spin_reservations (
                            order_number, ticket_type, quantity, status
                        )
                        VALUES (?, ?, ?, 'Held')
                        """,
                        (
                            order_number,
                            ticket["key"],
                            ticket["quantity"],
                        ),
                    )
            else:
                # Part 4: Flash Sale and regular GA share 340 tickets.
                ga_tickets = [
                    ticket for ticket in validated_tickets
                    if ticket["key"] in ("flash_ga", "ga")
                ]

                if ga_tickets:
                    if any(
                        ticket["key"] == "flash_ga"
                        for ticket in ga_tickets
                    ) and not flash_sale_active():
                        raise ValueError("The Part 4 Flash Sale has ended.")

                    cursor.execute(
                        """
                        SELECT COUNT(*)
                        FROM event_tickets
                        WHERE event_name = ?
                          AND ticket_type IN (
                              'General Admission',
                              'Flash Sale General Admission'
                          )
                          AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                          AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                        """,
                        (event["name"],),
                    )
                    ga_sold = int(cursor.fetchone()[0] or 0)

                    cursor.execute(
                        """
                        SELECT COALESCE(SUM(quantity), 0)
                        FROM part4_ticket_reservations
                        WHERE ticket_type IN ('ga', 'flash_ga')
                          AND status = 'Held'
                        """
                    )
                    ga_held = int(cursor.fetchone()[0] or 0)

                    ga_remaining = max(0, 340 - ga_sold - ga_held)
                    ga_requested = sum(
                        ticket["quantity"] for ticket in ga_tickets
                    )

                    if ga_requested > ga_remaining:
                        raise ValueError(
                            f"Only {ga_remaining} Part 4 GA ticket(s) remain."
                        )

                # Both VIP prices share the same three physical booths.
                vip_tickets = [
                    ticket for ticket in validated_tickets
                    if ticket["key"] in ("flash_vip", "vip")
                ]
                if vip_tickets:
                    if any(
                        ticket["key"] == "flash_vip"
                        for ticket in vip_tickets
                    ) and not flash_sale_active():
                        raise ValueError("The VIP Booth Flash Sale has ended.")

                    cursor.execute(
                        """
                        SELECT COUNT(*)
                        FROM event_tickets
                        WHERE event_name = ?
                          AND ticket_type IN (
                              'VIP Booth', 'Flash Sale VIP Booth'
                          )
                          AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                          AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                        """,
                        (event["name"],),
                    )
                    vip_sold = int(cursor.fetchone()[0] or 0)

                    cursor.execute(
                        """
                        SELECT COALESCE(SUM(quantity), 0)
                        FROM part4_ticket_reservations
                        WHERE ticket_type IN ('vip', 'flash_vip')
                          AND status = 'Held'
                        """
                    )
                    vip_held = int(cursor.fetchone()[0] or 0)

                    vip_requested = sum(
                        ticket["quantity"] for ticket in vip_tickets
                    )
                    vip_remaining = max(0, 3 - vip_sold - vip_held)

                    if vip_requested > vip_remaining:
                        raise ValueError(
                            f"Only {vip_remaining} Part 4 VIP booth(s) remain."
                        )

                for ticket in validated_tickets:
                    if ticket["key"] in ("flash_ga", "ga", "flash_vip", "vip"):
                        cursor.execute(
                            """
                            INSERT INTO part4_ticket_reservations (
                                order_number, ticket_type, quantity, status
                            )
                            VALUES (?, ?, ?, 'Held')
                            """,
                            (
                                order_number,
                                ticket["key"],
                                ticket["quantity"],
                            ),
                        )
                        continue

                    cursor.execute(
                        """
                        SELECT COALESCE(max_quantity, 0)
                        FROM ticket_types
                        WHERE event_name = ?
                          AND ticket_name = ?
                        LIMIT 1
                        """,
                        (event["name"], ticket["name"]),
                    )
                    capacity_row = cursor.fetchone()

                    if capacity_row is None:
                        raise ValueError("Ticket inventory is unavailable.")

                    capacity = int(capacity_row[0])

                    cursor.execute(
                        """
                        SELECT COUNT(*)
                        FROM event_tickets
                        WHERE event_name = ?
                          AND ticket_type = ?
                          AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
                          AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
                        """,
                        (event["name"], ticket["name"]),
                    )
                    sold = int(cursor.fetchone()[0] or 0)

                    cursor.execute(
                        f"""
                        SELECT COALESCE(SUM(quantity), 0)
                        FROM {reservation_table}
                        WHERE ticket_type = ?
                          AND status = 'Held'
                        """,
                        (ticket["key"],),
                    )
                    held = int(cursor.fetchone()[0] or 0)

                    remaining = max(0, capacity - sold - held)

                    if ticket["quantity"] > remaining:
                        raise ValueError(
                            f'Only {remaining} {ticket["display_name"]} ticket(s) remain.'
                        )

                    cursor.execute(
                        f"""
                        INSERT INTO {reservation_table} (
                            order_number, ticket_type, quantity, status
                        )
                        VALUES (?, ?, ?, 'Held')
                        """,
                        (
                            order_number,
                            ticket["key"],
                            ticket["quantity"],
                        ),
                    )

        cursor.execute(
            """
            INSERT INTO ticket_orders (
                order_number,
                event_name,
                event_date,
                customer_name,
                customer_email,
                customer_phone,
                tickets_json,
                subtotal_cents,
                tax_cents,
                total_cents,
                total_ticket_quantity,
                payment_status,
                order_status
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?,
                'Pending', 'New'
            )
            """,
            (
                order_number,
                event["name"],
                selected_event_date,
                customer_name,
                customer_email,
                customer_phone,
                tickets_json,
                subtotal_cents,
                subtotal_cents,
                total_ticket_quantity,
            ),
        )
        conn.commit()
    except ValueError as exc:
        conn.rollback()
        conn.close()
        return {
            "success": False,
            "error": str(exc),
        }, 409

    except Exception:
        conn.rollback()
        conn.close()
        traceback.print_exc()

        return {
            "success": False,
            "error": "We could not save your ticket order. Please try again.",
        }, 500


    square_event_name = event["name"]

    if selected_occurrence:
        square_event_name = (
            f'{event["name"]} — '
            f'{selected_occurrence["label"]}'
        )

    square_line_items = []

    for ticket in validated_tickets:
        square_line_items.append({
            "name": (
                f'{square_event_name} — '
                f'{ticket["display_name"]}'
            ),
            "variation_name": ticket["display_name"],
            "quantity": str(ticket["quantity"]),
            "base_price_money": {
                "amount": ticket["unit_price_cents"],
                "currency": "USD",
            },
            "note": (
                f'Event: {square_event_name}; '
                f'Ticket: {ticket["name"]}; '
                f'Order: {order_number}'
            ),
        })

    square_payload = {
        "idempotency_key": secrets.token_hex(16),
        "description": (
            f'Jukebox Lounge ticket order {order_number}'
        ),
        "order": {
            "location_id": SQUARE_LOCATION_ID,
            "reference_id": order_number,
            "line_items": square_line_items,
        },
        "checkout_options": {
            "allow_tipping": False,
            "redirect_url": (
                (
                    request.url_root.rstrip("/")
                    if SQUARE_ENV == "sandbox"
                    else BASE_URL
                )
                + "/tickets/order-complete"
                + f"?order_number={urllib.parse.quote(order_number)}"
            ),
        },
        "pre_populated_data": {
            "buyer_email": customer_email,
            "buyer_phone_number": square_customer_phone,
        },
        "payment_note": (
            f'Ticket Order {order_number}; '
            f'Event: {square_event_name}'
        ),
    }

    endpoint = (
        f"{square_base_url()}/v2/online-checkout/payment-links"
    )

    try:
        square_response = requests.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {SQUARE_ACCESS_TOKEN}",
                "Square-Version": "2026-07-15",
                "Content-Type": "application/json",
            },
            json=square_payload,
            timeout=25,
        )
    except requests.RequestException:
        cursor.execute(
            """
            UPDATE ticket_orders
            SET payment_status = 'Checkout Error'
            WHERE order_number = ?
            """,
            (order_number,),
        )
        conn.commit()
        conn.close()
        traceback.print_exc()

        return {
            "success": False,
            "error": "Square could not be reached. Please try again.",
        }, 502

    try:
        square_data = square_response.json()
    except ValueError:
        square_data = {}

    if not square_response.ok:
        if (
            event["name"] == "Durham’s Hip Hop Legends: Butta Team Reunion"
            and square_response.status_code in (400, 401, 403, 404, 422)
        ):
            cursor.execute("""
                UPDATE butta_team_reservations
                SET status = 'Released',
                    updated_at = CURRENT_TIMESTAMP
                WHERE order_number = ?
                  AND status = 'Held'
            """, (order_number,))

        if (
            event["name"] == "Quiet Storm Live — Neo Soul Meets R&B"
            and square_response.status_code in (400, 401, 403, 404, 422)
        ):
            cursor.execute("""
                UPDATE quiet_storm_room_reservations
                SET status = 'Released',
                    updated_at = CURRENT_TIMESTAMP
                WHERE order_number = ?
                  AND status = 'Held'
            """, (order_number,))

        cursor.execute(
            """
            UPDATE ticket_orders
            SET payment_status = 'Checkout Error'
            WHERE order_number = ?
            """,
            (order_number,),
        )
        conn.commit()
        conn.close()

        print(
            "[ticket-square-error]",
            square_response.status_code,
            square_data,
        )

        errors = square_data.get("errors") or []
        error_message = (
            errors[0].get("detail")
            if errors and isinstance(errors[0], dict)
            else "Square could not create the ticket payment page."
        )

        return {
            "success": False,
            "error": error_message,
        }, 502

    payment_link = square_data.get("payment_link") or {}

    checkout_url = (
        payment_link.get("long_url")
        or payment_link.get("url")
        or ""
    )

    square_order_id = str(payment_link.get("order_id") or "")
    square_payment_link_id = str(payment_link.get("id") or "")

    related_orders = (
        (square_data.get("related_resources") or {}).get("orders")
        or []
    )
    square_order = related_orders[0] if related_orders else {}

    tax_cents = int(
        ((square_order.get("total_tax_money") or {}).get("amount"))
        or 0
    )

    total_cents = int(
        ((square_order.get("total_money") or {}).get("amount"))
        or subtotal_cents + tax_cents
    )

    cursor.execute(
        """
        UPDATE ticket_orders
        SET
            square_order_id = ?,
            square_payment_link_id = ?,
            square_payment_url = ?,
            tax_cents = ?,
            total_cents = ?,
            payment_status = 'Awaiting Payment'
        WHERE order_number = ?
        """,
        (
            square_order_id,
            square_payment_link_id,
            checkout_url,
            tax_cents,
            total_cents,
            order_number,
        ),
    )
    if event["name"] in (
        "Battle of the DJs Part 4",
        "The Saturday Spin — The Jukebox Takeover",
        "The Friday Reset",
        "Quiet Storm Live — Neo Soul Meets R&B",
        "Durham’s Hip Hop Legends: Butta Team Reunion",
    ):
        reservation_table = {
            "Battle of the DJs Part 4": "part4_ticket_reservations",
            "The Saturday Spin — The Jukebox Takeover": "saturday_spin_reservations",
            "The Friday Reset": "friday_reset_reservations",
            "Quiet Storm Live — Neo Soul Meets R&B": "quiet_storm_room_reservations",
            "Durham’s Hip Hop Legends: Butta Team Reunion": "butta_team_reservations",
        }[event["name"]]
        cursor.execute(
            f"""
            UPDATE {reservation_table}
            SET square_payment_link_id = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE order_number = ?
              AND status = 'Held'
            """,
            (square_payment_link_id, order_number),
        )

    conn.commit()
    conn.close()

    if not checkout_url:
        return {
            "success": False,
            "error": "Square did not return a checkout URL.",
        }, 502

    return {
        "success": True,
        "checkout_url": checkout_url,
        "order_number": order_number,
    }


@app.route("/tickets/checkout/<path:event_name>", methods=["GET"])
def ticket_checkout_page(event_name):
    decoded_event_name = urllib.parse.unquote(event_name).strip().lower()

    event = next(
        (
            item
            for item in events_data
            if item["name"].strip().lower() == decoded_event_name
        ),
        None,
    )

    if not event:
        return redirect("/events")

    if str(event.get("status") or "").lower() != "upcoming":
        return redirect(
            url_for("event_detail", event_name=event["name"])
        )

    if event["name"] in {
        "Battle of the DJs Part Two",
        "Battle of the DJs Part 2",
    }:
        return redirect(
            url_for("event_detail", event_name=event["name"])
        )

    if all_women_online_sales_closed(event) or quiet_storm_online_sales_closed(event):
        return redirect(
            url_for("event_detail", event_name=event["name"])
        )

    selected_event_date = None
    selected_occurrence = None

    if event["name"] == "The Friday Reset":
        selected_event_date = str(
            request.args.get("event_date") or ""
        ).strip()

        available_occurrences = (
            get_available_friday_reset_occurrences()
        )

        selected_occurrence = next(
            (
                occurrence
                for occurrence in available_occurrences
                if occurrence["date"] == selected_event_date
            ),
            None,
        )

        if not selected_occurrence:
            return redirect(
                url_for(
                    "event_detail",
                    event_name=event["name"],
                )
            )

    ticket_catalog = build_event_ticket_catalog(
        event,
        selected_event_date,
    )

    return render_template(
        "tickets_checkout.html",
        event=event,
        ticket_catalog=ticket_catalog,
        selected_event_date=selected_event_date,
        selected_occurrence=selected_occurrence,
    )


@app.route("/event/<path:event_name>")
def event_detail(event_name):
    from urllib.parse import unquote

    event_name = unquote(event_name).strip().lower()
    if event_name == "grown & sexy" or event_name == "grown" or event_name.startswith("grown "):
        event_name = "juneteenth celebration"

    print("🔥 EVENT PAGE HIT:", event_name)

    # -------------------------
    # FIND EVENT FROM PYTHON DATA ONLY
    # -------------------------
    event = next(
        (e for e in events_data if e["name"].lower() == event_name),
        None
    )

    if not event:
        return f"Event not found: {event_name}", 404

    if event["name"] == "Juneteenth Celebration":
        return render_template("vip_early_access_event.html", event=event)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    if event["name"] == "The Saturday Spin — The Jukebox Takeover":
        canonical = [
            ("Flash Sale General Admission", "flash_ga"),
            ("General Admission", "ga"),
        ]
    elif event["name"] == "Quiet Storm Live — Neo Soul Meets R&B":
        canonical = [
            ("General Admission", "ga"),
            ("Couch Seating", "couch"),
            ("VIP Booth", "vip"),
            ("VIP Private Room Experience", "private_room"),
        ]
    elif event["name"] == "Battle of the DJs Part 4":
        canonical = [
            ("Flash Sale General Admission", "flash_ga"),
            ("Early Bird", "early"),
            ("General Admission", "ga"),
            ("Flash Sale VIP Booth", "flash_vip"),
            ("VIP Booth", "vip"),
        ]
    elif event["name"] == "All-Women Battle of the DJs":
        canonical = [
            ("Early Bird", "early"),
            ("General Admission", "ga"),
            ("Regular VIP Section", "vip"),
            ("Premium VIP Section", "premium_vip"),
            ("DJ VIP Section", "booth"),
        ]
    elif event["name"] == "Durham’s Hip Hop Legends: Butta Team Reunion":
        canonical = [
            ("Early Bird", "early"),
            ("General Admission", "ga"),
        ]
    elif event["name"] == "The Friday Reset":
        canonical = [("General Admission", "ga")]
    else:
        canonical = [
            ("Early Bird", "early"),
            ("General Admission", "ga"),
            ("VIP Section", "vip"),
            ("DJ VIP Section", "booth"),
        ]

    ticket_data = []
    # Share pricing, inventory and expiration with checkout.
    shared_catalog = {}
    if event["name"] in (
        "Durham’s Hip Hop Legends: Butta Team Reunion",
        "Battle of the DJs Part 4",
        "The Saturday Spin — The Jukebox Takeover",
    ):
        shared_catalog = {
            ticket["key"]: ticket
            for ticket in build_event_ticket_catalog(event)
        }

    for ticket_name, key in canonical:
        if event["name"] in (
            "Battle of the DJs Part 4",
            "The Saturday Spin — The Jukebox Takeover",
        ) and key not in shared_catalog:
            continue

        cfg = (event.get("tickets", {}) or {}).get(key, {}) or {}
        price = float(cfg.get("price", 0) or 0)
        quantity = int(cfg.get("size", 0) or 0)
        sold = 0

        cursor.execute(
            """
            SELECT COALESCE(max_quantity, 0)
            FROM ticket_types
            WHERE event_name = ? AND ticket_name = ?
            LIMIT 1
            """,
            (event["name"], ticket_name),
        )
        inventory_row = cursor.fetchone()

        if inventory_row:
            quantity = int(inventory_row[0] or quantity or 0)

        cursor.execute(
            """
            SELECT COUNT(*)
            FROM event_tickets
            WHERE ticket_type = ?
              AND COALESCE(event_name, '') = ?
              AND UPPER(COALESCE(payment_id, ''))
                  NOT LIKE 'FREE_TEST_%'
              AND UPPER(COALESCE(payment_id, ''))
                  NOT LIKE 'TEST_%'
            """,
            (ticket_name, event["name"]),
        )
        sold = int(cursor.fetchone()[0] or 0)

        remaining = max(0, quantity - sold)

        if (
            event["name"] == "Quiet Storm Live — Neo Soul Meets R&B"
            and key == "private_room"
        ):
            cursor.execute("""
                SELECT COUNT(*)
                FROM quiet_storm_room_reservations
                WHERE status = 'Held'
            """)
            held = int(cursor.fetchone()[0] or 0)
            remaining = max(0, min(quantity, 1) - sold - held)


        if event["name"] == "Quiet Storm Live — Neo Soul Meets R&B" and key == "vip":
            remaining = 0
        if (
            event["name"] in (
                "Battle of the DJs Part Two",
                "All-Women Battle of the DJs",
            )
            and ticket_name == "Early Bird"
        ):
            remaining = 0
        if event["name"] == "Battle of the DJs" and ticket_name == "Early Bird":
            remaining = 0
        if event["name"] == "Battle of the DJs" and ticket_name == "VIP Section":
            remaining = 0
        if key in shared_catalog:
            catalog_ticket = shared_catalog[key]
            price = float(catalog_ticket["price"])
            quantity = int(catalog_ticket["capacity"])
            sold = int(catalog_ticket["sold"])
            remaining = int(catalog_ticket["remaining"])

        ticket_data.append({
            "name": ticket_name,
            "price": round(price, 2),
            "sold": sold,
            "quantity": quantity,
            "remaining": remaining,
            "sold_out": remaining <= 0 and quantity > 0,
            "almost_gone": 0 < remaining <= 5,
            "sale_ended": bool(
                shared_catalog.get(key, {}).get("sale_ended")
            ),
        })

    conn.close()

    is_quiet_storm = event["name"] == "The Quiet Storm Live"

    friday_reset_occurrences = []
    if event["name"] == "The Friday Reset":
        friday_reset_occurrences = get_available_friday_reset_occurrences()
    hero_flyer_url = event.get("flyer", "")
    if isinstance(hero_flyer_url, str) and hero_flyer_url.startswith("/static/"):
        hero_flyer_url = hero_flyer_url
    else:
        hero_flyer_url = url_for("static", filename=hero_flyer_url)

    return render_template(
        "event_detail.html",
        event=event,
        ticket_data=ticket_data,
        display_name_map=DISPLAY_NAME_MAP,
        is_quiet_storm=is_quiet_storm,
        hero_flyer_url=hero_flyer_url,
        friday_reset_occurrences=friday_reset_occurrences,
        flash_sale_active=flash_sale_active(),
        online_sales_closed=(all_women_online_sales_closed(event) or quiet_storm_online_sales_closed(event)),
    )


@app.route("/vip-early-access")
def vip_early_access_event():
    # Intentionally unlinked private page for VIP early-access sharing.
    event = {
        "name": "Grown & Sexy",
        "description": "The Jukebox Lounge NC presents Grown & Sexy: Melanin — the official finale of our 3-Part Grand Opening Series and Juneteenth Weekend Celebration. Join us June 20th at West End Social for a classy 30+ experience celebrating culture, confidence, music, and all shades of beautiful. Dressy casual to upscale attire encouraged. No athletic wear or ball caps.",
        "event_datetime": "June 20, 2026",
        "doors": "8:00 PM",
        "location": "West End Social",
        "ticket_label": "Juneteenth Weekend Celebration",
        "dress_code": "Dressy casual to upscale attire encouraged. No athletic wear. No ball caps.",
        "age_requirement": "30+ Event",
        "featured_drink": "Keeva's Juke Joint Old-Fashioned: old-fashioned muddled oranges, splash of ginger ale.",
        "map_link": "https://www.google.com/maps/search/?api=1&query=West+End+Social",
        "ticket_link": "https://square.link/u/51KF7WKE",
    }
    return render_template("vip_early_access_event.html", event=event)

@app.route("/check-tickets")
@requires_auth
def check_tickets():
    return "SOURCE OF TRUTH VIOLATION: USE event_tickets ONLY", 500

@app.route("/test-sell")
@requires_auth
def test_sell():
    return "SOURCE OF TRUTH VIOLATION: USE event_tickets ONLY", 500

@app.route("/check-leads")
@requires_auth
def check_leads():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("SELECT * FROM leads")
    data = cursor.fetchall()

    conn.close()

    return str(data)

@app.route("/test-lead")
@requires_auth
def test_lead():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO leads (type, name, email, details, status)
        VALUES (?, ?, ?, ?, ?)
    """, ("Membership Signup", "Test User", "test@email.com", "Wants to join", "new"))

    conn.commit()
    conn.close()

    return "Test lead added!"

@app.route("/square-sync", methods=["POST"])
@requires_auth
def square_sync():
    mode = (request.args.get("mode") or "").strip().lower()
    full_history = mode != "recent"
    try:
        summary = sync_square_payments(
            limit=SQUARE_SYNC_LIMIT,
            full_history=full_history,
            include_diagnostics=True,
            reason="button",
        )
    except Exception as exc:
        traceback.print_exc()
        square_log(f"button sync failed: {exc}")
        summary = {
            "status": "error",
            "error": f"Square sync stopped: {exc}",
            "total_seen": 0,
            "processed": 0,
            "tickets": 0,
            "memberships": 0,
            "merch": 0,
            "duplicates": 0,
            "unmatched": 0,
            "refunds": 0,
            "skipped": 0,
            "details": [],
        }
    status_code = 200 if summary.get("status") == "ok" else 502
    return {
        "status": summary.get("status") or "ok",
        "error": summary.get("error") or "",
        "mode": "full" if full_history else "recent",
        "total_seen": summary["total_seen"],
        "processed": summary["processed"],
        "tickets": summary["tickets"],
        "memberships": summary["memberships"],
        "merch": summary.get("merch", 0),
        "duplicates": summary["duplicates"],
        "unmatched": summary["unmatched"],
        "refunds": summary.get("refunds", 0),
        "skipped": summary.get("skipped", 0),
        "last_synced": read_square_sync_state().get("last_success_at") or "",
        "details": summary.get("details") or [],
    }, status_code


@app.route("/square-sync-report")
@requires_auth
def square_sync_report():
    preview_limit = int(request.args.get("limit", SQUARE_SYNC_LIMIT) or SQUARE_SYNC_LIMIT)
    summary = sync_square_payments(
        limit=preview_limit,
        full_resync=False,
        include_diagnostics=True,
        dry_run=True,
    )
    return {
        "status": "ok",
        "mode": "report",
        "total_seen": summary["total_seen"],
        "processed": summary["processed"],
        "tickets": summary["tickets"],
        "memberships": summary["memberships"],
        "duplicates": summary["duplicates"],
        "unmatched": summary["unmatched"],
        "details": summary["details"],
    }, 200
@app.route("/test-membership-webhook", methods=["POST"])
@requires_auth
def test_membership_webhook():
    data = request.json

    name = data.get("name")
    email = data.get("email")
    amount = float(data.get("amount", 0) or 0)
    payment_id = data.get("payment_id")

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("""
        INSERT OR IGNORE INTO memberships (name, email, amount, status, payment_id, source, membership_group)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (name, email, amount, "Active", payment_id, "manual-test", "Circle"))

    conn.commit()
    conn.close()

    return {"status": "success"}, 200

@app.route("/update-lead/<int:id>", methods=["POST"])
@requires_auth
def update_lead(id):
    new_status = (request.form.get("status") or "").strip()

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("SELECT type FROM leads WHERE id = ?", (id,))
    row = cursor.fetchone()
    lead_type = row[0] if row else "Contact Message"
    status_value = normalize_lead_status(lead_type, new_status)
    archived = 1 if lead_is_archived_status(status_value) else 0
    archived_at_expr = "CURRENT_TIMESTAMP" if archived == 1 else "NULL"

    cursor.execute(f"""
        UPDATE leads
        SET status = ?,
            archived = ?,
            archived_at = {archived_at_expr}
        WHERE id = ?
    """, (status_value, archived, id))

    conn.commit()
    conn.close()
    return redirect(request.referrer or "/admin/leads")


@app.route("/update-lead-note/<int:id>", methods=["POST"])
@requires_auth
def update_lead_note(id):
    note = (request.form.get("note") or "").strip()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE leads
        SET notes = ?
        WHERE id = ?
        """,
        (note, id),
    )
    conn.commit()
    conn.close()
    return redirect(request.referrer or "/admin/leads")


@app.route("/delete-lead/<int:id>", methods=["POST"])
@requires_auth
def delete_lead(id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("DELETE FROM leads WHERE id = ?", (id,))
    conn.commit()
    conn.close()
    return redirect(request.referrer or "/admin/leads")


@app.route("/api/messages/<int:lead_id>/status", methods=["POST"])
@requires_auth
def api_update_message_status(lead_id):
    data = request.get_json(silent=True) or {}
    new_status = (data.get("status") or "").strip()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute("SELECT type FROM leads WHERE id = ?", (lead_id,))
    row = cursor.fetchone()

    if not row:
        conn.close()
        return {"ok": False, "error": "Message not found."}, 404

    lead_type = row["type"] or "Contact Message"
    status_value = normalize_lead_status(lead_type, new_status)
    archived = 1 if lead_is_archived_status(status_value) else 0
    archived_at_expr = "CURRENT_TIMESTAMP" if archived == 1 else "NULL"

    cursor.execute(
        f"""
        UPDATE leads
        SET status = ?,
            archived = ?,
            archived_at = {archived_at_expr}
        WHERE id = ?
        """,
        (status_value, archived, lead_id),
    )

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "id": lead_id,
        "status": status_value,
        "archived": archived,
    }, 200


@app.route("/api/messages/<int:lead_id>/reply", methods=["POST"])
@requires_auth
def api_reply_to_message(lead_id):
    data = request.get_json(silent=True) or {}

    subject = (data.get("subject") or "").strip()
    reply_body = (data.get("reply_body") or "").strip()

    if not reply_body:
        return {
            "ok": False,
            "error": "Please enter a reply message.",
        }, 400

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT id, type, name, email, details, status
        FROM leads
        WHERE id = ?
        """,
        (lead_id,),
    )

    lead = cursor.fetchone()

    if not lead:
        conn.close()
        return {
            "ok": False,
            "error": "Message not found.",
        }, 404

    recipient_email = (lead["email"] or "").strip().lower()

    if not recipient_email or not is_valid_email_address(recipient_email):
        conn.close()
        return {
            "ok": False,
            "error": "This message does not have a valid reply email address.",
        }, 400

    customer_name = (lead["name"] or "there").strip()
    lead_type = lead_category(lead["type"] or "Contact Message")

    if not subject:
        subject = "Re: Your message to The Jukebox Lounge NC"

    email_body = (
        f"Hi {customer_name},\n\n"
        f"{reply_body}\n\n"
        "Best,\n"
        "The Jukebox Lounge NC"
    )

    delivered = send_email(
        subject,
        email_body,
        recipient_email,
    )

    if not delivered:
        conn.close()
        return {
            "ok": False,
            "error": (
                "The reply could not be sent. "
                "Please check the email settings and try again."
            ),
        }, 500

    sent_by = (
        session.get("auth_username")
        or session.get("auth_role")
        or "Dashboard User"
    )

    cursor.execute(
        """
        INSERT INTO message_replies (
            lead_id,
            recipient_email,
            subject,
            reply_body,
            sent_by,
            delivery_status,
            created_at
        )
        VALUES (?, ?, ?, ?, ?, 'Sent', CURRENT_TIMESTAMP)
        """,
        (
            lead_id,
            recipient_email,
            subject,
            reply_body,
            sent_by,
        ),
    )

    if lead_type in ("Contact Message", "Event Suggestion"):
        new_status = "Replied"
    elif lead_type in ("DJ Application", "Vendor Application"):
        new_status = "Contacted"
    else:
        new_status = lead["status"] or "Active"

    cursor.execute(
        """
        UPDATE leads
        SET status = ?
        WHERE id = ?
        """,
        (new_status, lead_id),
    )

    reply_id = cursor.lastrowid

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "reply_id": reply_id,
        "recipient_email": recipient_email,
        "subject": subject,
        "reply_body": reply_body,
        "sent_by": sent_by,
        "status": new_status,
        "message": "Reply sent successfully.",
    }, 200


@app.route("/api/messages/<int:lead_id>/delete", methods=["POST", "DELETE"])
@requires_auth
def api_delete_message(lead_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("DELETE FROM leads WHERE id = ?", (lead_id,))

    if cursor.rowcount == 0:
        conn.close()
        return {"ok": False, "error": "Message not found."}, 404

    conn.commit()
    conn.close()

    return {"ok": True, "deleted_id": lead_id}, 200


@app.route("/api/messages/<int:lead_id>/move-to-contact-log", methods=["POST"])
@requires_auth
def api_move_message_to_contact_log(lead_id):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT id, type, name, email, details, status, notes
        FROM leads
        WHERE id = ?
        """,
        (lead_id,),
    )
    lead = cursor.fetchone()

    if not lead:
        conn.close()
        return {"ok": False, "error": "Message not found."}, 404

    lead_type = lead["type"] or ""
    if lead_category(lead_type) not in ("DJ Application", "Vendor Application"):
        conn.close()
        return {"ok": False, "error": "Only DJ and Vendor applications can move to Contact Log."}, 400

    category = "Talent" if lead_category(lead_type) == "DJ Application" else "Vendor"
    contact_type = "DJ / Band" if category == "Talent" else "Vendor"

    cursor.execute(
        """
        INSERT INTO contact_log (
            source_lead_id,
            category,
            name,
            email,
            phone,
            contact_type,
            details,
            status,
            notes
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            lead["id"],
            category,
            lead["name"] or "",
            lead["email"] or "",
            "",
            contact_type,
            lead["details"] or "",
            "New",
            lead["notes"] or "",
        ),
    )

    cursor.execute(
        """
        UPDATE leads
        SET status = 'Booked',
            archived = 1,
            archived_at = CURRENT_TIMESTAMP
        WHERE id = ?
        """,
        (lead_id,),
    )

    conn.commit()
    contact_id = cursor.lastrowid
    conn.close()

    return {
        "ok": True,
        "message": "Moved to Contact Log.",
        "contact_id": contact_id,
        "archived": 1,
    }, 200



@app.route("/admin/leads/mass-email", methods=["GET", "POST"])
@requires_auth
def mass_email_leads():
    if request.method == "GET":
        return redirect("/admin/leads?msg=Use+Open+in+Gmail+inside+VIP+or+Membership+logs")
    # Disable backend send path for now to avoid production 500s; use Gmail compose workflow.
    return redirect("/admin/leads?msg=Mass+email+is+set+to+Open+in+Gmail+workflow")
    try:
        category = (request.form.get("category") or "").strip()
        subject = (request.form.get("subject") or "").strip()
        body = (request.form.get("body") or "").strip()
        cta_text = (request.form.get("cta_text") or "").strip()
        cta_url = (request.form.get("cta_url") or "").strip()

        if category not in ("VIP Signup", "Membership Signup"):
            return redirect("/admin/leads?msg=Invalid+email+category")
        if not subject or not body:
            t = urllib.parse.quote_plus(category.lower())
            return redirect(f"/admin/leads?type={t}&msg=Subject+and+message+are+required")

        attachments = []
        flyer_inline = None
        files = request.files.getlist("attachments")
        if not files and request.files.get("attachments"):
            files = [request.files.get("attachments")]
        for file in files:
            if not file or not file.filename:
                continue
            filename = os.path.basename(file.filename.strip())
            content = file.read()
            if not content:
                continue
            attachments.append({"filename": filename, "content": content})
        print(f"[mass-email] attachments uploaded={len(attachments)}")

        flyer_file = request.files.get("flyer_image")
        if flyer_file and flyer_file.filename:
            flyer_filename = os.path.basename(flyer_file.filename.strip())
            flyer_content = flyer_file.read()
            flyer_mimetype = (flyer_file.mimetype or "").strip().lower()
            if flyer_content:
                flyer_inline = {
                    "filename": flyer_filename,
                    "content": flyer_content,
                    "mimetype": flyer_mimetype or "image/jpeg",
                }
        print(f"[mass-email] flyer inline uploaded={bool(flyer_inline)}")

        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT DISTINCT LOWER(TRIM(email))
            FROM leads
            WHERE email IS NOT NULL
              AND TRIM(email) <> ''
              AND type = ?
              AND status = 'Active'
            """,
            (category,),
        )
        rows = cursor.fetchall()
        conn.close()

        recipients = [r[0] for r in rows if r and r[0]]
        if not recipients:
            t = urllib.parse.quote_plus(category.lower())
            return redirect(f"/admin/leads?type={t}&msg=No+active+recipients+found")

        sent = 0
        failed = 0
        for recipient in recipients:
            ok = send_email_with_attachments(
                subject,
                body,
                recipient,
                attachments=attachments,
                flyer_inline=flyer_inline,
                cta_text=cta_text,
                cta_url=cta_url,
            )
            if ok:
                sent += 1
            else:
                failed += 1

        conn = sqlite3.connect(DB_PATH)
        cursor = conn.cursor()
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS mass_email_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                category TEXT,
                subject TEXT,
                recipients_count INTEGER DEFAULT 0,
                attachments_count INTEGER DEFAULT 0,
                sent_count INTEGER DEFAULT 0,
                failed_count INTEGER DEFAULT 0,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO mass_email_log (category, subject, recipients_count, attachments_count, sent_count, failed_count)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (category, subject, len(recipients), len(attachments), sent, failed),
        )
        conn.commit()
        conn.close()

        t = urllib.parse.quote_plus(category.lower())
        msg = urllib.parse.quote_plus(f"Mass email complete: sent {sent}, failed {failed}.")
        return redirect(f"/admin/leads?type={t}&msg={msg}")
    except Exception as exc:
        print("[mass-email] route failed:", exc)
        traceback.print_exc()
        fallback_category = (request.form.get("category") or "VIP Signup").strip().lower()
        t = urllib.parse.quote_plus(fallback_category)
        err = urllib.parse.quote_plus(f"Mass email failed: {str(exc)[:120]}")
        return redirect(f"/admin/leads?type={t}&msg={err}")


@app.route("/admin/leads")
@requires_auth
def admin_leads():
    type_filter = (request.args.get("type") or "").strip().lower()
    status_filter = (request.args.get("status") or "").strip()
    q = (request.args.get("q") or "").strip().lower()
    show_archived = (request.args.get("show_archived") or "0").strip() in ("1", "true", "yes")
    msg = (request.args.get("msg") or "").strip()

    # Normalize common filter aliases so VIP/Membership logs always resolve.
    if "vip" in type_filter:
        type_filter = "vip signup"
    elif "membership" in type_filter:
        type_filter = "membership signup"
    elif "vendor" in type_filter:
        type_filter = "vendor application"
    elif "dj" in type_filter or "band" in type_filter:
        type_filter = "dj application"
    elif "inquir" in type_filter or "contact" in type_filter:
        type_filter = "contact message"

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    # Be resilient to older live schemas that may not yet have new columns.
    cursor.execute("PRAGMA table_info(leads)")
    lead_columns = {r[1] for r in cursor.fetchall()}
    has_archived = "archived" in lead_columns
    has_created_at = "created_at" in lead_columns
    has_notes = "notes" in lead_columns

    archived_expr = "COALESCE(archived, 0)" if has_archived else "0"
    created_expr = "COALESCE(created_at, '')" if has_created_at else "''"
    notes_expr = "COALESCE(notes, '')" if has_notes else "''"

    cursor.execute(
        f"""
        SELECT id, type, name, email, details, status, {archived_expr}, {created_expr}, {notes_expr}
        FROM leads
        ORDER BY id DESC
        """
    )
    rows = cursor.fetchall()
    mass_email_logs = []
    try:
        if type_filter in ("vip signup", "membership signup"):
            target_category = "VIP Signup" if type_filter == "vip signup" else "Membership Signup"
            cursor.execute(
                """
                SELECT category, subject, recipients_count, attachments_count, sent_count, failed_count, created_at
                FROM mass_email_log
                WHERE category = ?
                ORDER BY id DESC
                LIMIT 10
                """,
                (target_category,),
            )
        else:
            cursor.execute(
                """
                SELECT category, subject, recipients_count, attachments_count, sent_count, failed_count, created_at
                FROM mass_email_log
                ORDER BY id DESC
                LIMIT 10
                """
            )
        mass_email_logs = cursor.fetchall()
    except sqlite3.OperationalError as exc:
        print("[admin-leads] mass_email_log read skipped:", exc)
        mass_email_logs = []
    conn.close()

    filtered = []
    for r in rows:
        category = lead_category(r[1])
        archived = int(r[6] or 0)
        if not show_archived and archived == 1:
            continue
        if type_filter and type_filter != category.lower():
            continue
        if status_filter and r[5] != status_filter:
            continue
        search_blob = f"{r[2]} {r[3]} {r[4]}".lower()
        if q and q not in search_blob:
            continue
        filtered.append(
            {
                "id": r[0],
                "category": category,
                "type": r[1],
                "name": r[2],
                "email": r[3],
                "details": r[4],
                "status": r[5],
                "archived": archived,
                "created_at": r[7],
                "notes": r[8],
                "allowed_statuses": LEAD_STATUS_MAP.get(category, ("New",)),
            }
        )

    application_mode = type_filter in ("dj application", "vendor application")
    mass_email_mode = type_filter in ("vip signup", "membership signup")
    mass_email_recipients = []
    if mass_email_mode:
        target_category = "VIP Signup" if type_filter == "vip signup" else "Membership Signup"

        # Primary: active recipients only (case-insensitive)
        for lead in filtered:
            if lead["category"] != target_category:
                continue
            if (lead["status"] or "").strip().lower() != "active":
                continue
            email = (lead["email"] or "").strip().lower()
            if email and email not in mass_email_recipients:
                mass_email_recipients.append(email)

        # Fallback: if none marked Active, use non-archived rows for that same log.
        if not mass_email_recipients:
            for lead in filtered:
                if lead["category"] != target_category:
                    continue
                if int(lead.get("archived", 0)) == 1:
                    continue
                email = (lead["email"] or "").strip().lower()
                if email and email not in mass_email_recipients:
                    mass_email_recipients.append(email)
    vip_active_count = 0
    membership_active_count = 0
    for lead in filtered:
        if lead["category"] == "VIP Signup" and lead["status"] == "Active":
            vip_active_count += 1
        if lead["category"] == "Membership Signup" and lead["status"] == "Active":
            membership_active_count += 1

    return render_template(
        "admin_leads.html",
        leads=filtered,
        type_filter=type_filter,
        status_filter=status_filter,
        q=q,
        show_archived=show_archived,
        application_mode=application_mode,
        mass_email_mode=mass_email_mode,
        msg=msg,
        mass_email_logs=mass_email_logs,
        vip_active_count=vip_active_count,
        membership_active_count=membership_active_count,
        mass_email_recipients=mass_email_recipients,
    )


@app.route("/admin/event/<path:event_name>/customers")
@requires_auth
def admin_event_customers(event_name):
    decoded = urllib.parse.unquote(event_name).strip()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT id, COALESCE(name, ''), COALESCE(email, ''), COALESCE(ticket_id, ''),
               COALESCE(ticket_type, ''), COALESCE(payment_id, ''), COALESCE(status, 'not_checked_in'),
               COALESCE(checked_in, 0)
        FROM event_tickets
        WHERE COALESCE(event_name, 'Battle of the DJs') = ?
        ORDER BY id DESC
        """,
        (decoded,),
    )
    rows = cursor.fetchall()
    conn.close()
    customers = [
        {
            "id": r[0],
            "customer": r[1] or r[2],
            "email": r[2],
            "ticket_id": r[3],
            "ticket_type": r[4],
            "payment_id": r[5],
            "checked_in": int(r[7] or 0) == 1 or (r[6] == "checked_in"),
        }
        for r in rows
    ]
    return render_template("admin_event_customers.html", event_name=decoded, customers=customers)


@app.route("/admin/ticket/<int:ticket_row_id>/checkin", methods=["POST"])
@requires_auth
def admin_toggle_checkin(ticket_row_id):
    checked = (request.form.get("checked") or "0").strip() in ("1", "true", "yes")
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    if checked:
        cursor.execute(
            """
            UPDATE event_tickets
            SET checked_in = 1, status = 'checked_in', checked_in_at = CURRENT_TIMESTAMP
            WHERE id = ? AND LOWER(TRIM(COALESCE(status, ''))) NOT IN ('voided', 'cancelled', 'canceled') AND LOWER(TRIM(COALESCE(refund_status, ''))) NOT IN ('refund pending', 'pending', 'refunded', 'partially refunded')
            """,
            (ticket_row_id,),
        )
    else:
        cursor.execute(
            """
            UPDATE event_tickets
            SET checked_in = 0, status = 'not_checked_in', checked_in_at = NULL
            WHERE id = ? AND LOWER(TRIM(COALESCE(status, ''))) NOT IN ('voided', 'cancelled', 'canceled') AND LOWER(TRIM(COALESCE(refund_status, ''))) NOT IN ('refund pending', 'pending', 'refunded', 'partially refunded')
            """,
            (ticket_row_id,),
        )
    conn.commit()
    conn.close()
    return redirect(request.referrer or "/events")


@app.route("/admin/system-health")
@requires_auth
def admin_system_health():
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    # Discover potential legacy ticket tables/sources
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
    all_tables = [r[0] for r in cursor.fetchall()]
    ticket_like_tables = [t for t in all_tables if "ticket" in t.lower()]
    legacy_ticket_tables = [t for t in ticket_like_tables if t != "event_tickets"]

    # Unified source metrics (event_tickets only)
    cursor.execute("SELECT COUNT(*) FROM event_tickets")
    tickets_total = int(cursor.fetchone()[0] or 0)

    cursor.execute(
        """
        SELECT COALESCE(event_name, ''), COUNT(*)
        FROM event_tickets
        GROUP BY COALESCE(event_name, '')
        ORDER BY COALESCE(event_name, '')
        """
    )
    tickets_by_event = [
        {"event_name": (r[0] or ""), "count": int(r[1] or 0)}
        for r in cursor.fetchall()
    ]

    cursor.execute("SELECT COUNT(*) FROM event_tickets WHERE COALESCE(TRIM(email), '') = ''")
    tickets_missing_email = int(cursor.fetchone()[0] or 0)

    cursor.execute("SELECT COUNT(*) FROM event_tickets WHERE COALESCE(TRIM(event_name), '') = ''")
    tickets_missing_event = int(cursor.fetchone()[0] or 0)

    cursor.execute("SELECT COUNT(*) FROM event_tickets WHERE COALESCE(checked_in, 0) = 1 OR status = 'checked_in'")
    checkin_true_count = int(cursor.fetchone()[0] or 0)

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM event_tickets
        WHERE COALESCE(checked_in, 0) = 0 AND COALESCE(status, 'not_checked_in') != 'checked_in'
        """
    )
    checkin_false_count = int(cursor.fetchone()[0] or 0)

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM event_tickets
        WHERE COALESCE(TRIM(ticket_id), '') = ''
           OR COALESCE(TRIM(payment_id), '') = ''
           OR COALESCE(TRIM(ticket_type), '') = ''
        """
    )
    orphan_records_count = int(cursor.fetchone()[0] or 0)

    conn.close()

    # Lock is about live query behavior, not table existence.
    legacy_live_query_routes = []  # keep empty once all live paths are event_tickets-only
    source_of_truth_locked = len(legacy_live_query_routes) == 0
    inconsistency_detected = (
        (not source_of_truth_locked)
        or tickets_missing_email > 0
        or tickets_missing_event > 0
        or orphan_records_count > 0
    )
    if inconsistency_detected:
        print("SYSTEM DATA INCONSISTENCY DETECTED")

    return {
        "tickets_total": tickets_total,
        "tickets_by_event": tickets_by_event,
        "tickets_missing_email": tickets_missing_email,
        "tickets_missing_event": tickets_missing_event,
        "checkin_true_count": checkin_true_count,
        "checkin_false_count": checkin_false_count,
        "orphan_records_count": orphan_records_count,
        "source_of_truth_table": "event_tickets",
        "source_of_truth_locked": source_of_truth_locked,
        "ticket_like_tables_found": ticket_like_tables,
        "legacy_ticket_tables_found": legacy_ticket_tables,
        "legacy_live_query_routes": legacy_live_query_routes,
        "warning": "SYSTEM DATA INCONSISTENCY DETECTED" if inconsistency_detected else "",
    }


@app.route("/tickets/checkout")
def tickets_checkout():
    event = events_data[0] if events_data else {}
    payment_links = {
        "early_bird": {
            "label": "Early Bird",
            "amount_cents": 1300,
            "url": event.get("early_link", ""),
        },
        "general_admission": {
            "label": "General Admission",
            "amount_cents": 1800,
            "url": event.get("ga_link", ""),
        },
        "vip_section": {
            "label": "VIP Section",
            "amount_cents": 17500,
            "url": event.get("vip_link", ""),
        },
        "dj_vip_section": {
            "label": "DJ VIP Section",
            "amount_cents": 20000,
            "url": event.get("booth_link", ""),
        },
    }
    return render_template("tickets_checkout.html", payment_links=payment_links)


@app.route("/api/tickets/public-config")
def tickets_public_config():
    return {
        "applicationId": SQUARE_APPLICATION_ID,
        "locationId": SQUARE_LOCATION_ID,
        "squareEnv": SQUARE_ENV,
        "ticketTypes": WEB_TICKET_TYPES,
    }


@app.route("/api/tickets/purchase", methods=["POST"])
def tickets_purchase():
    return {"success": False, "error": "Embedded checkout is disabled. Use Square payment links."}, 410


@app.route("/checkin/<ticket_id>")
@requires_roles("admin", "manager", "door")
def checkin(ticket_id):
    import sqlite3
    from urllib.parse import unquote
    normalized_ticket_id = (ticket_id or "").strip()
    normalized_ticket_id = unquote(normalized_ticket_id)
    if "/checkin/" in normalized_ticket_id:
        normalized_ticket_id = normalized_ticket_id.split("/checkin/")[-1].strip()
    normalized_ticket_id = normalized_ticket_id.split("?")[0].strip().strip("/")
    print("SCANNING:", normalized_ticket_id)

    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.execute("BEGIN IMMEDIATE")
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT
            id,
            ticket_id,
            status,
            checked_in,
            payment_id,
            created_at,
            event_name,
            event_date,
            COALESCE(free_shot_eligible, 0),
            COALESCE(refund_status, 'Not Refunded')
        FROM event_tickets
        WHERE ticket_id = ?
        """,
        (normalized_ticket_id,),
    )
    row = cursor.fetchone()
    print("FOUND IN DB:", row)

    if not row:
        conn.close()
        return render_template("checkin_result.html", status="invalid")

    current_status = (row[2] or "").lower()
    checked_in_flag = int(row[3] or 0)
    event_name = str(row[6] or "").strip()
    event_date = str(row[7] or "").strip()

    role = (session.get("auth_role") or "").strip().lower()
    if role == "door":
        selected_event = (session.get("checkin_event") or "").strip()

        if not selected_event:
            conn.close()
            return (
                "Please select an event on the check-in page before scanning tickets.",
                403,
            )

        if event_name != selected_event:
            conn.close()
            return (
                "This ticket belongs to a different event. "
                "No check-in was recorded.",
                403,
            )
    free_shot_eligible = int(row[8] or 0) == 1
    refund_status = (row[9] or "Not Refunded").strip().lower()

    if refund_status in {
        "refund pending",
        "pending",
        "refunded",
        "partially refunded",
    }:
        conn.close()
        return render_template(
            "checkin_result.html",
            status="refunded",
        )

    if current_status.strip() in {"voided", "cancelled", "canceled"}:
        conn.close()
        return render_template("checkin_result.html", status="invalid")

    if current_status == "checked_in" or checked_in_flag == 1:
        conn.close()
        return render_template("checkin_result.html", status="already_checked_in")

    cursor.execute(
        """
        UPDATE event_tickets
        SET status = 'checked_in',
            checked_in = 1,
            checked_in_count = MAX(1, COALESCE((
                SELECT guests_per_ticket
                FROM event_ticket_rules
                WHERE LOWER(TRIM(event_name)) =
                      LOWER(TRIM(event_tickets.event_name))
                  AND LOWER(TRIM(ticket_type)) =
                      LOWER(TRIM(event_tickets.ticket_type))
                LIMIT 1
            ), 1)),
            checked_in_at = CURRENT_TIMESTAMP
        WHERE ticket_id = ?
        """,
        (normalized_ticket_id,),
    )
    conn.commit()
    conn.close()

    return render_template(
        "checkin_result.html",
        status="success",
        event_name=event_name,
        event_date=event_date,
        free_shot_eligible=free_shot_eligible,
    )


@app.route("/tickets/admin")
@requires_auth
def tickets_admin():
    print(f"[tickets_admin] using database: {DB_PATH}")
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    status_filter = (request.args.get("status") or "").strip().lower()
    if status_filter == "used":
        cursor.execute(
            """
            SELECT id, name, email, ticket_type, amount_cents, ticket_id, status, payment_id, qr_url, checkin_url, created_at
            FROM event_tickets
            WHERE status = 'checked_in'
            ORDER BY id DESC
            """
        )
    elif status_filter == "unused":
        cursor.execute(
            """
            SELECT id, name, email, ticket_type, amount_cents, ticket_id, status, payment_id, qr_url, checkin_url, created_at
            FROM event_tickets
            WHERE status != 'checked_in'
            ORDER BY id DESC
            """
        )
    else:
        cursor.execute(
            """
            SELECT id, name, email, ticket_type, amount_cents, ticket_id, status, payment_id, qr_url, checkin_url, created_at
            FROM event_tickets
            ORDER BY id DESC
            """
        )
    tickets = cursor.fetchall()
    print(f"[tickets_admin] rows fetched: {len(tickets)}")
    conn.close()
    return render_template("tickets_admin.html", tickets=tickets, status_filter=status_filter)


@app.route("/admin/backfill")
@requires_roles("admin")
def run_backfill():
    """
    Temporary admin route to backfill completed Square payments into event_tickets
    using the same database file as the Flask app.
    """
    print("=== BACKFILL DEBUG START ===")

    print("TOKEN EXISTS:", bool(os.getenv("SQUARE_ACCESS_TOKEN")))
    print("LOCATION:", os.getenv("SQUARE_LOCATION_ID"))

    url = "https://connect.squareup.com/v2/payments"

    headers = {
        "Authorization": f"Bearer {os.getenv('SQUARE_ACCESS_TOKEN')}",
        "Content-Type": "application/json"
    }

    params = {
        "location_id": os.getenv("SQUARE_LOCATION_ID"),
        "limit": 100
    }

    response = requests.get(url, headers=headers, params=params)

    print("STATUS CODE:", response.status_code)
    print("RAW RESPONSE:", response.text[:500])  # first 500 chars

    data = response.json()
    payments = data.get("payments", [])

    print("PAYMENTS FOUND:", len(payments))
    print("=== BACKFILL DEBUG END ===")

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    created = 0
    skipped = 0

    for payment in payments:
        payment_id = (payment.get("id") or "").strip()
        status = (payment.get("status") or "").strip().upper()
        amount_cents = int(payment.get("amount_money", {}).get("amount") or 0)
        email = (payment.get("buyer_email_address") or "").strip()

        if status != "COMPLETED" or not payment_id:
            continue

        if already_logged_payment(cursor, payment_id):
            skipped += 1
            continue

        if find_website_ticket_order(cursor, payment):
            continue

        mixed_result = process_mixed_square_payment(
            cursor, payment, amount_cents, email
        )

        if mixed_result is not None:
            conn.commit()

            if mixed_result["status"] == "processed":
                created += 1
            elif mixed_result["status"] == "duplicate":
                skipped += 1

            continue

        ticket_ids = create_ticket_from_square_payment(cursor, payment, amount_cents, email) or []
        ticket_hit = apply_ticket_sale_from_square(cursor, payment)
        membership_hit = False if (ticket_ids or ticket_hit) else apply_membership_from_square(
            cursor,
            payment,
            amount_cents,
            " ".join(
                str(part).strip().lower()
                for part in (
                    payment.get("note", ""),
                    payment.get("reference_id", ""),
                    payment.get("receipt_number", ""),
                )
                if part
            ),
            email,
        )

        if ticket_ids:
            send_tickets_email_bundle(cursor, payment_id, email, event_name_from_payment(payment))

        if ticket_hit or membership_hit or ticket_ids:
            log_square_payment(
                cursor,
                payment_id,
                "ticket" if (ticket_hit or ticket_ids) else "membership",
                amount_cents,
                square_tip_cents(payment),
            )
            created += 1

    conn.commit()
    conn.close()
    return f"Backfill complete. Created: {created}, Skipped duplicates: {skipped}", 200


@app.route("/admin/rebuild-ticket-data", methods=["GET", "POST"])
@requires_roles("admin")
def rebuild_ticket_data():
    """
    One-click cleanup + resync for ticket/membership metrics.
    Clears derived ticket rows and ticket/membership payment logs, then re-syncs from Square.
    """
    # Payment classification is handled by Square sync.

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("BEGIN IMMEDIATE")

    cursor.execute("""
        SELECT COUNT(*)
        FROM square_payment_log
        WHERE LOWER(category) = 'mixed'
    """)

    mixed_count = int(cursor.fetchone()[0] or 0)

    if mixed_count:
        conn.rollback()
        conn.close()

        return {
            "status": "blocked",
            "message": (
                "Ticket rebuild blocked to protect mixed-payment "
                "ticket and merchandise allocations."
            ),
            "mixed_payments": mixed_count,
        }, 409

    cursor.execute("DELETE FROM event_tickets")
    cursor.execute("DELETE FROM square_payment_log WHERE category IN ('ticket','membership')")
    cursor.execute("UPDATE ticket_types SET sold = 0")
    conn.commit()
    conn.close()

    summary = sync_square_payments(
        limit=SQUARE_SYNC_LIMIT,
        full_resync=False,
        include_diagnostics=True,
    )
    return {
        "status": "ok",
        "message": "Rebuild complete",
        "processed": summary["processed"],
        "tickets": summary["tickets"],
        "memberships": summary["memberships"],
        "duplicates": summary["duplicates"],
        "unmatched": summary["unmatched"],
        "details": summary["details"],
    }, 200


@app.route("/debug/tickets")
def debug_tickets():
    import sqlite3
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("SELECT ticket_id FROM event_tickets LIMIT 10")
    rows = cursor.fetchall()

    conn.close()
    return {"tickets": rows}


@app.route("/debug/square")
def debug_square():
    import sqlite3
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute("SELECT * FROM square_payment_log LIMIT 10")
    rows = cursor.fetchall()

    conn.close()

    return {"square_payments": rows}


@app.route("/debug-ticket/<ticket_id>")
@requires_roles("admin")
def debug_ticket(ticket_id):
    import sqlite3
    from urllib.parse import unquote
    raw_ticket_id = ticket_id
    normalized_ticket_id = unquote((ticket_id or "").strip())
    if "/checkin/" in normalized_ticket_id:
        normalized_ticket_id = normalized_ticket_id.split("/checkin/")[-1].strip()
    normalized_ticket_id = normalized_ticket_id.split("?")[0].strip().strip("/")

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT id, name, email, ticket_type, ticket_id, status, payment_id, checkin_url, qr_url, created_at
        FROM event_tickets
        WHERE ticket_id = ?
        LIMIT 1
        """,
        (normalized_ticket_id,),
    )
    row = cursor.fetchone()
    conn.close()

    return {
        "ticket_id": raw_ticket_id,
        "normalized_ticket_id": normalized_ticket_id,
        "exists": bool(row),
        "raw_db_record": row,
    }


@app.route("/tickets/<email>")
@requires_roles("admin", "manager")
def tickets_by_email(email):
    normalized_email = (email or "").strip().lower()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT ticket_id, ticket_type, qr_url
        FROM event_tickets
        WHERE LOWER(email) = ?
        ORDER BY id DESC
        """,
        (normalized_email,),
    )
    rows = cursor.fetchall()
    conn.close()
    return {
        "email": normalized_email,
        "tickets": [
            {
                "ticket_id": row[0],
                "ticket_type": row[1],
                "qr_url": row[2],
            }
            for row in rows
        ],
    }


@app.route("/admin/resend-all-tickets")
@requires_roles("admin")
def resend_all_tickets():
    force = (request.args.get("force") or "0").strip() in ("1", "true", "yes")
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    recovered = recover_missing_tickets(cursor)
    conn.commit()

    grouped = load_customer_tickets(cursor, include_checked_in=force)
    emails_sent = 0
    tickets_processed = 0
    failures = []

    for email, tickets in grouped.items():
        ok = send_tickets_email_for_customer(email, tickets, "Your Jukebox Lounge QR Tickets")
        if ok:
            emails_sent += 1
            tickets_processed += len(tickets)
        else:
            failures.append(email)

    conn.close()
    return {
        "emails_sent": emails_sent,
        "tickets_processed": tickets_processed,
        "failures": failures,
        "recovered_tickets": recovered,
        "forced": force,
    }


@app.route("/admin/resend/<path:email>")
@requires_auth
def resend_customer_tickets(email):
    force = (request.args.get("force") or "0").strip() in ("1", "true", "yes")
    target_email = (email or "").strip().lower()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    grouped = load_customer_tickets(cursor, include_checked_in=force, target_email=target_email)
    tickets = grouped.get(target_email, [])
    if not tickets:
        conn.close()
        return {
            "email": target_email,
            "emails_sent": 0,
            "tickets_processed": 0,
            "failures": [],
            "message": "No tickets found for customer",
            "forced": force,
        }

    ok = send_tickets_email_for_customer(target_email, tickets, "Your Jukebox Lounge QR Tickets")
    conn.close()
    return {
        "email": target_email,
        "emails_sent": 1 if ok else 0,
        "tickets_processed": len(tickets) if ok else 0,
        "failures": [] if ok else [target_email],
        "forced": force,
    }


@app.route('/scan')
@requires_roles("admin", "manager", "door")
def scan():
    role = (session.get("auth_role") or "").strip().lower()
    selected_event = (session.get("checkin_event") or "").strip()

    if role == "door" and not selected_event:
        return redirect(url_for("checkin_page", msg="Please select an event before scanning tickets."))

    return render_template(
        "scan.html",
        selected_event=selected_event,
        role=role,
    )


@app.route('/admin/generate-qr/<ticket_id>')
@requires_roles("admin", "manager")
def generate_qr(ticket_id):
    import qrcode
    from io import BytesIO
    from flask import send_file
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT ticket_id FROM event_tickets WHERE ticket_id = ?",
        ((ticket_id or "").strip(),),
    )
    row = cursor.fetchone()
    conn.close()
    if not row:
        return "Ticket not found", 404

    stored_ticket_id = row[0]
    url = f"https://www.jukeboxloungenc.com/checkin/{stored_ticket_id}"

    img = qrcode.make(url)
    buf = BytesIO()
    img.save(buf)
    buf.seek(0)

    return send_file(buf, mimetype='image/png')


@app.route('/qr/<ticket_id>')
def qr(ticket_id):
    import qrcode
    from io import BytesIO
    from flask import send_file
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT ticket_id FROM event_tickets WHERE ticket_id = ?",
        ((ticket_id or "").strip(),),
    )
    row = cursor.fetchone()
    conn.close()
    if not row:
        return "Ticket not found", 404

    stored_ticket_id = row[0]
    url = f"https://www.jukeboxloungenc.com/checkin/{stored_ticket_id}"
    img = qrcode.make(url)

    buf = BytesIO()
    img.save(buf, format="PNG")
    buf.seek(0)

    return send_file(buf, mimetype='image/png')


@app.route("/admin/dashboard-redesign")
@requires_auth
def admin_dashboard_redesign_redirect():
    return redirect(url_for("dashboard"))


def admin_dashboard_redesign():
    metrics, events, dashboard_preview_summary = get_live_dashboard_data()

    # Exclude expired Friday Reset dates from the main lineup.
    events = [
        event for event in events
        if (
            (event.get("name") or "").strip().lower()
            != "the friday reset"
            or (
                parse_event_date_value(event.get("date"))
                is not None
                and parse_event_date_value(event.get("date"))
                >= date.today()
            )
        )
    ]


    # VIP email count is distinct active addresses. The event count stays
    # aligned with the upcoming lineup rendered on this page.
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    total_events_count = cur.execute("""
        SELECT COUNT(*)
        FROM events
    """).fetchone()[0] or 0

    vip_email_count = cur.execute("""
        SELECT COUNT(DISTINCT LOWER(TRIM(email)))
        FROM leads
        WHERE type = 'VIP Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(archived, 0) = 0
          AND email IS NOT NULL
          AND TRIM(email) <> ''
    """).fetchone()[0] or 0

    conn.close()

    dashboard_preview_summary["total_events_count"] = int(total_events_count)
    dashboard_preview_summary["upcoming_events_count"] = len(events)

    metrics["vip_email_count"] = int(vip_email_count)
    metrics["vip_count"] = int(vip_email_count)
    metrics["vip_signups"] = int(vip_email_count)


    preview_tickets_sold = metrics.get("single_tickets", 0)
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM leads
        WHERE type = 'Membership Signup'
          AND status = 'Active'
        """
    )
    membership_log_count = int(cursor.fetchone()[0] or 0)

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'VIP Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    vip_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'Membership Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    membership_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    cursor.execute(
        """
        SELECT id, name, username, role, active, created_at
        FROM staff_users
        ORDER BY active DESC, name COLLATE NOCASE ASC
        """
    )
    staff_users = [
        {
            "id": row[0],
            "name": row[1],
            "username": row[2],
            "role": row[3],
            "active": int(row[4] or 0),
            "created_at": row[5],
        }
        for row in cursor.fetchall()
    ]

    cursor.execute(
        """
        SELECT
            SUM(CASE WHEN LOWER(COALESCE(category, '')) = 'talent' THEN 1 ELSE 0 END) AS talent_count,
            SUM(CASE WHEN LOWER(COALESCE(category, '')) = 'vendor' THEN 1 ELSE 0 END) AS vendor_count,
            COUNT(*) AS total_count
        FROM contact_log
        WHERE LOWER(COALESCE(status, '')) <> 'archived'
        """
    )
    contact_log_counts = cursor.fetchone() or (0, 0, 0)

    dashboard_overview = {
        "active_messages": int(metrics.get("contact_messages", 0) or 0)
            + int(metrics.get("event_suggestions", 0) or 0)
            + int(metrics.get("vendor_applications", 0) or 0)
            + int(metrics.get("dj_applications", 0) or 0),
        "talent_contacts": int(contact_log_counts[0] or 0),
        "vendor_contacts": int(contact_log_counts[1] or 0),
        "total_contacts": int(contact_log_counts[2] or 0),
    }

    # ---------------------------------------------------------
    # MAIN DASHBOARD KPI BREAKDOWNS
    # Keep these calculations aligned with get_live_dashboard_data()
    # so every popup reconciles to the KPI shown on the dashboard.
    # ---------------------------------------------------------

    def dashboard_count_rows(query, params=()):
        cursor.execute(query, params)
        return {
            str(row[0] or "Unknown"): int(row[1] or 0)
            for row in cursor.fetchall()
        }

    def dashboard_money_rows(query, params=()):
        cursor.execute(query, params)
        return {
            str(row[0] or "Unknown"): float(row[1] or 0)
            for row in cursor.fetchall()
        }

    def combine_breakdown_maps(*maps):
        combined = {}

        for item_map in maps:
            for label, value in item_map.items():
                combined[label] = combined.get(label, 0) + value

        return combined

    def sorted_breakdown_rows(item_map):
        return [
            {
                "label": label,
                "value": value,
            }
            for label, value in sorted(
                item_map.items(),
                key=lambda item: (-item[1], item[0].lower()),
            )
            if abs(float(value or 0)) > 0.000001
        ]

    # General ticket rows already stored in event_tickets.
    general_online_by_event = dashboard_count_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COUNT(*) AS quantity
        FROM event_tickets
        WHERE LOWER(COALESCE(ticket_type, '')) NOT LIKE '%vip%'
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    # The main KPI also counts cash/door quantities stored directly
    # in event_cash_revenue.
    general_cash_by_event = dashboard_count_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COALESCE(SUM(quantity), 0) AS quantity
        FROM event_cash_revenue
        WHERE LOWER(COALESCE(category, '')) LIKE '%cash%'
           OR LOWER(COALESCE(category, '')) LIKE '%door%'
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    general_tickets_by_event = combine_breakdown_maps(
        general_online_by_event,
        general_cash_by_event,
    )

    vip_tickets_by_event = dashboard_count_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COUNT(*) AS quantity
        FROM event_tickets
        WHERE LOWER(COALESCE(ticket_type, '')) LIKE '%vip%'
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    all_online_tickets_by_event = dashboard_count_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COUNT(*) AS quantity
        FROM event_tickets
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    total_tickets_by_event = combine_breakdown_maps(
        all_online_tickets_by_event,
        general_cash_by_event,
    )

    online_ticket_revenue_by_event = dashboard_money_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COALESCE(
                SUM(
                    MAX(
                        COALESCE(amount_cents, 0)
                        - COALESCE(refunded_amount_cents, 0),
                        0
                    )
                ),
                0
            ) / 100.0 AS revenue
        FROM event_tickets
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    cash_ticket_revenue_by_event = dashboard_money_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COALESCE(SUM(amount_cents), 0) / 100.0 AS revenue
        FROM event_cash_revenue
        WHERE
            LOWER(COALESCE(category, '')) <> 'comp'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%donation%'
            AND LOWER(COALESCE(notes, '')) NOT LIKE '%donation%'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%vendor%'
            AND LOWER(COALESCE(notes, '')) NOT LIKE '%vendor%'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%sponsor%'
            AND LOWER(COALESCE(notes, '')) NOT LIKE '%sponsor%'
            AND LOWER(COALESCE(category, '')) NOT LIKE '%other%'
            AND (
                LOWER(COALESCE(category, '')) LIKE '%cash%'
                OR LOWER(COALESCE(category, '')) LIKE '%door%'
                OR LOWER(COALESCE(category, '')) LIKE '%ticket%'
                OR LOWER(COALESCE(notes, '')) LIKE '%door%'
                OR LOWER(COALESCE(notes, '')) LIKE '%ticket%'
                OR COALESCE(quantity, 0) > 0
            )
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    ticket_revenue_by_event = combine_breakdown_maps(
        online_ticket_revenue_by_event,
        cash_ticket_revenue_by_event,
    )

    donations_by_event = dashboard_money_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COALESCE(SUM(amount_cents), 0) / 100.0 AS revenue
        FROM event_cash_revenue
        WHERE LOWER(COALESCE(category, '')) LIKE '%donation%'
           OR LOWER(COALESCE(notes, '')) LIKE '%donation%'
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    # Rebuild "other manual revenue" by event using the same components
    # used by the main KPI.
    manual_non_comp_by_event = dashboard_money_rows(
        """
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            COALESCE(SUM(amount_cents), 0) / 100.0 AS revenue
        FROM event_cash_revenue
        WHERE LOWER(COALESCE(category, '')) <> 'comp'
        GROUP BY COALESCE(event_name, 'Unknown')
        """
    )

    other_manual_by_event = {}

    all_manual_event_names = set(manual_non_comp_by_event)
    all_manual_event_names.update(cash_ticket_revenue_by_event)
    all_manual_event_names.update(donations_by_event)

    for event_name in all_manual_event_names:
        value = (
            float(manual_non_comp_by_event.get(event_name, 0) or 0)
            - float(cash_ticket_revenue_by_event.get(event_name, 0) or 0)
            - float(donations_by_event.get(event_name, 0) or 0)
        )

        if abs(value) > 0.000001:
            other_manual_by_event[event_name] = value

    cursor.execute(
        """
        SELECT COALESCE(SUM(tip_cents), 0) / 100.0
        FROM square_payment_log
        """
    )
    square_tips_total = float(cursor.fetchone()[0] or 0)

    tips_other_rows = []

    if square_tips_total:
        tips_other_rows.append({
            "label": "Square Tips",
            "value": square_tips_total,
        })

    for row in sorted_breakdown_rows(other_manual_by_event):
        tips_other_rows.append({
            "label": f"{row['label']} — Other / Manual",
            "value": row["value"],
        })

    # VIP Email List — group active subscribers by signup month.
    cursor.execute(
        """
        SELECT
            CASE
                WHEN created_at IS NULL OR TRIM(created_at) = ''
                    THEN 'Date Unknown'
                ELSE strftime('%Y-%m', created_at)
            END AS signup_month,
            COUNT(DISTINCT LOWER(TRIM(email))) AS subscriber_count
        FROM leads
        WHERE type = 'VIP Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(archived, 0) = 0
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        GROUP BY signup_month
        ORDER BY signup_month DESC
        """
    )

    vip_email_rows = []

    for row in cursor.fetchall():
        raw_month = str(row[0] or "Date Unknown")

        if raw_month != "Date Unknown":
            try:
                from datetime import datetime
                month_label = datetime.strptime(
                    raw_month,
                    "%Y-%m"
                ).strftime("%B %Y")
            except Exception:
                month_label = raw_month
        else:
            month_label = raw_month

        vip_email_rows.append({
            "label": month_label,
            "value": int(row[1] or 0),
        })

    # Active paid memberships by membership group.
    cursor.execute(
        """
        SELECT
            CASE
                WHEN LOWER(COALESCE(membership_group, 'circle')) = 'original'
                    THEN 'Jukebox Circle Originals'
                ELSE 'Jukebox Circle Members'
            END AS membership_type,
            COUNT(*) AS member_count
        FROM memberships
        WHERE LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(amount, 0) > 0
        GROUP BY membership_type
        ORDER BY member_count DESC
        """
    )

    membership_rows = [
        {
            "label": str(row[0] or "Membership"),
            "value": int(row[1] or 0),
        }
        for row in cursor.fetchall()
    ]

    # Collected membership revenue by month.
    cursor.execute(
        """
        SELECT
            CASE
                WHEN COALESCE(
                    NULLIF(TRIM(paid_at), ''),
                    NULLIF(TRIM(created_at), '')
                ) IS NULL
                    THEN 'Date Unknown'
                ELSE strftime(
                    '%Y-%m',
                    COALESCE(
                        NULLIF(TRIM(paid_at), ''),
                        NULLIF(TRIM(created_at), '')
                    )
                )
            END AS revenue_month,
            COALESCE(SUM(amount_cents), 0) / 100.0 AS revenue
        FROM membership_payments
        WHERE COALESCE(amount_cents, 0) > 0
        GROUP BY revenue_month
        ORDER BY
            CASE
                WHEN revenue_month = 'Date Unknown' THEN 1
                ELSE 0
            END,
            revenue_month DESC
        """
    )

    membership_revenue_rows = []

    for row in cursor.fetchall():
        raw_month = str(row[0] or "Date Unknown")

        if raw_month != "Date Unknown":
            try:
                month_label = datetime.strptime(
                    raw_month,
                    "%Y-%m"
                ).strftime("%B %Y")
            except Exception:
                month_label = raw_month
        else:
            month_label = raw_month

        membership_revenue_rows.append({
            "label": month_label,
            "value": float(row[1] or 0),
        })

    # Paid merchandise revenue by product name.
    cursor.execute(
        """
        SELECT cart_json
        FROM merch_orders
        WHERE LOWER(TRIM(COALESCE(payment_status, ''))) = 'paid'
        """
    )

    merch_product_totals = {}

    for merch_row in cursor.fetchall():
        try:
            cart_items = json.loads(merch_row[0] or "[]")
        except (TypeError, ValueError, json.JSONDecodeError):
            cart_items = []

        for item in cart_items:
            if not isinstance(item, dict):
                continue

            product_name = (
                item.get("name")
                or item.get("product_name")
                or item.get("title")
                or "Merch Item"
            )

            try:
                quantity = max(
                    int(item.get("quantity") or 1),
                    0
                )
            except (TypeError, ValueError):
                quantity = 1

            price_value = (
                item.get("price_cents")
                or item.get("unit_price_cents")
            )

            if price_value is not None:
                try:
                    item_revenue = (
                        int(price_value) * quantity
                    ) / 100.0
                except (TypeError, ValueError):
                    item_revenue = 0.0
            else:
                try:
                    unit_price = float(
                        item.get("price")
                        or item.get("unit_price")
                        or 0
                    )
                except (TypeError, ValueError):
                    unit_price = 0.0

                item_revenue = unit_price * quantity

            merch_product_totals[product_name] = (
                merch_product_totals.get(product_name, 0.0)
                + item_revenue
            )

    merch_rows = sorted_breakdown_rows(
        merch_product_totals
    )

    kpi_breakdowns = {
        "vip-email-list": {
            "title": "VIP Email List",
            "subtitle": "Active VIP subscribers by signup month.",
            "format": "count",
            "total": int(metrics.get("vip_signups", 0) or 0),
            "rows": vip_email_rows,
            "detail_url": "/dashboard/members",
            "detail_label": "View Member List",
        },
        "memberships": {
            "title": "Memberships",
            "subtitle": "Active paid members by membership group.",
            "format": "count",
            "total": int(metrics.get("active_memberships", 0) or 0),
            "rows": membership_rows,
            "detail_url": "/dashboard/members",
            "detail_label": "View Members",
        },
        "membership-revenue": {
            "title": "Membership Revenue",
            "subtitle": "Collected membership revenue by month.",
            "format": "currency",
            "total": float(metrics.get("membership_revenue", 0) or 0),
            "rows": membership_revenue_rows,
            "detail_url": "/dashboard/members",
            "detail_label": "View Members",
        },
        "tshirt-sales": {
            "title": "T-Shirt Sales",
            "subtitle": "Paid merchandise revenue by product.",
            "format": "currency",
            "total": float(metrics.get("merch_revenue", 0) or 0),
            "rows": merch_rows,
            "detail_url": "/dashboard/merch-orders",
            "detail_label": "View Merch Orders",
        },
        "general-tickets": {
            "title": "General Tickets",
            "subtitle": "General and non-VIP tickets sold by event.",
            "format": "count",
            "total": int(metrics.get("single_tickets", 0) or 0),
            "rows": sorted_breakdown_rows(general_tickets_by_event),
        },
        "vip-tickets": {
            "title": "VIP Tickets",
            "subtitle": "VIP ticket purchases by event.",
            "format": "count",
            "total": int(metrics.get("vip_tickets", 0) or 0),
            "rows": sorted_breakdown_rows(vip_tickets_by_event),
        },
        "total-tickets": {
            "title": "Total Tickets",
            "subtitle": "All tracked ticket sales by event.",
            "format": "count",
            "total": int(metrics.get("total_tickets_sold", 0) or 0),
            "rows": sorted_breakdown_rows(total_tickets_by_event),
        },
        "ticket-revenue": {
            "title": "Ticket Revenue",
            "subtitle": "Ticket revenue collected by event.",
            "format": "currency",
            "total": float(metrics.get("ticket_revenue", 0) or 0),
            "rows": sorted_breakdown_rows(ticket_revenue_by_event),
        },
        "donations": {
            "title": "Donations",
            "subtitle": "Donation revenue recorded by event.",
            "format": "currency",
            "total": float(metrics.get("donation_revenue", 0) or 0),
            "rows": sorted_breakdown_rows(donations_by_event),
        },
        "tips-other": {
            "title": "Tips / Other",
            "subtitle": "Square tips and other manual revenue.",
            "format": "currency",
            "total": float(metrics.get("tips_other_revenue", 0) or 0),
            "rows": tips_other_rows,
        },
        "total-collected": {
            "title": "Total Collected",
            "subtitle": "All revenue currently tracked by the dashboard.",
            "format": "currency",
            "total": float(metrics.get("square_total_collected", 0) or 0),
            "rows": [
                {
                    "label": "Ticket Revenue",
                    "value": float(metrics.get("ticket_revenue", 0) or 0),
                },
                {
                    "label": "Membership Revenue",
                    "value": float(metrics.get("membership_revenue", 0) or 0),
                },
                {
                    "label": "T-Shirt Sales",
                    "value": float(metrics.get("merch_revenue", 0) or 0),
                },
                {
                    "label": "Donations",
                    "value": float(metrics.get("donation_revenue", 0) or 0),
                },
                {
                    "label": "Tips / Other",
                    "value": float(metrics.get("tips_other_revenue", 0) or 0),
                },
            ],
        },
    }


    # ---------------------------------------------------------
    # DASHBOARD SEARCH
    # Build the search index from live database records.
    # ---------------------------------------------------------
    dashboard_search_items = []

    cursor.execute(
        """
        SELECT id, name, event_date, status
        FROM events
        ORDER BY event_date DESC, id DESC
        """
    )
    for row in cursor.fetchall():
        event_name = str(row[1] or "").strip()
        if not event_name:
            continue

        event_date = str(row[2] or "").strip()
        event_status = str(row[3] or "").strip()

        description_parts = []
        if event_date:
            description_parts.append(event_date)
        if event_status:
            description_parts.append(event_status)

        dashboard_search_items.append(
            {
                "title": event_name,
                "type": "Event",
                "description": " • ".join(description_parts) or "Event record",
                "target": "/dashboard/events",
            }
        )

    cursor.execute(
        """
        SELECT id, name, email, ticket_type, event_name, status
        FROM event_tickets
        ORDER BY id DESC
        """
    )
    for row in cursor.fetchall():
        guest_name = str(row[1] or "").strip()
        guest_email = str(row[2] or "").strip()
        ticket_type = str(row[3] or "").strip()
        event_name = str(row[4] or "").strip()
        ticket_status = str(row[5] or "").strip()

        title = guest_name or guest_email
        if not title:
            continue

        description_parts = [
            value
            for value in (guest_email, ticket_type, event_name, ticket_status)
            if value
        ]

        dashboard_search_items.append(
            {
                "title": title,
                "type": "Ticket / Guest",
                "description": " • ".join(description_parts) or "Ticket holder",
                "target": "/dashboard/ticket-orders",
            }
        )

    cursor.execute(
        """
        SELECT id, type, name, email, details, status
        FROM leads
        WHERE COALESCE(archived, 0) = 0
        ORDER BY id DESC
        """
    )
    for row in cursor.fetchall():
        lead_type = str(row[1] or "").strip()
        lead_name = str(row[2] or "").strip()
        lead_email = str(row[3] or "").strip()
        lead_details = str(row[4] or "").strip()
        lead_status = str(row[5] or "").strip()

        title = lead_name or lead_email
        if not title:
            continue

        normalized_type = lead_type.lower()

        if normalized_type in ("vip signup", "membership signup"):
            target = "/dashboard/members"
        else:
            target = "/dashboard/messages"

        description_parts = [
            value
            for value in (lead_email, lead_details, lead_status)
            if value
        ]

        dashboard_search_items.append(
            {
                "title": title,
                "type": lead_type or "Lead",
                "description": " • ".join(description_parts) or "Dashboard record",
                "target": target,
            }
        )

    cursor.execute(
        """
        SELECT id, category, name, email, phone, contact_type, details, status
        FROM contact_log
        WHERE LOWER(COALESCE(status, '')) <> 'archived'
        ORDER BY id DESC
        """
    )
    for row in cursor.fetchall():
        category = str(row[1] or "").strip()
        contact_name = str(row[2] or "").strip()
        contact_email = str(row[3] or "").strip()
        contact_phone = str(row[4] or "").strip()
        contact_type = str(row[5] or "").strip()
        contact_details = str(row[6] or "").strip()
        contact_status = str(row[7] or "").strip()

        title = contact_name or contact_email
        if not title:
            continue

        display_type = (
            f"{category.title()} Contact"
            if category
            else "Contact"
        )

        description_parts = [
            value
            for value in (
                contact_email,
                contact_phone,
                contact_type,
                contact_details,
                contact_status,
            )
            if value
        ]

        dashboard_search_items.append(
            {
                "title": title,
                "type": display_type,
                "description": " • ".join(description_parts) or "Contact Log record",
                "target": "/dashboard/contacts",
            }
        )

    conn.close()

    active_members = []
    vip_members = []
    membership_log_members = []

    event_demand_votes = []
    total_demand_votes = 0

    active_suggestions = []
    archived_suggestions = []

    return render_template(
        "dashboard_redesign.html",
        metrics=metrics,
        events=events,
        vip_members=vip_members,
        membership_log_members=membership_log_members,
        vip_count=len(vip_members),
        membership_count=membership_log_count,
        membership_log_count=membership_log_count,
        event_demand_votes=event_demand_votes,
        total_demand_votes=total_demand_votes,
        active_suggestions=active_suggestions,
        archived_suggestions=archived_suggestions,
        vip_recipients=vip_recipients,
        membership_recipients=membership_recipients,
        dashboard_overview=dashboard_overview,
        dashboard_search_items=dashboard_search_items,
        kpi_breakdowns=kpi_breakdowns,
        square_connected=bool(SQUARE_ACCESS_TOKEN),
        dashboard_preview_summary=dashboard_preview_summary,
        staff_users=staff_users,
        auth_role=(session.get("auth_role") or "").strip().lower(),
    )



@app.route("/api/staff-users", methods=["POST"])
@requires_roles("admin")
def api_create_staff_user():
    data = request.get_json(silent=True) or request.form

    name = (data.get("name") or "").strip()
    username = (data.get("username") or "").strip()
    password = (data.get("password") or "").strip()
    role = (data.get("role") or "door").strip().lower()

    allowed_roles = {"admin", "manager", "door", "bookkeeper"}
    if role not in allowed_roles:
        return {"status": "error", "error": "Invalid role."}, 400

    if not name or not username or not password:
        return {"status": "error", "error": "Name, username, and password are required."}, 400

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    try:
        cursor.execute(
            """
            INSERT INTO staff_users (name, username, password, role, active)
            VALUES (?, ?, ?, ?, 1)
            """,
            (name, username, password, role),
        )
        conn.commit()
    except sqlite3.IntegrityError:
        conn.close()
        return {"status": "error", "error": "That username already exists."}, 400

    staff_id = cursor.lastrowid
    conn.close()

    return {"status": "ok", "staff_id": staff_id}, 200


@app.route("/api/staff-users/<int:staff_id>/deactivate", methods=["POST"])
@requires_roles("admin")
def api_deactivate_staff_user(staff_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE staff_users
        SET active = 0
        WHERE id = ?
        """,
        (staff_id,),
    )
    conn.commit()
    conn.close()

    return {"status": "ok", "staff_id": staff_id}, 200


@app.route("/api/staff-users/<int:staff_id>/activate", methods=["POST"])
@requires_roles("admin")
def api_activate_staff_user(staff_id):
    conn = sqlite3.connect(DB_PATH)
    try:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE staff_users SET active = 1 WHERE id = ?",
            (staff_id,),
        )
        if cursor.rowcount != 1:
            return {"status": "error", "error": "Staff user not found."}, 404
        conn.commit()
        return {"status": "ok", "staff_id": staff_id}, 200
    finally:
        conn.close()


@app.route("/api/business-revenue", methods=["POST"])
@requires_auth
def api_business_revenue():
    data = request.get_json(silent=True) or request.form

    category = (data.get("category") or "").strip()
    notes = (data.get("notes") or "").strip()
    revenue_date = (data.get("revenue_date") or "").strip()

    try:
        amount = float(data.get("amount") or 0)
    except Exception:
        amount = 0

    if not category:
        return {"status": "error", "error": "Category is required."}, 400

    if amount <= 0:
        return {"status": "error", "error": "Amount must be greater than 0."}, 400

    amount_cents = int(round(amount * 100))

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute(
        """
        INSERT INTO business_revenue (category, amount_cents, notes, revenue_date)
        VALUES (?, ?, ?, ?)
        """,
        (category, amount_cents, notes, revenue_date),
    )

    revenue_id = cur.lastrowid
    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "business_revenue": {
            "id": revenue_id,
            "category": category,
            "amount": amount,
            "notes": notes,
            "revenue_date": revenue_date,
        },
    }, 200



@app.route("/api/business-expenses", methods=["POST"])
@requires_auth
def api_business_expenses():
    data = request.get_json(silent=True) or request.form

    category = (data.get("category") or "").strip()
    notes = (data.get("notes") or "").strip()
    expense_date = (data.get("expense_date") or "").strip() or date.today().isoformat()
    payment_method = (data.get("payment_method") or "Other").strip() or "Other"
    vendor = (data.get("vendor") or "").strip()

    try:
        amount = float(data.get("amount") or 0)
    except Exception:
        amount = 0

    if not category:
        return {"status": "error", "error": "Category is required."}, 400

    if amount <= 0:
        return {"status": "error", "error": "Amount must be greater than 0."}, 400

    amount_cents = int(round(amount * 100))

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute(
        """
        INSERT INTO business_expenses (
            category, amount_cents, notes, expense_date, payment_method, vendor
        )
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (category, amount_cents, notes, expense_date, payment_method, vendor),
    )

    expense_id = cur.lastrowid
    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "business_expense": {
            "id": expense_id,
            "category": category,
            "amount": amount,
            "notes": notes,
            "expense_date": expense_date,
            "payment_method": payment_method,
        },
    }, 200


@app.route("/api/event-expenses", methods=["POST"])
@requires_auth
def api_event_expenses():
    data = request.get_json(silent=True) or request.form

    event_name = (data.get("event_name") or "").strip()
    category = (data.get("category") or "").strip()
    notes = (data.get("notes") or "").strip()
    payment_method = (data.get("payment_method") or "Other").strip() or "Other"
    expense_date = (data.get("expense_date") or "").strip() or date.today().isoformat()
    vendor = (data.get("vendor") or "").strip()

    try:
        amount = float(data.get("amount") or 0)
    except (TypeError, ValueError):
        amount = 0

    try:
        quantity = int(data.get("quantity") or 0)
    except (TypeError, ValueError):
        quantity = 0

    amount_cents = int(round(amount * 100))

    if not event_name:
        return {"status": "error", "error": "Event is required."}, 400

    if not category:
        return {"status": "error", "error": "Category is required."}, 400

    if amount_cents <= 0:
        return {"status": "error", "error": "Amount must be greater than 0."}, 400

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute(
        """
        INSERT INTO event_expenses (
            event_name, category, amount_cents, notes, payment_method, expense_date, vendor
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (event_name, category, amount_cents, notes, payment_method, expense_date, vendor),
    )

    conn.commit()
    expense_id = cur.lastrowid
    conn.close()

    return {
        "status": "ok",
        "expense": {
            "id": expense_id,
            "event_name": event_name,
            "category": category,
            "amount": amount_cents / 100.0,
            "quantity": quantity,
            "notes": notes,
            "payment_method": payment_method,
        },
    }, 200


@app.route("/api/event-expenses/<int:expense_id>", methods=["PUT", "POST"])
@requires_auth
def api_update_event_expense(expense_id):
    data = request.get_json(silent=True) or request.form

    event_name = (data.get("event_name") or "").strip()
    category = (data.get("category") or "").strip()
    notes = (data.get("notes") or "").strip()

    try:
        amount = float(data.get("amount") or 0)
    except (TypeError, ValueError):
        amount = 0

    try:
        quantity = int(data.get("quantity") or 0)
    except (TypeError, ValueError):
        quantity = 0

    amount_cents = int(round(amount * 100))

    if not event_name:
        return {"status": "error", "error": "Event is required."}, 400

    if not category:
        return {"status": "error", "error": "Category is required."}, 400

    if amount_cents <= 0:
        return {"status": "error", "error": "Amount must be greater than 0."}, 400

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    assignments = [
        "event_name = ?",
        "category = ?",
        "amount_cents = ?",
        "notes = ?",
    ]
    params = [event_name, category, amount_cents, notes]

    # Only change these when the form actually sent them, so an older
    # edit screen cannot wipe a payee, date, or payment method.
    if "payment_method" in data and (data.get("payment_method") or "").strip():
        assignments.append("payment_method = ?")
        params.append((data.get("payment_method") or "").strip())

    if "expense_date" in data and (data.get("expense_date") or "").strip():
        assignments.append("expense_date = ?")
        params.append((data.get("expense_date") or "").strip())

    if "vendor" in data:
        assignments.append("vendor = ?")
        params.append((data.get("vendor") or "").strip())

    params.append(expense_id)
    cur.execute(
        f"""
        UPDATE event_expenses
        SET {", ".join(assignments)}
        WHERE id = ?
        """,
        params,
    )

    if cur.rowcount == 0:
        conn.close()
        return {"status": "error", "error": "Expense not found."}, 404

    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "expense": {
            "id": expense_id,
            "event_name": event_name,
            "category": category,
            "amount": amount_cents / 100.0,
            "quantity": quantity,
            "notes": notes,
            "payment_method": payment_method,
        },
    }, 200


@app.route("/api/event-expenses/<int:expense_id>/delete", methods=["POST", "DELETE"])
@requires_auth
def api_delete_event_expense(expense_id):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    receipt_name = ""
    try:
        cur.execute(
            "SELECT receipt_filename FROM event_expenses WHERE id = ?",
            (expense_id,),
        )
        receipt_row = cur.fetchone()
        if receipt_row and receipt_row[0]:
            receipt_name = receipt_row[0]
    except sqlite3.OperationalError:
        receipt_name = ""

    cur.execute("DELETE FROM event_expenses WHERE id = ?", (expense_id,))

    if cur.rowcount == 0:
        conn.close()
        return {"status": "error", "error": "Expense not found."}, 404

    conn.commit()
    conn.close()
    if receipt_name:
        delete_expense_receipt(receipt_name)

    return {"status": "ok", "deleted_id": expense_id}, 200


# -------------------------
# TAX-SEASON EXPENSE ACCOUNT
# Bookkeeping worksheet only. Not tax advice.
# -------------------------

SCHEDULE_C_CATEGORIES = [
    {
        "key": "advertising",
        "label": "Advertising",
        "line": "Schedule C, line 8",
        "help": "Flyers, ads, boosted posts, and printing",
    },
    {
        "key": "contract_labor",
        "label": "Contract labor",
        "line": "Schedule C, line 11",
        "help": "DJs, performers, security, and other people paid as contractors",
    },
    {
        "key": "fees",
        "label": "Fees and commissions",
        "line": "Schedule C, line 10",
        "help": "Square fees, ticketing fees, and bank fees",
    },
    {
        "key": "rent_venue",
        "label": "Rent and venue",
        "line": "Schedule C, line 20b",
        "help": "Venue rental and other space you rent for events",
    },
    {
        "key": "supplies",
        "label": "Supplies",
        "line": "Schedule C, line 22",
        "help": "Decor, paper goods, and other event supplies",
    },
    {
        "key": "merchandise",
        "label": "Merchandise cost",
        "line": "Schedule C, Part III (cost of goods)",
        "help": "What you paid for shirts and other items you resell",
    },
    {
        "key": "equipment",
        "label": "Equipment",
        "line": "Schedule C, line 13",
        "help": "Speakers, lights, and other equipment. Your accountant decides how much can be deducted this year.",
    },
    {
        "key": "meals",
        "label": "Meals",
        "line": "Schedule C, line 24b",
        "help": "Business meals. The IRS often allows only part of the cost.",
    },
    {
        "key": "travel",
        "label": "Travel",
        "line": "Schedule C, line 24a",
        "help": "Travel for the business",
    },
    {
        "key": "software",
        "label": "Software and subscriptions",
        "line": "Schedule C, line 18",
        "help": "Website, email, and other software",
    },
    {
        "key": "insurance",
        "label": "Insurance",
        "line": "Schedule C, line 15",
        "help": "Business or event insurance",
    },
    {
        "key": "professional",
        "label": "Legal and professional",
        "line": "Schedule C, line 17",
        "help": "Bookkeeping, accounting, and other professional help",
    },
    {
        "key": "other",
        "label": "Other expenses",
        "line": "Schedule C, line 27a",
        "help": "Anything that does not fit the categories above",
    },
]

SCHEDULE_C_BY_KEY = {item["key"]: item for item in SCHEDULE_C_CATEGORIES}
SCHEDULE_C_BY_LABEL = {item["label"].lower(): item for item in SCHEDULE_C_CATEGORIES}

# Older dashboard labels stay saved as they were. This only decides
# which Schedule C line the report groups them under.
LEGACY_EXPENSE_CATEGORY_MAP = {
    "marketing": "advertising",
    "advertising": "advertising",
    "dj / performer": "contract_labor",
    "dj/performer": "contract_labor",
    "staff": "contract_labor",
    "security": "contract_labor",
    "contractor / support": "contract_labor",
    "contract labor": "contract_labor",
    "venue": "rent_venue",
    "rent / venue": "rent_venue",
    "rent and venue": "rent_venue",
    "supplies": "supplies",
    "decor": "supplies",
    "office supplies": "supplies",
    "merchandise cost": "merchandise",
    "equipment": "equipment",
    "food / catering": "meals",
    "food/catering": "meals",
    "meals": "meals",
    "travel": "travel",
    "software / subscriptions": "software",
    "software and subscriptions": "software",
    "website maintenance": "software",
    "fees": "fees",
    "fees and commissions": "fees",
    "insurance": "insurance",
    "accounting / bookkeeping": "professional",
    "professional services": "professional",
    "administrative": "professional",
    "legal and professional": "professional",
    "donations": "other",
    "other": "other",
    "other business expense": "other",
    "other expenses": "other",
}

EXPENSE_PAYMENT_METHODS = [
    "Cash",
    "Debit or credit card",
    "Cash App",
    "Zelle",
    "Square",
    "Check",
    "Other",
]

RECEIPT_ALLOWED_EXTENSIONS = {"pdf", "jpg", "jpeg", "png", "webp"}
RECEIPT_MAX_BYTES = 12 * 1024 * 1024


def persistent_data_dir():
    """Folder that survives a Render restart. Local runs keep files beside the database."""
    explicit = os.getenv("DATA_DIR", "").strip()
    if explicit:
        return explicit

    database_dir = os.path.dirname(os.path.abspath(DB_PATH)) or "."
    disk_root = "/var/data"
    if os.path.isdir(disk_root) and os.access(disk_root, os.W_OK):
        database_abs = os.path.abspath(database_dir)
        disk_abs = os.path.abspath(disk_root)
        if database_abs == disk_abs or database_abs.startswith(disk_abs + os.sep):
            return database_dir
        return disk_root

    return database_dir


def expense_receipt_dir():
    configured = os.getenv("RECEIPT_UPLOAD_DIR", "").strip()
    folder = configured or os.path.join(persistent_data_dir(), "expense_receipts")
    os.makedirs(folder, exist_ok=True)
    return folder


def schedule_c_for_category(raw_category):
    text = (raw_category or "").strip().lower()
    if text in SCHEDULE_C_BY_LABEL:
        return SCHEDULE_C_BY_LABEL[text]
    key = LEGACY_EXPENSE_CATEGORY_MAP.get(text, "other")
    return SCHEDULE_C_BY_KEY[key]


def coerce_record_date(value):
    raw = (value or "").strip()
    if not raw:
        return None
    raw = raw.replace("T", " ").split(" ", 1)[0]
    return parse_event_date_value(raw)


def money_from_cents(cents):
    return round(int(cents or 0) / 100.0, 2)


def safe_receipt_filename(filename):
    name = os.path.basename((filename or "").strip())
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,80}\.(pdf|jpg|jpeg|png|webp)", name):
        return ""
    return name


def receipt_file_path(filename):
    safe_name = safe_receipt_filename(filename)
    if not safe_name:
        return ""
    folder = os.path.abspath(expense_receipt_dir())
    path = os.path.abspath(os.path.join(folder, safe_name))
    if not path.startswith(folder + os.sep):
        return ""
    return path


def delete_expense_receipt(filename):
    path = receipt_file_path(filename)
    if path and os.path.isfile(path):
        try:
            os.remove(path)
        except OSError as exc:
            print("[expenses] could not remove receipt:", exc)


def save_expense_receipt(upload):
    if not upload or not (upload.filename or "").strip():
        return "", ""

    original = os.path.basename(upload.filename.strip())
    if "." not in original:
        raise ValueError("Receipts need to be a PDF or a photo (JPG, PNG, or WEBP).")

    extension = original.rsplit(".", 1)[1].lower()
    if extension not in RECEIPT_ALLOWED_EXTENSIONS:
        raise ValueError("Receipts need to be a PDF or a photo (JPG, PNG, or WEBP).")

    payload = upload.read()
    if not payload:
        raise ValueError("That receipt file was empty.")
    if len(payload) > RECEIPT_MAX_BYTES:
        raise ValueError("Receipts need to be smaller than 12 MB.")

    stored = f"{secrets.token_hex(16)}.{extension}"
    destination = os.path.join(expense_receipt_dir(), stored)
    with open(destination, "wb") as handle:
        handle.write(payload)
    return stored, original


def load_expense_ledger():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT id, event_name, category, amount_cents, notes, payment_method,
               expense_date, vendor, receipt_filename, receipt_original_name, created_at
        FROM event_expenses
        """
    )
    event_rows = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT id, category, amount_cents, notes, payment_method,
               expense_date, vendor, receipt_filename, receipt_original_name, created_at
        FROM business_expenses
        """
    )
    business_rows = [dict(row) for row in cur.fetchall()]
    conn.close()

    ledger = []

    for row in event_rows:
        spent_on = coerce_record_date(row.get("expense_date")) or coerce_record_date(row.get("created_at"))
        schedule = schedule_c_for_category(row.get("category"))
        saved_category = (row.get("category") or "").strip()
        ledger.append({
            "source": "event",
            "id": int(row["id"]),
            "event_name": (row.get("event_name") or "").strip(),
            "saved_category": saved_category,
            "category_label": schedule["label"],
            "schedule_line": schedule["line"],
            "schedule_key": schedule["key"],
            "amount": money_from_cents(row.get("amount_cents")),
            "notes": (row.get("notes") or "").strip(),
            "payment_method": (row.get("payment_method") or "").strip() or "Other",
            "vendor": (row.get("vendor") or "").strip(),
            "spent_on": spent_on,
            "receipt_filename": safe_receipt_filename(row.get("receipt_filename")),
            "receipt_original_name": (row.get("receipt_original_name") or "").strip(),
        })

    for row in business_rows:
        spent_on = coerce_record_date(row.get("expense_date")) or coerce_record_date(row.get("created_at"))
        schedule = schedule_c_for_category(row.get("category"))
        saved_category = (row.get("category") or "").strip()
        ledger.append({
            "source": "business",
            "id": int(row["id"]),
            "event_name": "",
            "saved_category": saved_category,
            "category_label": schedule["label"],
            "schedule_line": schedule["line"],
            "schedule_key": schedule["key"],
            "amount": money_from_cents(row.get("amount_cents")),
            "notes": (row.get("notes") or "").strip(),
            "payment_method": (row.get("payment_method") or "").strip() or "Other",
            "vendor": (row.get("vendor") or "").strip(),
            "spent_on": spent_on,
            "receipt_filename": safe_receipt_filename(row.get("receipt_filename")),
            "receipt_original_name": (row.get("receipt_original_name") or "").strip(),
        })

    ledger.sort(
        key=lambda item: (
            item["spent_on"] or date.min,
            item["vendor"].lower(),
            item["id"],
        ),
        reverse=True,
    )
    return ledger


def _dated_amount(raw_date, amount):
    spent_on = coerce_record_date(raw_date)
    if not spent_on:
        return None
    return spent_on, round(float(amount or 0), 2)


def load_period_income(start_date, end_date):
    """Money recorded between two dates, using the same sources as the dashboard."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT event_name, created_at,
               COALESCE(amount_cents, 0) AS amount_cents,
               COALESCE(refunded_amount_cents, 0) AS refunded_amount_cents
        FROM event_tickets
        """
    )
    ticket_rows = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT event_name, category, notes, quantity, event_date, created_at, amount_cents
        FROM event_cash_revenue
        """
    )
    cash_rows = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT amount_cents, amount, paid_at, created_at
        FROM membership_payments
        """
    )
    membership_rows = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT total_cents, payment_status, paid_at, created_at
        FROM merch_orders
        """
    )
    merch_rows = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT tip_cents, created_at
        FROM square_payment_log
        """
    )
    tip_rows = [dict(row) for row in cur.fetchall()]
    conn.close()

    def in_period(day):
        return bool(day and start_date <= day <= end_date)

    income = {
        "tickets": 0.0,
        "door_and_cash": 0.0,
        "memberships": 0.0,
        "merchandise": 0.0,
        "donations": 0.0,
        "tips_and_other": 0.0,
        "tickets_gross": 0.0,
        "refunds": 0.0,
        "months": {},
    }
    income_by_event = {}

    def add_income_month(day, source, amount):
        if not day or not amount:
            return
        key = day.strftime("%Y-%m")
        bucket = income["months"].setdefault(key, {
            "label": f"{day.strftime('%B')} {day.year}",
            "tickets": 0.0,
            "memberships": 0.0,
            "merchandise": 0.0,
            "other": 0.0,
            "refunds": 0.0,
        })
        bucket[source] = round(bucket.get(source, 0.0) + amount, 2)

    def add_event_income(event_name, amount):
        label = (event_name or "").strip() or "Not tied to one event"
        bucket = income_by_event.setdefault(label, {"income": 0.0, "expenses": 0.0})
        bucket["income"] = round(bucket["income"] + amount, 2)

    for row in ticket_rows:
        gross = money_from_cents(row.get("amount_cents"))
        refunded = min(money_from_cents(row.get("refunded_amount_cents")), gross)
        net = round(gross - refunded, 2)
        if gross <= 0 and refunded <= 0:
            continue
        parsed = _dated_amount(row.get("created_at"), net if net else gross)
        if not parsed or not in_period(parsed[0]):
            continue
        income["tickets_gross"] = round(income["tickets_gross"] + gross, 2)
        income["refunds"] = round(income["refunds"] + refunded, 2)
        income["tickets"] = round(income["tickets"] + net, 2)
        add_income_month(parsed[0], "tickets", net)
        add_income_month(parsed[0], "refunds", refunded)
        if net:
            add_event_income(row.get("event_name"), net)

    for row in cash_rows:
        category = (row.get("category") or "").strip().lower()
        notes = (row.get("notes") or "").strip().lower()
        if category == "comp":
            continue
        amount = money_from_cents(row.get("amount_cents"))
        if amount <= 0:
            continue
        parsed = _dated_amount(row.get("event_date") or row.get("created_at"), amount)
        if not parsed or not in_period(parsed[0]):
            continue

        is_donation = "donation" in category or "donation" in notes
        is_other = (
            "vendor" in category
            or "vendor" in notes
            or "sponsor" in category
            or "sponsor" in notes
            or "other" in category
        )
        is_ticket = (
            not is_donation
            and not is_other
            and (
                "door" in category
                or "door" in notes
                or "ticket" in category
                or "ticket" in notes
                or "cash" in category
                or int(row.get("quantity") or 0) > 0
            )
        )

        if is_donation:
            income["donations"] = round(income["donations"] + parsed[1], 2)
            add_income_month(parsed[0], "other", parsed[1])
        elif is_ticket:
            income["door_and_cash"] = round(income["door_and_cash"] + parsed[1], 2)
            add_income_month(parsed[0], "tickets", parsed[1])
            add_event_income(row.get("event_name"), parsed[1])
        else:
            income["tips_and_other"] = round(income["tips_and_other"] + parsed[1], 2)
            add_income_month(parsed[0], "other", parsed[1])
            add_event_income(row.get("event_name"), parsed[1])

    for row in membership_rows:
        cents = int(row.get("amount_cents") or 0)
        if cents <= 0:
            cents = int(round(float(row.get("amount") or 0) * 100))
        amount = money_from_cents(cents)
        parsed = _dated_amount(row.get("paid_at") or row.get("created_at"), amount)
        if not parsed or not in_period(parsed[0]) or parsed[1] <= 0:
            continue
        income["memberships"] = round(income["memberships"] + parsed[1], 2)
        add_income_month(parsed[0], "memberships", parsed[1])

    for row in merch_rows:
        if (row.get("payment_status") or "").strip().lower() != "paid":
            continue
        parsed = _dated_amount(
            row.get("paid_at") or row.get("created_at"),
            money_from_cents(row.get("total_cents")),
        )
        if not parsed or not in_period(parsed[0]) or parsed[1] <= 0:
            continue
        income["merchandise"] = round(income["merchandise"] + parsed[1], 2)
        add_income_month(parsed[0], "merchandise", parsed[1])

    for row in tip_rows:
        parsed = _dated_amount(row.get("created_at"), money_from_cents(row.get("tip_cents")))
        if not parsed or not in_period(parsed[0]) or parsed[1] <= 0:
            continue
        income["tips_and_other"] = round(income["tips_and_other"] + parsed[1], 2)
        add_income_month(parsed[0], "other", parsed[1])

    income["total"] = round(
        income["tickets"]
        + income["door_and_cash"]
        + income["memberships"]
        + income["merchandise"]
        + income["donations"]
        + income["tips_and_other"],
        2,
    )
    return income, income_by_event


def tax_period_from_request():
    today = date.today()
    start_text = (request.args.get("start") or "").strip()
    end_text = (request.args.get("end") or "").strip()
    year_text = (request.args.get("year") or "").strip()

    start_date = coerce_record_date(start_text)
    end_date = coerce_record_date(end_text)

    if start_date and end_date and start_date <= end_date:
        label = (
            f"{start_date.strftime('%B')} {start_date.day}, {start_date.year}"
            f" – {end_date.strftime('%B')} {end_date.day}, {end_date.year}"
        )
        if start_date == date(start_date.year, 1, 1) and end_date == date(start_date.year, 12, 31):
            label = f"Tax year {start_date.year}"
        return start_date, end_date, label

    year = today.year
    if year_text.isdigit():
        year = int(year_text)
    return date(year, 1, 1), date(year, 12, 31), f"Tax year {year}"


def build_tax_report(start_date, end_date, period_label):
    expenses = [
        item for item in load_expense_ledger()
        if item["spent_on"] and start_date <= item["spent_on"] <= end_date
    ]
    expenses.sort(key=lambda item: (item["spent_on"], item["vendor"].lower(), item["id"]))

    income, income_by_event = load_period_income(start_date, end_date)

    category_totals = {
        item["key"]: {
            "label": item["label"],
            "line": item["line"],
            "amount": 0.0,
            "count": 0,
        }
        for item in SCHEDULE_C_CATEGORIES
    }
    month_totals = {}
    event_totals = {}

    for item in expenses:
        category_totals[item["schedule_key"]]["amount"] = round(
            category_totals[item["schedule_key"]]["amount"] + item["amount"],
            2,
        )
        category_totals[item["schedule_key"]]["count"] += 1

        month_key = item["spent_on"].strftime("%Y-%m")
        month_label = item["spent_on"].strftime("%B %Y")
        month_bucket = month_totals.setdefault(
            month_key,
            {"label": month_label, "amount": 0.0, "count": 0},
        )
        month_bucket["amount"] = round(month_bucket["amount"] + item["amount"], 2)
        month_bucket["count"] += 1

        event_label = item["event_name"] or "Not tied to one event"
        event_bucket = event_totals.setdefault(event_label, {"expenses": 0.0, "count": 0})
        event_bucket["expenses"] = round(event_bucket["expenses"] + item["amount"], 2)
        event_bucket["count"] += 1

        income_bucket = income_by_event.setdefault(event_label, {"income": 0.0, "expenses": 0.0})
        income_bucket["expenses"] = round(income_bucket.get("expenses", 0.0) + item["amount"], 2)

    expense_total = round(sum(item["amount"] for item in expenses), 2)
    net = round(income["total"] - expense_total, 2)

    category_rows = [
        row for row in category_totals.values()
        if row["count"] or row["amount"]
    ]
    month_rows = [month_totals[key] for key in sorted(month_totals)]

    event_rows = []
    event_names = set(event_totals) | set(income_by_event)
    for name in sorted(event_names, key=lambda value: value.lower()):
        spent = event_totals.get(name, {}).get("expenses", 0.0)
        earned = income_by_event.get(name, {}).get("income", 0.0)
        count = event_totals.get(name, {}).get("count", 0)
        if spent == 0 and earned == 0:
            continue
        event_rows.append({
            "name": name,
            "income": round(earned, 2),
            "expenses": round(spent, 2),
            "net": round(earned - spent, 2),
            "count": count,
        })

    def with_share(rows, total, amount_key="amount"):
        for row in rows:
            amount = float(row.get(amount_key) or 0)
            row["percent"] = round((amount / total) * 100, 1) if total else 0.0
        return rows

    vendor_map = {}
    for item in expenses:
        vendor_name = item["vendor"] or "Not recorded"
        bucket = vendor_map.setdefault(vendor_name, {
            "label": vendor_name,
            "amount": 0.0,
            "count": 0,
        })
        bucket["amount"] = round(bucket["amount"] + item["amount"], 2)
        bucket["count"] += 1
    vendor_rows = sorted(vendor_map.values(), key=lambda row: (-row["amount"], row["label"].lower()))

    source_rows = [
        {"label": "Tickets", "amount": round(income["tickets"] + income["door_and_cash"], 2)},
        {"label": "Memberships and subscriptions", "amount": income["memberships"]},
        {"label": "Merch", "amount": income["merchandise"]},
        {"label": "Other income", "amount": round(income["donations"] + income["tips_and_other"], 2)},
    ]
    source_rows = [row for row in source_rows if row["amount"]]

    revenue_month_rows = []
    for key in sorted(income.get("months") or {}):
        bucket = income["months"][key]
        net_amount = round(
            bucket["tickets"] + bucket["memberships"] + bucket["merchandise"] + bucket["other"],
            2,
        )
        revenue_month_rows.append({
            "label": bucket["label"],
            "tickets": bucket["tickets"],
            "memberships": bucket["memberships"],
            "merchandise": bucket["merchandise"],
            "other": bucket["other"],
            "refunds": bucket["refunds"],
            "amount": net_amount,
        })

    income_lines = [
        {"label": "Ticket sales before refunds", "amount": income["tickets_gross"]},
        {"label": "Ticket refunds", "amount": income["refunds"]},
        {"label": "Ticket sales after refunds", "amount": income["tickets"]},
        {"label": "Door, cash, and other ticket money", "amount": income["door_and_cash"]},
        {"label": "Membership payments", "amount": income["memberships"]},
        {"label": "Shirt and merch sales", "amount": income["merchandise"]},
        {"label": "Donations", "amount": income["donations"]},
        {"label": "Tips and other income", "amount": income["tips_and_other"]},
    ]

    with_share(category_rows, expense_total)
    with_share(month_rows, expense_total)
    with_share(vendor_rows, expense_total)
    with_share(source_rows, income["total"])
    with_share(revenue_month_rows, income["total"])

    return {
        "start": start_date,
        "end": end_date,
        "label": period_label,
        "expenses": expenses,
        "expense_total": expense_total,
        "expense_count": len(expenses),
        "income": income,
        "income_lines": [line for line in income_lines if line["amount"]],
        "net": net,
        "category_rows": category_rows,
        "month_rows": month_rows,
        "vendor_rows": vendor_rows,
        "source_rows": source_rows,
        "revenue_month_rows": revenue_month_rows,
        "event_rows": event_rows,
        "undated_count": 0,
    }


def expense_form_context():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute(
        """
        SELECT name
        FROM events
        WHERE name IS NOT NULL AND TRIM(name) <> ''
        ORDER BY event_date DESC, name ASC
        """
    )
    event_names = []
    for row in cur.fetchall():
        name = (row["name"] or "").strip()
        if name and name not in event_names:
            event_names.append(name)
    conn.close()
    return {
        "categories": SCHEDULE_C_CATEGORIES,
        "payment_methods": EXPENSE_PAYMENT_METHODS,
        "event_names": event_names,
    }


def read_expense_form():
    source = (request.form.get("source") or "business").strip().lower()
    if source not in {"event", "business"}:
        source = "business"

    event_name = (request.form.get("event_name") or "").strip()
    if event_name == "Not for one event":
        event_name = ""

    category_label = (request.form.get("category") or "").strip()
    schedule = SCHEDULE_C_BY_LABEL.get(category_label.lower())
    vendor = (request.form.get("vendor") or "").strip()
    notes = (request.form.get("notes") or "").strip()
    payment_method = (request.form.get("payment_method") or "").strip()
    expense_date = coerce_record_date(request.form.get("expense_date"))

    try:
        amount = round(float(request.form.get("amount") or 0), 2)
    except (TypeError, ValueError):
        amount = 0

    errors = []
    if not expense_date:
        errors.append("Enter the date you paid this.")
    if not vendor:
        errors.append("Enter who you paid.")
    if amount <= 0:
        errors.append("Enter an amount greater than zero.")
    if not schedule:
        errors.append("Choose a category.")
    if payment_method not in EXPENSE_PAYMENT_METHODS:
        errors.append("Choose how you paid.")
    if event_name:
        source = "event"
    else:
        source = "business"

    return {
        "source": source,
        "id": (request.form.get("expense_id") or "").strip(),
        "event_name": event_name,
        "category": schedule["label"] if schedule else category_label,
        "vendor": vendor,
        "notes": notes,
        "payment_method": payment_method,
        "expense_date": expense_date.isoformat() if expense_date else "",
        "amount": amount,
        "remove_receipt": (request.form.get("remove_receipt") or "") == "1",
        "errors": errors,
    }


def write_expense_record(form, receipt_filename="", receipt_original_name="", replace_receipt=False):
    amount_cents = int(round(form["amount"] * 100))
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    existing_id = 0
    existing_source = ""
    if form["id"]:
        try:
            existing_source, existing_raw_id = form["id"].split("-", 1)
            existing_id = int(existing_raw_id)
        except (ValueError, AttributeError):
            existing_source, existing_id = "", 0
        if existing_source not in {"event", "business"}:
            existing_source, existing_id = "", 0

    previous_receipt = ""
    if existing_id:
        table = "event_expenses" if existing_source == "event" else "business_expenses"
        cur.execute(
            f"SELECT receipt_filename FROM {table} WHERE id = ?",
            (existing_id,),
        )
        found = cur.fetchone()
        if not found:
            conn.close()
            raise ValueError("That expense could not be found.")
        previous_receipt = found[0] or ""

    if not replace_receipt:
        receipt_filename = previous_receipt
        if previous_receipt and not receipt_original_name:
            table = "event_expenses" if existing_source == "event" else "business_expenses"
            if existing_id:
                cur.execute(
                    f"SELECT receipt_original_name FROM {table} WHERE id = ?",
                    (existing_id,),
                )
                original_row = cur.fetchone()
                receipt_original_name = (original_row[0] if original_row else "") or ""

    if form["remove_receipt"] and not replace_receipt:
        receipt_filename = ""
        receipt_original_name = ""

    if form["source"] == "event":
        values = (
            form["event_name"],
            form["category"],
            amount_cents,
            form["notes"],
            form["payment_method"],
            form["expense_date"],
            form["vendor"],
            receipt_filename,
            receipt_original_name,
        )
        if existing_id and existing_source == "event":
            cur.execute(
                """
                UPDATE event_expenses
                SET event_name = ?, category = ?, amount_cents = ?, notes = ?,
                    payment_method = ?, expense_date = ?, vendor = ?,
                    receipt_filename = ?, receipt_original_name = ?
                WHERE id = ?
                """,
                values + (existing_id,),
            )
            new_id = existing_id
        else:
            if existing_id and existing_source == "business":
                cur.execute("DELETE FROM business_expenses WHERE id = ?", (existing_id,))
            cur.execute(
                """
                INSERT INTO event_expenses (
                    event_name, category, amount_cents, notes, payment_method,
                    expense_date, vendor, receipt_filename, receipt_original_name
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                values,
            )
            new_id = cur.lastrowid
        saved_source = "event"
    else:
        values = (
            form["category"],
            amount_cents,
            form["notes"],
            form["expense_date"],
            form["payment_method"],
            form["vendor"],
            receipt_filename,
            receipt_original_name,
        )
        if existing_id and existing_source == "business":
            cur.execute(
                """
                UPDATE business_expenses
                SET category = ?, amount_cents = ?, notes = ?, expense_date = ?,
                    payment_method = ?, vendor = ?,
                    receipt_filename = ?, receipt_original_name = ?
                WHERE id = ?
                """,
                values + (existing_id,),
            )
            new_id = existing_id
        else:
            if existing_id and existing_source == "event":
                cur.execute("DELETE FROM event_expenses WHERE id = ?", (existing_id,))
            cur.execute(
                """
                INSERT INTO business_expenses (
                    category, amount_cents, notes, expense_date, payment_method,
                    vendor, receipt_filename, receipt_original_name
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                values,
            )
            new_id = cur.lastrowid
        saved_source = "business"

    conn.commit()
    conn.close()

    if previous_receipt and previous_receipt != receipt_filename:
        delete_expense_receipt(previous_receipt)

    return saved_source, new_id


@app.route("/dashboard/expenses", methods=["GET", "POST"])
@requires_auth
def dashboard_expenses():
    context = expense_form_context()
    message = (request.args.get("msg") or "").strip()
    error = ""
    form = {
        "source": "business",
        "id": "",
        "event_name": "",
        "category": "",
        "vendor": "",
        "notes": "",
        "payment_method": "Cash",
        "expense_date": date.today().isoformat(),
        "amount": "",
        "remove_receipt": False,
        "errors": [],
    }

    if request.method == "POST":
        form = read_expense_form()
        receipt_filename = ""
        receipt_original = ""
        replace_receipt = False
        if not form["errors"]:
            try:
                if request.files.get("receipt") and (request.files["receipt"].filename or "").strip():
                    receipt_filename, receipt_original = save_expense_receipt(request.files["receipt"])
                    replace_receipt = True
                write_expense_record(
                    form,
                    receipt_filename,
                    receipt_original,
                    replace_receipt,
                )
            except ValueError as exc:
                if replace_receipt and receipt_filename:
                    delete_expense_receipt(receipt_filename)
                form["errors"].append(str(exc))
            else:
                verb = "updated" if form["id"] else "saved"
                return redirect(url_for("dashboard_expenses", msg=f"Expense {verb}."))

        if form["errors"]:
            error = " ".join(form["errors"])

    editing = None
    edit_token = (request.args.get("edit") or "").strip()
    if request.method == "GET" and edit_token:
        source, _, raw_id = edit_token.partition("-")
        if source in {"event", "business"} and raw_id.isdigit():
            for item in load_expense_ledger():
                if item["source"] == source and item["id"] == int(raw_id):
                    editing = item
                    break
        if editing:
            form = {
                "source": editing["source"],
                "id": f"{editing['source']}-{editing['id']}",
                "event_name": editing["event_name"],
                "category": editing["category_label"] if editing["saved_category"].lower() == editing["category_label"].lower() else editing["saved_category"],
                "vendor": editing["vendor"],
                "notes": editing["notes"],
                "payment_method": editing["payment_method"] if editing["payment_method"] in EXPENSE_PAYMENT_METHODS else "Other",
                "expense_date": editing["spent_on"].isoformat() if editing["spent_on"] else "",
                "amount": f"{editing['amount']:.2f}",
                "remove_receipt": False,
                "errors": [],
                "receipt_original_name": editing["receipt_original_name"],
                "receipt_filename": editing["receipt_filename"],
            }
            # Keep a category that was saved in older words so the owner can see it.
            if form["category"].lower() not in SCHEDULE_C_BY_LABEL:
                form["category"] = editing["category_label"]

    year_text = (request.args.get("year") or "").strip()
    ledger = load_expense_ledger()
    if year_text.isdigit():
        year = int(year_text)
        ledger = [
            item for item in ledger
            if item["spent_on"] and item["spent_on"].year == year
        ]

    years = sorted({
        item["spent_on"].year
        for item in load_expense_ledger()
        if item["spent_on"]
    } | {date.today().year, date.today().year - 1})

    return render_template(
        "expenses_dashboard.html",
        form=form,
        editing=editing,
        ledger=ledger,
        message=message,
        error=error,
        years=years,
        selected_year=year_text,
        **context,
    )


@app.route("/dashboard/expenses/<source>/<int:expense_id>/delete", methods=["POST"])
@requires_auth
def dashboard_delete_expense(source, expense_id):
    if source not in {"event", "business"}:
        return redirect(url_for("dashboard_expenses", msg="That expense could not be found."))

    table = "event_expenses" if source == "event" else "business_expenses"
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute(f"SELECT receipt_filename FROM {table} WHERE id = ?", (expense_id,))
    row = cur.fetchone()
    if not row:
        conn.close()
        return redirect(url_for("dashboard_expenses", msg="That expense could not be found."))

    cur.execute(f"DELETE FROM {table} WHERE id = ?", (expense_id,))
    conn.commit()
    conn.close()
    if row[0]:
        delete_expense_receipt(row[0])
    return redirect(url_for("dashboard_expenses", msg="Expense removed."))


@app.route("/dashboard/expenses/receipt/<filename>")
@requires_auth
def dashboard_expense_receipt(filename):
    path = receipt_file_path(filename)
    if not path or not os.path.isfile(path):
        return Response("Receipt not found", 404)
    return send_from_directory(
        expense_receipt_dir(),
        os.path.basename(path),
        as_attachment=False,
    )


@app.route("/dashboard/expenses/report")
@requires_auth
def dashboard_expense_report():
    maybe_start_square_sync("tax-report")
    start_date, end_date, label = tax_period_from_request()
    report = build_tax_report(start_date, end_date, label)
    years = list(range(date.today().year, date.today().year - 6, -1))
    query = request.query_string.decode()
    return render_template(
        "expense_tax_report.html",
        report=report,
        years=years,
        export_query=query,
    )


@app.route("/dashboard/expenses/report/print")
@requires_auth
def dashboard_expense_report_print():
    start_date, end_date, label = tax_period_from_request()
    report = build_tax_report(start_date, end_date, label)
    return render_template(
        "expense_tax_report_print.html",
        report=report,
        prepared_on=date.today(),
    )


@app.route("/dashboard/expenses/report.csv")
@requires_auth
def dashboard_expense_report_csv():
    start_date, end_date, label = tax_period_from_request()
    report = build_tax_report(start_date, end_date, label)

    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow([
        "Bookkeeping worksheet for your accountant. This is not tax advice and it is not a tax return.",
    ])
    writer.writerow(["Business", "The Jukebox Lounge NC"])
    writer.writerow(["Period", label])
    writer.writerow(["Start", start_date.isoformat()])
    writer.writerow(["End", end_date.isoformat()])
    writer.writerow([])
    writer.writerow(["Income"])
    writer.writerow(["Type", "Amount"])
    for line in report["income_lines"]:
        writer.writerow([line["label"], f"{line['amount']:.2f}"])
    writer.writerow(["Total income", f"{report['income']['total']:.2f}"])
    writer.writerow(["Total expenses", f"{report['expense_total']:.2f}"])
    writer.writerow(["Income minus expenses", f"{report['net']:.2f}"])
    writer.writerow([])
    writer.writerow(["Expenses by category"])
    writer.writerow(["Category", "Tax form line", "Amount", "Number of expenses"])
    for row in report["category_rows"]:
        writer.writerow([row["label"], row["line"], f"{row['amount']:.2f}", row["count"]])
    writer.writerow([])
    writer.writerow(["Expenses by vendor"])
    writer.writerow(["Who you paid", "Amount", "Number of expenses", "Percent of expenses"])
    for row in report["vendor_rows"]:
        writer.writerow([row["label"], f"{row['amount']:.2f}", row["count"], row["percent"]])
    writer.writerow([])
    writer.writerow(["Income by source"])
    writer.writerow(["Source", "Net amount", "Percent of income"])
    for row in report["source_rows"]:
        writer.writerow([row["label"], f"{row['amount']:.2f}", row["percent"]])
    writer.writerow(["Refunds removed from ticket sales", f"{report['income']['refunds']:.2f}"])
    writer.writerow([])
    writer.writerow(["Income by month"])
    writer.writerow(["Month", "Tickets", "Memberships", "Merch", "Other", "Refunds", "Net"])
    for row in report["revenue_month_rows"]:
        writer.writerow([
            row["label"],
            f"{row['tickets']:.2f}",
            f"{row['memberships']:.2f}",
            f"{row['merchandise']:.2f}",
            f"{row['other']:.2f}",
            f"{row['refunds']:.2f}",
            f"{row['amount']:.2f}",
        ])
    writer.writerow([])
    writer.writerow([
        "Date",
        "Who you paid",
        "Amount",
        "Category",
        "Tax form line",
        "Category as originally saved",
        "Event",
        "How you paid",
        "Notes",
        "Receipt file",
    ])
    for item in report["expenses"]:
        writer.writerow([
            item["spent_on"].isoformat(),
            item["vendor"] or "Not recorded",
            f"{item['amount']:.2f}",
            item["category_label"],
            item["schedule_line"],
            item["saved_category"],
            item["event_name"] or "Not tied to one event",
            item["payment_method"],
            item["notes"],
            item["receipt_original_name"],
        ])

    payload = buffer.getvalue().encode("utf-8-sig")
    filename = f"jukebox-expenses-{start_date.isoformat()}-to-{end_date.isoformat()}.csv"
    return Response(
        payload,
        mimetype="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


def simple_xlsx_bytes(rows):
    def column_name(index):
        name = ""
        number = index + 1
        while number:
            number, remainder = divmod(number - 1, 26)
            name = chr(65 + remainder) + name
        return name

    sheet_rows = []
    for row_index, row in enumerate(rows, start=1):
        cells = []
        for column_index, value in enumerate(row):
            text = (
                str(value)
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
            )
            ref = f"{column_name(column_index)}{row_index}"
            cells.append(f'<c r="{ref}" t="inlineStr"><is><t>{text}</t></is></c>')
        sheet_rows.append(f'<row r="{row_index}">{"".join(cells)}</row>')

    sheet = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        f'<sheetData>{"".join(sheet_rows)}</sheetData></worksheet>'
    )
    package = io.BytesIO()
    with zipfile.ZipFile(package, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", """<?xml version="1.0" encoding="UTF-8"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>""")
        archive.writestr("_rels/.rels", """<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>""")
        archive.writestr("xl/workbook.xml", """<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets><sheet name="Report" sheetId="1" r:id="rId1"/></sheets>
</workbook>""")
        archive.writestr("xl/_rels/workbook.xml.rels", """<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>""")
        archive.writestr("xl/worksheets/sheet1.xml", sheet)
    return package.getvalue()


@app.route("/dashboard/expenses/report.xlsx")
@requires_auth
def dashboard_expense_report_xlsx():
    csv_response = dashboard_expense_report_csv()
    text = csv_response.get_data(as_text=True).lstrip("\ufeff")
    rows = list(csv.reader(io.StringIO(text)))
    start_date, end_date, _label = tax_period_from_request()
    filename = f"jukebox-expenses-{start_date.isoformat()}-to-{end_date.isoformat()}.xlsx"
    return Response(
        simple_xlsx_bytes(rows),
        mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.route("/api/event-cash-revenue", methods=["POST"])
@requires_auth
def api_event_cash_revenue():
    data = request.get_json(silent=True) or request.form

    event_name = (data.get("event_name") or "").strip()
    event_date = (data.get("event_date") or "").strip()
    category = (data.get("category") or "Door Cash").strip()
    notes = (data.get("notes") or "").strip()

    try:
        amount = float(data.get("amount") or 0)
    except (TypeError, ValueError):
        amount = 0

    try:
        quantity = int(data.get("quantity") or 0)
    except (TypeError, ValueError):
        quantity = 0

    amount_cents = int(round(amount * 100))

    if not event_name:
        return {"status": "error", "error": "Event is required."}, 400

    if category.strip().lower() != "comp" and amount_cents <= 0:
        return {"status": "error", "error": "Amount must be greater than 0."}, 400

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute(
        """
        INSERT INTO event_cash_revenue (
            event_name,
            category,
            amount_cents,
            notes,
            quantity,
            event_date
        )
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (event_name, category, amount_cents, notes, quantity, event_date or None),
    )

    conn.commit()
    cash_id = cur.lastrowid

    manual_customer_name = ""
    manual_ticket_type = ""

    for note_part in (notes or "").split("|"):
        note_part = note_part.strip()

        if ":" not in note_part:
            continue

        note_key, note_value = note_part.split(":", 1)
        note_key = note_key.strip().lower()
        note_value = note_value.strip()

        if note_key == "customer" and note_value:
            manual_customer_name = note_value
        elif note_key == "ticket type" and note_value:
            manual_ticket_type = note_value

    # Named paid manual sales need ticket records for Guest List and Check-In.
    # The money remains in event_cash_revenue; these rows carry $0 so revenue
    # is not duplicated.
    if (
        category.strip().lower() != "comp"
        and manual_customer_name
        and manual_ticket_type
        and quantity > 0
    ):
        safe_source = "".join(
            character if character.isalnum() else "_"
            for character in category.strip().upper()
        ).strip("_") or "OTHER"

        for manual_index in range(1, quantity + 1):
            manual_ticket_id = f"MANUAL_{cash_id}_{manual_index}"
            manual_payment_id = (
                f"MANUAL_{safe_source}_{cash_id}:{manual_index}"
            )

            cur.execute(
                """
                INSERT INTO event_tickets (
                    name,
                    email,
                    ticket_type,
                    amount_cents,
                    ticket_id,
                    status,
                    payment_id,
                    checkin_url,
                    qr_url,
                    event_name,
                    event_date,
                    checked_in,
                    checked_in_count
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    manual_customer_name,
                    "",
                    manual_ticket_type,
                    0,
                    manual_ticket_id,
                    "not_checked_in",
                    manual_payment_id,
                    f"/checkin/{manual_ticket_id}",
                    f"/qr/{manual_ticket_id}",
                    event_name,
                    event_date or None,
                    0,
                    0,
                ),
            )

        conn.commit()

    # Auto-add comps to attendees/check-in list so free guests show up for door staff.
    if category.strip().lower() == "comp":
        comp_customer_name = "Comp Guest"
        comp_ticket_type = "Comp"

        # Pull Customer and Ticket Type from the notes string created by the dashboard.
        for note_part in (notes or "").split("|"):
            note_part = note_part.strip()
            if ":" not in note_part:
                continue

            note_key, note_value = note_part.split(":", 1)
            note_key = note_key.strip().lower()
            note_value = note_value.strip()

            if note_key == "customer" and note_value:
                comp_customer_name = note_value
            elif note_key == "ticket type" and note_value:
                comp_ticket_type = note_value

        comp_quantity = max(1, int(quantity or 1))

        cur.execute(
            """
            INSERT INTO attendees (event_name, name, customer_name, ticket_type, quantity, checked_in_count, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event_name,
                comp_customer_name,
                comp_customer_name,
                comp_ticket_type,
                comp_quantity,
                0,
                "Not Checked In",
            ),
        )

        # Add one $0 event ticket record per comp ticket so comps appear in
        # ticket totals, ticket breakdowns, guest lists, and attendance.
        for comp_index in range(1, comp_quantity + 1):
            comp_ticket_id = f"COMP_{cash_id}_{comp_index}"
            comp_payment_id = f"COMP_{cash_id}:{comp_index}"

            cur.execute(
                """
                INSERT INTO event_tickets (
                    name,
                    email,
                    ticket_type,
                    amount_cents,
                    ticket_id,
                    status,
                    payment_id,
                    checkin_url,
                    qr_url,
                    event_name,
                    event_date,
                    checked_in,
                    checked_in_count
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    comp_customer_name,
                    "",
                    comp_ticket_type,
                    0,
                    comp_ticket_id,
                    "not_checked_in",
                    comp_payment_id,
                    f"/checkin/{comp_ticket_id}",
                    f"/qr/{comp_ticket_id}",
                    event_name,
                    event_date or None,
                    0,
                    0,
                ),
            )

        conn.commit()
    conn.close()

    return {
        "status": "ok",
        "cash_revenue": {
            "id": cash_id,
            "event_name": event_name,
            "event_date": event_date or None,
            "category": category,
            "amount": amount_cents / 100.0,
            "quantity": quantity,
            "notes": notes,
        },
    }, 200


@app.route("/api/event-cash-revenue/<int:cash_id>", methods=["PUT", "POST"])
@requires_auth
def api_update_event_cash_revenue(cash_id):
    data = request.get_json(silent=True) or request.form

    event_name = (data.get("event_name") or "").strip()
    category = (data.get("category") or "Door Cash").strip()
    notes = (data.get("notes") or "").strip()

    try:
        amount = float(data.get("amount") or 0)
    except (TypeError, ValueError):
        amount = 0

    try:
        quantity = int(data.get("quantity") or 0)
    except (TypeError, ValueError):
        quantity = 0

    amount_cents = int(round(amount * 100))

    if not event_name:
        return {"status": "error", "error": "Event is required."}, 400

    if amount_cents <= 0:
        return {"status": "error", "error": "Amount must be greater than 0."}, 400

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute(
        """
        UPDATE event_cash_revenue
        SET event_name = ?, category = ?, amount_cents = ?, quantity = ?, notes = ?
        WHERE id = ?
        """,
        (event_name, category, amount_cents, quantity, notes, cash_id),
    )

    if cur.rowcount == 0:
        conn.close()
        return {"status": "error", "error": "Cash revenue not found."}, 404

    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "cash_revenue": {
            "id": cash_id,
            "event_name": event_name,
            "category": category,
            "quantity": quantity,
            "amount": amount_cents / 100.0,
            "notes": notes,
        },
    }, 200


@app.route("/api/event-cash-revenue/<int:cash_id>/delete", methods=["POST", "DELETE"])
@requires_auth
def api_delete_event_cash_revenue(cash_id):
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("DELETE FROM event_cash_revenue WHERE id = ?", (cash_id,))

    if cur.rowcount == 0:
        conn.close()
        return {"status": "error", "error": "Cash revenue not found."}, 404

    conn.commit()
    conn.close()

    return {"status": "ok", "deleted_id": cash_id}, 200



def parse_comp_cash_id(ticket_id):
    ticket_id = (ticket_id or "").strip()

    if not ticket_id.startswith("COMP_"):
        return None

    parts = ticket_id.split("_")

    if len(parts) < 3:
        return None

    try:
        return int(parts[1])
    except (TypeError, ValueError):
        return None


def update_comp_note_values(notes, customer_name, ticket_type):
    note_parts = []
    customer_updated = False
    ticket_type_updated = False

    for raw_part in (notes or "").split("|"):
        part = raw_part.strip()

        if not part:
            continue

        if ":" not in part:
            note_parts.append(part)
            continue

        key, value = part.split(":", 1)
        normalized_key = key.strip().lower()

        if normalized_key == "customer":
            note_parts.append(f"Customer: {customer_name}")
            customer_updated = True
        elif normalized_key == "ticket type":
            note_parts.append(f"Ticket Type: {ticket_type}")
            ticket_type_updated = True
        else:
            note_parts.append(part)

    if not customer_updated:
        note_parts.append(f"Customer: {customer_name}")

    if not ticket_type_updated:
        note_parts.append(f"Ticket Type: {ticket_type}")

    return " | ".join(note_parts)


@app.route("/api/comp-ticket-group/edit", methods=["POST"])
@requires_auth
def api_edit_comp_ticket_group():
    data = request.get_json(silent=True) or request.form

    ticket_id = (data.get("ticket_id") or "").strip()
    customer_name = (data.get("customer_name") or "").strip()
    ticket_type = (data.get("ticket_type") or "").strip()

    try:
        quantity = int(data.get("quantity") or 0)
    except (TypeError, ValueError):
        quantity = 0

    cash_id = parse_comp_cash_id(ticket_id)

    if cash_id is None:
        return {
            "status": "error",
            "error": "Only Comp tickets can be edited here.",
        }, 400

    if not customer_name or not ticket_type:
        return {
            "status": "error",
            "error": "Customer name and ticket type are required.",
        }, 400

    if quantity < 1:
        return {
            "status": "error",
            "error": "Quantity must be at least 1.",
        }, 400

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT event_name, name, ticket_type
        FROM event_tickets
        WHERE ticket_id LIKE ?
        ORDER BY id ASC
        LIMIT 1
        """,
        (f"COMP_{cash_id}_%",),
    )
    original_ticket = cur.fetchone()

    if not original_ticket:
        conn.close()
        return {
            "status": "error",
            "error": "Comp ticket was not found.",
        }, 404

    original_event_name = (original_ticket["event_name"] or "").strip()
    original_name = (original_ticket["name"] or "").strip()
    original_ticket_type = (original_ticket["ticket_type"] or "").strip()

    cur.execute(
        """
        SELECT notes
        FROM event_cash_revenue
        WHERE id = ?
          AND LOWER(TRIM(category)) = 'comp'
        """,
        (cash_id,),
    )
    cash_row = cur.fetchone()

    if not cash_row:
        conn.close()
        return {
            "status": "error",
            "error": "The matching Comp record was not found.",
        }, 404

    updated_notes = update_comp_note_values(
        cash_row["notes"],
        customer_name,
        ticket_type,
    )

    cur.execute(
        """
        UPDATE event_cash_revenue
        SET quantity = ?,
            notes = ?
        WHERE id = ?
          AND LOWER(TRIM(category)) = 'comp'
        """,
        (quantity, updated_notes, cash_id),
    )

    # Rebuild only the event-ticket rows belonging to this exact Comp record.
    cur.execute(
        "DELETE FROM event_tickets WHERE ticket_id LIKE ?",
        (f"COMP_{cash_id}_%",),
    )

    for comp_index in range(1, quantity + 1):
        comp_ticket_id = f"COMP_{cash_id}_{comp_index}"
        comp_payment_id = f"COMP_{cash_id}:{comp_index}"

        cur.execute(
            """
            INSERT INTO event_tickets (
                name,
                email,
                ticket_type,
                amount_cents,
                ticket_id,
                status,
                payment_id,
                checkin_url,
                qr_url,
                event_name,
                checked_in,
                checked_in_count
            )
            VALUES (?, ?, ?, 0, ?, 'not_checked_in', ?, ?, ?, ?, 0, 0)
            """,
            (
                customer_name,
                "",
                ticket_type,
                comp_ticket_id,
                comp_payment_id,
                f"/checkin/{comp_ticket_id}",
                f"/qr/{comp_ticket_id}",
                original_event_name,
            ),
        )

    # Update the single attendee row created with this Comp record.
    cur.execute(
        """
        SELECT id
        FROM attendees
        WHERE LOWER(TRIM(COALESCE(event_name, ''))) = LOWER(TRIM(?))
          AND LOWER(TRIM(COALESCE(customer_name, name, ''))) = LOWER(TRIM(?))
          AND LOWER(TRIM(COALESCE(ticket_type, ''))) = LOWER(TRIM(?))
        ORDER BY id DESC
        LIMIT 1
        """,
        (
            original_event_name,
            original_name,
            original_ticket_type,
        ),
    )
    attendee_row = cur.fetchone()

    if attendee_row:
        cur.execute(
            """
            UPDATE attendees
            SET name = ?,
                customer_name = ?,
                ticket_type = ?,
                quantity = ?,
                checked_in_count = MIN(COALESCE(checked_in_count, 0), ?),
                status = CASE
                    WHEN MIN(COALESCE(checked_in_count, 0), ?) <= 0
                        THEN 'Not Checked In'
                    WHEN MIN(COALESCE(checked_in_count, 0), ?) >= ?
                        THEN 'Checked In'
                    ELSE 'Partially Checked In'
                END
            WHERE id = ?
            """,
            (
                customer_name,
                customer_name,
                ticket_type,
                quantity,
                quantity,
                quantity,
                quantity,
                quantity,
                attendee_row["id"],
            ),
        )

    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "ticket_id": f"COMP_{cash_id}_1",
        "customer_name": customer_name,
        "ticket_type": ticket_type,
        "quantity": quantity,
    }, 200


@app.route("/api/comp-ticket-group/delete", methods=["POST", "DELETE"])
@requires_auth
def api_delete_comp_ticket_group():
    data = request.get_json(silent=True) or request.form
    ticket_id = (data.get("ticket_id") or "").strip()
    cash_id = parse_comp_cash_id(ticket_id)

    if cash_id is None:
        return {
            "status": "error",
            "error": "Only Comp tickets can be deleted here.",
        }, 400

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT event_name, name, ticket_type
        FROM event_tickets
        WHERE ticket_id LIKE ?
        ORDER BY id ASC
        LIMIT 1
        """,
        (f"COMP_{cash_id}_%",),
    )
    original_ticket = cur.fetchone()

    if not original_ticket:
        conn.close()
        return {
            "status": "error",
            "error": "Comp ticket was not found.",
        }, 404

    original_event_name = (original_ticket["event_name"] or "").strip()
    original_name = (original_ticket["name"] or "").strip()
    original_ticket_type = (original_ticket["ticket_type"] or "").strip()

    cur.execute(
        "DELETE FROM event_tickets WHERE ticket_id LIKE ?",
        (f"COMP_{cash_id}_%",),
    )

    cur.execute(
        """
        DELETE FROM event_cash_revenue
        WHERE id = ?
          AND LOWER(TRIM(category)) = 'comp'
        """,
        (cash_id,),
    )

    # Remove only the newest matching attendee row created for this Comp entry.
    cur.execute(
        """
        SELECT id
        FROM attendees
        WHERE LOWER(TRIM(COALESCE(event_name, ''))) = LOWER(TRIM(?))
          AND LOWER(TRIM(COALESCE(customer_name, name, ''))) = LOWER(TRIM(?))
          AND LOWER(TRIM(COALESCE(ticket_type, ''))) = LOWER(TRIM(?))
        ORDER BY id DESC
        LIMIT 1
        """,
        (
            original_event_name,
            original_name,
            original_ticket_type,
        ),
    )
    attendee_row = cur.fetchone()

    if attendee_row:
        cur.execute(
            "DELETE FROM attendees WHERE id = ?",
            (attendee_row["id"],),
        )

    conn.commit()
    conn.close()

    return {
        "status": "ok",
        "deleted_cash_id": cash_id,
    }, 200


@app.route("/api/event-ticket-checkin", methods=["POST"])
@requires_roles("admin", "manager", "door")
def api_event_ticket_checkin():
    data = request.get_json(silent=True) or {}

    ticket_ids = data.get("ticket_ids") or []
    if isinstance(ticket_ids, str):
        ticket_ids = [ticket_ids]

    ticket_ids = [
        str(ticket_id).strip()
        for ticket_id in ticket_ids
        if str(ticket_id or "").strip()
    ]

    try:
        requested_checked_count = int(data.get("checked_in_count") or 0)
    except (TypeError, ValueError):
        requested_checked_count = 0

    requested_checked_count = max(0, requested_checked_count)

    if not ticket_ids:
        return {"ok": False, "error": "Ticket ID is required."}, 400

    action = data.get("action")

    if action is not None and action not in ("checkin", "undo"):
        return {"ok": False, "error": "Invalid action."}, 400

    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.execute("BEGIN IMMEDIATE")
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    placeholders = ",".join(["?"] * len(ticket_ids))
    cur.execute(
        f"""
        SELECT et.ticket_id,
               et.event_name,
               et.ticket_type,
              et.checked_in,
              et.checked_in_count,
               COALESCE(etr.guests_per_ticket, 1) AS guests_per_ticket
        FROM event_tickets et
        LEFT JOIN event_ticket_rules etr
          ON LOWER(TRIM(et.event_name)) = LOWER(TRIM(etr.event_name))
         AND LOWER(TRIM(et.ticket_type)) = LOWER(TRIM(etr.ticket_type))
        WHERE et.ticket_id IN ({placeholders})
          AND LOWER(TRIM(COALESCE(et.status, ''))) NOT IN ('voided', 'cancelled', 'canceled') AND LOWER(TRIM(COALESCE(et.refund_status, ''))) NOT IN ('refund pending', 'pending', 'refunded', 'partially refunded')
        ORDER BY et.created_at, et.id
        """,
        ticket_ids,
    )
    rows = [dict(row) for row in cur.fetchall()]

    if rows and {row["ticket_id"] for row in rows} != set(ticket_ids):
        conn.close()
        return {"ok": False, "error": "One or more tickets are invalid or refunded."}, 400

    if not rows:
        conn.close()
        return {"ok": False, "error": "Ticket not found."}, 404

    if (session.get("auth_role") or "").strip().lower() == "door":
        selected_event = (session.get("checkin_event") or "").strip()

        if not selected_event or any(
            str(row["event_name"] or "").strip() != selected_event
            for row in rows
        ):
            conn.close()
            return {
                "ok": False,
                "error": "Tickets do not belong to the selected event."
            }, 403

    if action in ("checkin", "undo"):
        capacities = [
            max(1, int(row["guests_per_ticket"] or 1))
            for row in rows
        ]

        counts = [
            capacity if row["checked_in"] == 1 else
            min(capacity, max(0, int(row["checked_in_count"] or 0)))
            for row, capacity in zip(rows, capacities)
        ]

        indexes = (
            range(len(rows)) if action == "checkin"
            else reversed(range(len(rows)))
        )

        for i in indexes:
            if action == "checkin" and counts[i] < capacities[i]:
                counts[i] += 1
            elif action == "undo" and counts[i] > 0:
                counts[i] -= 1
            else:
                continue

            count = counts[i]
            full = count >= capacities[i]

            status = (
                "checked_in" if full else
                "partially_checked_in" if count else
                "not_checked_in"
            )

            cur.execute("""
                UPDATE event_tickets
                SET checked_in_count = ?,
                    checked_in = ?,
                    status = ?,
                    checked_in_at = CASE
                        WHEN ? > 0 THEN CURRENT_TIMESTAMP
                        ELSE NULL
                    END
                WHERE ticket_id = ?
            """, (
                count, int(full), status,
                count, rows[i]["ticket_id"]
            ))

            break

        conn.commit()
        conn.close()

        return {
            "ok": True,
            "checked_in_count": sum(counts),
            "total_capacity": sum(capacities),
            "not_checked_in_count": sum(capacities) - sum(counts),
        }, 200

    remaining = requested_checked_count
    total_capacity = 0
    total_saved = 0

    for row in rows:
        capacity = max(1, int(row.get("guests_per_ticket") or 1))
        total_capacity += capacity
        save_count = max(0, min(remaining, capacity))
        remaining -= save_count
        total_saved += save_count

        if save_count <= 0:
            status = "not_checked_in"
            checked_in = 0
            checked_in_at_sql = "NULL"
        else:
            status = "checked_in" if save_count >= capacity else "partially_checked_in"
            checked_in = 1 if save_count >= capacity else 0
            checked_in_at_sql = "CURRENT_TIMESTAMP"

        cur.execute(
            f"""
            UPDATE event_tickets
            SET checked_in_count = ?,
                checked_in = ?,
                status = ?,
                checked_in_at = {checked_in_at_sql}
            WHERE ticket_id = ? AND LOWER(TRIM(COALESCE(status, ''))) NOT IN ('voided', 'cancelled', 'canceled') AND LOWER(TRIM(COALESCE(refund_status, ''))) NOT IN ('refund pending', 'pending', 'refunded', 'partially refunded')
            """,
            (save_count, checked_in, status, row["ticket_id"]),
        )

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "checked_in_count": total_saved,
        "total_capacity": total_capacity,
        "not_checked_in_count": max(total_capacity - total_saved, 0),
    }, 200


@app.route("/api/events/<path:event_name>/delete", methods=["POST", "DELETE"])
@requires_auth
def api_delete_event_setup(event_name):
    clean_event_name = (event_name or "").strip()

    if not clean_event_name:
        return {"ok": False, "error": "Event name is required."}, 400

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    def table_exists(table_name):
        cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name = ?",
            (table_name,),
        )
        return cur.fetchone() is not None

    def count_rows(table_name, column_name):
        if not table_exists(table_name):
            return 0

        cur.execute(
            f"""
            SELECT COUNT(*)
            FROM {table_name}
            WHERE LOWER(TRIM({column_name})) = LOWER(TRIM(?))
            """,
            (clean_event_name,),
        )
        return int(cur.fetchone()[0] or 0)

    ticket_count = count_rows("event_tickets", "event_name")
    cash_count = count_rows("event_cash_revenue", "event_name")
    expense_count = count_rows("event_expenses", "event_name")

    if ticket_count or cash_count or expense_count:
        conn.close()
        return {
            "ok": False,
            "error": "This event already has tickets, revenue, or expenses attached. Delete those records first or mark the event completed instead."
        }, 400

    def delete_event_rows(table_name, column_name):
        if not table_exists(table_name):
            return 0

        cur.execute(
            f"""
            DELETE FROM {table_name}
            WHERE LOWER(TRIM({column_name})) = LOWER(TRIM(?))
            """,
            (clean_event_name,),
        )
        return cur.rowcount

    delete_event_rows("event_ticket_rules", "event_name")
    delete_event_rows("event_square_mappings", "event_name")
    delete_event_rows("eventbrite_event_mappings", "event_name")

    deleted = delete_event_rows("events", "name")

    conn.commit()
    conn.close()

    if deleted == 0:
        return {"ok": False, "error": "Event not found."}, 404

    return {"ok": True, "event_name": clean_event_name}, 200


@app.route("/api/events/setup-details")
@requires_auth
def api_events_setup_details():
    event_name = (request.args.get("name") or "").strip()

    if not event_name:
        return {"ok": False, "error": "Event name is required."}, 400

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute(
        """
        SELECT name, event_date, status
        FROM events
        WHERE name = ?
        """,
        (event_name,),
    )
    event_row = cur.fetchone()

    if not event_row:
        conn.close()
        return {"ok": False, "error": "Event setup not found."}, 404

    cur.execute(
        """
        SELECT ticket_type, guests_per_ticket
        FROM event_ticket_rules
        WHERE event_name = ?
        ORDER BY id
        """,
        (event_name,),
    )
    ticket_rules = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT square_item_name, ticket_type
        FROM event_square_mappings
        WHERE event_name = ?
        ORDER BY id
        """,
        (event_name,),
    )
    square_mappings = [dict(row) for row in cur.fetchall()]

    cur.execute(
        """
        SELECT eventbrite_event_id, eventbrite_event_name
        FROM eventbrite_event_mappings
        WHERE event_name = ?
        ORDER BY id DESC
        LIMIT 1
        """,
        (event_name,),
    )
    eventbrite_row = cur.fetchone()

    conn.close()

    return {
        "ok": True,
        "event": {
            "name": event_row["name"],
            "event_date": event_row["event_date"],
            "status": event_row["status"],
            "ticket_rules": ticket_rules,
            "square_mappings": square_mappings,
            "eventbrite_event_id": eventbrite_row["eventbrite_event_id"] if eventbrite_row else "",
            "eventbrite_event_name": eventbrite_row["eventbrite_event_name"] if eventbrite_row else "",
        },
    }, 200


@app.route("/api/events/setup", methods=["POST"])
@requires_auth
def api_events_setup():
    data = request.get_json(silent=True) or {}

    event_name = (data.get("name") or "").strip()
    event_date = (data.get("event_date") or "").strip()
    status = (data.get("status") or "Upcoming").strip() or "Upcoming"
    ticket_rules = data.get("ticket_rules") or []
    square_mappings = data.get("square_mappings") or []
    eventbrite_event_id = (data.get("eventbrite_event_id") or "").strip()
    eventbrite_event_name = (data.get("eventbrite_event_name") or "").strip()

    if not event_name:
        return {"ok": False, "status": "error", "error": "Event name is required."}, 400

    if not event_date:
        return {"ok": False, "status": "error", "error": "Event date is required."}, 400

    if status not in {"Upcoming", "Live", "Completed"}:
        status = "Upcoming"

    cleaned_ticket_rules = []
    for rule in ticket_rules:
        ticket_type = (rule.get("ticket_type") or "").strip()

        try:
            guests_per_ticket = int(rule.get("guests_per_ticket") or 1)
        except (TypeError, ValueError):
            guests_per_ticket = 1

        guests_per_ticket = max(1, guests_per_ticket)

        if ticket_type:
            cleaned_ticket_rules.append((event_name, ticket_type, guests_per_ticket))

    cleaned_square_mappings = []
    for mapping in square_mappings:
        square_item_name = (mapping.get("square_item_name") or "").strip()
        ticket_type = (mapping.get("ticket_type") or "").strip()

        if square_item_name and ticket_type:
            cleaned_square_mappings.append((event_name, square_item_name, ticket_type))

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("SELECT id FROM events WHERE name = ?", (event_name,))
    existing_event = cur.fetchone()

    if existing_event:
        cur.execute(
            """
            UPDATE events
            SET event_date = ?, status = ?
            WHERE name = ?
            """,
            (event_date, status, event_name),
        )
        event_id = existing_event[0]
    else:
        cur.execute(
            """
            INSERT INTO events (name, event_date, status)
            VALUES (?, ?, ?)
            """,
            (event_name, event_date, status),
        )
        event_id = cur.lastrowid

    cur.execute("DELETE FROM event_ticket_rules WHERE event_name = ?", (event_name,))
    cur.execute("DELETE FROM event_square_mappings WHERE event_name = ?", (event_name,))
    cur.execute("DELETE FROM eventbrite_event_mappings WHERE event_name = ?", (event_name,))

    if cleaned_ticket_rules:
        cur.executemany(
            """
            INSERT INTO event_ticket_rules (event_name, ticket_type, guests_per_ticket)
            VALUES (?, ?, ?)
            """,
            cleaned_ticket_rules,
        )

    if cleaned_square_mappings:
        cur.executemany(
            """
            INSERT INTO event_square_mappings (event_name, square_item_name, ticket_type)
            VALUES (?, ?, ?)
            """,
            cleaned_square_mappings,
        )

    if eventbrite_event_id or eventbrite_event_name:
        cur.execute(
            """
            INSERT INTO eventbrite_event_mappings (event_name, eventbrite_event_id, eventbrite_event_name)
            VALUES (?, ?, ?)
            """,
            (event_name, eventbrite_event_id, eventbrite_event_name),
        )

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "status": "ok",
        "event": {
            "id": event_id,
            "name": event_name,
            "event_date": event_date,
            "status": status,
            "ticket_rules_saved": len(cleaned_ticket_rules),
            "square_mappings_saved": len(cleaned_square_mappings),
            "eventbrite_mapping_saved": bool(eventbrite_event_id or eventbrite_event_name),
        },
    }, 200


@app.route("/api/events/notes", methods=["POST"])
@requires_auth
def api_save_event_notes():
    data = request.get_json(silent=True) or {}
    event_name = (data.get("name") or "").strip()
    notes = data.get("notes")
    if notes is None:
        notes = ""
    notes = str(notes).strip()

    if not event_name:
        return {"ok": False, "error": "Event name is required."}, 400

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()
    cur.execute("SELECT id FROM events WHERE name = ?", (event_name,))
    existing = cur.fetchone()

    if not existing:
        conn.close()
        return {
            "ok": False,
            "error": "Save the event with Edit Setup before adding a note.",
        }, 400

    cur.execute(
        """
        UPDATE events
        SET notes = ?
        WHERE name = ?
        """,
        (notes, event_name),
    )
    conn.commit()
    conn.close()

    return {"ok": True, "notes": notes}, 200



@app.route("/dashboard/income-summary")
@app.route("/admin/dashboard-redesign/income-summary")
@requires_auth
def income_summary_report():
    from datetime import datetime

    metrics, events, dashboard_preview_summary = get_live_dashboard_data()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute("""
        SELECT event_name, category, amount_cents, COALESCE(quantity, 0) AS quantity, notes
        FROM event_cash_revenue
    """)
    cash_rows = [dict(row) for row in cursor.fetchall()]

    cursor.execute("""
        SELECT event_name, category, amount_cents, notes, payment_method
        FROM event_expenses
    """)
    event_expense_rows = [dict(row) for row in cursor.fetchall()]

    cursor.execute("""
        SELECT category, amount_cents, notes, payment_method, expense_date
        FROM business_expenses
    """)
    business_expense_rows = [dict(row) for row in cursor.fetchall()]

    expense_rows = event_expense_rows + [
        {
            "event_name": "Non-Event Business Expenses",
            "category": row.get("category") or "Business Expense",
            "amount_cents": row.get("amount_cents") or 0,
            "notes": row.get("notes") or "",
            "payment_method": row.get("payment_method") or "Other",
        }
        for row in business_expense_rows
    ]

    business_expense_total = sum(
        int(row.get("amount_cents") or 0) / 100.0
        for row in business_expense_rows
    )

    conn.close()

    cash_by_event = {}
    other_revenue_total = 0.0
    ticket_cash_total_all = 0.0

    for cash in cash_rows:
        event_name = cash.get("event_name") or "Unknown"
        amount = int(cash.get("amount_cents") or 0) / 100.0
        quantity = int(cash.get("quantity") or 0)
        category = (cash.get("category") or "").strip().lower()
        notes = (cash.get("notes") or "").strip().lower()

        is_other_revenue = (
            "vendor" in category
            or "vendor" in notes
            or "sponsor" in category
            or "sponsor" in notes
            or "donation" in category
            or "donation" in notes
            or "other" in category
        )

        is_ticket_revenue = (
            not is_other_revenue
            and (
                "door" in category
                or "door" in notes
                or "ticket" in category
                or "ticket" in notes
                or quantity > 0
            )
        )

        cash_by_event.setdefault(event_name, {"ticket_cash": 0.0, "other": 0.0})

        if is_ticket_revenue:
            cash_by_event[event_name]["ticket_cash"] += amount
            ticket_cash_total_all += amount
        else:
            cash_by_event[event_name]["other"] += amount
            other_revenue_total += amount

    expenses_by_event = {}
    expenses_by_category_map = {}
    expense_total = 0.0

    for expense in expense_rows:
        event_name = expense.get("event_name") or "Unknown"
        category = expense.get("category") or "Other"
        amount = int(expense.get("amount_cents") or 0) / 100.0

        expenses_by_event[event_name] = expenses_by_event.get(event_name, 0.0) + amount
        expenses_by_category_map[category] = expenses_by_category_map.get(category, 0.0) + amount
        expense_total += amount

    event_rows = []
    ticket_revenue_total = 0.0

    for event in events:
        event_name = event.get("name") or "Unknown"
        base_ticket_revenue = float(event.get("total_revenue", 0) or 0)
        ticket_cash_revenue = cash_by_event.get(event_name, {}).get("ticket_cash", 0.0)
        other_revenue = cash_by_event.get(event_name, {}).get("other", 0.0)
        event_expenses = expenses_by_event.get(event_name, 0.0)

        ticket_revenue = base_ticket_revenue + ticket_cash_revenue
        total_event_income = ticket_revenue + other_revenue
        net_income = total_event_income - event_expenses

        ticket_revenue_total += ticket_revenue

        event_rows.append({
            "name": event_name,
            "ticket_revenue": ticket_revenue,
            "other_revenue": other_revenue,
            "expenses": event_expenses,
            "net_income": net_income,
        })

    if business_expense_total > 0:
        event_rows.append({
            "name": "Non-Event Business Expenses",
            "ticket_revenue": 0.0,
            "other_revenue": 0.0,
            "expenses": business_expense_total,
            "net_income": -business_expense_total,
        })

    expenses_by_category = [
        {"category": category, "amount": amount}
        for category, amount in sorted(expenses_by_category_map.items())
    ]

    total_income = ticket_revenue_total + other_revenue_total
    net_income = total_income - expense_total

    return render_template(
        "income_summary_report.html",
        generated_at=datetime.now().strftime("%B %d, %Y at %I:%M %p"),
        ticket_revenue_total=ticket_revenue_total,
        other_revenue_total=other_revenue_total,
        total_income=total_income,
        expense_total=expense_total,
        net_income=net_income,
        expenses_by_category=expenses_by_category,
        event_rows=event_rows,
    )


@app.route("/dashboard/revenue")
@app.route("/admin/dashboard-redesign/revenue")
@requires_auth
def admin_dashboard_revenue():
    maybe_start_square_sync("revenue")
    metrics, events, dashboard_preview_summary = get_live_dashboard_data(include_past=True)

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute("""
        SELECT name, event_date, status
        FROM events
        ORDER BY event_date
    """)
    event_setup_rows = [dict(row) for row in cursor.fetchall()]
    event_setup_map = {
        row["name"]: row
        for row in event_setup_rows
    }

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM memberships
        WHERE LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(amount, 0) > 0
        """
    )
    membership_log_count = int(cursor.fetchone()[0] or 0)

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'VIP Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    vip_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM memberships
        WHERE LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(amount, 0) > 0
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    membership_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    cursor.execute("""
        SELECT id,
               event_name,
               category,
               amount_cents,
               notes,
               payment_method,
               created_at
        FROM event_expenses
        ORDER BY created_at DESC, id DESC
    """)
    expense_rows = [dict(row) for row in cursor.fetchall()]

    cursor.execute("""
        SELECT id,
               category,
               amount_cents,
               notes,
               payment_method,
               expense_date,
               created_at
        FROM business_expenses
        ORDER BY created_at DESC, id DESC
    """)
    business_expense_rows = [dict(row) for row in cursor.fetchall()]
    business_expenses_total = sum(
        int(row.get("amount_cents") or 0) / 100.0
        for row in business_expense_rows
    )

    cursor.execute("""
        SELECT id,
               event_name,
               category,
               amount_cents,
               COALESCE(quantity, 0) AS quantity,
               notes,
               created_at
        FROM event_cash_revenue
        ORDER BY created_at DESC, id DESC
    """)
    cash_rows = [dict(row) for row in cursor.fetchall()]

    # Manual revenue entries that already created MANUAL_* ticket rows
    # must not add their ticket quantity a second time on the Revenue page.
    cursor.execute("""
        SELECT payment_id
        FROM event_tickets
        WHERE UPPER(COALESCE(payment_id, '')) LIKE 'MANUAL_%'
    """)
    revenue_manual_cash_ids = set()
    revenue_manual_source_by_cash_id = {}

    for manual_row in cursor.fetchall():
        manual_payment_id = str(manual_row["payment_id"] or "").strip()
        manual_payment_base = manual_payment_id.split(":", 1)[0]

        try:
            manual_cash_id = int(
                manual_payment_base.rsplit("_", 1)[1]
            )
        except (IndexError, TypeError, ValueError):
            continue

        revenue_manual_cash_ids.add(manual_cash_id)

        source_part = manual_payment_base[len("MANUAL_"):]
        source_part = source_part.rsplit("_", 1)[0]

        if source_part:
            revenue_manual_source_by_cash_id[manual_cash_id] = (
                source_part.replace("_", " ").title()
            )

    cursor.execute("""
        SELECT
            COALESCE(event_name, 'Unknown') AS event_name,
            CASE
                WHEN LOWER(COALESCE(payment_id, '')) LIKE 'eventbrite:%'
                     AND COALESCE(event_name, '') = 'Battle of the DJs'
                    THEN 'Eventbrite'

                WHEN LOWER(TRIM(COALESCE(ticket_type, ''))) = 'general admission'
                     AND COALESCE(amount_cents, 0) = 2000
                     AND COALESCE(event_name, '') = 'Battle of the DJs'
                    THEN 'Door - Square'

                ELSE COALESCE(ticket_type, 'Ticket')
            END AS ticket_type,
            SUM(CASE WHEN LOWER(TRIM(COALESCE(status,''))) NOT IN ('voided','cancelled','canceled') AND LOWER(TRIM(COALESCE(refund_status,''))) NOT IN ('refunded','refund pending','pending','partially refunded') THEN 1 ELSE 0 END) AS quantity,
            COALESCE(SUM(MAX(
                COALESCE(amount_cents, 0)
                - COALESCE(refunded_amount_cents, 0), 0
            )), 0) AS amount_cents
        FROM event_tickets

        GROUP BY
            COALESCE(event_name, 'Unknown'),
            CASE
                WHEN LOWER(COALESCE(payment_id, '')) LIKE 'eventbrite:%'
                     AND COALESCE(event_name, '') = 'Battle of the DJs'
                    THEN 'Eventbrite'

                WHEN LOWER(TRIM(COALESCE(ticket_type, ''))) = 'general admission'
                     AND COALESCE(amount_cents, 0) = 2000
                     AND COALESCE(event_name, '') = 'Battle of the DJs'
                    THEN 'Door - Square'

                ELSE COALESCE(ticket_type, 'Ticket')
            END
    """)
    ticket_revenue_rows = [dict(row) for row in cursor.fetchall()]

    ticket_revenue_by_event = {}
    ticket_breakdown_by_event = {}

    for ticket_row in ticket_revenue_rows:
        ticket_event_name = ticket_row.get("event_name") or "Unknown"
        ticket_type = ticket_row.get("ticket_type") or "Ticket"
        ticket_quantity = int(ticket_row.get("quantity") or 0)
        ticket_revenue = int(ticket_row.get("amount_cents") or 0) / 100.0

        ticket_revenue_by_event[ticket_event_name] = (
            ticket_revenue_by_event.get(ticket_event_name, 0.0) + ticket_revenue
        )

        ticket_breakdown_by_event.setdefault(ticket_event_name, [])
        ticket_breakdown_by_event[ticket_event_name].append({
            "name": ticket_type,
            "quantity": ticket_quantity,
            "estimated_attendance": ticket_quantity,
            "price": 0,
            "revenue": ticket_revenue,
        })

    expenses_by_event = {}
    cash_by_event = {}
    total_expenses = 0.0
    total_cash_revenue = 0.0
    donation_revenue = 0.0

    for cash in cash_rows:
        event_name = cash.get("event_name") or "Unknown"
        amount = int(cash.get("amount_cents") or 0) / 100.0
        category = (cash.get("category") or "").strip().lower()
        notes = (cash.get("notes") or "").strip().lower()

        if category == "comp":
            amount = 0.0

        total_cash_revenue += amount

        if "donation" in category or "donation" in notes:
            donation_revenue += amount

        cash_by_event.setdefault(event_name, [])
        cash_by_event[event_name].append({
            "id": cash.get("id"),
            "category": cash.get("category") or "Cash Revenue",
            "amount": amount,
            "quantity": int(cash.get("quantity") or 0),
            "notes": cash.get("notes") or "",
            "created_at": cash.get("created_at") or "",
        })

    for expense in expense_rows:
        event_name = expense.get("event_name") or "Unknown"
        amount = int(expense.get("amount_cents") or 0) / 100.0
        total_expenses += amount

        expenses_by_event.setdefault(event_name, [])
        expenses_by_event[event_name].append({
            "id": expense.get("id"),
            "event_name": event_name,
            "category": expense.get("category") or "Expense",
            "amount": amount,
            "notes": expense.get("notes") or "",
            "payment_method": expense.get("payment_method") or "Other",
            "created_at": expense.get("created_at") or "",
        })

    existing_event_names = {
        event.get("name")
        for event in events
        if event.get("name")
    }

    for setup_event in event_setup_rows:
        setup_name = setup_event.get("name")

        if not setup_name or setup_name in existing_event_names:
            continue

        events.append({
            "name": setup_name,
            "total_tickets": 0,
            "total_revenue": 0,
            "ticket_revenue": 0,
            "cash_revenue": 0,
            "expenses": 0,
            "net_profit": 0,
            "ticket_breakdown": [],
            "revenue_breakdown": [],
            "revenue_sources": [],
            "cash_breakdown": [],
            "expense_breakdown": [],
        })

    for event in events:
        event_name = event.get("name")
        setup = event_setup_map.get(event_name, {})
        event["event_date"] = setup.get("event_date") or event.get("event_date") or ""
        event["status_label"] = setup.get("status") or event.get("status_label") or "Upcoming"
        event_expenses = expenses_by_event.get(event_name, [])
        event_cash_rows = cash_by_event.get(event_name, [])
        event_expense_total = sum(float(item.get("amount", 0) or 0) for item in event_expenses)

        online_ticket_revenue = float(ticket_revenue_by_event.get(event_name, 0.0) or 0.0)

        # Only rebuild tickets when the shared dashboard data did not already provide them.
        if ticket_breakdown_by_event.get(event_name) and not event.get("tickets"):
            event["tickets"] = ticket_breakdown_by_event.get(event_name, [])

        if online_ticket_revenue > float(event.get("total_revenue", 0) or 0):
            event["total_revenue"] = online_ticket_revenue
            event["ticket_revenue"] = online_ticket_revenue

        # Add fallback revenue rows only when shared dashboard data did not provide them.
        if ticket_breakdown_by_event.get(event_name) and not event.get("revenue_sources"):
            event.setdefault("revenue_sources", [])
            existing_revenue_source_names = {
                (source.get("name") or "").strip().lower()
                for source in event.get("revenue_sources", []) or []
            }

            for ticket_item in ticket_breakdown_by_event.get(event_name, []):
                source_name = (ticket_item.get("name") or "Ticket").strip()
                source_revenue = float(ticket_item.get("revenue", 0) or 0)
                source_quantity = int(ticket_item.get("quantity", 0) or 0)

                if source_revenue <= 0 and source_quantity <= 0:
                    continue

                if source_name.lower() in existing_revenue_source_names:
                    continue

                event["revenue_sources"].append({
                    "name": source_name,
                    "quantity": source_quantity,
                    "revenue": source_revenue,
                })
                existing_revenue_source_names.add(source_name.lower())

        ticket_cash_rows = []
        other_cash_rows = []

        for cash_item in event_cash_rows:
            category = (cash_item.get("category") or "").strip().lower()
            notes = (cash_item.get("notes") or "").strip().lower()
            quantity = int(cash_item.get("quantity", 0) or 0)

            is_other_revenue = (
                "vendor" in category
                or "vendor" in notes
                or "sponsor" in category
                or "sponsor" in notes
                or "donation" in category
                or "donation" in notes
                or "other" in category
            )

            is_ticket_revenue = (
                category != "comp"
                and not is_other_revenue
                and (
                    "door" in category
                    or "door" in notes
                    or "ticket" in category
                    or "ticket" in notes
                    or quantity > 0
                )
            )

            if is_ticket_revenue:
                ticket_cash_rows.append(cash_item)
            else:
                other_cash_rows.append(cash_item)

        ticket_cash_total = sum(float(item.get("amount", 0) or 0) for item in ticket_cash_rows)
        ticket_cash_quantity = sum(int(item.get("quantity", 0) or 0) for item in ticket_cash_rows)
        other_cash_total = sum(float(item.get("amount", 0) or 0) for item in other_cash_rows)
        event_cash_total = ticket_cash_total + other_cash_total

        # Cash is a payment source, not a ticket type. Merge each cash/door
        # entry into its actual ticket type from the saved notes.
        if ticket_cash_rows:
            event.setdefault("tickets", [])

            for cash_item in ticket_cash_rows:
                cash_quantity = int(cash_item.get("quantity", 0) or 0)
                cash_amount = float(cash_item.get("amount", 0) or 0)
                cash_notes = cash_item.get("notes") or ""
                cash_ticket_type = "General Admission"

                cash_row_id = int(cash_item.get("id") or 0)
                breakdown_quantity = (
                    0
                    if cash_row_id in revenue_manual_cash_ids
                    else cash_quantity
                )

                for note_part in cash_notes.split("|"):
                    note_part = note_part.strip()

                    if ":" not in note_part:
                        continue

                    note_key, note_value = note_part.split(":", 1)

                    if (
                        note_key.strip().lower() == "ticket type"
                        and note_value.strip()
                    ):
                        cash_ticket_type = note_value.strip()
                        break

                matching_ticket = next(
                    (
                        ticket
                        for ticket in event["tickets"]
                        if (ticket.get("name") or "").strip().lower()
                        == cash_ticket_type.lower()
                    ),
                    None,
                )

                if matching_ticket:
                    matching_ticket["quantity"] = (
                        int(matching_ticket.get("quantity", 0) or 0)
                        + breakdown_quantity
                    )
                    matching_ticket["estimated_attendance"] = (
                        int(
                            matching_ticket.get(
                                "estimated_attendance",
                                matching_ticket.get("quantity", 0),
                            )
                            or 0
                        )
                        + breakdown_quantity
                    )
                    matching_ticket["revenue"] = (
                        float(matching_ticket.get("revenue", 0) or 0)
                        + cash_amount
                    )
                else:
                    if breakdown_quantity > 0:
                        event["tickets"].append({
                            "name": cash_ticket_type,
                            "quantity": breakdown_quantity,
                            "estimated_attendance": breakdown_quantity,
                            "price": 0,
                            "revenue": cash_amount,
                        })

        # Bottom-left box: other/non-ticket revenue only.
        event["cash_revenue"] = other_cash_rows

        # Keep every manually entered revenue row available separately
        # so admins can edit or delete the original saved entries.
        event["manual_revenue_entries"] = event_cash_rows

        event["cash_revenue_total"] = event_cash_total
        event["ticket_cash_revenue_total"] = ticket_cash_total
        event["other_revenue_total"] = other_cash_total
        event["expenses"] = event_expenses
        event["expense_total"] = event_expense_total
        event["total_revenue_with_cash"] = float(event.get("total_revenue", 0) or 0) + event_cash_total
        event["net_profit"] = event["total_revenue_with_cash"] - event_expense_total

        event["total_tickets"] = sum(
            int(ticket.get("quantity", 0) or 0)
            for ticket in event.get("tickets", []) or []
        )

        # Top-right box: show each manual payment source separately.
        if ticket_cash_total > 0:
            event.setdefault("revenue_sources", [])

            manual_source_totals = {}

            for cash_item in ticket_cash_rows:
                cash_row_id = int(cash_item.get("id") or 0)
                category_label = (
                    cash_item.get("category") or "Manual Revenue"
                ).strip()

                source_name = revenue_manual_source_by_cash_id.get(
                    cash_row_id,
                    category_label,
                )

                source_key = source_name.strip()

                if source_key not in manual_source_totals:
                    manual_source_totals[source_key] = {
                        "name": source_key,
                        "quantity": 0,
                        "revenue": 0.0,
                    }

                manual_source_totals[source_key]["quantity"] += int(
                    cash_item.get("quantity", 0) or 0
                )
                manual_source_totals[source_key]["revenue"] += float(
                    cash_item.get("amount", 0) or 0
                )

            event["revenue_sources"].extend(
                manual_source_totals.values()
            )

    # Merge duplicate revenue rows with the same display name.
    # Example: Door Square + Door Cash should display as one Door total.
    for event in events:
        merged_sources = {}
        for source in event.get("revenue_sources", []) or []:
            name = (source.get("name") or "Revenue").strip()
            if name not in merged_sources:
                merged_sources[name] = {
                    "name": name,
                    "quantity": 0,
                    "revenue": 0.0,
                }
            merged_sources[name]["quantity"] += int(source.get("quantity", 0) or 0)
            merged_sources[name]["revenue"] += float(source.get("revenue", 0) or 0)

        event["revenue_sources"] = list(merged_sources.values())

    past_event_names = set()

    for row in event_setup_rows:
        event_name = (row.get("name") or "").strip()
        stored_status = (row.get("status") or "Upcoming").strip()
        stored_status_lower = stored_status.lower()

        if not event_name:
            continue

        automatic_status = automatic_event_status(
            row.get("event_date"),
            stored_status,
            event_name,
        )

        if stored_status_lower == "completed" or automatic_status == "Past":
            past_event_names.add(event_name)

    past_events = [
        event
        for event in events
        if event.get("name") in past_event_names
    ]

    upcoming_events = [
        event
        for event in events
        if event.get("name") not in past_event_names
    ]

    past_expenses_total = sum(float(event.get("expense_total", 0) or 0) for event in past_events)
    past_revenue_total = sum(float(event.get("total_revenue_with_cash", event.get("total_revenue", 0)) or 0) for event in past_events)
    past_net_profit = past_revenue_total - past_expenses_total

    metrics["cash_revenue"] = total_cash_revenue
    metrics["donation_revenue"] = donation_revenue
    metrics["business_expenses"] = business_expenses_total
    metrics["total_expenses"] = total_expenses + business_expenses_total
    metrics["gross_revenue_with_cash"] = float(
        metrics.get("square_total_collected", 0) or 0
    )
    metrics["net_profit"] = metrics["gross_revenue_with_cash"] - metrics["total_expenses"]

    cursor.execute(
        """
        SELECT
            SUM(
                CASE
                    WHEN LOWER(COALESCE(membership_group, 'circle')) = 'original'
                    THEN 1 ELSE 0
                END
            ),
            SUM(
                CASE
                    WHEN LOWER(COALESCE(membership_group, 'circle')) = 'original'
                    THEN 0 ELSE 1
                END
            )
        FROM memberships
        WHERE LOWER(COALESCE(status, '')) = 'active'
          AND COALESCE(amount, 0) > 0
        """
    )
    membership_split = cursor.fetchone() or (0, 0)
    originals_count = int(membership_split[0] or 0)
    regular_count = int(membership_split[1] or 0)
    member_stats = {
        "total_members": originals_count + regular_count,
        "originals_count": originals_count,
        "regular_count": regular_count,
        "vip_email_count": len(vip_recipients),
        "monthly_revenue": 0.0,
        "annual_projection": 0.0,
        "originals_revenue": 0.0,
        "regular_revenue": 0.0,
    }

    metrics.setdefault("cash_revenue", 0.0)
    metrics.setdefault("total_expenses", 0.0)
    metrics.setdefault(
        "gross_revenue_with_cash",
        float(metrics.get("square_total_collected", 0) or 0),
    )
    metrics.setdefault(
        "net_profit",
        float(metrics.get("gross_revenue_with_cash", 0) or 0) - float(metrics.get("total_expenses", 0) or 0),
    )

    conn.close()

    # Revenue page membership summary should show expected recurring revenue,
    # not total collected payment history.
    monthly_membership_rate = 10.0
    member_stats["monthly_revenue"] = float(member_stats.get("total_members", 0) or 0) * monthly_membership_rate
    member_stats["originals_revenue"] = float(member_stats.get("originals_count", 0) or 0) * monthly_membership_rate
    member_stats["regular_revenue"] = float(member_stats.get("regular_count", 0) or 0) * monthly_membership_rate
    member_stats["annual_projection"] = member_stats["monthly_revenue"] * 12

    def export_money(value):
        return f"{float(value or 0):.2f}"

    revenue_export_rows = [
        ["Section", "Label", "Value", "Notes"],
        ["Summary", "Ticket Revenue", export_money(metrics.get("ticket_revenue")), "Paid ticket sales"],
        ["Summary", "Membership Revenue Collected", export_money(metrics.get("membership_revenue")), "Membership payments received"],
        ["Summary", "Merch Revenue", export_money(metrics.get("merch_revenue")), "Paid shirt orders"],
        ["Summary", "Donations", export_money(metrics.get("donation_revenue")), "Donations received"],
        ["Summary", "Tips / Other", export_money(metrics.get("tips_other_revenue")), "Tips and other revenue"],
        ["Summary", "Total Collected", export_money(metrics.get("gross_revenue_with_cash")), "All tracked revenue"],
        ["Summary", "Expenses", export_money(metrics.get("total_expenses")), "Event and business expenses"],
        ["Summary", "Net", export_money(metrics.get("net_profit")), "Total collected minus expenses"],
        ["Summary", "Door / Cash Tracked", export_money(metrics.get("cash_revenue")), "Manual cash and door entries"],
        ["Members", "Original Members", str(member_stats.get("originals_count") or 0), "Active Jukebox Circle Originals"],
        ["Members", "Jukebox Circle", str(member_stats.get("regular_count") or 0), "Active Jukebox Circle members"],
        ["Members", "Expected Monthly", export_money(member_stats.get("monthly_revenue")), "Active members times $10"],
    ]

    for event in list(upcoming_events) + list(past_events):
        revenue_export_rows.append([
            "Event",
            event.get("name") or "Event",
            export_money(event.get("total_revenue_with_cash", event.get("total_revenue"))),
            (
                f"{event.get('status_label') or 'Upcoming'}"
                f" | tickets {int(event.get('total_tickets_sold') or 0)}"
                f" | expenses {export_money(event.get('expense_total'))}"
            ),
        ])

    year_start = date(date.today().year, 1, 1)
    revenue_breakdown = build_tax_report(
        year_start,
        date.today(),
        f"{date.today().year} so far",
    )

    return render_template(
        "revenue_dashboard.html",
        metrics=metrics,
        revenue_breakdown=revenue_breakdown,
        member_stats=member_stats,
        expenses_by_event=expenses_by_event,
        cash_by_event=cash_by_event,
        expense_rows=expense_rows,
        business_expense_rows=business_expense_rows,
        cash_rows=cash_rows,
        events=events,
        upcoming_events=upcoming_events,
        past_events=past_events,
        past_expenses_total=past_expenses_total,
        past_revenue_total=past_revenue_total,
        past_net_profit=past_net_profit,
        vip_members=[],
        membership_log_members=[],
        vip_count=0,
        membership_count=membership_log_count,
        membership_log_count=membership_log_count,
        event_demand_votes=[],
        total_demand_votes=0,
        active_suggestions=[],
        archived_suggestions=[],
        vip_recipients=vip_recipients,
        membership_recipients=membership_recipients,
        square_connected=bool(SQUARE_ACCESS_TOKEN),
        dashboard_preview_summary=dashboard_preview_summary,
        revenue_export_rows=revenue_export_rows,
    )


@app.route("/dashboard/events")
@app.route("/admin/dashboard-redesign/events")
@requires_auth
def admin_dashboard_events():
    metrics, events, dashboard_preview_summary = get_live_dashboard_data(include_past=True)

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    cur.execute("""
        SELECT name, event_date, status
        FROM events
        ORDER BY event_date
    """)
    event_setup_rows = [dict(row) for row in cur.fetchall()]
    event_setup_map = {
        row["name"]: row
        for row in event_setup_rows
    }

    cur.execute("""
        SELECT id,
               event_name,
               name,
               email,
               ticket_type,
               ticket_id,
               payment_id,
               amount_cents,
               checked_in,
               COALESCE(checked_in_count, 0) AS checked_in_count,
               status,
               COALESCE(refund_status, 'Not Refunded') AS refund_status,
               COALESCE(refunded_amount_cents, 0) AS refunded_amount_cents,
               square_refund_id,
               refund_reason,
               event_date,
               created_at
        FROM event_tickets
        ORDER BY event_name, event_date, created_at DESC
    """)
    ticket_rows = [dict(row) for row in cur.fetchall()]

    cur.execute("""
        SELECT event_name,
               ticket_type,
               guests_per_ticket
        FROM event_ticket_rules
    """)
    ticket_rule_rows = [dict(row) for row in cur.fetchall()]

    ticket_rule_map = {
        (
            (row.get("event_name") or "").strip().lower(),
            (row.get("ticket_type") or "").strip().lower(),
        ): max(1, int(row.get("guests_per_ticket") or 1))
        for row in ticket_rule_rows
    }

    event_ticket_types = {}

    for row in ticket_rule_rows:
        event_name = (row.get("event_name") or "").strip()
        ticket_type = (row.get("ticket_type") or "").strip()

        if not event_name or not ticket_type:
            continue

        event_ticket_types.setdefault(event_name, [])

        if ticket_type not in event_ticket_types[event_name]:
            event_ticket_types[event_name].append(ticket_type)

    cur.execute("""
        SELECT COALESCE(et.event_name, 'Unknown') AS event_name,
               SUM(
                   CASE
                       WHEN COALESCE(et.checked_in_count, 0) > 0
                       THEN MIN(COALESCE(et.checked_in_count, 0), COALESCE(etr.guests_per_ticket, 1))
                       WHEN COALESCE(et.checked_in, 0) = 1
                         OR LOWER(COALESCE(et.status, '')) IN ('checked_in', 'checked in', 'used')
                       THEN COALESCE(etr.guests_per_ticket, 1)
                       ELSE 0
                   END
               ) AS checked_in_count
        FROM event_tickets et
        LEFT JOIN event_ticket_rules etr
          ON LOWER(TRIM(et.event_name)) = LOWER(TRIM(etr.event_name))
         AND LOWER(TRIM(et.ticket_type)) = LOWER(TRIM(etr.ticket_type))
        GROUP BY COALESCE(et.event_name, 'Unknown')
    """)
    checked_in_count_map = {
        row["event_name"]: int(row["checked_in_count"] or 0)
        for row in cur.fetchall()
    }

    cur.execute("""
        SELECT id,
               event_name,
               category,
               COALESCE(quantity, 0) AS quantity,
               amount_cents,
               notes,
              event_date,
               created_at
        FROM event_cash_revenue
        ORDER BY event_name, created_at
    """)
    cash_rows = [dict(row) for row in cur.fetchall()]
    conn.close()

    cash_totals_by_event = {}
    cash_quantity_by_event = {}
    cash_ticket_breakdown_by_event = {}

    # Named manual sales create MANUAL_* event_tickets rows for Guest List
    # and Check-In. Track their linked event_cash_revenue IDs so ticket
    # quantities are not counted a second time from the revenue table.
    manual_cash_ids = set()

    for ticket_row in ticket_rows:
        manual_payment_id = str(
            ticket_row.get("payment_id") or ""
        ).strip()

        if not manual_payment_id.startswith("MANUAL_"):
            continue

        manual_payment_base = manual_payment_id.split(":", 1)[0]

        try:
            manual_cash_id = int(
                manual_payment_base.rsplit("_", 1)[1]
            )
        except (IndexError, TypeError, ValueError):
            continue

        manual_cash_ids.add(manual_cash_id)

    for cash_row in cash_rows:
        cash_event_name = cash_row.get("event_name") or "Unknown"
        cash_amount = float(cash_row.get("amount_cents", 0) or 0) / 100.0
        cash_quantity = int(cash_row.get("quantity", 0) or 0)
        cash_category = (cash_row.get("category") or "").strip().lower()
        cash_notes = cash_row.get("notes") or ""

        cash_totals_by_event[cash_event_name] = cash_totals_by_event.get(cash_event_name, 0.0) + cash_amount

        counts_as_ticket = (
            cash_quantity > 0
            and cash_category != "comp"
            and "vendor" not in cash_category
            and "sponsor" not in cash_category
        )

        if counts_as_ticket:
            cash_row_id = int(cash_row.get("id") or 0)

            if cash_row_id not in manual_cash_ids:
                cash_quantity_by_event[cash_event_name] = (
                    cash_quantity_by_event.get(cash_event_name, 0)
                    + cash_quantity
                )

            cash_ticket_type = "Cash / Door Tickets"
            for note_part in cash_notes.split("|"):
                note_part = note_part.strip()
                if ":" not in note_part:
                    continue

                note_key, note_value = note_part.split(":", 1)
                if note_key.strip().lower() == "ticket type" and note_value.strip():
                    cash_ticket_type = note_value.strip()

            cash_ticket_breakdown_by_event.setdefault(cash_event_name, {})
            cash_ticket_breakdown_by_event[cash_event_name][cash_ticket_type] = (
                cash_ticket_breakdown_by_event[cash_event_name].get(cash_ticket_type, 0)
                + cash_quantity
            )

    for event in events:
        event_name = event.get("name") or ""
        cash_total = cash_totals_by_event.get(event_name, 0.0)
        cash_quantity = cash_quantity_by_event.get(event_name, 0)

        event["cash_revenue_total"] = cash_total
        event["cash_ticket_quantity"] = cash_quantity

        # Events page should show total attendance/tickets including cash/door sales.
        base_ticket_count = int(event.get("total_tickets_sold") or 0)
        base_estimated_attendance = int(event.get("estimated_attendance") or base_ticket_count or 0)
        event["online_ticket_count"] = base_ticket_count
        event["total_tickets_sold"] = base_ticket_count + cash_quantity
        event["estimated_attendance"] = base_estimated_attendance + cash_quantity

        event["total_revenue_with_cash"] = float(event.get("total_revenue", 0) or 0) + cash_total
        event["net_profit"] = event["total_revenue_with_cash"]

    guests_by_event = {}
    vip_by_event = {}
    checkin_by_event = {}

    for row in ticket_rows:
        event_name = row.get("event_name") or "Unknown"
        payment_id = row.get("payment_id") or ""
        ticket_type = row.get("ticket_type") or "Ticket"
        raw_name = (row.get("name") or "").strip()
        raw_email = (row.get("email") or "").strip()

        placeholder_names = {"", "guest", "no name", "unknown", "door sale", "door sales"}
        placeholder_emails = {"", "no-email@example.com", "none", "unknown"}

        has_real_name = raw_name.lower() not in placeholder_names
        has_real_email = raw_email.lower() not in placeholder_emails

        # Skip placeholder/no-name door-sale rows from guest, VIP, and check-in logs.
        # Cash/door totals still count in revenue and attendance, just not in named guest logs.
        if not has_real_name and not has_real_email:
            continue

        checked_in = int(row.get("checked_in") or 0) == 1 or str(row.get("status") or "").lower() in ("checked_in", "checked in", "used")
        ticket_id = (row.get("ticket_id") or "").strip()

        if payment_id.startswith("COMP_") or ticket_id.startswith("COMP_"):
            source = "Comp"
        elif payment_id.startswith("eventbrite:"):
            source = "Eventbrite"
        elif payment_id.startswith("MANUAL_"):
            manual_source = payment_id.split("_", 2)[1] if "_" in payment_id else "OTHER"
            source = manual_source.replace("_", " ").title()
        else:
            source = "Square"
        guests_per_ticket = ticket_rule_map.get(
            (
                event_name.strip().lower(),
                ticket_type.strip().lower(),
            ),
            1,
        )

        checked_in_count = int(row.get("checked_in_count") or 0)
        if checked_in and checked_in_count <= 0:
            checked_in_count = guests_per_ticket

        checked_in_count = max(0, min(checked_in_count, guests_per_ticket))

        guest = {
            "name": raw_name if has_real_name else raw_email,
            "email": raw_email if has_real_email else "",
            "phone": "",
            "ticket_type": ticket_type,
            "event_date": (row.get("event_date") or "").strip(),
            "quantity": guests_per_ticket,
            "source": source,
            "checked_in": checked_in_count >= guests_per_ticket,
            "checked_in_count": checked_in_count,
            "ticket_id": row.get("ticket_id") or "",
            "ticket_ids": [row.get("ticket_id") or ""],
            "ticket_row_ids": [row.get("id")] if row.get("id") else [],
            "payment_ids": [payment_id] if payment_id else [],
            "amount_cents": int(row.get("amount_cents") or 0),
            "refund_statuses": [
                str(row.get("refund_status") or "Not Refunded").strip()
            ],
            "square_refund_ids": [
                str(row.get("square_refund_id") or "").strip()
            ] if row.get("square_refund_id") else [],
            "refund_reason": str(row.get("refund_reason") or "").strip(),
        }

        guests_by_event.setdefault(event_name, []).append(guest)
        checkin_by_event.setdefault(event_name, []).append(guest)

        if "vip" in ticket_type.lower():
            vip_by_event.setdefault(event_name, []).append(guest)

    def group_guest_rows(rows):
        grouped = {}

        for guest in rows:
            source = (guest.get("source") or "").strip().lower()

            payment_group = ""

            if source == "square":
                payment_group = next(
                    (
                        str(payment_id).split(":", 1)[0].strip()
                        for payment_id in guest.get("payment_ids", [])
                        if str(payment_id or "").strip()
                    ),
                    "",
                )

            key = (
                (guest.get("name") or "").strip().lower(),
                (guest.get("email") or "").strip().lower(),
                (guest.get("ticket_type") or "").strip().lower(),
                source,
                payment_group,
            )

            guest_quantity = int(guest.get("quantity") or 0)
            guest_checked_count = int(guest.get("checked_in_count") or 0)

            if key not in grouped:
                grouped[key] = dict(guest)
                grouped[key]["quantity"] = guest_quantity
                grouped[key]["checked_in_count"] = guest_checked_count
                grouped[key]["ticket_ids"] = [
                    ticket_id
                    for ticket_id in guest.get("ticket_ids", [])
                    if ticket_id
                ]
                grouped[key]["ticket_row_ids"] = [
                    ticket_row_id
                    for ticket_row_id in guest.get("ticket_row_ids", [])
                    if ticket_row_id
                ]
                grouped[key]["payment_ids"] = [
                    payment_id
                    for payment_id in guest.get("payment_ids", [])
                    if payment_id
                ]
                grouped[key]["amount_cents"] = int(
                    guest.get("amount_cents") or 0
                )
                grouped[key]["refund_statuses"] = [
                    status
                    for status in guest.get("refund_statuses", [])
                    if status
                ]
                grouped[key]["square_refund_ids"] = [
                    refund_id
                    for refund_id in guest.get("square_refund_ids", [])
                    if refund_id
                ]
            else:
                grouped[key]["quantity"] += guest_quantity
                grouped[key]["checked_in_count"] += guest_checked_count
                grouped[key].setdefault("ticket_ids", [])
                grouped[key]["ticket_ids"].extend([
                    ticket_id
                    for ticket_id in guest.get("ticket_ids", [])
                    if ticket_id
                ])
                grouped[key].setdefault("ticket_row_ids", [])
                grouped[key]["ticket_row_ids"].extend([
                    ticket_row_id
                    for ticket_row_id in guest.get("ticket_row_ids", [])
                    if ticket_row_id
                ])
                grouped[key].setdefault("payment_ids", [])
                grouped[key]["payment_ids"].extend([
                    payment_id
                    for payment_id in guest.get("payment_ids", [])
                    if payment_id
                ])
                grouped[key]["amount_cents"] = int(
                    grouped[key].get("amount_cents") or 0
                ) + int(guest.get("amount_cents") or 0)
                grouped[key].setdefault("refund_statuses", [])
                grouped[key]["refund_statuses"].extend([
                    status
                    for status in guest.get("refund_statuses", [])
                    if status
                ])
                grouped[key].setdefault("square_refund_ids", [])
                grouped[key]["square_refund_ids"].extend([
                    refund_id
                    for refund_id in guest.get("square_refund_ids", [])
                    if refund_id
                ])

        cleaned = []
        for guest in grouped.values():
            quantity = int(guest.get("quantity") or 0)
            checked_count = int(guest.get("checked_in_count") or 0)
            guest["checked_in"] = checked_count >= quantity and quantity > 0
            guest["checked_in_display"] = f"{checked_count} of {quantity}"

            payment_ids = {
                str(payment_id).split(":", 1)[0].strip()
                for payment_id in guest.get("payment_ids", [])
                if str(payment_id or "").strip()
            }

            refund_statuses = {
                str(status or "Not Refunded").strip()
                for status in guest.get("refund_statuses", [])
            }

            blocked_statuses = {
                "Refund Pending",
                "Pending",
                "Refunded",
                "Partially Refunded",
            }

            guest["payment_ids"] = sorted(payment_ids)
            guest["refund_statuses"] = sorted(refund_statuses)
            guest["refund_status"] = (
                next(iter(refund_statuses))
                if len(refund_statuses) == 1
                else "Mixed"
            )
            guest["can_refund"] = (
                str(guest.get("source") or "").strip().lower() == "square"
                and bool(guest.get("ticket_row_ids"))
                and len(payment_ids) == 1
                and checked_count == 0
                and not any(
                    status in blocked_statuses
                    for status in refund_statuses
                )
                and int(guest.get("amount_cents") or 0) > 0
            )

            cleaned.append(guest)

        return cleaned

    def format_event_date(value):
        if not value:
            return "Upcoming"

        try:
            from datetime import datetime
            parsed = datetime.strptime(value, "%Y-%m-%d")
            return parsed.strftime("%B %-d, %Y")
        except Exception:
            try:
                from datetime import datetime
                parsed = datetime.strptime(value, "%Y-%m-%d")
                return parsed.strftime("%B %#d, %Y")
            except Exception:
                return value

    def badge_class_for_status(status):
        raw = (status or "").strip().lower()

        if raw == "completed":
            return "success"
        if raw in ("live", "active"):
            return "live"
        return "warning"

    existing_event_names = {
        event.get("name")
        for event in events
        if event.get("name")
    }

    for setup_event in event_setup_rows:
        setup_name = setup_event.get("name")

        if not setup_name or setup_name in existing_event_names:
            continue

        events.append({
            "name": setup_name,
            "total_tickets": 0,
            "total_revenue": 0,
            "ticket_revenue": 0,
            "cash_revenue": 0,
            "expenses": 0,
            "net_profit": 0,
            "ticket_breakdown": [],
            "revenue_breakdown": [],
            "cash_breakdown": [],
            "expense_breakdown": [],
        })

    for event in events:
        setup = event_setup_map.get(event.get("name"), {})
        stored_status = (setup.get("status") or "Upcoming").strip()
        stored_status_lower = stored_status.lower()

        # Preserve exceptional manual statuses. Otherwise, determine the
        # display status automatically from the event date.
        public_event = public_event_record(event.get("name") or "")
        if (
            not public_event
            and (event.get("name") or "").strip().lower() == "battle of the djs part 2"
        ):
            public_event = public_event_record("Battle of the DJs Part Two")

        if stored_status_lower in ("cancelled", "canceled", "postponed"):
            status_label = stored_status
        else:
            automatic_status = automatic_event_status(
                setup.get("event_date"),
                stored_status,
                event.get("name") or "",
            )
            status_label = "Completed" if automatic_status == "Past" else automatic_status
            # Ticket-only history for a finished public event has no setup date,
            # so it used to fall back to Upcoming and sit beside Friday Reset.
            if (
                status_label != "Completed"
                and public_event
                and (public_event.get("status") or "").lower() == "past"
                and (event.get("name") or "").strip().lower() not in RECURRING_DASHBOARD_EVENTS
            ):
                setup_day = parse_event_date_value(setup.get("event_date"))
                if not setup_day or setup_day < date.today():
                    status_label = "Completed"

        event["date"] = format_event_date(setup.get("event_date"))
        if (
            public_event
            and public_event.get("event_datetime")
            and (not setup.get("event_date") or event["date"] in {"", "Upcoming"})
            and (event.get("name") or "").strip().lower() not in RECURRING_DASHBOARD_EVENTS
        ):
            event["date"] = public_event.get("event_datetime")
        event["status_label"] = status_label
        event["badge_class"] = badge_class_for_status(status_label)
        event["guests"] = group_guest_rows(guests_by_event.get(event.get("name"), []))
        event["vip_guests"] = group_guest_rows(vip_by_event.get(event.get("name"), []))
        event["checkin_guests"] = group_guest_rows(checkin_by_event.get(event.get("name"), []))

        comp_ticket_count = sum(
            int(guest.get("quantity", 1) or 1)
            for guest in event.get("guests", []) or []
            if (guest.get("source") or "").strip().lower() == "comp"
        )

        event["comp_ticket_count"] = comp_ticket_count
        event["guest_list_count"] = comp_ticket_count

        # Comp tickets are already included under their actual ticket type,
        # such as Early Bird, General Admission, or VIP. Keep the Comp count
        # only as an informational guest-list metric so it is not counted twice.

        existing_ticket_items = event.get("tickets", []) or []
        has_ticket_breakdown = any(
            int(ticket.get("quantity", 0) or 0) > 0
            for ticket in existing_ticket_items
        )

        # Only rebuild ticket breakdown from guest rows when the event does not already
        # have a synced ticket breakdown. This fixes setup-only completed events like
        # Battle of the DJs without doubling normal upcoming events.
        if not has_ticket_breakdown:
            ticket_summary = {}

            for guest in event.get("guests", []) or []:
                ticket_name = (guest.get("ticket_type") or "Ticket").strip()
                ticket_summary[ticket_name] = ticket_summary.get(ticket_name, 0) + int(guest.get("quantity", 1) or 1)

            for ticket_name, ticket_quantity in cash_ticket_breakdown_by_event.get(event.get("name"), {}).items():
                ticket_summary[ticket_name] = ticket_summary.get(ticket_name, 0) + int(ticket_quantity or 0)

            if ticket_summary:
                event["tickets"] = [
                    {"name": ticket_name, "quantity": ticket_quantity, "revenue": 0.0}
                    for ticket_name, ticket_quantity in sorted(ticket_summary.items())
                    if int(ticket_quantity or 0) > 0
                ]

        calculated_ticket_count = sum(
            int(ticket.get("quantity", 0) or 0)
            for ticket in event.get("tickets", []) or []
        )

        stored_ticket_count = int(
            event.get("total_tickets_sold")
            or event.get("total_tickets")
            or 0
        )

        display_ticket_count = max(stored_ticket_count, calculated_ticket_count)

        estimated_attendance = int(
            event.get("estimated_attendance")
            or display_ticket_count
            or 0
        )

        if display_ticket_count > estimated_attendance:
            estimated_attendance = display_ticket_count

        checked_in_count = int(checked_in_count_map.get(event.get("name"), 0) or 0)

        event["total_tickets_sold"] = display_ticket_count
        event["estimated_attendance"] = estimated_attendance
        event["checked_in_count"] = checked_in_count
        event["not_checked_in_count"] = max(estimated_attendance - checked_in_count, 0)
        event["checkin_progress_label"] = f"{checked_in_count} of {estimated_attendance}"

    # Split Friday Reset dashboard cards by occurrence date.
    # Keep the shared Revenue dashboard's combined event totals unchanged.
    friday_reset_name = "The Friday Reset"
    friday_reset_parent = next(
        (event for event in events if event.get("name") == friday_reset_name),
        None,
    )

    if friday_reset_parent:
        from collections import defaultdict
        from datetime import date

        dated_tickets = defaultdict(list)
        dated_cash = defaultdict(list)

        for ticket in ticket_rows:
            if ticket.get("event_name") == friday_reset_name:
                occurrence_date = str(ticket.get("event_date") or "").strip()
                if occurrence_date:
                    dated_tickets[occurrence_date].append(ticket)

        for cash in cash_rows:
            if cash.get("event_name") == friday_reset_name:
                occurrence_date = str(cash.get("event_date") or "").strip()
                if occurrence_date:
                    dated_cash[occurrence_date].append(cash)

        occurrence_dates = {
            occurrence["date"]
            for occurrence in get_available_friday_reset_occurrences()
        }
        occurrence_dates.update(dated_tickets)
        occurrence_dates.update(dated_cash)

        friday_events = []

        for occurrence_date in sorted(occurrence_dates):
            occurrence = dict(friday_reset_parent)
            occurrence["event_date"] = occurrence_date
            occurrence["date"] = format_event_date(occurrence_date)
            occurrence["display_name"] = (
                f"The Friday Reset — {occurrence['date']}"
            )
            occurrence["tickets"] = []
            occurrence["guests"] = []
            occurrence["vip_guests"] = []
            occurrence["checkin_guests"] = []

            occurrence["status_label"] = (
                "Completed"
                if occurrence_date < date.today().isoformat()
                else "Upcoming"
            )
            occurrence["badge_class"] = badge_class_for_status(
                occurrence["status_label"]
            )

            tickets_for_date = dated_tickets.get(occurrence_date, [])
            cash_for_date = dated_cash.get(occurrence_date, [])

            # Reuse the existing guest-row construction and grouping.
            occurrence["guests"] = group_guest_rows([
                guest
                for guest in guests_by_event.get(friday_reset_name, [])
                if guest.get("event_date") == occurrence_date
            ])
            occurrence["vip_guests"] = group_guest_rows([
                guest
                for guest in vip_by_event.get(friday_reset_name, [])
                if guest.get("event_date") == occurrence_date
            ])
            occurrence["checkin_guests"] = group_guest_rows([
                guest
                for guest in checkin_by_event.get(friday_reset_name, [])
                if guest.get("event_date") == occurrence_date
            ])

            ticket_summary = defaultdict(lambda: {"quantity": 0, "revenue": 0.0})
            checked_in_count = 0

            for ticket in tickets_for_date:
                ticket_type = str(ticket.get("ticket_type") or "Ticket").strip()
                ticket_summary[ticket_type]["quantity"] += 1
                ticket_summary[ticket_type]["revenue"] += (
                    int(ticket.get("amount_cents") or 0) / 100.0
                )

                checked_in_count += min(
                    max(int(ticket.get("checked_in_count") or 0),
                        int(ticket.get("checked_in") or 0)),
                    int(ticket_rule_map.get(
                        (friday_reset_name.lower(), ticket_type.lower()), 1
                    ) or 1),
                )

            linked_manual_ids = set()
            for ticket in tickets_for_date:
                payment_id = str(ticket.get("payment_id") or "")
                if payment_id.startswith("MANUAL_"):
                    try:
                        linked_manual_ids.add(
                            int(payment_id.split(":", 1)[0].rsplit("_", 1)[1])
                        )
                    except (ValueError, IndexError):
                        pass

            extra_cash_tickets = 0
            cash_revenue = 0.0

            for cash in cash_for_date:
                cash_revenue += int(cash.get("amount_cents") or 0) / 100.0
                category = str(cash.get("category") or "").lower()
                quantity = int(cash.get("quantity") or 0)

                if (
                    quantity > 0
                    and category != "comp"
                    and "vendor" not in category
                    and "sponsor" not in category
                    and int(cash.get("id") or 0) not in linked_manual_ids
                ):
                    extra_cash_tickets += quantity
                    ticket_summary["Cash / Door Tickets"]["quantity"] += quantity

            ticket_count = len(tickets_for_date) + extra_cash_tickets
            ticket_revenue = sum(
                int(ticket.get("amount_cents") or 0)
                for ticket in tickets_for_date
                if not str(ticket.get("payment_id") or "").startswith(
                    ("MANUAL_", "COMP_")
                )
            ) / 100.0

            occurrence["tickets"] = [
                {"name": name, **values}
                for name, values in sorted(ticket_summary.items())
                if values["quantity"] > 0
            ]
            occurrence["total_tickets_sold"] = ticket_count
            occurrence["online_ticket_count"] = sum(
                1 for ticket in tickets_for_date
                if not str(ticket.get("payment_id") or "").startswith(
                    ("MANUAL_", "COMP_")
                )
            )
            occurrence["estimated_attendance"] = ticket_count
            occurrence["checked_in_count"] = checked_in_count
            occurrence["not_checked_in_count"] = max(
                ticket_count - checked_in_count, 0
            )
            occurrence["checkin_progress_label"] = (
                f"{checked_in_count} of {ticket_count}"
            )
            occurrence["cash_revenue_total"] = cash_revenue
            occurrence["cash_ticket_quantity"] = extra_cash_tickets
            occurrence["total_revenue"] = ticket_revenue
            occurrence["total_revenue_with_cash"] = (
                ticket_revenue + cash_revenue
            )
            occurrence["net_profit"] = occurrence["total_revenue_with_cash"]
            occurrence["comp_ticket_count"] = sum(
                int(guest.get("quantity") or 1)
                for guest in occurrence["guests"]
                if str(guest.get("source") or "").lower() == "comp"
            )
            occurrence["guest_list_count"] = occurrence["comp_ticket_count"]

            friday_events.append(occurrence)

        events = [
            event for event in events
            if event.get("name") != friday_reset_name
        ] + friday_events

    # ---------------------------------------------------------
    # EVENTS DASHBOARD KPI BREAKDOWNS
    # ---------------------------------------------------------

    event_status_counts = {}

    for event in events:
        status = (
            event.get("status_label")
            or "Upcoming"
        )

        event_status_counts[status] = (
            event_status_counts.get(status, 0) + 1
        )

    events_kpi_breakdowns = {
        "events": {
            "title": "Events",
            "subtitle": "All currently listed events.",
            "format": "count",
            "total": len(events),
            "rows": [
                {
                    "label": event.get("name") or "Unnamed Event",
                    "status": event.get("status_label") or "Upcoming",
                }
                for event in events
            ],
        },

        "paid-tickets": {
            "title": "Paid Tickets",
            "subtitle": "Paid tickets recorded by event.",
            "format": "count",
            "total": int(
                metrics.get("total_tickets_sold", 0)
                or 0
            ),
            "rows": [
                {
                    "label": event.get("name") or "Unknown",
                    "value": int(
                        event.get("total_tickets_sold")
                        or 0
                    ),
                }
                for event in events
                if int(
                    event.get("total_tickets_sold")
                    or 0
                ) > 0
            ],
        },

        "comps": {
            "title": "Comps / Guest List",
            "subtitle": "Complimentary and guest-list entries by event.",
            "format": "count",
            "total": sum(
                int(event.get("comp_ticket_count") or 0)
                for event in events
            ),
            "rows": [
                {
                    "label": event.get("name") or "Unknown",
                    "value": int(
                        event.get("comp_ticket_count")
                        or 0
                    ),
                }
                for event in events
                if int(
                    event.get("comp_ticket_count")
                    or 0
                ) > 0
            ],
        },

        "expected-attendance": {
            "title": "Expected Attendance",
            "subtitle": "Expected attendance by event.",
            "format": "count",
            "total": sum(
                int(
                    event.get("estimated_attendance")
                    or event.get("total_tickets_sold")
                    or 0
                )
                for event in events
            ),
            "rows": [
                {
                    "label": event.get("name") or "Unknown",
                    "value": int(
                        event.get("estimated_attendance")
                        or event.get("total_tickets_sold")
                        or 0
                    ),
                }
                for event in events
                if int(
                    event.get("estimated_attendance")
                    or event.get("total_tickets_sold")
                    or 0
                ) > 0
            ],
        },
    }

    # Each event card now owns its own Check-In Center entry.
    # Friday Reset occurrences have already been separated by date.
    checkin_events = []

    available_reset_dates = {
        occurrence["date"]
        for occurrence in get_available_friday_reset_occurrences()
    }

    for event_index, event in enumerate(events, start=1):
        event_name = event.get("name") or ""
        occurrence_date = (
            str(event.get("event_date") or "").strip()
            if event_name == "The Friday Reset"
            else ""
        )

        if (
            event_name == "The Friday Reset"
            and occurrence_date not in available_reset_dates
        ):
            continue

        checkin_events.append({
            "name": event_name,
            "display_name": (
                f"{event_name} — {event.get('date') or occurrence_date}"
                if occurrence_date
                else event_name
            ),
            "status_label": event.get("status_label"),
            "badge_class": event.get("badge_class"),
            "checkin_guests": event.get("checkin_guests", []),
            "total_tickets_sold": event.get("total_tickets_sold", 0),
            "event_index": event_index,
            "event_date": occurrence_date,
        })

    note_conn = sqlite3.connect(DB_PATH)
    note_conn.row_factory = sqlite3.Row
    note_rows = note_conn.execute(
        """
        SELECT name, COALESCE(notes, '') AS notes
        FROM events
        """
    ).fetchall()
    note_conn.close()
    notes_by_name = {
        (row["name"] or "").strip(): row["notes"] or ""
        for row in note_rows
    }

    for event in events:
        event["notes"] = notes_by_name.get(event.get("name") or "", "")
        if not event.get("public_url"):
            public_event = public_event_record(event.get("name"))
            if public_event:
                event["public_url"] = url_for(
                    "event_detail",
                    event_name=public_event["name"],
                )
                event["website_schedule"] = public_event.get("event_datetime") or ""

    return render_template(
        "events_dashboard.html",
        metrics=metrics,
        events=events,
        checkin_events=checkin_events,
        vip_members=[],
        membership_log_members=[],
        vip_count=0,
        membership_count=metrics.get("active_memberships", 0),
        membership_log_count=metrics.get("active_memberships", 0),
        event_demand_votes=[],
        total_demand_votes=0,
        active_suggestions=[],
        archived_suggestions=[],
        vip_recipients=[],
        membership_recipients=[],
        square_connected=bool(SQUARE_ACCESS_TOKEN),
        dashboard_preview_summary=dashboard_preview_summary,
        events_kpi_breakdowns=events_kpi_breakdowns,
        event_ticket_types=event_ticket_types,
        friday_reset_occurrences=FRIDAY_RESET_OCCURRENCES,
    )




@app.route("/api/ticket-refunds/sync", methods=["POST"])
@requires_auth
def api_sync_ticket_refund():
    data = request.get_json(silent=True) or {}
    raw_ticket_ids = data.get("ticket_ids") or []

    if not isinstance(raw_ticket_ids, list) or not raw_ticket_ids:
        return {
            "ok": False,
            "error": "Please select a Square purchase to sync.",
        }, 400

    ticket_ids = []

    for value in raw_ticket_ids:
        try:
            ticket_id = int(value)
        except (TypeError, ValueError):
            continue

        if ticket_id > 0 and ticket_id not in ticket_ids:
            ticket_ids.append(ticket_id)

    if not ticket_ids:
        return {
            "ok": False,
            "error": "No valid tickets were selected.",
        }, 400

    placeholders = ",".join(["?"] * len(ticket_ids))

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        f"""
        SELECT
            id,
            name,
            email,
            ticket_type,
            ticket_id,
            payment_id,
            event_name,
            amount_cents,
            COALESCE(refund_status, 'Not Refunded') AS refund_status
        FROM event_tickets
        WHERE id IN ({placeholders})
        ORDER BY id
        """,
        ticket_ids,
    )

    tickets = [dict(row) for row in cursor.fetchall()]

    if len(tickets) != len(ticket_ids):
        conn.close()
        return {
            "ok": False,
            "error": "One or more selected tickets could not be found.",
        }, 404

    payment_ids = {
        str(ticket.get("payment_id") or "").split(":", 1)[0].strip()
        for ticket in tickets
        if str(ticket.get("payment_id") or "").strip()
    }

    if len(payment_ids) != 1:
        conn.close()
        return {
            "ok": False,
            "error": (
                "The selected tickets must belong to one Square payment."
            ),
        }, 400

    square_payment_id = next(iter(payment_ids))

    if (
        not square_payment_id
        or square_payment_id.startswith("COMP_")
        or square_payment_id.lower().startswith("eventbrite:")
    ):
        conn.close()
        return {
            "ok": False,
            "error": "This purchase was not paid through Square.",
        }, 400

    square_payment = square_retrieve_payment(square_payment_id)

    if not square_payment:
        conn.close()
        return {
            "ok": False,
            "error": "Square could not verify this payment.",
        }, 502

    payment_total_cents = int(
        ((square_payment.get("amount_money") or {}).get("amount")) or 0
    )

    refunded_cents = int(
        ((square_payment.get("refunded_money") or {}).get("amount")) or 0
    )

    if refunded_cents <= 0:
        conn.close()
        return {
            "ok": False,
            "error": (
                "Square does not show a refund for this payment yet."
            ),
        }, 400

    refunds = square_list_payment_refunds(square_payment_id)

    completed_refunds = [
        refund
        for refund in refunds
        if str(refund.get("status") or "").strip().upper() == "COMPLETED"
    ]

    completed_refund_total = sum(
        int(((refund.get("amount_money") or {}).get("amount")) or 0)
        for refund in completed_refunds
    )

    confirmed_refunded_cents = max(
        refunded_cents,
        completed_refund_total,
    )

    selected_amount_cents = sum(
        max(0, int(ticket.get("amount_cents") or 0))
        for ticket in tickets
    )

    full_payment_refunded = (
        payment_total_cents > 0
        and confirmed_refunded_cents >= payment_total_cents
    )

    if not full_payment_refunded:
        conn.close()
        return {
            "ok": False,
            "error": (
                "Square shows only a partial refund for this payment. "
                "This sync control currently requires a full refund."
            ),
        }, 400

    latest_refund = (
        sorted(
            completed_refunds,
            key=lambda refund: str(
                refund.get("updated_at")
                or refund.get("created_at")
                or ""
            ),
            reverse=True,
        )[0]
        if completed_refunds
        else {}
    )

    square_refund_id = str(
        latest_refund.get("id") or ""
    ).strip()

    selected_database_ids = [ticket["id"] for ticket in tickets]
    selected_public_ids = [
        str(ticket.get("ticket_id") or "").strip()
        for ticket in tickets
    ]

    update_placeholders = ",".join(
        ["?"] * len(selected_database_ids)
    )

    cursor.execute(
        f"""
        UPDATE event_tickets
        SET
            refund_status = 'Refunded',
            refunded_amount_cents = amount_cents,
            refund_reason = 'Refunded manually in Square',
            square_refund_id = ?,
            refund_requested_at = COALESCE(
                refund_requested_at,
                CURRENT_TIMESTAMP
            ),
            refunded_at = CURRENT_TIMESTAMP
        WHERE id IN ({update_placeholders})
        """,
        (
            square_refund_id or None,
            *selected_database_ids,
        ),
    )

    sync_key = (
        f"square-refund-sync-"
        f"{square_payment_id[:16]}-"
        f"{secrets.token_hex(8)}"
    )

    try:
        cursor.execute(
            """
            INSERT INTO ticket_refunds (
                square_refund_id,
                idempotency_key,
                square_payment_id,
                event_name,
                customer_name,
                customer_email,
                amount_cents,
                reason,
                status,
                ticket_ids_json,
                requested_by,
                created_at,
                updated_at,
                completed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'COMPLETED', ?, ?,
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP)
            """,
            (
                square_refund_id or None,
                sync_key,
                square_payment_id,
                str(tickets[0].get("event_name") or "").strip(),
                str(tickets[0].get("name") or "").strip(),
                str(tickets[0].get("email") or "").strip().lower(),
                selected_amount_cents,
                "Refunded manually in Square",
                json.dumps(selected_public_ids),
                (
                    session.get("auth_username")
                    or session.get("auth_role")
                    or "Dashboard User"
                ),
            ),
        )
    except sqlite3.IntegrityError:
        pass

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "status": "COMPLETED",
        "refund_id": square_refund_id,
        "amount_cents": confirmed_refunded_cents,
        "ticket_count": len(tickets),
        "message": (
            "The existing Square refund was synced successfully. "
            "No new refund was submitted."
        ),
    }, 200


@app.route("/api/ticket-refunds/create", methods=["POST"])
@requires_auth
def api_create_ticket_refund():
    data = request.get_json(silent=True) or {}

    raw_ticket_ids = data.get("ticket_ids") or []
    reason = (data.get("reason") or "Customer requested ticket refund").strip()

    if not isinstance(raw_ticket_ids, list) or not raw_ticket_ids:
        return {
            "ok": False,
            "error": "Please select at least one ticket to refund.",
        }, 400

    ticket_ids = []

    for value in raw_ticket_ids:
        try:
            ticket_id = int(value)
        except (TypeError, ValueError):
            continue

        if ticket_id not in ticket_ids:
            ticket_ids.append(ticket_id)

    if not ticket_ids:
        return {
            "ok": False,
            "error": "No valid tickets were selected.",
        }, 400

    placeholders = ",".join(["?"] * len(ticket_ids))

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        f"""
        SELECT
            id,
            name,
            email,
            ticket_type,
            amount_cents,
            ticket_id,
            status,
            payment_id,
            event_name,
            checked_in,
            COALESCE(refund_status, 'Not Refunded') AS refund_status
        FROM event_tickets
        WHERE id IN ({placeholders})
        ORDER BY id
        """,
        ticket_ids,
    )

    tickets = [dict(row) for row in cursor.fetchall()]

    if len(tickets) != len(ticket_ids):
        conn.close()
        return {
            "ok": False,
            "error": "One or more selected tickets could not be found.",
        }, 404

    blocked_refund_statuses = {
        "refund pending",
        "pending",
        "refunded",
        "partially refunded",
    }

    for ticket in tickets:
        refund_status = str(
            ticket.get("refund_status") or "Not Refunded"
        ).strip().lower()

        if refund_status in blocked_refund_statuses:
            conn.close()
            return {
                "ok": False,
                "error": (
                    f"{ticket.get('ticket_id') or 'A selected ticket'} "
                    "has already been refunded or has a refund pending."
                ),
            }, 400

        checked_in = int(ticket.get("checked_in") or 0) == 1
        ticket_status = str(ticket.get("status") or "").strip().lower()

        if checked_in or ticket_status in {
            "checked_in",
            "checked in",
            "used",
        }:
            conn.close()
            return {
                "ok": False,
                "error": (
                    f"{ticket.get('ticket_id') or 'A selected ticket'} "
                    "has already been checked in and cannot be refunded "
                    "through this dashboard."
                ),
            }, 400

    payment_ids = set()

    for ticket in tickets:
        payment_reference = str(
            ticket.get("payment_id") or ""
        ).strip()

        if (
            not payment_reference
            or payment_reference.startswith("COMP_")
            or payment_reference.lower().startswith("eventbrite:")
        ):
            conn.close()
            return {
                "ok": False,
                "error": (
                    "Only tickets paid through Square can be refunded "
                    "from this dashboard."
                ),
            }, 400

        base_payment_id = payment_reference.split(":", 1)[0].strip()

        if not base_payment_id:
            conn.close()
            return {
                "ok": False,
                "error": "The Square payment ID is missing.",
            }, 400

        payment_ids.add(base_payment_id)

    if len(payment_ids) != 1:
        conn.close()
        return {
            "ok": False,
            "error": (
                "Selected tickets must belong to the same Square payment. "
                "Process separate purchases individually."
            ),
        }, 400

    square_payment_id = next(iter(payment_ids))

    amount_cents = sum(
        max(0, int(ticket.get("amount_cents") or 0))
        for ticket in tickets
    )

    if amount_cents <= 0:
        conn.close()
        return {
            "ok": False,
            "error": "The selected tickets do not have a refundable amount.",
        }, 400

    square_payment = square_retrieve_payment(square_payment_id)

    if not square_payment:
        conn.close()
        return {
            "ok": False,
            "error": (
                "The Square payment could not be verified. "
                "No refund was submitted."
            ),
        }, 502

    payment_status = str(
        square_payment.get("status") or ""
    ).strip().upper()

    if payment_status != "COMPLETED":
        conn.close()
        return {
            "ok": False,
            "error": (
                "Only completed Square payments can be refunded. "
                f"Current payment status: {payment_status or 'UNKNOWN'}."
            ),
        }, 400

    payment_total_cents = int(
        ((square_payment.get("amount_money") or {}).get("amount"))
        or 0
    )

    already_refunded_cents = int(
        ((square_payment.get("refunded_money") or {}).get("amount"))
        or 0
    )

    remaining_refundable_cents = max(
        0,
        payment_total_cents - already_refunded_cents,
    )

    if amount_cents > remaining_refundable_cents:
        conn.close()
        return {
            "ok": False,
            "error": (
                "The selected refund exceeds the remaining refundable "
                "balance in Square. "
                f"Remaining balance: ${remaining_refundable_cents / 100:.2f}."
            ),
        }, 400

    idempotency_key = (
        f"dashboard-ticket-refund-"
        f"{square_payment_id[:16]}-"
        f"{secrets.token_hex(12)}"
    )

    refund_result = square_refund_payment(
        payment_id=square_payment_id,
        amount_cents=amount_cents,
        reason=reason,
        idempotency_key=idempotency_key,
    )

    if not refund_result.get("ok"):
        conn.close()
        return {
            "ok": False,
            "error": (
                refund_result.get("error")
                or "Square could not process the refund."
            ),
        }, 502

    square_refund_id = str(
        refund_result.get("refund_id") or ""
    ).strip()

    square_status = str(
        refund_result.get("status") or "PENDING"
    ).strip().upper()

    if square_status == "COMPLETED":
        ticket_refund_status = "Refunded"
        completed_at = datetime.now().isoformat(timespec="seconds")
    elif square_status == "PENDING":
        ticket_refund_status = "Refund Pending"
        completed_at = None
    else:
        conn.close()
        return {
            "ok": False,
            "error": (
                "Square did not accept the refund. "
                f"Refund status: {square_status or 'UNKNOWN'}."
            ),
        }, 502

    requested_by = (
        session.get("auth_username")
        or session.get("auth_role")
        or "Dashboard User"
    )

    event_name = str(tickets[0].get("event_name") or "").strip()
    customer_name = str(tickets[0].get("name") or "").strip()
    customer_email = str(tickets[0].get("email") or "").strip().lower()

    selected_database_ids = [ticket["id"] for ticket in tickets]
    selected_public_ids = [
        str(ticket.get("ticket_id") or "").strip()
        for ticket in tickets
    ]

    cursor.execute(
        """
        INSERT INTO ticket_refunds (
            square_refund_id,
            idempotency_key,
            square_payment_id,
            event_name,
            customer_name,
            customer_email,
            amount_cents,
            reason,
            status,
            ticket_ids_json,
            requested_by,
            created_at,
            updated_at,
            completed_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?)
        """,
        (
            square_refund_id or None,
            idempotency_key,
            square_payment_id,
            event_name,
            customer_name,
            customer_email,
            amount_cents,
            reason,
            square_status,
            json.dumps(selected_public_ids),
            requested_by,
            completed_at,
        ),
    )

    update_placeholders = ",".join(
        ["?"] * len(selected_database_ids)
    )

    cursor.execute(
        f"""
        UPDATE event_tickets
        SET
            refund_status = ?,
            refunded_amount_cents = amount_cents,
            refund_reason = ?,
            square_refund_id = ?,
            refund_requested_at = CURRENT_TIMESTAMP,
            refunded_at = CASE
                WHEN ? = 'Refunded' THEN CURRENT_TIMESTAMP
                ELSE NULL
            END
        WHERE id IN ({update_placeholders})
        """,
        (
            ticket_refund_status,
            reason,
            square_refund_id or None,
            ticket_refund_status,
            *selected_database_ids,
        ),
    )

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "refund_id": square_refund_id,
        "status": square_status,
        "ticket_count": len(tickets),
        "amount_cents": amount_cents,
        "message": (
            "Refund completed successfully."
            if square_status == "COMPLETED"
            else "Refund submitted to Square and is pending."
        ),
    }, 200


@app.route("/dashboard/ticket-orders")
@requires_auth
def dashboard_ticket_orders():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT *
        FROM ticket_orders
        ORDER BY
            datetime(COALESCE(created_at, '1900-01-01')) DESC,
            id DESC
        """
    )

    ticket_order_rows = [
        dict(row)
        for row in cursor.fetchall()
    ]

    cursor.execute(
        """
        SELECT
            name,
            event_date,
            status
        FROM events
        ORDER BY event_date
        """
    )

    event_setup_rows = [
        dict(row)
        for row in cursor.fetchall()
    ]

    event_setup_map = {
        str(row.get("name") or "").strip(): row
        for row in event_setup_rows
    }

    orders = []

    for row in ticket_order_rows:
        order = dict(row)

        try:
            order["ticket_items"] = json.loads(
                order.get("tickets_json") or "[]"
            )
        except (TypeError, ValueError):
            order["ticket_items"] = []

        payment_id = str(
            order.get("square_payment_id") or ""
        ).strip()

        if payment_id:
            cursor.execute(
                """
                SELECT
                    id,
                    ticket_id,
                    ticket_type,
                    amount_cents,
                    checked_in,
                    checked_in_count,
                    status,
                    ticket_email_sent_at,
                    refund_status,
                    refunded_amount_cents,
                    refund_reason,
                    square_refund_id,
                    refund_requested_at,
                    refunded_at
                FROM event_tickets
                WHERE payment_id = ?
                   OR payment_id LIKE ?
                ORDER BY id
                """,
                (payment_id, f"{payment_id}:%"),
            )

            order["created_tickets"] = [
                dict(ticket_row)
                for ticket_row in cursor.fetchall()
            ]
        else:
            order["created_tickets"] = []

        order["qr_ticket_count"] = len(
            order["created_tickets"]
        )

        order["checked_in_count"] = sum(
            1
            for ticket in order["created_tickets"]
            if (
                int(ticket.get("checked_in") or 0) == 1
                or str(ticket.get("status") or "").strip().lower()
                in {"checked_in", "checked in", "used"}
            )
        )

        refunded_tickets = [
            ticket
            for ticket in order["created_tickets"]
            if str(
                ticket.get("refund_status") or ""
            ).strip().lower() == "refunded"
        ]

        pending_refund_tickets = [
            ticket
            for ticket in order["created_tickets"]
            if str(
                ticket.get("refund_status") or ""
            ).strip().lower() == "refund pending"
        ]

        order["refunded_ticket_count"] = len(refunded_tickets)
        order["refund_pending_count"] = len(pending_refund_tickets)

        order["refunded_amount_cents"] = sum(
            int(ticket.get("refunded_amount_cents") or 0)
            for ticket in refunded_tickets
        )

        if (
            order["created_tickets"]
            and len(refunded_tickets) == len(order["created_tickets"])
        ):
            order["transaction_status"] = "Refunded"

        elif refunded_tickets:
            order["transaction_status"] = "Partially Refunded"

        elif pending_refund_tickets:
            order["transaction_status"] = "Refund Pending"

        else:
            order["transaction_status"] = (
                order.get("payment_status") or "Pending"
            )

        event_name = str(
            order.get("event_name") or ""
        ).strip()

        event_setup = event_setup_map.get(
            event_name,
            {},
        )

        order["event_date"] = (
            (order.get("event_date") or "").strip()
            if event_name == "The Friday Reset"
            else (event_setup.get("event_date") or "")
        )

        order["event_status"] = (
            ""
            if event_name == "The Friday Reset"
            else (event_setup.get("status") or "")
        )

        orders.append(order)

    selected_event = (request.args.get("event") or "").strip()
    selected_event_date = (request.args.get("event_date") or "").strip()

    if selected_event:
        orders = [
            order for order in orders
            if str(order.get("event_name") or "").strip() == selected_event
            and (
                not selected_event_date
                or str(order.get("event_date") or "").strip() == selected_event_date
            )
        ]

    event_groups_map = {}

    # Seed every configured event first so upcoming events still appear
    # even when they do not have any ticket orders yet.
    for event_setup in event_setup_rows:
        event_name = str(
            event_setup.get("name") or ""
        ).strip()

        if not event_name:
            continue

        if event_name == "The Friday Reset":
            # Recurring dates are grouped individually below.
            continue

        event_groups_map[event_name] = {
            "name": event_name,
            "event_date": event_setup.get("event_date") or "",
            "event_status": event_setup.get("status") or "",
            "orders": [],
            "order_count": 0,
            "ticket_count": 0,
            "revenue_cents": 0,
            "refunded_order_count": 0,
            "refunded_amount_cents": 0,
        }

    for order in orders:
        event_name = str(
            order.get("event_name") or "Unknown Event"
        ).strip() or "Unknown Event"

        event_date = str(order.get("event_date") or "").strip()

        group_key = (
            (event_name, event_date)
            if event_name == "The Friday Reset"
            else event_name
        )

        group = event_groups_map.setdefault(
            group_key,
            {
                "name": event_name,
                "event_date": order.get("event_date") or "",
                "event_status": order.get("event_status") or "",
                "orders": [],
                "order_count": 0,
                "ticket_count": 0,
                "revenue_cents": 0,
                "refunded_order_count": 0,
                "refunded_amount_cents": 0,
            },
        )

        group["orders"].append(order)
        group["order_count"] += 1
        group["ticket_count"] += int(
            order.get("total_ticket_quantity") or 0
        )

        if str(
            order.get("payment_status") or ""
        ).strip().lower() == "paid":
            group["revenue_cents"] += int(
                order.get("total_cents") or 0
            )

        if str(
            order.get("transaction_status") or ""
        ).strip().lower() in {
            "refunded",
            "partially refunded",
        }:
            group["refunded_order_count"] += 1

        group["refunded_amount_cents"] += int(
            order.get("refunded_amount_cents") or 0
        )

    from datetime import date

    today_iso = date.today().isoformat()

    upcoming_event_groups = []
    past_event_groups = []

    for group in event_groups_map.values():
        event_date = str(
            group.get("event_date") or ""
        ).strip()

        event_status = str(
            group.get("event_status") or ""
        ).strip().lower()

        is_past = (
            event_status in {
                "past",
                "completed",
                "closed",
            }
            or (
                event_date
                and event_date < today_iso
            )
        )

        if is_past:
            past_event_groups.append(group)
        else:
            upcoming_event_groups.append(group)

    upcoming_event_groups.sort(
        key=lambda group: (
            str(group.get("event_date") or "9999-12-31"),
            str(group.get("name") or ""),
        )
    )

    past_event_groups.sort(
        key=lambda group: (
            str(group.get("event_date") or ""),
            str(group.get("name") or ""),
        ),
        reverse=True,
    )

    paid_orders = [
        order
        for order in orders
        if str(
            order.get("payment_status") or ""
        ).strip().lower() == "paid"
    ]

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM ticket_refunds
        WHERE UPPER(COALESCE(status, '')) = 'NEEDS_REVIEW'
        """
    )

    needs_review_count = int(cursor.fetchone()[0] or 0)

    refunded_orders = [
        order
        for order in orders
        if order.get("transaction_status") == "Refunded"
    ]

    partially_refunded_orders = [
        order
        for order in orders
        if order.get("transaction_status") == "Partially Refunded"
    ]

    stats = {
        "total_orders": len(orders),
        "refunded_orders": len(refunded_orders),
        "partially_refunded_orders": len(partially_refunded_orders),
        "needs_review": needs_review_count,
        "paid_orders": len(paid_orders),
        "pending_orders": sum(
            1
            for order in orders
            if str(
                order.get("payment_status") or ""
            ).strip().lower()
            in {"pending", "awaiting payment"}
        ),
        "total_tickets": sum(
            int(order.get("total_ticket_quantity") or 0)
            for order in orders
        ),
        "paid_tickets": sum(
            int(order.get("total_ticket_quantity") or 0)
            for order in paid_orders
        ),
        "qr_tickets_created": sum(
            int(order.get("qr_ticket_count") or 0)
            for order in orders
        ),
        "checked_in_tickets": sum(
            int(order.get("checked_in_count") or 0)
            for order in orders
        ),
        "revenue_cents": sum(
            int(order.get("total_cents") or 0)
            for order in paid_orders
        ),
    }

    conn.close()

    return render_template(
        "ticket_orders_dashboard.html",
        orders=orders,
        stats=stats,
        upcoming_event_groups=upcoming_event_groups,
        past_event_groups=past_event_groups,
    )


@app.route("/dashboard/merch-orders")
@requires_auth
def dashboard_merch_orders():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT *
        FROM merch_orders
        ORDER BY datetime(COALESCE(created_at, '1900-01-01')) DESC, id DESC
        """
    )

    orders = []

    for row in cursor.fetchall():
        order = dict(row)

        try:
            order["cart_items"] = json.loads(order.get("cart_json") or "[]")
        except (TypeError, ValueError):
            order["cart_items"] = []

        order["item_quantity"] = sum(
            int(item.get("quantity") or 0)
            for item in order["cart_items"]
        )

        orders.append(order)

    active_orders = [
        order
        for order in orders
        if (order.get("order_status") or "").strip().lower()
        != "cancelled"
    ]

    paid_orders = [
        order
        for order in active_orders
        if (order.get("payment_status") or "").strip().lower() == "paid"
    ]

    complimentary_orders = [
        order
        for order in active_orders
        if (order.get("payment_status") or "").strip().lower()
        == "complimentary"
    ]

    production_statuses = {"new", "processing", "ready for pickup"}

    payment_breakdown = {
        "Square": {"orders": 0, "shirts": 0, "revenue_cents": 0},
        "Cash": {"orders": 0, "shirts": 0, "revenue_cents": 0},
        "Cash App": {"orders": 0, "shirts": 0, "revenue_cents": 0},
        "Zelle": {"orders": 0, "shirts": 0, "revenue_cents": 0},
        "Apple Pay": {"orders": 0, "shirts": 0, "revenue_cents": 0},
        "Other": {"orders": 0, "shirts": 0, "revenue_cents": 0},
        "Complimentary": {
            "orders": 0,
            "shirts": 0,
            "revenue_cents": 0,
        },
    }

    for order in active_orders:
        payment_status = (
            order.get("payment_status") or ""
        ).strip().lower()

        manual_method = (
            order.get("manual_payment_method") or ""
        ).strip()

        if payment_status == "complimentary":
            method = "Complimentary"
        elif manual_method:
            method = manual_method
        elif payment_status == "paid":
            method = "Square"
        else:
            continue

        if method not in payment_breakdown:
            method = "Other"

        payment_breakdown[method]["orders"] += 1
        payment_breakdown[method]["shirts"] += int(
            order.get("item_quantity") or 0
        )

        if payment_status == "paid":
            payment_breakdown[method]["revenue_cents"] += int(
                order.get("total_cents") or 0
            )

    stats = {
        "total_orders": len(orders),
        "paid_orders": len(paid_orders),
        "processing_orders": sum(
            1
            for order in orders
            if (order.get("order_status") or "").strip().lower()
            in ("new", "processing")
        ),
        "pickup_orders": sum(
            1
            for order in orders
            if (order.get("fulfillment_method") or "").strip().lower()
            == "pickup"
        ),
        "shipping_orders": sum(
            1
            for order in orders
            if (order.get("fulfillment_method") or "").strip().lower()
            == "shipping"
        ),
        "revenue_cents": sum(
            int(order.get("total_cents") or 0)
            for order in paid_orders
        ),
        "total_shirts": sum(
            int(order.get("item_quantity") or 0)
            for order in orders
        ),
        "paid_shirts": sum(
            int(order.get("item_quantity") or 0)
            for order in paid_orders
        ),
        "complimentary_shirts": sum(
            int(order.get("item_quantity") or 0)
            for order in complimentary_orders
        ),
        "production_shirts": sum(
            int(order.get("item_quantity") or 0)
            for order in orders
            if (order.get("order_status") or "").strip().lower()
            in production_statuses
        ),
        "completed_shirts": sum(
            int(order.get("item_quantity") or 0)
            for order in orders
            if (order.get("order_status") or "").strip().lower()
            == "completed"
        ),
    }

    start = coerce_record_date(request.args.get("start")) or date(date.today().year, 1, 1)
    end = coerce_record_date(request.args.get("end")) or date.today()
    if end < start:
        start, end = end, start
    breakdown = {}
    for order in orders:
        if str(order.get("payment_status") or "").strip().lower() != "paid":
            continue
        if str(order.get("order_status") or "").strip().lower() == "cancelled":
            continue
        sold_on = coerce_record_date(order.get("paid_at") or order.get("created_at"))
        if not sold_on or not (start <= sold_on <= end):
            continue
        for item in order.get("cart_items") or []:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "Item").strip() or "Item"
            size = str(item.get("size") or "One size").strip() or "One size"
            try:
                qty = int(item.get("quantity") or 0)
            except (TypeError, ValueError):
                qty = 0
            if qty <= 0:
                continue
            if item.get("unit_price_cents") is not None:
                line_cents = int(item.get("unit_price_cents") or 0) * qty
            else:
                line_cents = int(item.get("price_cents") or 0)
            key = (name, size)
            bucket = breakdown.setdefault(key, {"name": name, "size": size, "units": 0, "revenue_cents": 0})
            bucket["units"] += qty
            bucket["revenue_cents"] += line_cents
    merch_breakdown = sorted(breakdown.values(), key=lambda row: (-row["units"], row["name"], row["size"]))

    conn.close()

    return render_template(
        "merch_orders_dashboard.html",
        orders=orders,
        stats=stats,
        merch_catalog=get_merch_catalog(),
        payment_breakdown=payment_breakdown,
        merch_breakdown=merch_breakdown,
        breakdown_start=start.isoformat(),
        breakdown_end=end.isoformat(),
        message=(request.args.get("msg") or "").strip(),
    )



@app.route("/dashboard/merch-orders/create", methods=["POST"])
@requires_auth
def create_manual_merch_order():
    customer_name = str(
        request.form.get("customer_name") or ""
    ).strip()

    customer_email = str(
        request.form.get("customer_email") or ""
    ).strip().lower()

    customer_phone = str(
        request.form.get("customer_phone") or ""
    ).strip()

    product_id = str(
        request.form.get("product_id") or ""
    ).strip()

    color = str(
        request.form.get("color") or ""
    ).strip()

    size = str(
        request.form.get("size") or ""
    ).strip()

    fulfillment_method = str(
        request.form.get("fulfillment_method") or "pickup"
    ).strip().lower()

    payment_method = str(
        request.form.get("payment_method") or ""
    ).strip()

    payment_notes = str(
        request.form.get("payment_notes") or ""
    ).strip()

    manual_notes = str(
        request.form.get("complimentary_reason") or ""
    ).strip()

    try:
        quantity = int(request.form.get("quantity") or 1)
    except (TypeError, ValueError):
        quantity = 1

    if not customer_name:
        return redirect(
            "/dashboard/merch-orders?msg=Customer+name+is+required"
        )

    if fulfillment_method not in ("pickup", "shipping"):
        return redirect(
            "/dashboard/merch-orders?msg=Invalid+fulfillment+method"
        )

    allowed_payment_methods = {
        "Cash",
        "Cash App",
        "Zelle",
        "Apple Pay",
        "Other",
        "Complimentary",
    }

    if payment_method not in allowed_payment_methods:
        return redirect(
            "/dashboard/merch-orders?msg=Select+a+payment+method"
        )

    if quantity < 1 or quantity > 25:
        return redirect(
            "/dashboard/merch-orders?msg=Quantity+must+be+between+1+and+25"
        )

    catalog = {
        product["id"]: product
        for product in get_merch_catalog()
    }

    product = catalog.get(product_id)

    if not product:
        return redirect(
            "/dashboard/merch-orders?msg=Invalid+product"
        )

    valid_colors = {
        item["name"]
        for item in product.get("colors", [])
    }

    valid_sizes = {
        item["value"]: item
        for item in product.get("sizes", [])
    }

    if color not in valid_colors:
        return redirect(
            "/dashboard/merch-orders?msg=Invalid+product+color"
        )

    if size not in valid_sizes:
        return redirect(
            "/dashboard/merch-orders?msg=Invalid+product+size"
        )

    selected_size = valid_sizes[size]

    try:
        retail_unit_cents = int(
            round(float(selected_size.get("price") or 0) * 100)
        )
    except (TypeError, ValueError):
        retail_unit_cents = 0

    retail_total_cents = retail_unit_cents * quantity

    if payment_method == "Complimentary":
        amount_collected_cents = 0
        payment_status = "Complimentary"
        order_prefix = "JBL-COMP"
    else:
        raw_amount = str(
            request.form.get("amount_collected") or ""
        ).strip()

        try:
            amount_collected_cents = int(
                round(float(raw_amount) * 100)
            )
        except (TypeError, ValueError):
            return redirect(
                "/dashboard/merch-orders"
                "?msg=Enter+a+valid+amount+collected"
            )

        if amount_collected_cents < 0:
            return redirect(
                "/dashboard/merch-orders"
                "?msg=Amount+collected+cannot+be+negative"
            )

        payment_status = "Paid"
        order_prefix = "JBL-MANUAL"

    shipping_address_1 = str(
        request.form.get("shipping_address_1") or ""
    ).strip()

    shipping_address_2 = str(
        request.form.get("shipping_address_2") or ""
    ).strip()

    shipping_city = str(
        request.form.get("shipping_city") or ""
    ).strip()

    shipping_state = str(
        request.form.get("shipping_state") or ""
    ).strip().upper()

    shipping_zip = str(
        request.form.get("shipping_zip") or ""
    ).strip()

    if fulfillment_method == "shipping":
        if not all([
            shipping_address_1,
            shipping_city,
            shipping_state,
            shipping_zip,
        ]):
            return redirect(
                "/dashboard/merch-orders"
                "?msg=Complete+the+shipping+address"
            )

    order_number = (
        f"{order_prefix}-{datetime.now().strftime('%Y%m%d')}-"
        f"{secrets.token_hex(3).upper()}"
    )

    cart_items = [
        {
            "product_id": product_id,
            "name": product["name"],
            "color": color,
            "size": size,
            "quantity": quantity,
            "unit_price_cents": retail_unit_cents,
            "retail_total_cents": retail_total_cents,
            "line_total_cents": amount_collected_cents,
        }
    ]

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    try:
        cursor.execute(
            """
            INSERT INTO merch_orders (
                order_number,
                customer_name,
                customer_email,
                customer_phone,
                fulfillment_method,
                shipping_address_1,
                shipping_address_2,
                shipping_city,
                shipping_state,
                shipping_zip,
                cart_json,
                subtotal_cents,
                shipping_cents,
                tax_cents,
                total_cents,
                payment_status,
                order_status,
                complimentary_reason,
                manual_payment_method,
                manual_payment_notes,
                paid_at
            )
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, 0, 0, ?,
                ?,
                'Processing',
                ?,
                ?,
                ?,
                CURRENT_TIMESTAMP
            )
            """,
            (
                order_number,
                customer_name,
                customer_email,
                customer_phone,
                fulfillment_method,
                shipping_address_1,
                shipping_address_2,
                shipping_city,
                shipping_state,
                shipping_zip,
                json.dumps(cart_items, separators=(",", ":")),
                amount_collected_cents,
                amount_collected_cents,
                payment_status,
                manual_notes,
                payment_method,
                payment_notes,
            ),
        )

        conn.commit()

    except Exception:
        conn.rollback()
        traceback.print_exc()
        conn.close()

        return redirect(
            "/dashboard/merch-orders"
            "?msg=Manual+order+could+not+be+created"
        )

    conn.close()

    return redirect(
        "/dashboard/merch-orders"
        "?msg=Manual+order+created"
    )


@app.route("/dashboard/merch-orders/<int:order_id>/delete", methods=["POST"])
@requires_auth
def delete_cancelled_merch_order(order_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT order_status FROM merch_orders WHERE id = ?",
        (order_id,),
    )
    row = cursor.fetchone()
    if not row:
        conn.close()
        return redirect("/dashboard/merch-orders?msg=Order+not+found")
    if str(row[0] or "").strip().lower() != "cancelled":
        conn.close()
        return redirect("/dashboard/merch-orders?msg=Only+cancelled+orders+can+be+deleted")
    cursor.execute("DELETE FROM merch_orders WHERE id = ?", (order_id,))
    conn.commit()
    conn.close()
    return redirect("/dashboard/merch-orders?msg=Cancelled+order+deleted")


@app.route("/dashboard/merch-orders/<int:order_id>/status", methods=["POST"])
@requires_auth
def update_merch_order_status(order_id):
    allowed_statuses = {
        "New",
        "Processing",
        "Ready for Pickup",
        "Shipped",
        "Completed",
        "Cancelled",
    }

    new_status = str(
        request.form.get("order_status") or ""
    ).strip()

    shipping_carrier = str(
        request.form.get("shipping_carrier") or ""
    ).strip()

    tracking_number = str(
        request.form.get("tracking_number") or ""
    ).strip()

    tracking_url = str(
        request.form.get("tracking_url") or ""
    ).strip()

    if new_status not in allowed_statuses:
        return redirect(
            "/dashboard/merch-orders?msg=Invalid+order+status"
        )

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT *
        FROM merch_orders
        WHERE id = ?
        LIMIT 1
        """,
        (order_id,),
    )

    row = cursor.fetchone()

    if not row:
        conn.close()
        return redirect(
            "/dashboard/merch-orders?msg=Order+not+found"
        )

    order = dict(row)

    cursor.execute(
        """
        UPDATE merch_orders
        SET
            order_status = ?,
            shipping_carrier = ?,
            tracking_number = ?,
            tracking_url = ?
        WHERE id = ?
        """,
        (
            new_status,
            shipping_carrier,
            tracking_number,
            tracking_url,
            order_id,
        ),
    )

    conn.commit()

    order["order_status"] = new_status
    order["shipping_carrier"] = shipping_carrier
    order["tracking_number"] = tracking_number
    order["tracking_url"] = tracking_url

    try:
        items = json.loads(order.get("cart_json") or "[]")
    except (TypeError, ValueError):
        items = []

    email_column_map = {
        "Ready for Pickup": "ready_email_sent_at",
        "Shipped": "shipped_email_sent_at",
        "Completed": "completed_email_sent_at",
    }

    email_column = email_column_map.get(new_status)
    email_sent = False
    email_attempted = False

    if email_column and not order.get(email_column):
        recipient = str(
            order.get("customer_email") or ""
        ).strip()

        if recipient:
            email_attempted = True
            email_sent = send_merch_status_update_email(
                order,
                items,
                new_status,
            )

            if email_sent:
                cursor.execute(
                    f"""
                    UPDATE merch_orders
                    SET {email_column} = CURRENT_TIMESTAMP
                    WHERE id = ?
                      AND {email_column} IS NULL
                    """,
                    (order_id,),
                )
                conn.commit()

    conn.close()

    if email_sent:
        message = "Order status updated and customer email sent"
    elif email_attempted:
        message = "Order status updated but customer email failed"
    elif email_column and not order.get("customer_email"):
        message = "Order status updated; no customer email was provided"
    else:
        message = "Order status updated"

    return redirect(
        "/dashboard/merch-orders?msg="
        + message.replace(" ", "+")
    )


@app.route("/dashboard/messages")
@app.route("/admin/dashboard-redesign/messages")
@requires_auth
def admin_dashboard_messages():
    metrics, events, dashboard_preview_summary = get_live_dashboard_data()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    message_types = [
        "Contact Message",
        "Event Suggestion",
        "DJ Application",
        "Vendor Application",
    ]

    placeholders = ",".join(["?"] * len(message_types))

    cursor.execute(
        f"""
        SELECT id,
               type,
               name,
               email,
               details,
               status,
               created_at,
               COALESCE(archived, 0) AS archived,
               archived_at,
               notes
        FROM leads
        WHERE type IN ({placeholders})
        ORDER BY COALESCE(archived, 0), datetime(COALESCE(created_at, '1900-01-01')) DESC, id DESC
        """,
        message_types,
    )
    lead_rows = [dict(row) for row in cursor.fetchall()]

    active_messages = [row for row in lead_rows if int(row.get("archived") or 0) == 0]

    # Archived Messages should only show closed general inquiries.
    # DJ/Vendor applications that are moved to the Contact Log are archived in the database
    # but should live in the Contact Log, not the Messages archive.
    archived_messages = [
        row
        for row in lead_rows
        if int(row.get("archived") or 0) == 1
        and row.get("type") in ("Contact Message", "Event Suggestion")
        and (row.get("status") or "").strip().lower() == "closed"
    ]

    def count_active(lead_type):
        return sum(1 for row in active_messages if row.get("type") == lead_type)

    new_messages_count = sum(
        1
        for row in active_messages
        if (row.get("status") or "").strip().lower() in ("new", "active")
    )

    follow_up_needed_count = sum(
        1
        for row in active_messages
        if (row.get("status") or "").strip().lower() in ("new", "contacted")
    )

    message_stats = {
        "new_messages": new_messages_count,
        "contact_messages": count_active("Contact Message"),
        "event_suggestions": count_active("Event Suggestion"),
        "dj_applications": count_active("DJ Application"),
        "vendor_applications": count_active("Vendor Application"),
        "vip_signups": count_active("VIP Signup"),
        "archived_messages": len(archived_messages),
        "follow_up_needed": follow_up_needed_count,
        "total_active": len(active_messages),
    }

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'VIP Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    vip_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'Membership Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    membership_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    conn.close()

    return render_template(
        "messages_dashboard.html",
        metrics=metrics,
        events=events,
        message_stats=message_stats,
        active_messages=active_messages,
        archived_messages=archived_messages,
        vip_members=[],
        membership_log_members=[],
        vip_count=message_stats["vip_signups"],
        membership_count=metrics.get("active_memberships", 0),
        membership_log_count=metrics.get("active_memberships", 0),
        event_demand_votes=[],
        total_demand_votes=0,
        active_suggestions=[],
        archived_suggestions=[],
        vip_recipients=vip_recipients,
        membership_recipients=membership_recipients,
        square_connected=bool(SQUARE_ACCESS_TOKEN),
        dashboard_preview_summary=dashboard_preview_summary,
    )


@app.route("/api/members/add", methods=["POST"])
@requires_auth
def api_add_member():
    data = request.get_json(silent=True) or {}

    list_key = (data.get("list_key") or "").strip()
    name = (data.get("name") or "").strip()
    email = (data.get("email") or "").strip().lower()
    status = (data.get("status") or "Active").strip()

    if not name:
        return {"ok": False, "error": "Name is required."}, 400

    if not email:
        return {"ok": False, "error": "Email is required."}, 400

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    if list_key == "vip-email":
        cursor.execute(
            """
            INSERT INTO leads (type, name, email, details, status, archived, archived_at, created_at)
            VALUES (?, ?, ?, ?, ?, 0, NULL, CURRENT_TIMESTAMP)
            """,
            (
                "VIP Signup",
                name,
                email,
                "Manual entry from Members dashboard",
                "Active",
            ),
        )

        member_id = cursor.lastrowid
        list_title = "VIP Email List"
        saved_status = "Active"
        signup_date = "Manual Entry"

    elif list_key in ("originals", "circle"):
        membership_group = "Original" if list_key == "originals" else "Circle"

        cursor.execute(
            """
            INSERT INTO memberships (name, email, amount, status, payment_id, source, membership_group)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                name,
                email,
                10.0,
                "Active",
                None,
                "manual-entry",
                membership_group,
            ),
        )

        member_id = cursor.lastrowid
        list_title = "Original Members" if list_key == "originals" else "Jukebox Circle Members"
        saved_status = "Active"
        signup_date = "Manual Entry"

    else:
        conn.close()
        return {"ok": False, "error": "Unknown member list."}, 400

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "member": {
            "id": member_id,
            "name": name,
            "email": email,
            "list": list_title,
            "status": saved_status,
            "signup_date": signup_date,
        },
    }, 200



@app.route("/api/members/delete", methods=["POST"])
@requires_auth
def api_delete_member():
    data = request.get_json(silent=True) or {}

    list_key = (data.get("list_key") or "").strip()
    record_id = data.get("record_id")
    email = (data.get("email") or "").strip().lower()

    if not list_key:
        return {"ok": False, "error": "Member list is required."}, 400

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    if list_key == "vip-email":
        if record_id:
            cursor.execute(
                """
                UPDATE leads
                SET status = 'Inactive',
                    archived = 1,
                    archived_at = CURRENT_TIMESTAMP
                WHERE id = ?
                  AND type = 'VIP Signup'
                """,
                (record_id,),
            )
        elif email:
            cursor.execute(
                """
                UPDATE leads
                SET status = 'Inactive',
                    archived = 1,
                    archived_at = CURRENT_TIMESTAMP
                WHERE type = 'VIP Signup'
                  AND LOWER(COALESCE(email, '')) = ?
                """,
                (email,),
            )
        else:
            conn.close()
            return {"ok": False, "error": "Member id or email is required."}, 400

    elif list_key in ("originals", "circle"):
        membership_group = "Original" if list_key == "originals" else "Circle"

        if record_id:
            cursor.execute(
                """
                UPDATE memberships
                SET status = 'Inactive'
                WHERE id = ?
                  AND COALESCE(membership_group, 'Circle') = ?
                """,
                (record_id, membership_group),
            )
        elif email:
            cursor.execute(
                """
                UPDATE memberships
                SET status = 'Inactive'
                WHERE LOWER(COALESCE(email, '')) = ?
                  AND COALESCE(membership_group, 'Circle') = ?
                """,
                (email, membership_group),
            )
        else:
            conn.close()
            return {"ok": False, "error": "Member id or email is required."}, 400

    else:
        conn.close()
        return {"ok": False, "error": "Unknown member list."}, 400

    if cursor.rowcount == 0:
        conn.close()
        return {"ok": False, "error": "Member not found."}, 404

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "list_key": list_key,
        "record_id": record_id,
        "email": email,
    }, 200



def refresh_membership_statuses(cursor):
    """Mark a paid member Inactive when the current month plus 7 days has passed with no payment."""
    grace_days = 7
    billing_days = 30
    today = date.today()
    try:
        cursor.execute(
            """
            SELECT id, status, last_payment_at, started_at
            FROM memberships
            """
        )
        rows = cursor.fetchall()
    except sqlite3.Error:
        return

    for row in rows:
        try:
            member_id = row["id"]
            status = (row["status"] or "").strip().lower()
            paid_on = coerce_record_date(row["last_payment_at"] or row["started_at"])
        except (TypeError, IndexError, KeyError):
            member_id = row[0]
            status = str(row[1] or "").strip().lower()
            paid_on = coerce_record_date(row[2] or row[3])

        if not paid_on or status in {"", "payment issue"}:
            if status == "payment issue" and paid_on and (today - paid_on).days <= billing_days + grace_days:
                cursor.execute(
                    "UPDATE memberships SET status = 'Active' WHERE id = ?",
                    (member_id,),
                )
            continue

        overdue = (today - paid_on).days > billing_days + grace_days
        if overdue and status == "active":
            cursor.execute(
                "UPDATE memberships SET status = 'Inactive' WHERE id = ?",
                (member_id,),
            )
        elif not overdue and status == "inactive":
            cursor.execute(
                "UPDATE memberships SET status = 'Active' WHERE id = ?",
                (member_id,),
            )


@app.route("/dashboard/members")
@app.route("/admin/dashboard-redesign/members")
@requires_auth
def admin_dashboard_members():
    metrics, events, dashboard_preview_summary = get_live_dashboard_data()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()
    refresh_membership_statuses(cursor)
    conn.commit()

    cursor.execute(
        """
        SELECT id,
               name,
               email,
               status,
               created_at,
               details
        FROM leads
        WHERE type = 'VIP Signup'
          AND COALESCE(archived, 0) = 0
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY datetime(COALESCE(created_at, '1900-01-01')) DESC, id DESC
        """
    )
    vip_email_rows = [dict(row) for row in cursor.fetchall()]
    seen_vip_emails = set()
    vip_email_members = []
    for member in vip_email_rows:
        email_key = (member.get("email") or "").strip().lower()
        if not email_key or email_key in seen_vip_emails:
            continue
        seen_vip_emails.add(email_key)
        vip_email_members.append(member)
    vip_email_count = len({
        (member.get("email") or "").strip().lower()
        for member in vip_email_members
        if (member.get("email") or "").strip()
    })

    cursor.execute(
        """
        SELECT id,
               name,
               email,
               amount,
               status,
               payment_id,
               source,
               COALESCE(membership_group, 'Circle') AS membership_group
        FROM memberships
        WHERE LOWER(COALESCE(status, '')) IN ('active', 'inactive')
          AND COALESCE(amount, 0) > 0
        ORDER BY id
        """
    )
    paid_members = [dict(row) for row in cursor.fetchall()]

    # Keep payment-problem memberships visible for staff review without
    # counting them as active members, projected revenue, or email recipients.
    cursor.execute(
        """
        SELECT id,
               name,
               email,
               amount,
               status,
               payment_id,
               source,
               COALESCE(membership_group, 'Circle') AS membership_group
        FROM memberships
        WHERE LOWER(TRIM(COALESCE(status, ''))) = 'payment issue'
          AND COALESCE(amount, 0) > 0
        ORDER BY id
        """
    )
    payment_issue_members = [dict(row) for row in cursor.fetchall()]

    for member in paid_members + payment_issue_members:
        name = (member.get("name") or "").strip()
        email = (member.get("email") or "").strip()

        if not name or name.lower() == "member":
            member["display_name"] = email.split("@")[0] if "@" in email else "Member"
        else:
            member["display_name"] = name

    original_members = [
        member for member in paid_members
        if (member.get("membership_group") or "").strip().lower() == "original"
    ]

    circle_members = [
        member for member in paid_members
        if (member.get("membership_group") or "").strip().lower() != "original"
    ]

    originals_count = sum(
        1 for member in original_members
        if (member.get("status") or "").strip().lower() == "active"
    )
    regular_count = sum(
        1 for member in circle_members
        if (member.get("status") or "").strip().lower() == "active"
    )

    # Expected monthly subscription revenue is based on active paid members,
    # not total payment history. Actual collected revenue is tracked separately
    # through membership_payments and dashboard metrics.
    monthly_membership_rate = 10.0
    monthly_revenue = (originals_count + regular_count) * monthly_membership_rate
    originals_revenue = originals_count * monthly_membership_rate
    regular_revenue = regular_count * monthly_membership_rate
    annual_projection = monthly_revenue * 12

    member_stats = {
        "total_members": originals_count + regular_count,
        "originals_count": originals_count,
        "regular_count": regular_count,
        "vip_email_count": vip_email_count,
        "monthly_revenue": monthly_revenue,
        "annual_projection": annual_projection,
        "originals_revenue": originals_revenue,
        "regular_revenue": regular_revenue,
    }

    vip_recipients = []
    membership_recipients = [
        member.get("email")
        for member in paid_members
        if member.get("email") and (member.get("status") or "").strip().lower() == "active"
    ]

    conn.close()

    return render_template(
        "members_dashboard.html",
        metrics=metrics,
        events=events,
        member_stats=member_stats,
        paid_members=paid_members,
        payment_issue_members=payment_issue_members,
        original_members=original_members,
        circle_members=circle_members,
        vip_email_members=vip_email_members,
        vip_members=vip_email_members,
        membership_log_members=paid_members,
        vip_count=vip_email_count,
        membership_count=member_stats["total_members"],
        membership_log_count=member_stats["total_members"],
        event_demand_votes=[],
        total_demand_votes=0,
        active_suggestions=[],
        archived_suggestions=[],
        vip_recipients=vip_recipients,
        membership_recipients=membership_recipients,
        square_connected=bool(SQUARE_ACCESS_TOKEN),
        dashboard_preview_summary=dashboard_preview_summary,
    )



@app.route("/api/contact-log", methods=["POST"])
@requires_auth
def api_create_contact_log():
    data = request.get_json(silent=True) or {}

    name = (data.get("name") or "").strip()
    email = (data.get("email") or "").strip()
    contact_type = (data.get("contact_type") or "Other").strip()
    category = (data.get("category") or "Talent").strip()
    details = (data.get("details") or "").strip()
    notes = (data.get("notes") or "").strip()

    if not name:
        return {"ok": False, "error": "Contact name is required."}, 400

    if category not in {"Talent", "Vendor"}:
        category = "Talent"

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        INSERT INTO contact_log (
            source_lead_id,
            category,
            name,
            email,
            phone,
            contact_type,
            details,
            status,
            notes
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            None,
            category,
            name,
            email,
            "",
            contact_type,
            details,
            "New",
            notes,
        ),
    )

    conn.commit()
    contact_id = cursor.lastrowid
    conn.close()

    return {
        "ok": True,
        "contact": {
            "id": contact_id,
            "category": category,
            "name": name,
            "email": email,
            "contact_type": contact_type,
            "details": details,
            "status": "New",
            "notes": notes,
        },
    }, 200


@app.route("/api/contact-log/<int:contact_id>/notes", methods=["POST"])
@requires_auth
def api_update_contact_log_notes(contact_id):
    data = request.get_json(silent=True) or {}
    notes = (data.get("notes") or "").strip()

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE contact_log
        SET notes = ?
        WHERE id = ?
        """,
        (notes, contact_id),
    )

    if cursor.rowcount == 0:
        conn.close()
        return {"ok": False, "error": "Contact not found."}, 404

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "contact_id": contact_id,
        "notes": notes,
    }, 200



@app.route("/api/contact-log/<int:contact_id>/delete", methods=["POST", "DELETE"])
@requires_auth
def api_delete_contact_log(contact_id):
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute(
        """
        UPDATE contact_log
        SET status = 'Archived'
        WHERE id = ?
          AND LOWER(COALESCE(status, '')) <> 'archived'
        """,
        (contact_id,),
    )

    if cursor.rowcount == 0:
        conn.close()
        return {"ok": False, "error": "Contact not found or already archived."}, 404

    conn.commit()
    conn.close()

    return {"ok": True, "archived_id": contact_id}, 200



@app.route("/dashboard/contacts")
@app.route("/admin/dashboard-redesign/contacts")
@requires_auth
def admin_dashboard_contacts():
    metrics, events, dashboard_preview_summary = get_live_dashboard_data()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT id,
               source_lead_id,
               category,
               name,
               email,
               phone,
               contact_type,
               details,
               status,
               notes,
               created_at
        FROM contact_log
        WHERE LOWER(COALESCE(status, '')) <> 'archived'
        ORDER BY datetime(COALESCE(created_at, '1900-01-01')) DESC, id DESC
        """
    )
    contact_rows = [dict(row) for row in cursor.fetchall()]

    talent_contacts = [
        row for row in contact_rows
        if (row.get("category") or "").strip().lower() == "talent"
    ]

    vendor_contacts = [
        row for row in contact_rows
        if (row.get("category") or "").strip().lower() == "vendor"
    ]

    contact_stats = {
        "talent_contacts": len(talent_contacts),
        "vendor_contacts": len(vendor_contacts),
        "new_contacts": sum(
            1 for row in contact_rows
            if (row.get("status") or "").strip().lower() == "new"
        ),
        "preferred_vendors": sum(
            1 for row in vendor_contacts
            if (row.get("status") or "").strip().lower() == "preferred"
        ),
        "total_contacts": len(contact_rows),
    }

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'VIP Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    vip_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    cursor.execute(
        """
        SELECT DISTINCT LOWER(TRIM(email))
        FROM leads
        WHERE type = 'Membership Signup'
          AND LOWER(COALESCE(status, '')) = 'active'
          AND email IS NOT NULL
          AND TRIM(email) <> ''
        ORDER BY LOWER(TRIM(email))
        """
    )
    membership_recipients = [r[0] for r in cursor.fetchall() if r and r[0]]

    conn.close()

    return render_template(
        "contacts_dashboard.html",
        metrics=metrics,
        events=events,
        contacts=contact_rows,
        talent_contacts=talent_contacts,
        vendor_contacts=vendor_contacts,
        contact_stats=contact_stats,
        vip_members=[],
        membership_log_members=[],
        vip_count=len(vip_recipients),
        membership_count=metrics.get("active_memberships", 0),
        membership_log_count=metrics.get("active_memberships", 0),
        event_demand_votes=[],
        total_demand_votes=0,
        active_suggestions=[],
        archived_suggestions=[],
        vip_recipients=vip_recipients,
        membership_recipients=membership_recipients,
        square_connected=bool(SQUARE_ACCESS_TOKEN),
        dashboard_preview_summary=dashboard_preview_summary,
    )


@app.route("/dashboard-redesign/contacts")
@requires_auth
def client_dashboard_contacts_preview():
    return admin_dashboard_contacts()

# -------------------------
# RUN
# -------------------------


@app.route("/admin/export-vip-signups")
@requires_auth
def export_vip_signups():
    import csv
    import io
    from flask import Response

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    rows = cur.execute("""
        SELECT id, name, email, details, status, created_at, archived, archived_at, notes
        FROM leads
        WHERE type = 'VIP Signup'
        ORDER BY created_at DESC, id DESC
    """).fetchall()

    conn.close()

    output = io.StringIO()
    writer = csv.writer(output)

    writer.writerow([
        "ID",
        "Name",
        "Email",
        "Details",
        "Status",
        "Created At",
        "Archived",
        "Archived At",
        "Notes",
    ])

    for row in rows:
        writer.writerow([
            row["id"],
            row["name"],
            row["email"],
            row["details"],
            row["status"],
            row["created_at"],
            row["archived"],
            row["archived_at"],
            row["notes"],
        ])

    csv_data = output.getvalue()
    output.close()

    return Response(
        csv_data,
        mimetype="text/csv",
        headers={
            "Content-Disposition": "attachment; filename=jukebox-vip-signups.csv"
        },
    )


@app.route("/thank-you")
@app.route("/thank-you/")
def thank_you_page():
    return render_thank_you_safe(
        "Thank You for Your Purchase!",
        "Your ticket purchase is complete. We appreciate your support and can’t wait to see you at The Jukebox Lounge NC."
    )


@app.route("/vip")
@app.route("/vip/")
def vip_page():
    return render_template("vip.html")


def get_email_campaign_recipients(audience, individual_email=""):
    audience = (audience or "").strip()
    individual_email = (individual_email or "").strip().lower()

    if audience == "individual":
        if individual_email and is_valid_email_address(individual_email):
            return [individual_email]
        return []

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    recipients = []

    if audience in ("vip", "all"):
        cursor.execute(
            """
            SELECT email
            FROM leads
            WHERE type = 'VIP Signup'
              AND COALESCE(archived, 0) = 0
              AND LOWER(COALESCE(status, '')) = 'active'
              AND email IS NOT NULL
              AND TRIM(email) <> ''
            """
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

    if audience in ("circle_originals", "all"):
        cursor.execute(
            """
            SELECT email
            FROM memberships
            WHERE LOWER(COALESCE(status, '')) = 'active'
              AND COALESCE(amount, 0) > 0
              AND LOWER(COALESCE(membership_group, '')) = 'original'
              AND email IS NOT NULL
              AND TRIM(email) <> ''
            """
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

    if audience in ("circle_members", "all"):
        cursor.execute(
            """
            SELECT email
            FROM memberships
            WHERE LOWER(COALESCE(status, '')) = 'active'
              AND COALESCE(amount, 0) > 0
              AND LOWER(COALESCE(membership_group, 'circle')) <> 'original'
              AND email IS NOT NULL
              AND TRIM(email) <> ''
            """
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

    if audience in ("talent", "all"):
        cursor.execute(
            """
            SELECT email
            FROM contact_log
            WHERE LOWER(COALESCE(category, '')) = 'talent'
              AND email IS NOT NULL
              AND TRIM(email) <> ''
            """
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

    if audience in ("vendors", "all"):
        cursor.execute(
            """
            SELECT email
            FROM contact_log
            WHERE LOWER(COALESCE(category, '')) = 'vendor'
              AND email IS NOT NULL
              AND TRIM(email) <> ''
            """
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

    if audience == "battle_part_two_ticket_holders":
        event_name = "Battle of the DJs Part Two"

        # Older/direct Square-link purchases that were synced into tickets.
        cursor.execute(
            """
            SELECT email
            FROM event_tickets
            WHERE LOWER(TRIM(COALESCE(event_name, ''))) = LOWER(?)
              AND email IS NOT NULL
              AND TRIM(email) <> ''
              AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'TEST_%'
              AND UPPER(COALESCE(payment_id, '')) NOT LIKE 'FREE_TEST_%'
            """,
            (event_name,),
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

        # New website-checkout purchases.
        cursor.execute(
            """
            SELECT customer_email AS email
            FROM ticket_orders
            WHERE LOWER(TRIM(COALESCE(event_name, ''))) = LOWER(?)
              AND LOWER(TRIM(COALESCE(payment_status, ''))) IN (
                  'paid',
                  'payment received',
                  'completed'
              )
              AND customer_email IS NOT NULL
              AND TRIM(customer_email) <> ''
            """,
            (event_name,),
        )
        recipients.extend(
            (row["email"] or "").strip().lower()
            for row in cursor.fetchall()
        )

    conn.close()

    unique_recipients = sorted({
        email
        for email in recipients
        if email and is_valid_email_address(email)
    })

    return unique_recipients


@app.route("/dashboard/email-campaigns")
@requires_auth
def dashboard_email_campaigns():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT
            id,
            campaign_name,
            audience,
            individual_email,
            subject,
            status,
            recipients_count,
            sent_count,
            failed_count,
            created_at,
            sent_at
        FROM email_campaigns
        ORDER BY
            datetime(COALESCE(sent_at, created_at)) DESC,
            id DESC
        """
    )

    campaigns = [dict(row) for row in cursor.fetchall()]

    cursor.execute(
        """
        SELECT
            COUNT(*) AS total_campaigns,
            SUM(CASE WHEN status = 'Sent' THEN 1 ELSE 0 END) AS sent_campaigns,
            SUM(CASE WHEN status = 'Draft' THEN 1 ELSE 0 END) AS draft_campaigns,
            COALESCE(SUM(sent_count), 0) AS emails_delivered,
            COALESCE(SUM(failed_count), 0) AS failed_deliveries
        FROM email_campaigns
        """
    )

    stats_row = cursor.fetchone()
    stats = {
        "total_campaigns": stats_row["total_campaigns"] or 0,
        "sent_campaigns": stats_row["sent_campaigns"] or 0,
        "draft_campaigns": stats_row["draft_campaigns"] or 0,
        "emails_delivered": stats_row["emails_delivered"] or 0,
        "failed_deliveries": stats_row["failed_deliveries"] or 0,
    }

    conn.close()

    audience_labels = {
        "vip": "VIP Email List",
        "circle_originals": "Jukebox Circle Originals",
        "circle_members": "Jukebox Circle Members",
        "talent": "DJs / Talent",
        "vendors": "Vendors",
        "battle_part_two_ticket_holders": "Battle of the DJs Part Two — Paid Ticket Holders",
        "all": "All Eligible Contacts",
        "individual": "Individual Recipient",
    }

    for campaign in campaigns:
        campaign["audience_label"] = audience_labels.get(
            campaign.get("audience"),
            campaign.get("audience") or "Unknown Audience",
        )

    return render_template(
        "email_campaigns_dashboard.html",
        campaigns=campaigns,
        stats=stats,
    )


@app.route("/api/email-campaigns/recipient-count", methods=["POST"])
@requires_auth
def email_campaign_recipient_count():
    audience = (request.form.get("audience") or "").strip()
    individual_email = (
        request.form.get("individual_email") or ""
    ).strip()

    allowed_audiences = {
        "vip",
        "circle_originals",
        "circle_members",
        "talent",
        "vendors",
        "battle_part_two_ticket_holders",
        "all",
        "individual",
    }

    if audience not in allowed_audiences:
        return {
            "ok": False,
            "error": "Please select a valid audience.",
        }, 400

    if audience == "individual":
        if not individual_email or not is_valid_email_address(
            individual_email
        ):
            return {
                "ok": False,
                "error": "Please enter a valid recipient email.",
            }, 400

    recipients = get_email_campaign_recipients(
        audience,
        individual_email,
    )

    return {
        "ok": True,
        "recipient_count": len(recipients),
    }, 200


@app.route("/api/email-campaigns/<int:campaign_id>", methods=["GET"])
@requires_auth
def get_email_campaign(campaign_id):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute(
        """
        SELECT
            id,
            campaign_name,
            audience,
            individual_email,
            subject,
            preview_text,
            email_heading,
            body,
            button_text,
            button_url,
            image_filename,
            status,
            created_at,
            updated_at
        FROM email_campaigns
        WHERE id = ?
        """,
        (campaign_id,),
    )

    row = cursor.fetchone()
    conn.close()

    if row is None:
        return {
            "ok": False,
            "error": "Campaign not found.",
        }, 404

    campaign = dict(row)

    if campaign.get("status") != "Draft":
        return {
            "ok": False,
            "error": "Only saved drafts can be edited.",
        }, 400

    return {
        "ok": True,
        "campaign": campaign,
    }, 200


@app.route("/api/email-campaigns/draft", methods=["POST"])
@requires_auth
def save_email_campaign_draft():
    audience = (request.form.get("audience") or "").strip()
    individual_email = (request.form.get("individual_email") or "").strip()
    campaign_name = (request.form.get("campaign_name") or "").strip()
    subject = (request.form.get("subject") or "").strip()
    preview_text = (request.form.get("preview_text") or "").strip()
    email_heading = (request.form.get("email_heading") or "").strip()
    body = (request.form.get("body") or "").strip()
    button_text = (request.form.get("button_text") or "").strip()
    button_url = (request.form.get("button_url") or "").strip()

    campaign_id_raw = (request.form.get("campaign_id") or "").strip()

    campaign_id = None

    if campaign_id_raw:
        try:
            campaign_id = int(campaign_id_raw)
        except ValueError:
            return {
                "ok": False,
                "error": "Invalid draft campaign ID.",
            }, 400

    allowed_audiences = {
        "vip",
        "circle_originals",
        "circle_members",
        "talent",
        "vendors",
        "battle_part_two_ticket_holders",
        "all",
        "individual",
    }

    if audience not in allowed_audiences:
        return {"ok": False, "error": "Please select a valid audience."}, 400

    if audience == "individual":
        if not individual_email or not is_valid_email_address(individual_email):
            return {
                "ok": False,
                "error": "Please enter a valid individual recipient email.",
            }, 400

    if not campaign_name:
        return {"ok": False, "error": "Campaign name is required."}, 400

    if not subject:
        return {"ok": False, "error": "Subject line is required."}, 400

    if not body:
        return {"ok": False, "error": "Message is required."}, 400

    image_filename = None
    image_data = None
    image_mimetype = None

    image_file = request.files.get("campaign_image")

    if image_file and image_file.filename:
        image_filename = os.path.basename(image_file.filename.strip())
        image_data = image_file.read()
        image_mimetype = (image_file.mimetype or "").strip()

        if image_data and len(image_data) > 10 * 1024 * 1024:
            return {
                "ok": False,
                "error": "Campaign image must be smaller than 10 MB.",
            }, 400

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    if campaign_id is not None:
        cursor.execute(
            """
            SELECT
                id,
                status,
                image_filename,
                image_data,
                image_mimetype
            FROM email_campaigns
            WHERE id = ?
            """,
            (campaign_id,),
        )

        existing = cursor.fetchone()

        if existing is None:
            conn.close()
            return {
                "ok": False,
                "error": "Draft campaign was not found.",
            }, 404

        if existing["status"] != "Draft":
            conn.close()
            return {
                "ok": False,
                "error": "Only Draft campaigns can be edited.",
            }, 400

        if not (image_file and image_file.filename):
            image_filename = existing["image_filename"]
            image_data = existing["image_data"]
            image_mimetype = existing["image_mimetype"]

        cursor.execute(
            """
            UPDATE email_campaigns
            SET
                campaign_name = ?,
                audience = ?,
                individual_email = ?,
                subject = ?,
                preview_text = ?,
                email_heading = ?,
                body = ?,
                button_text = ?,
                button_url = ?,
                image_filename = ?,
                image_data = ?,
                image_mimetype = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = ?
              AND status = 'Draft'
            """,
            (
                campaign_name,
                audience,
                individual_email or None,
                subject,
                preview_text,
                email_heading,
                body,
                button_text,
                button_url,
                image_filename,
                image_data,
                image_mimetype,
                campaign_id,
            ),
        )

        conn.commit()
        conn.close()

        return {
            "ok": True,
            "campaign_id": campaign_id,
            "status": "Draft",
            "mode": "updated",
        }, 200

    cursor.execute(
        """
        INSERT INTO email_campaigns (
            campaign_name,
            audience,
            individual_email,
            subject,
            preview_text,
            email_heading,
            body,
            button_text,
            button_url,
            image_filename,
            image_data,
            image_mimetype,
            status,
            created_at,
            updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Draft',
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """,
        (
            campaign_name,
            audience,
            individual_email or None,
            subject,
            preview_text,
            email_heading,
            body,
            button_text,
            button_url,
            image_filename,
            image_data,
            image_mimetype,
        ),
    )

    campaign_id = cursor.lastrowid

    conn.commit()
    conn.close()

    return {
        "ok": True,
        "campaign_id": campaign_id,
        "status": "Draft",
        "mode": "created",
    }, 201


@app.route("/api/email-campaigns/send", methods=["POST"])
@requires_auth
def send_email_campaign():
    audience = (request.form.get("audience") or "").strip()
    individual_email = (
        request.form.get("individual_email") or ""
    ).strip()
    campaign_name = (
        request.form.get("campaign_name") or ""
    ).strip()
    subject = (request.form.get("subject") or "").strip()
    preview_text = (
        request.form.get("preview_text") or ""
    ).strip()
    email_heading = (
        request.form.get("email_heading") or ""
    ).strip()
    body = (request.form.get("body") or "").strip()
    button_text = (
        request.form.get("button_text") or ""
    ).strip()
    button_url = (
        request.form.get("button_url") or ""
    ).strip()

    campaign_id_raw = (request.form.get("campaign_id") or "").strip()
    campaign_id = None
    existing_campaign = None

    if campaign_id_raw:
        try:
            campaign_id = int(campaign_id_raw)
        except ValueError:
            return {
                "ok": False,
                "error": "Invalid campaign ID.",
            }, 400

        existing_conn = sqlite3.connect(DB_PATH)
        existing_conn.row_factory = sqlite3.Row
        existing_cursor = existing_conn.cursor()

        existing_cursor.execute(
            """
            SELECT
                id,
                status,
                image_filename,
                image_data,
                image_mimetype
            FROM email_campaigns
            WHERE id = ?
            """,
            (campaign_id,),
        )

        existing_campaign = existing_cursor.fetchone()
        existing_conn.close()

        if existing_campaign is None:
            return {
                "ok": False,
                "error": "Draft campaign was not found.",
            }, 404

        if existing_campaign["status"] != "Draft":
            return {
                "ok": False,
                "error": "Only Draft campaigns can be sent as an existing campaign.",
            }, 400

    allowed_audiences = {
        "vip",
        "circle_originals",
        "circle_members",
        "talent",
        "vendors",
        "battle_part_two_ticket_holders",
        "all",
        "individual",
    }

    if audience not in allowed_audiences:
        return {
            "ok": False,
            "error": "Please select a valid audience.",
        }, 400

    if audience == "individual":
        if not individual_email or not is_valid_email_address(
            individual_email
        ):
            return {
                "ok": False,
                "error": "Please enter a valid recipient email.",
            }, 400

    if not campaign_name:
        return {
            "ok": False,
            "error": "Campaign name is required.",
        }, 400

    if not subject:
        return {
            "ok": False,
            "error": "Subject line is required.",
        }, 400

    if not body:
        return {
            "ok": False,
            "error": "Message is required.",
        }, 400

    recipients = get_email_campaign_recipients(
        audience,
        individual_email,
    )

    if not recipients:
        return {
            "ok": False,
            "error": "No eligible recipients were found for this audience.",
        }, 400

    image_filename = None
    image_data = None
    image_mimetype = None
    flyer_inline = None

    image_file = request.files.get("campaign_image")

    if image_file and image_file.filename:
        image_filename = os.path.basename(
            image_file.filename.strip()
        )
        image_data = image_file.read()
        image_mimetype = (
            image_file.mimetype or "image/jpeg"
        ).strip()

        if image_data and len(image_data) > 10 * 1024 * 1024:
            return {
                "ok": False,
                "error": "Campaign image must be smaller than 10 MB.",
            }, 400

        if image_data:
            flyer_inline = {
                "filename": image_filename,
                "content": image_data,
                "mimetype": image_mimetype,
            }

    elif existing_campaign is not None:
        image_filename = existing_campaign["image_filename"]
        image_data = existing_campaign["image_data"]
        image_mimetype = existing_campaign["image_mimetype"]

        if image_data:
            flyer_inline = {
                "filename": image_filename,
                "content": image_data,
                "mimetype": image_mimetype or "image/jpeg",
            }

    message_parts = []

    if email_heading:
        message_parts.append(email_heading)

    if preview_text:
        message_parts.append(preview_text)

    message_parts.append(body)

    formatted_body = "\n\n".join(
        part for part in message_parts if part
    )

    sent_count = 0
    failed_count = 0

    for recipient in recipients:
        try:
            delivered = send_email_with_attachments(
                subject=subject,
                body=formatted_body,
                to_email=recipient,
                attachments=[],
                flyer_inline=flyer_inline,
                cta_text=button_text,
                cta_url=button_url,
            )

            if delivered:
                sent_count += 1
            else:
                failed_count += 1

        except Exception as exc:
            failed_count += 1
            print(
                f"[email-campaign] failed recipient={recipient}:",
                exc,
            )

    campaign_status = (
        "Sent"
        if sent_count > 0 and failed_count == 0
        else "Partially Sent"
        if sent_count > 0
        else "Failed"
    )

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    if campaign_id is not None:
        cursor.execute(
            """
            UPDATE email_campaigns
            SET
                campaign_name = ?,
                audience = ?,
                individual_email = ?,
                subject = ?,
                preview_text = ?,
                email_heading = ?,
                body = ?,
                button_text = ?,
                button_url = ?,
                image_filename = ?,
                image_data = ?,
                image_mimetype = ?,
                status = ?,
                recipients_count = ?,
                sent_count = ?,
                failed_count = ?,
                updated_at = CURRENT_TIMESTAMP,
                sent_at = CURRENT_TIMESTAMP
            WHERE id = ?
              AND status = 'Draft'
            """,
            (
                campaign_name,
                audience,
                individual_email or None,
                subject,
                preview_text,
                email_heading,
                body,
                button_text,
                button_url,
                image_filename,
                image_data,
                image_mimetype,
                campaign_status,
                len(recipients),
                sent_count,
                failed_count,
                campaign_id,
            ),
        )

    else:
        cursor.execute(
            """
            INSERT INTO email_campaigns (
                campaign_name,
                audience,
                individual_email,
                subject,
                preview_text,
                email_heading,
                body,
                button_text,
                button_url,
                image_filename,
                image_data,
                image_mimetype,
                status,
                recipients_count,
                sent_count,
                failed_count,
                created_at,
                updated_at,
                sent_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                campaign_name,
                audience,
                individual_email or None,
                subject,
                preview_text,
                email_heading,
                body,
                button_text,
                button_url,
                image_filename,
                image_data,
                image_mimetype,
                campaign_status,
                len(recipients),
                sent_count,
                failed_count,
            ),
        )

        campaign_id = cursor.lastrowid

    conn.commit()
    conn.close()

    if sent_count <= 0:
        return {
            "ok": False,
            "campaign_id": campaign_id,
            "recipient_count": len(recipients),
            "sent_count": sent_count,
            "failed_count": failed_count,
            "error": (
                "The campaign could not be delivered. "
                "Check the email settings in the server terminal."
            ),
        }, 500

    return {
        "ok": True,
        "campaign_id": campaign_id,
        "status": campaign_status,
        "recipient_count": len(recipients),
        "sent_count": sent_count,
        "failed_count": failed_count,
        "message": (
            f"Campaign sent to {sent_count} recipient(s)."
        ),
    }, 200


@app.route("/api/email-campaigns/send-test", methods=["POST"])
@requires_auth
def send_email_campaign_test():
    test_email = (request.form.get("test_email") or "").strip()
    subject = (request.form.get("subject") or "").strip()
    preview_text = (request.form.get("preview_text") or "").strip()
    email_heading = (request.form.get("email_heading") or "").strip()
    body = (request.form.get("body") or "").strip()
    button_text = (request.form.get("button_text") or "").strip()
    button_url = (request.form.get("button_url") or "").strip()

    if not test_email or not is_valid_email_address(test_email):
        return {
            "ok": False,
            "error": "Please enter a valid test email address.",
        }, 400

    if not subject:
        return {"ok": False, "error": "Subject line is required."}, 400

    if not body:
        return {"ok": False, "error": "Message is required."}, 400

    flyer_inline = None
    image_file = request.files.get("campaign_image")

    if image_file and image_file.filename:
        image_filename = os.path.basename(image_file.filename.strip())
        image_data = image_file.read()
        image_mimetype = (image_file.mimetype or "image/jpeg").strip()

        if image_data and len(image_data) > 10 * 1024 * 1024:
            return {
                "ok": False,
                "error": "Campaign image must be smaller than 10 MB.",
            }, 400

        if image_data:
            flyer_inline = {
                "filename": image_filename,
                "content": image_data,
                "mimetype": image_mimetype,
            }

    message_parts = []

    if email_heading:
        message_parts.append(email_heading)

    if preview_text:
        message_parts.append(preview_text)

    message_parts.append(body)
    formatted_body = "\n\n".join(part for part in message_parts if part)

    delivered = send_email_with_attachments(
        subject=f"[TEST] {subject}",
        body=formatted_body,
        to_email=test_email,
        attachments=[],
        flyer_inline=flyer_inline,
        cta_text=button_text,
        cta_url=button_url,
    )

    if not delivered:
        return {
            "ok": False,
            "error": "The test email could not be sent. Check the email settings in the server terminal.",
        }, 500

    return {
        "ok": True,
        "message": f"Test email sent to {test_email}.",
    }, 200


@app.route("/dashboard/login", methods=["GET", "POST"])
def dashboard_login():
    if request.method == "POST":
        username = (request.form.get("username") or "").strip()
        password = request.form.get("password") or ""
        next_url = (request.form.get("next") or "").strip()

        role = get_auth_role(username, password)

        if not role:
            return render_template(
                "dashboard_login.html",
                error="The username or password was incorrect.",
                next_url=next_url,
            ), 401

        session.clear()
        session["auth_role"] = role
        session["auth_username"] = username
        session.permanent = False

        if not next_url.startswith("/") or next_url.startswith("//"):
            next_url = "/dashboard"

        # Door staff do not use the admin dashboard. Send them to check-in.
        if role == "door" and (
            next_url == "/dashboard"
            or next_url.startswith("/dashboard/")
            or next_url.startswith("/admin/")
        ):
            next_url = "/checkin"

        return redirect(next_url)

    next_url = (request.args.get("next") or "/dashboard").strip()

    if session.get("auth_role"):
        role = (session.get("auth_role") or "").strip().lower()
        return redirect("/checkin" if role == "door" else "/dashboard")

    return render_template(
        "dashboard_login.html",
        error="",
        next_url=next_url,
    )


@app.route("/dashboard/logout")
def dashboard_logout():
    session.clear()
    response = redirect(url_for("dashboard_login", logged_out="1"))
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    return response


if __name__ == "__main__":
    app.run(debug=True, port=5050, use_reloader=False)





# -------------------------
# RUN
# -------------------------

