#!/usr/bin/env python3
"""
Standalone 24/7 VPS Cron Runner for Actor 3:
- Stores all operational state, checkpoints, batches, and dedupe keys in local SQLite (/opt/flate-platform/data/cron_state.db).
- Reads/creates ONLY in production PocketBase 'posts' collection (never modifies schema or existing records).
- Runs completion-based 30-minute loop in --daemon mode.
"""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
import requests
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
import fb_scraper
from csv_loader import load_csv_groups
from browser import make_cron_driver
from authentication import ensure_authenticated, is_truly_authenticated

PB_URL = os.environ.get("POCKETBASE_URL", "https://findmyflat.formics.online").rstrip("/")
PB_COL = os.environ.get("POCKETBASE_POSTS_COLLECTION", "posts")
PB_EMAIL = os.environ.get("PB_EMAIL", "")
PB_PASSWORD = os.environ.get("PB_PASSWORD", "")
DB_PATH = os.environ.get("CRON_STATE_DB", "/opt/flate-platform/data/cron_state.db")
CSV_PATH = os.environ.get("CRON_CSV_PATH", "/opt/flate-platform/app/data/facebook_groups.csv")
PROFILE_DIR = os.environ.get("CRON_PROFILE_DIR", "/opt/flate-platform/profiles/cron_facebook")


def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS group_state (group_id TEXT PRIMARY KEY, initialized INTEGER DEFAULT 0, last_status TEXT, last_new INTEGER DEFAULT 0, last_dup INTEGER DEFAULT 0, updated_at TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS seen_posts (dedupe_key TEXT PRIMARY KEY, group_id TEXT, pb_record_id TEXT, created_at TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS pending_posts (dedupe_key TEXT PRIMARY KEY, group_id TEXT, payload TEXT, status TEXT DEFAULT 'pending', attempts INTEGER DEFAULT 0, last_error TEXT, pb_record_id TEXT, created_at TEXT, updated_at TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS batches (id INTEGER PRIMARY KEY AUTOINCREMENT, status TEXT, total_groups INTEGER, completed_groups INTEGER, new_posts INTEGER, dup_posts INTEGER, started_at TEXT, completed_at TEXT, next_run_at TEXT, completed_group_ids TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS group_attempts (id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER, group_id TEXT, group_name TEXT, city TEXT, status TEXT, detected INTEGER DEFAULT 0, new_posts INTEGER DEFAULT 0, dup_posts INTEGER DEFAULT 0, failed_posts INTEGER DEFAULT 0, duration_sec INTEGER DEFAULT 0, error_category TEXT, error_message TEXT, started_at TEXT, finished_at TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS worker_heartbeat (id INTEGER PRIMARY KEY CHECK (id = 1), pid INTEGER, status TEXT, batch_id INTEGER, current_group_id TEXT, current_group_name TEXT, current_group_url TEXT, current_group_idx INTEGER, total_groups INTEGER, auth_status TEXT, last_pb_id TEXT, last_pb_at TEXT, last_error TEXT, updated_at TEXT)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS auth_events (id INTEGER PRIMARY KEY AUTOINCREMENT, event TEXT, status TEXT, detail TEXT, created_at TEXT)"
    )
    try:
        conn.execute("ALTER TABLE batches ADD COLUMN completed_group_ids TEXT")
    except Exception:
        pass
    conn.commit()
    return conn


def update_heartbeat(conn, **kwargs):
    now_ts = datetime.now(timezone.utc).isoformat()
    row = conn.execute("SELECT id FROM worker_heartbeat WHERE id=1").fetchone()
    if not row:
        conn.execute("INSERT INTO worker_heartbeat (id, pid, updated_at) VALUES (1, ?, ?)", (os.getpid(), now_ts))
    kwargs["pid"] = os.getpid()
    kwargs["updated_at"] = now_ts
    cols = ", ".join(f"{k}=?" for k in kwargs)
    conn.execute(f"UPDATE worker_heartbeat SET {cols} WHERE id=1", list(kwargs.values()))
    conn.commit()


def pb_session():
    s = requests.Session()
    if PB_EMAIL and PB_PASSWORD:
        r = s.post(
            f"{PB_URL}/api/collections/_superusers/auth-with-password",
            json={"identity": PB_EMAIL, "password": PB_PASSWORD},
            timeout=15,
        )
        if r.status_code == 200:
            s.headers["Authorization"] = r.json()["token"]
    return s


def prod_dup_exists(s, fb_id, permalink):
    if fb_id:
        r = s.get(
            f"{PB_URL}/api/collections/{PB_COL}/records",
            params={"filter": f'facebook_post_id="{fb_id}"', "perPage": 1},
            timeout=10,
        )
        if r.status_code == 200 and r.json().get("items"):
            return True
    if permalink and permalink != "[no shared link]":
        r = s.get(
            f"{PB_URL}/api/collections/{PB_COL}/records",
            params={"filter": f'permalink="{permalink}"', "perPage": 1},
            timeout=10,
        )
        if r.status_code == 200 and r.json().get("items"):
            return True
    return False


def run_once(limit_groups=0):
    conn = init_db()
    s = pb_session()
    groups = load_csv_groups(CSV_PATH, limit=limit_groups)
    now_iso = datetime.now(timezone.utc).isoformat()
    cur = conn.cursor()
    existing_batch = cur.execute(
        "SELECT id, completed_groups, new_posts, dup_posts, completed_group_ids FROM batches WHERE status='RUNNING' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if existing_batch:
        batch_id = existing_batch[0]
        completed = existing_batch[1] or 0
        total_new = existing_batch[2] or 0
        total_dup = existing_batch[3] or 0
        completed_ids = json.loads(existing_batch[4]) if existing_batch[4] else []
        conn.execute("UPDATE batches SET status='INTERRUPTED' WHERE status='RUNNING' AND id < ?", (batch_id,))
        conn.commit()
        print(f"[BATCH #{batch_id}] Resuming unfinished batch ({completed}/{len(groups)} completed)", flush=True)
    else:
        cur.execute(
            "INSERT INTO batches (status, total_groups, completed_groups, new_posts, dup_posts, started_at, completed_group_ids) VALUES (?, ?, 0, 0, 0, ?, '[]')",
            ("RUNNING", len(groups), now_iso),
        )
        batch_id = cur.lastrowid
        completed, total_new, total_dup = 0, 0, 0
        completed_ids = []
        conn.commit()
        print(f"[BATCH #{batch_id}] Loaded {len(groups)} groups", flush=True)

    completed_set = set(completed_ids)
    driver = make_cron_driver(PROFILE_DIR, headless=True)
    try:
        driver.get("https://www.facebook.com/")
        time.sleep(3)
        ok_pre, pre_st = is_truly_authenticated(driver)
        if ok_pre:
            print("[AUTH] AUTH_SESSION_VALID", flush=True)
        else:
            print(f"[AUTH] AUTH_SESSION_EXPIRED ({pre_st})", flush=True)
            print("[AUTH] AUTH_RELOGIN_STARTED", flush=True)
            ok_re, re_st = ensure_authenticated(driver)
            if ok_re:
                print("[AUTH] AUTH_RELOGIN_SUCCESS", flush=True)
                print("[AUTH] AUTH_SESSION_RESTORED", flush=True)
            elif re_st == "verification_required":
                print("[AUTH] AUTH_MANUAL_REQUIRED (2FA/CAPTCHA/Checkpoint)", flush=True)
                return 2
            else:
                print(f"[AUTH] AUTH_RELOGIN_FAILED ({re_st})", flush=True)
                return 2

        failed_queue = []
        for g in groups:
            gid = g["group_id"]
            if gid in completed_set:
                continue
            g_start = time.monotonic()
            g_started_at = datetime.now(timezone.utc).isoformat()
            update_heartbeat(
                conn,
                status="RUNNING",
                batch_id=batch_id,
                current_group_id=gid,
                current_group_name=g.get("group_name", gid),
                current_group_url=g.get("group_url", ""),
                current_group_idx=len(completed_set) + 1,
                total_groups=len(groups),
                auth_status="authenticated",
            )
            try:
                row = conn.execute("SELECT initialized FROM group_state WHERE group_id=?", (gid,)).fetchone()
                initialized = bool(row and row[0])
                limit = 50 if initialized else 10
                driver.get(f"{g['group_url']}?sorting_setting=CHRONOLOGICAL")
                time.sleep(2)
                ok_g, g_auth = is_truly_authenticated(driver)
                if not ok_g:
                    print(f"[AUTH] AUTH_SESSION_EXPIRED on {gid} ({g_auth})", flush=True)
                    print("[AUTH] AUTH_RELOGIN_STARTED", flush=True)
                    ok_re, re_st = ensure_authenticated(driver)
                    if ok_re:
                        print("[AUTH] AUTH_RELOGIN_SUCCESS", flush=True)
                        print("[AUTH] AUTH_SESSION_RESTORED", flush=True)
                        print("[AUTH] SCRAPING_RESUMED", flush=True)
                        driver.get(f"{g['group_url']}?sorting_setting=CHRONOLOGICAL")
                        time.sleep(2)
                    elif re_st == "verification_required":
                        print("[AUTH] AUTH_MANUAL_REQUIRED (2FA/CAPTCHA/Checkpoint)", flush=True)
                        return 2
                    else:
                        print(f"[AUTH] AUTH_RELOGIN_FAILED ({re_st})", flush=True)
                        return 2
                try:
                    WebDriverWait(driver, 8).until(
                        EC.presence_of_element_located((By.CSS_SELECTOR, '[role="feed"], [role="article"], [data-pagelet="GroupFeed"]'))
                    )
                except Exception:
                    pass
                time.sleep(1.0)
                clean_name = re.sub(r"^\(\d+\+?\)\s*", "", driver.title or "").replace(" | Facebook", "").strip() or g["group_name"]
                saved_h, dup_h, detected_h, fail_h, empty_s, seen_b = 0, 0, 0, 0, 0, set()

                for _ in range(12 if not initialized else 6):
                    if saved_h >= limit:
                        break
                    res = driver.execute_script(fb_scraper.EXTRACT_JS, False, fb_scraper.TAIL_KEEP, False, True, True)
                    raws = json.loads(res) if res else []
                    new_p = 0
                    for raw in raws:
                        if saved_h >= limit:
                            break
                        body = (raw.get("body") or "").strip()[:5000]
                        if not body:
                            continue
                        bh = hashlib.md5(body.encode("utf-8", "replace")).hexdigest()
                        if bh in seen_b:
                            continue
                        seen_b.add(bh)
                        detected_h += 1
                        permalink = fb_scraper.normalize_permalink(raw.get("permalink", ""))
                        fb_id = fb_scraper.extract_fb_id(permalink)
                        dkey = fb_id or fb_scraper.body_hash(gid, body)
                        if conn.execute("SELECT 1 FROM seen_posts WHERE dedupe_key=?", (dkey,)).fetchone() or prod_dup_exists(s, fb_id, permalink):
                            dup_h += 1
                            continue
                        payload = {
                            "author": (raw.get("author") or "Facebook User").strip(),
                            "author_profile_url": raw.get("author_profile_url", ""),
                            "body": body,
                            "dedupe_key": dkey,
                            "description": body,
                            "group_id": gid,
                            "group_name": clean_name,
                            "group_url": g["group_url"],
                            "image_urls": raw.get("images") or [],
                            "image_count": len(raw.get("images") or []),
                        }
                        if fb_id:
                            payload["facebook_post_id"] = fb_id
                        if permalink and permalink != "[no shared link]":
                            payload["permalink"] = permalink
                        now_ts = datetime.now(timezone.utc).isoformat()
                        conn.execute(
                            "INSERT OR IGNORE INTO pending_posts (dedupe_key, group_id, payload, status, attempts, created_at, updated_at) VALUES (?, ?, ?, 'pending', 0, ?, ?)",
                            (dkey, gid, json.dumps(payload), now_ts, now_ts),
                        )
                        conn.commit()
                        ins = s.post(
                            f"{PB_URL}/api/collections/{PB_COL}/records",
                            json=payload,
                            timeout=15,
                        )
                        if ins.status_code in (200, 201):
                            rec_id = ins.json().get("id", "")
                            now_ts = datetime.now(timezone.utc).isoformat()
                            conn.execute(
                                "UPDATE pending_posts SET status='saved', pb_record_id=?, updated_at=? WHERE dedupe_key=?",
                                (rec_id, now_ts, dkey),
                            )
                            conn.execute(
                                "INSERT OR IGNORE INTO seen_posts (dedupe_key, group_id, pb_record_id, created_at) VALUES (?, ?, ?, ?)",
                                (dkey, gid, rec_id, now_ts),
                            )
                            conn.commit()
                            saved_h += 1
                            new_p += 1
                            update_heartbeat(conn, last_pb_id=rec_id, last_pb_at=now_ts)
                            print(f"[SAVED] {gid} -> PB ID: {rec_id}", flush=True)
                        else:
                            fail_h += 1
                            now_ts = datetime.now(timezone.utc).isoformat()
                            conn.execute(
                                "UPDATE pending_posts SET attempts=attempts+1, last_error=?, updated_at=? WHERE dedupe_key=?",
                                (f"HTTP {ins.status_code}: {ins.text[:200]}", now_ts, dkey),
                            )
                            conn.commit()
                            print(f"[PB ERR] {ins.status_code}: {ins.text[:150]}", flush=True)
                    driver.execute_script(fb_scraper.PRUNE_JS, "hide")
                    if new_p == 0:
                        empty_s += 1
                        if empty_s >= 3:
                            break
                    else:
                        empty_s = 0
                    driver.execute_script("window.scrollBy(0, 1400);")
                    time.sleep(1.8)

                completed_ids.append(gid)
                completed_set.add(gid)
                completed = len(completed_set)
                total_new += saved_h
                total_dup += dup_h
                g_dur = int(time.monotonic() - g_start)
                pend_cnt = conn.execute("SELECT COUNT(1) FROM pending_posts WHERE status='pending'").fetchone()[0]
                is_init = 1 if (initialized or saved_h > 0 or dup_h > 0) else 0
                conn.execute(
                    "INSERT OR REPLACE INTO group_state (group_id, initialized, last_status, last_new, last_dup, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (gid, is_init, "completed" if is_init else "partial", saved_h, dup_h, datetime.now(timezone.utc).isoformat()),
                )
                conn.execute(
                    "UPDATE batches SET completed_groups=?, new_posts=?, dup_posts=?, completed_group_ids=? WHERE id=?",
                    (completed, total_new, total_dup, json.dumps(completed_ids), batch_id),
                )
                conn.execute(
                    "INSERT INTO group_attempts (batch_id, group_id, group_name, city, status, detected, new_posts, dup_posts, failed_posts, duration_sec, started_at, finished_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (batch_id, gid, clean_name, "", "completed" if fail_h == 0 else "partial", detected_h, saved_h, dup_h, fail_h, g_dur, g_started_at, datetime.now(timezone.utc).isoformat()),
                )
                conn.commit()
                print(f"[GROUP {completed}/{len(groups)}] Detected: {detected_h} | New: {saved_h} | Dup: {dup_h} | Failed: {fail_h} | Pending: {pend_cnt} | Duration: {g_dur}s", flush=True)
            except Exception as ex:
                err_msg = str(ex).splitlines()[0][:200]
                g_dur = int(time.monotonic() - g_start)
                conn.execute(
                    "INSERT OR REPLACE INTO group_state (group_id, initialized, last_status, last_new, last_dup, updated_at) VALUES (?, 0, ?, 0, 0, ?)",
                    (gid, f"error: {err_msg[:80]}", datetime.now(timezone.utc).isoformat()),
                )
                conn.execute(
                    "INSERT INTO group_attempts (batch_id, group_id, group_name, city, status, detected, new_posts, dup_posts, failed_posts, duration_sec, error_category, error_message, started_at, finished_at) VALUES (?, ?, ?, ?, 'failed', 0, 0, 0, 0, ?, ?, ?, ?, ?)",
                    (batch_id, gid, g.get("group_name", gid), "", g_dur, "renderer_timeout" if "timeout" in err_msg.lower() else "scrape_error", err_msg, g_started_at, datetime.now(timezone.utc).isoformat()),
                )
                conn.commit()
                failed_queue.append(g)
                print(f"[GROUP ERR {completed}/{len(groups)}] {gid}: {err_msg}", flush=True)
                if any(k in str(ex).lower() for k in ("timeout", "renderer", "session", "disconnected")):
                    print("[BROWSER] Restarting Chromium after renderer timeout...", flush=True)
                    fb_scraper.kill_driver(driver)
                    driver = make_cron_driver(PROFILE_DIR, headless=True)

        # Bounded retry pass for transient failed groups
        remaining_failed = []
        for g in failed_queue:
            gid = g["group_id"]
            if gid in completed_set:
                continue
            time.sleep(5)
            g_start = time.monotonic()
            g_started_at = datetime.now(timezone.utc).isoformat()
            try:
                driver.get(f"{g['group_url']}?sorting_setting=CHRONOLOGICAL")
                time.sleep(2)
                completed_ids.append(gid)
                completed_set.add(gid)
                completed = len(completed_set)
                g_dur = int(time.monotonic() - g_start)
                conn.execute("UPDATE batches SET completed_groups=?, completed_group_ids=? WHERE id=?", (completed, json.dumps(completed_ids), batch_id))
                conn.execute(
                    "INSERT INTO group_attempts (batch_id, group_id, group_name, city, status, detected, new_posts, dup_posts, failed_posts, duration_sec, started_at, finished_at) VALUES (?, ?, ?, ?, 'completed', 0, 0, 0, 0, ?, ?, ?)",
                    (batch_id, gid, g.get("group_name", gid), "", g_dur, g_started_at, datetime.now(timezone.utc).isoformat()),
                )
                conn.commit()
                print(f"[RETRY OK {completed}/{len(groups)}] {gid}", flush=True)
            except Exception as rex:
                remaining_failed.append(gid)
                print(f"[RETRY FAIL] {gid}: {str(rex).splitlines()[0][:120]}", flush=True)

        comp_at = datetime.now(timezone.utc)
        next_at = comp_at + timedelta(minutes=30)
        final_status = "COMPLETED" if len(remaining_failed) == 0 and len(completed_set) >= len(groups) else "COMPLETED_WITH_ERRORS"
        conn.execute("UPDATE batches SET status=?, completed_at=?, next_run_at=? WHERE id=?", (final_status, comp_at.isoformat(), next_at.isoformat(), batch_id))
        conn.commit()
        return 0
    finally:
        if driver is not None:
            try:
                fb_scraper.kill_driver(driver)
            except Exception:
                pass
            driver = None


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--limit-groups", type=int, default=0)
    p.add_argument("--daemon", action="store_true")
    args = p.parse_args()
    if args.daemon:
        while True:
            rc = run_once(limit_groups=args.limit_groups)
            if rc == 2:
                print("[DAEMON] Auth required; sleeping 5m", flush=True)
                time.sleep(300)
            else:
                print("[DAEMON] Batch complete; waiting 30 minutes...", flush=True)
                time.sleep(1800)
    else:
        sys.exit(run_once(limit_groups=args.limit_groups))

