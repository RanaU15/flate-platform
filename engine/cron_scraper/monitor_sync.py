import os
import re
import time
import json
import shutil
import sqlite3
import hashlib
import subprocess
from datetime import datetime, timezone
import requests

PB_URL = os.environ.get("POCKETBASE_URL", "https://findmyflat.formics.online").rstrip("/")
PB_EMAIL = os.environ.get("PB_EMAIL", "")
PB_PASSWORD = os.environ.get("PB_PASSWORD", "")
DB_PATH = os.environ.get("CRON_STATE_DB", "/opt/flate-platform/data/cron_state.db")
CSV_PATH = os.environ.get("CRON_CSV_PATH", "/opt/flate-platform/data/facebook_groups.csv")
WORKER_ID = os.environ.get("WORKER_ID", "vultr-actor3-cron")

CITY_RULES = [
    (re.compile(r"\bnavi\s*mumbai\b", re.I), "Navi Mumbai"),
    (re.compile(r"\bgreater\s*noida\b", re.I), "Greater Noida"),
    (re.compile(r"\b(bengaluru|bangalore|banglore|blr)\b", re.I), "Bengaluru"),
    (re.compile(r"\bthane\b", re.I), "Thane"),
    (re.compile(r"\b(mumbai|bombay)\b", re.I), "Mumbai"),
    (re.compile(r"\b(hyderabad|secunderabad|hyd)\b", re.I), "Hyderabad"),
    (re.compile(r"\b(pune|poona)\b", re.I), "Pune"),
    (re.compile(r"\b(gurugram|gurgaon)\b", re.I), "Gurugram"),
    (re.compile(r"\bnoida\b", re.I), "Noida"),
    (re.compile(r"\bfaridabad\b", re.I), "Faridabad"),
    (re.compile(r"\bghaziabad\b", re.I), "Ghaziabad"),
    (re.compile(r"\bdelhi\s*ncr\b|\bncr\b", re.I), "Delhi NCR"),
    (re.compile(r"\b(new\s*delhi|delhi)\b", re.I), "Delhi"),
    (re.compile(r"\b(chennai|madras)\b", re.I), "Chennai"),
    (re.compile(r"\b(kolkata|calcutta)\b", re.I), "Kolkata"),
    (re.compile(r"\b(ahmedabad|amdavad)\b", re.I), "Ahmedabad"),
    (re.compile(r"\b(vadodara|baroda)\b", re.I), "Vadodara"),
    (re.compile(r"\b(kochi|cochin)\b", re.I), "Kochi"),
    (re.compile(r"\bjaipur\b", re.I), "Jaipur"),
    (re.compile(r"\bchandigarh\b", re.I), "Chandigarh"),
    (re.compile(r"\bmohali\b", re.I), "Mohali"),
    (re.compile(r"\bpanchkula\b", re.I), "Panchkula"),
    (re.compile(r"\bindore\b", re.I), "Indore"),
    (re.compile(r"\bsurat\b", re.I), "Surat"),
    (re.compile(r"\bgoa\b", re.I), "Goa"),
]


def infer_city(name="", url=""):
    norm = re.sub(r"[._\-/]+", " ", f"{name} {url}")
    for rx, city in CITY_RULES:
        if rx.search(norm):
            return city
    return "Unknown"


def load_csv_map():
    m = {}
    if not os.path.exists(CSV_PATH):
        return m
    with open(CSV_PATH, "r", encoding="utf-8", errors="ignore") as f:
        for line in f.read().splitlines()[1:]:
            match = re.search(r"facebook\.com/groups/([^/?#,\s]+)", line, re.I)
            if not match:
                continue
            gid = match.group(1)
            cols = line.split(",")
            gname = cols[1].strip() if len(cols) > 1 and cols[1].strip() else gid
            gurl = f"https://www.facebook.com/groups/{gid}/"
            m[gid] = {"group_id": gid, "group_name": gname, "group_url": gurl, "city": infer_city(gname, gurl)}
    return m


def redact(text):
    t = re.sub(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", r"\1[REDACTED]", str(text or ""), flags=re.I)
    return re.sub(r"(password|token|secret|cookie|authorization)[=:]\s*\S+", r"\1=[REDACTED]", t, flags=re.I)


def pb_login():
    s = requests.Session()
    if PB_EMAIL and PB_PASSWORD:
        r = s.post(f"{PB_URL}/api/collections/_superusers/auth-with-password", json={"identity": PB_EMAIL, "password": PB_PASSWORD}, timeout=15)
        if r.status_code == 200:
            s.headers["Authorization"] = r.json()["token"]
    return s


def upsert(s, col, flt, payload):
    r = s.get(f"{PB_URL}/api/collections/{col}/records", params={"filter": flt, "perPage": 1, "fields": "id"}, timeout=15)
    if r.status_code == 200 and r.json().get("items"):
        rid = r.json()["items"][0]["id"]
        s.patch(f"{PB_URL}/api/collections/{col}/records/{rid}", json=payload, timeout=15)
    else:
        s.post(f"{PB_URL}/api/collections/{col}/records", json=payload, timeout=15)


def get_ro_conn():
    return sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=10)


def sync_worker_status(s):
    conn = get_ro_conn()
    hb = conn.execute("SELECT pid, status, batch_id, current_group_id, current_group_name, current_group_url, current_group_idx, total_groups, auth_status, last_pb_id, last_pb_at, last_error, updated_at FROM worker_heartbeat WHERE id=1").fetchone()
    bat = conn.execute("SELECT id, status, total_groups, completed_groups, new_posts, dup_posts, next_run_at FROM batches ORDER BY id DESC LIMIT 1").fetchone()
    tot_saved = conn.execute("SELECT COUNT(*) FROM seen_posts").fetchone()[0]
    today_saved = conn.execute("SELECT COUNT(*) FROM seen_posts WHERE date(created_at)=date('now')").fetchone()[0]
    pend = conn.execute("SELECT COUNT(*) FROM pending_posts WHERE status='pending'").fetchone()[0]
    conn.close()

    svc = subprocess.run(["systemctl", "is-active", "flate-cron-worker.service"], capture_output=True, text=True).stdout.strip() or "unknown"
    now_ts = datetime.now(timezone.utc).isoformat()
    payload = {
        "worker_id": WORKER_ID,
        "actor_name": "Actor 3",
        "service_status": svc,
        "scraper_status": (hb[1] if hb else (bat[1] if bat else "UNKNOWN")),
        "process_id": hb[0] if hb else 0,
        "current_batch_id": bat[0] if bat else 0,
        "current_group_id": hb[3] if hb else "",
        "current_group_name": hb[4] if hb else "",
        "current_group_url": hb[5] if hb else "",
        "current_group_index": hb[6] if hb else 0,
        "total_groups": bat[2] if bat else 111,
        "completed_groups": bat[3] if bat else 0,
        "current_batch_saved": bat[4] if bat else 0,
        "current_batch_duplicates": bat[5] if bat else 0,
        "current_batch_failed": 0,
        "total_saved": tot_saved,
        "saved_today": today_saved,
        "pending_posts": pend,
        "last_heartbeat": hb[12] if hb else now_ts,
        "last_saved_post_id": hb[9] if hb else "",
        "last_saved_at": hb[10] if hb else "",
        "last_error": redact(hb[11] if hb else ""),
        "next_run_at": bat[6] if bat else "",
        "last_sync_at": now_ts,
    }
    upsert(s, "flate_cron_worker_status", f'worker_id="{WORKER_ID}"', payload)


def sync_server_health(s):
    svc = subprocess.run(["systemctl", "is-active", "flate-cron-worker.service"], capture_output=True, text=True).stdout.strip() or "unknown"
    mem = subprocess.run(["free", "-m"], capture_output=True, text=True).stdout.splitlines()
    ram = mem[1].split() if len(mem) > 1 else []
    swp = mem[2].split() if len(mem) > 2 else []
    ram_tot, ram_used, ram_avail = (int(ram[1]), int(ram[2]), int(ram[6])) if len(ram) >= 7 else (0, 0, 0)
    swp_tot, swp_used = (int(swp[1]), int(swp[2])) if len(swp) >= 3 else (0, 0)
    du = shutil.disk_usage("/")
    load1, load5, load15 = os.getloadavg()
    chrome_cnt = int(subprocess.run(["pgrep", "-c", "chrom"], capture_output=True, text=True).stdout.strip() or 0)
    worker_cnt = int(subprocess.run(["pgrep", "-fc", "vps_cron_runner"], capture_output=True, text=True).stdout.strip() or 0)
    with open("/proc/uptime") as f:
        up_sec = int(float(f.read().split()[0]))
    payload = {
        "worker_id": WORKER_ID,
        "cpu_percent": round(min(100.0, (load1 / max(1, os.cpu_count() or 1)) * 100), 1),
        "cpu_cores": os.cpu_count() or 1,
        "ram_total_mb": ram_tot,
        "ram_used_mb": ram_used,
        "ram_available_mb": ram_avail,
        "ram_percent": round((ram_used / max(1, ram_tot)) * 100, 1),
        "swap_total_mb": swp_tot,
        "swap_used_mb": swp_used,
        "disk_total_gb": round(du.total / (1024**3), 2),
        "disk_used_gb": round(du.used / (1024**3), 2),
        "disk_available_gb": round(du.free / (1024**3), 2),
        "disk_percent": round((du.used / max(1, du.total)) * 100, 1),
        "load_average_1m": round(load1, 2),
        "load_average_5m": round(load5, 2),
        "load_average_15m": round(load15, 2),
        "uptime_seconds": up_sec,
        "active_worker_count": worker_cnt,
        "chrome_process_count": chrome_cnt,
        "service_status": svc,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    upsert(s, "flate_cron_server_health", f'worker_id="{WORKER_ID}"', payload)


def sync_batches_and_groups(s, gmap):
    conn = get_ro_conn()
    batches = conn.execute("SELECT id, status, total_groups, completed_groups, new_posts, dup_posts, started_at, completed_at, next_run_at FROM batches ORDER BY id DESC LIMIT 20").fetchall()
    attempts = conn.execute("SELECT id, batch_id, group_id, group_name, status, detected, new_posts, dup_posts, failed_posts, duration_sec, error_category, error_message, started_at, finished_at FROM group_attempts ORDER BY id DESC LIMIT 40").fetchall()
    conn.close()
    for b in batches:
        payload = {
            "batch_id": b[0], "worker_id": WORKER_ID, "actor_name": "Actor 3", "status": b[1] or "UNKNOWN",
            "started_at": b[6] or "", "completed_at": b[7] or "", "next_run_at": b[8] or "",
            "total_groups": b[2] or 111, "completed_groups": b[3] or 0, "new_posts": b[4] or 0, "duplicate_posts": b[5] or 0,
        }
        upsert(s, "flate_cron_batches", f"batch_id={b[0]}", payload)
    for a in attempts:
        eid = f"{a[1]}_{a[0]}"
        city = gmap.get(a[2], {}).get("city", infer_city(a[3] or "", a[2] or ""))
        payload = {
            "execution_id": eid, "batch_id": a[1] or 0, "group_id": a[2] or "", "group_name": a[3] or a[2] or "",
            "group_url": gmap.get(a[2], {}).get("group_url", ""), "city": city, "status": a[4] or "unknown",
            "started_at": a[12] or "", "completed_at": a[13] or "", "duration_seconds": a[9] or 0,
            "detected_posts": a[5] or 0, "new_posts": a[6] or 0, "duplicate_posts": a[7] or 0, "failed_posts": a[8] or 0,
            "error_category": a[10] or "", "error_message": redact(a[11] or ""),
        }
        upsert(s, "flate_cron_group_runs", f'execution_id="{eid}"', payload)


LOG_CURSOR_FILE = os.environ.get("MONITOR_LOG_CURSOR", "/opt/flate-platform/data/monitor_log_cursor.txt")


def sync_logs(s):
    cmd = ["journalctl", "-u", "flate-cron-worker.service", "--no-pager", "-o", "short-iso", "--show-cursor"]
    cursor = ""
    if os.path.exists(LOG_CURSOR_FILE):
        with open(LOG_CURSOR_FILE, "r", encoding="utf-8") as f:
            cursor = f.read().strip()
    if cursor:
        cmd.extend(["--after-cursor", cursor])
    else:
        cmd.extend(["-n", "50"])

    out = subprocess.run(cmd, capture_output=True, text=True).stdout
    lines = []
    new_cursor = cursor
    for raw in out.splitlines():
        if raw.startswith("-- cursor: "):
            new_cursor = raw.replace("-- cursor: ", "").strip()
            continue
        if raw.strip():
            lines.append(redact(raw))

    if not lines:
        return

    # Chunk up to 50 lines (max 15000 chars) per PocketBase record
    chunk, chunk_chars = [], 0
    for ln in lines:
        if len(chunk) >= 50 or (chunk_chars + len(ln) > 15000 and chunk):
            _flush_log_chunk(s, chunk)
            chunk, chunk_chars = [], 0
        chunk.append(ln)
        chunk_chars += len(ln) + 1
    if chunk:
        _flush_log_chunk(s, chunk)

    if new_cursor and new_cursor != cursor:
        with open(LOG_CURSOR_FILE, "w", encoding="utf-8") as f:
            f.write(new_cursor)


def _flush_log_chunk(s, chunk):
    body = "\n".join(chunk)
    eid = "chk_" + hashlib.md5(body.encode("utf-8", "replace")).hexdigest()[:16]
    m_bat = re.search(r"\[BATCH #(\d+)\]", body)
    lvl = "ERROR" if ("[PB ERR]" in body or "[GROUP ERR]" in body or "Error" in body) else ("SUCCESS" if "[SAVED]" in body else "INFO")
    ts = chunk[-1].split()[0] if chunk[-1] else datetime.now(timezone.utc).isoformat()
    payload = {
        "event_id": eid,
        "worker_id": WORKER_ID,
        "batch_id": int(m_bat.group(1)) if m_bat else 0,
        "group_id": "chunk",
        "group_name": f"{len(chunk)} lines",
        "log_level": lvl,
        "event_type": "LOG_CHUNK",
        "message": body,
        "timestamp": ts,
    }
    upsert(s, "flate_cron_logs", f'event_id="{eid}"', payload)


def main():
    gmap = load_csv_map()
    s = pb_login()
    last_health, last_logs, last_batches = 0, 0, 0
    while True:
        try:
            now = time.monotonic()
            sync_worker_status(s)
            if now - last_health >= 120:
                sync_server_health(s)
                last_health = now
            if now - last_batches >= 120:
                sync_batches_and_groups(s, gmap)
                last_batches = now
            if now - last_logs >= 120:
                sync_logs(s)
                last_logs = now
        except Exception as e:
            print(f"[MONITOR ERR] {e}", flush=True)
            time.sleep(15)
            s = pb_login()
        time.sleep(60)


if __name__ == "__main__":
    main()

