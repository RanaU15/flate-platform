#!/usr/bin/env python3
"""
Actor 3: Independent Facebook Cron Scraper
- Completely isolated from Actor 1 (posts, scraping_runs, scraping_run_logs) and Actor 2.
- Writes ONLY to cron_posts, cron_batches, cron_group_jobs, cron_group_state, cron_logs.
- Reads Actor 1 'posts' in read-only mode when cross-actor dedupe is enabled.
- Reuses a single Chrome instance (profiles/cron_facebook) across all groups in a batch.
"""

import argparse
import csv
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
import requests
from selenium import webdriver

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
import fb_scraper  # Read-only reuse of EXTRACT_JS, scroll_and_wait, normalize_permalink, extract_fb_id
from authentication import ensure_authenticated, is_truly_authenticated

PB_URL = os.environ.get("POCKETBASE_URL", "http://127.0.0.1:8092")
PB_EMAIL = os.environ.get("PB_EMAIL", "admin@test.com")
PB_PASSWORD = os.environ.get("PB_PASSWORD", "admin@123")
ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
DEFAULT_CSV = os.path.join(ROOT_DIR, "data", "facebook_groups.csv")
DEFAULT_PROFILE = os.path.join(ROOT_DIR, "profiles", "cron_facebook")


def load_csv_groups(csv_path):
    groups, seen = [], set()
    with open(csv_path, "r", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for row in reader:
            raw_url = (row.get("url") or row.get("group_url") or "").strip()
            m = re.search(r"facebook\.com/groups/([^/?#\s]+)", raw_url, re.I)
            if not m:
                continue
            gid = m.group(1)
            norm = f"https://www.facebook.com/groups/{gid}/"
            if norm in seen:
                continue
            seen.add(norm)
            groups.append({"group_id": gid, "group_name": (row.get("name") or gid).strip(), "group_url": norm})
    return groups


def pb_auth():
    s = requests.Session()
    r = s.post(f"{PB_URL}/api/collections/_superusers/auth-with-password",
               json={"identity": PB_EMAIL, "password": PB_PASSWORD}, timeout=15)
    r.raise_for_status()
    s.headers["Authorization"] = r.json()["token"]
    return s


def log_cron(s, batch_id, gid, level, event_type, msg):
    print(f"[{level}] [{gid}] {msg}", flush=True)
    try:
        s.post(f"{PB_URL}/api/collections/cron_logs/records", json={
            "batch_id": batch_id, "group_id": gid, "log_level": level,
            "event_type": event_type, "message": msg, "timestamp": datetime.now(timezone.utc).isoformat()
        }, timeout=5)
    except Exception:
        pass


def make_cron_driver(profile_dir, headless=True):
    os.makedirs(profile_dir, exist_ok=True)
    for lock_name in ("SingletonLock", "SingletonSocket", "SingletonCookie"):
        lp = os.path.join(profile_dir, lock_name)
        if os.path.exists(lp):
            try:
                os.remove(lp)
            except Exception:
                pass
    o = webdriver.ChromeOptions()
    for a in ["--disable-gpu", "--no-sandbox", "--disable-dev-shm-usage", "--window-size=1440,1000", "--lang=en-US", f"--user-data-dir={profile_dir}"]:
        o.add_argument(a)
    if headless:
        o.add_argument("--headless=new")
    o.add_experimental_option("prefs", {"profile.default_content_setting_values.notifications": 2})
    d = webdriver.Chrome(options=o)
    d.set_page_load_timeout(35)
    d.set_script_timeout(25)
    return d


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--batch-number", type=int, default=1)
    parser.add_argument("--initial-limit", type=int, default=10)
    parser.add_argument("--csv-path", default=DEFAULT_CSV)
    parser.add_argument("--profile-dir", default=DEFAULT_PROFILE)
    parser.add_argument("--cross-actor-dedupe", action="store_true")
    parser.add_argument("--auth-only", action="store_true")
    parser.add_argument("--limit-groups", type=int, default=0)
    parser.add_argument("--visible", action="store_true")
    parser.add_argument("--max-empty-scrolls", type=int, default=3)
    parser.add_argument("--group-timeout", type=int, default=45)
    args = parser.parse_args()

    if args.auth_only:
        d = make_cron_driver(args.profile_dir, headless=False)
        try:
            d.get("https://www.facebook.com/")
            deadline = time.time() + 180
            while time.time() < deadline:
                time.sleep(2)
                names = {c.get("name") for c in d.get_cookies() if c.get("value")}
                cur = (d.current_url or "").lower()
                if "c_user" in names and "xs" in names and "/login" not in cur and "/checkpoint" not in cur:
                    print("[AUTH] Authenticated!", flush=True)
                    return
            sys.exit(2)
        finally:
            fb_scraper.kill_driver(d)

    s = pb_auth()
    groups = load_csv_groups(args.csv_path)
    log_cron(s, args.batch_id, "BATCH", "INFO", "batch_start", f"Loaded {len(groups)} groups from {os.path.basename(args.csv_path)}")

    driver = make_cron_driver(args.profile_dir, headless=not args.visible)
    try:
        driver.get("https://www.facebook.com/")
        time.sleep(3)
        cur = (driver.current_url or "").lower()
        if "/login" in cur or "/checkpoint" in cur:
            log_cron(s, args.batch_id, "AUTH", "ERROR", "auth_required", "AUTHENTICATION_REQUIRED")
            sys.exit(2)

        # Update cron_config authentication_status = authenticated
        try:
            cfgs = s.get(f"{PB_URL}/api/collections/cron_config/records", params={"perPage": 1}, timeout=5).json().get("items", [])
            if cfgs:
                s.patch(f"{PB_URL}/api/collections/cron_config/records/{cfgs[0]['id']}", json={"authentication_status": "authenticated"}, timeout=5)
        except Exception:
            pass

        # Load completed_group_ids if resuming an unfinished batch
        batch_rec = s.get(f"{PB_URL}/api/collections/cron_batches/records/{args.batch_id}", timeout=10).json()
        completed_ids = list(batch_rec.get("completed_group_ids") or [])
        completed_set = set(completed_ids)
        completed = len(completed_set)
        ok_c = int(batch_rec.get("successful_groups") or 0)
        fail_c = int(batch_rec.get("failed_groups") or 0)
        total_new = int(batch_rec.get("new_posts") or 0)
        total_cdup = int(batch_rec.get("cron_duplicates") or 0)
        total_xdup = int(batch_rec.get("cross_actor_duplicates") or 0)

        for g in groups:
            gid = g["group_id"]
            if gid in completed_set:
                continue
            st_res = s.get(f"{PB_URL}/api/collections/cron_group_state/records", params={"filter": f'group_id="{gid}"', "perPage": 1}, timeout=10).json()
            state = st_res["items"][0] if st_res.get("items") else None
            initialized = bool(state and state.get("initialized"))
            mode = "incremental" if initialized else "initial"
            limit = 50 if initialized else args.initial_limit

            # Preload Actor 3 dedupe keys
            cp_res = s.get(f"{PB_URL}/api/collections/cron_posts/records", params={"filter": f'group_id="{gid}"', "perPage": 200, "fields": "dedupe_key"}, timeout=10).json()
            cron_keys = {i["dedupe_key"] for i in cp_res.get("items", []) if i.get("dedupe_key")}

            # Read-only Actor 1 cross-actor dedupe keys
            actor1_keys = set()
            if args.cross_actor_dedupe:
                a1_res = s.get(f"{PB_URL}/api/collections/posts/records", params={"filter": f'group_id="{gid}"', "perPage": 200, "fields": "facebook_post_id,dedupe_key"}, timeout=10).json()
                for i in a1_res.get("items", []):
                    if i.get("facebook_post_id"): actor1_keys.add(i["facebook_post_id"])
                    if i.get("dedupe_key"): actor1_keys.add(i["dedupe_key"])

            try:
                driver.get(f"{g['group_url']}?sorting_setting=CHRONOLOGICAL")
                time.sleep(2)
                ok_g, g_auth = is_truly_authenticated(driver)
                if not ok_g:
                    log_cron(s, args.batch_id, gid, "WARN", "auth_redirect", f"Redirected to {g_auth} on group page; attempting reauth...")
                    ok_g, g_auth = ensure_authenticated(driver)
                    if not ok_g:
                        log_cron(s, args.batch_id, gid, "ERROR", g_auth, f"Stopping: {g_auth}")
                        sys.exit(2)
                    driver.get(f"{g['group_url']}?sorting_setting=CHRONOLOGICAL")
                try:
                    WebDriverWait(driver, 8).until(
                        EC.presence_of_element_located((By.CSS_SELECTOR, '[role="feed"], [role="article"], [data-pagelet="GroupFeed"], div[role="main"]'))
                    )
                except Exception:
                    pass
                time.sleep(1.0)
                clean_name = re.sub(r"^\(\d+\+?\)\s*", "", driver.title or "").replace(" | Facebook", "").strip() or g["group_name"]
                saved_h, cdup_h, xdup_h, empty_s = 0, 0, 0, 0
                seen_b = set()
                g_start = time.time()
                stop_reason = "completed"

                for _ in range(15 if not initialized else 8):
                    if saved_h >= limit:
                        stop_reason = "target_reached"
                        break
                    if time.time() - g_start > args.group_timeout:
                        stop_reason = "group_timeout"
                        break
                    res = driver.execute_script(fb_scraper.EXTRACT_JS, False, fb_scraper.TAIL_KEEP, False, True, True)
                    raws = json.loads(res) if res else []
                    new_p = 0
                    for raw in raws:
                        if saved_h >= limit: break
                        body = (raw.get("body") or "").strip()[:5000]
                        if not body: continue
                        bh = hashlib.md5(body.encode("utf-8", "replace")).hexdigest()
                        if bh in seen_b: continue
                        seen_b.add(bh)
                        permalink = fb_scraper.normalize_permalink(raw.get("permalink", ""))
                        fb_id = fb_scraper.extract_fb_id(permalink)
                        dkey = fb_id or fb_scraper.body_hash(gid, body)
                        if dkey in cron_keys:
                            cdup_h += 1; continue
                        if args.cross_actor_dedupe and dkey in actor1_keys:
                            xdup_h += 1; continue
                        now_iso = datetime.now(timezone.utc).isoformat()
                        ins = s.post(f"{PB_URL}/api/collections/cron_posts/records", json={
                            "facebook_post_id": fb_id or "", "dedupe_key": dkey,
                            "post_id_source": "facebook" if fb_id else "generated",
                            "actor_type": "facebook_cron_scraper", "actor_name": "Facebook Cron Scraper",
                            "batch_id": args.batch_id, "batch_number": args.batch_number,
                            "group_id": gid, "group_name": clean_name, "group_url": g["group_url"],
                            "author": (raw.get("author") or "Facebook User").strip(), "content": body,
                            "permalink": permalink, "images": raw.get("images") or [],
                            "scraped_at": now_iso, "first_seen_at": now_iso, "last_seen_at": now_iso,
                            "collection_mode": mode,
                        }, timeout=10)
                        if ins.status_code not in (200, 201):
                            log_cron(s, args.batch_id, gid, "WARN", "db_insert_fail", f"PB {ins.status_code}: {ins.text[:150]}")
                            continue
                        cron_keys.add(dkey)
                        saved_h += 1; new_p += 1
                    driver.execute_script(fb_scraper.PRUNE_JS, "hide")
                    log_cron(s, args.batch_id, gid, "INFO", "scroll", f"Scroll | Detected: {len(raws)} | New: {new_p} | Empty: {empty_s}/{args.max_empty_scrolls}")
                    if new_p == 0:
                        empty_s += 1
                        if empty_s >= args.max_empty_scrolls:
                            stop_reason = "feed_exhausted"
                            break
                    else:
                        empty_s = 0
                    driver.execute_script("window.scrollBy(0, 1400);")
                    time.sleep(1.8)

                g_dur = round(time.time() - g_start, 1)
                ok_c += 1; total_new += saved_h; total_cdup += cdup_h; total_xdup += xdup_h
                is_init_ok = initialized or (saved_h >= limit or (stop_reason == "feed_exhausted" and (saved_h >= 2 or cdup_h > 0 or xdup_h > 0)))
                sp = {"group_id": gid, "group_name": clean_name, "group_url": g["group_url"], "initialized": is_init_ok,
                      "last_attempted_at": datetime.now(timezone.utc).isoformat(),
                      "last_successful_at": datetime.now(timezone.utc).isoformat() if is_init_ok else (state.get("last_successful_at", "") if state else ""),
                      "last_batch_id": args.batch_id, "last_new_posts": saved_h, "last_duplicate_posts": cdup_h,
                      "last_status": "completed" if is_init_ok else "partial", "failure_count": 0}
                if state: s.patch(f"{PB_URL}/api/collections/cron_group_state/records/{state['id']}", json=sp, timeout=10)
                else: s.post(f"{PB_URL}/api/collections/cron_group_state/records", json=sp, timeout=10)
                log_cron(s, args.batch_id, gid, "INFO", "group_done", f"{mode} | New: {saved_h} | CronDup: {cdup_h} | XActorDup: {xdup_h} | Dur: {g_dur}s | Reason: {stop_reason}")
            except Exception as ex:
                fail_c += 1
                log_cron(s, args.batch_id, gid, "ERROR", "group_fail", str(ex))
            completed += 1
            completed_ids.append(gid)
            completed_set.add(gid)
            s.patch(f"{PB_URL}/api/collections/cron_batches/records/{args.batch_id}", json={
                "completed_groups": completed, "successful_groups": ok_c, "failed_groups": fail_c,
                "new_posts": total_new, "cron_duplicates": total_cdup, "cross_actor_duplicates": total_xdup,
                "completed_group_ids": completed_ids,
            }, timeout=10)
    finally:
        fb_scraper.kill_driver(driver)


if __name__ == "__main__":
    main()


