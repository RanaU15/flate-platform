#!/usr/bin/env python3
"""
Worker adapter that executes the existing Python Facebook scraping logic for a single target run.
Connects ONLY to PocketBase on port 8092.
Accepts:
  --group-url: Target Facebook Group URL
  --post-limit: 10, 20, 50, or 100
  --run-id: ID of the scraping_runs record
"""

import argparse
import collections
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone
import requests

# Exclusively use Port 8092
os.environ["POCKETBASE_URL"] = os.environ.get("POCKETBASE_URL", "http://127.0.0.1:8092")
os.environ["PB_EMAIL"] = os.environ.get("PB_EMAIL", "admin@test.com")
os.environ["PB_PASSWORD"] = os.environ.get("PB_PASSWORD", "admin@123")
os.environ["COOKIE_FILE"] = os.path.join(os.path.dirname(os.path.abspath(__file__)), "facebook-cookies.json")

import fb_scraper

# Ensure unbuffered streams
for _s in (sys.stdout, sys.stderr):
    try:
        _s.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("worker-runner")

PB_URL = "http://127.0.0.1:8092"
EMAIL = os.environ["PB_EMAIL"]
PASSWORD = os.environ["PB_PASSWORD"]

class RunManager:
    def __init__(self, run_id):
        self.run_id = run_id
        self.session = requests.Session()
        r = self.session.post(f"{PB_URL}/api/collections/_superusers/auth-with-password",
                              json={"identity": EMAIL, "password": PASSWORD}, timeout=15)
        r.raise_for_status()
        self.token = r.json()["token"]
        self.session.headers["Authorization"] = self.token

    def log(self, level, message):
        timestamp = datetime.now(timezone.utc).isoformat()
        print(f"[{level}] {message}", flush=True)
        try:
            self.session.post(f"{PB_URL}/api/collections/scraping_run_logs/records", json={
                "run_id": self.run_id,
                "level": level,
                "message": message,
                "timestamp": timestamp
            }, timeout=5)
        except Exception as e:
            print(f"Error logging to PB: {e}", file=sys.stderr)

    def update_run(self, **kwargs):
        try:
            self.session.patch(f"{PB_URL}/api/collections/scraping_runs/records/{self.run_id}", json=kwargs, timeout=10)
        except Exception as e:
            print(f"Error updating run {self.run_id}: {e}", file=sys.stderr)

def save_failure_diagnostics(driver, run_id, run_mgr):
    """Save screenshot and sanitized DOM diagnostics to engine/debug/ (gitignored)."""
    try:
        debug_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "debug")
        os.makedirs(debug_dir, exist_ok=True)
        png_path = os.path.join(debug_dir, f"diag_{run_id}.png")
        html_path = os.path.join(debug_dir, f"diag_{run_id}.html")
        driver.save_screenshot(png_path)
        diag = driver.execute_script("""
            return {
                url: location.href,
                title: document.title,
                readyState: document.readyState,
                viewport: { w: window.innerWidth, h: window.innerHeight },
                scrollHeight: document.body ? document.body.scrollHeight : 0,
                scrollY: window.scrollY,
                feeds: document.querySelectorAll('[role="feed"]').length,
                articles: document.querySelectorAll('[role="article"]').length,
                hasLogin: Boolean(document.querySelector('input[name="email"]')),
                bodyText: (document.body ? document.body.innerText : '').slice(0, 600)
            };
        """)
        with open(html_path, "w", encoding="utf-8", errors="replace") as f:
            f.write(driver.page_source or "")
        run_mgr.log("INFO", f"Diagnostics saved: {png_path} | feeds={diag.get('feeds')} articles={diag.get('articles')} ready={diag.get('readyState')} scrollH={diag.get('scrollHeight')}")
        return diag
    except Exception as ex:
        run_mgr.log("WARN", f"Could not save diagnostics: {ex}")
        return {}


def classify_empty_feed(diag):
    """Classify why zero posts were detected."""
    url = (diag.get("url") or "").lower()
    text = (diag.get("bodyText") or "").lower()
    if diag.get("hasLogin") or "/login" in url:
        return "SESSION_EXPIRED"
    if "/checkpoint" in url:
        return "AUTHENTICATION_FAILED"
    if "join group" in text and diag.get("articles", 0) == 0:
        return "GROUP_MEMBERSHIP_REQUIRED"
    if "this content isn't available" in text or "you must log in" in text:
        return "GROUP_ACCESS_DENIED"
    if diag.get("feeds", 0) == 0:
        return "FEED_NOT_LOADED"
    if diag.get("articles", 0) > 0:
        return "POST_SELECTOR_MISMATCH"
    return "FEED_EXHAUSTED"


def extract_group_info(url):
    match = re.search(r"facebook\.com/groups/([^/?#]+)", url, re.I)
    if match:
        gid = match.group(1)
        return gid, f"https://www.facebook.com/groups/{gid}/"
    return "UNKNOWN", url

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group-url", required=True)
    parser.add_argument("--post-limit", type=int, default=10)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--profile-dir", default="")
    parser.add_argument("--batch-id", default="")
    parser.add_argument("--schedule-id", default="")
    parser.add_argument("--actor-type", default="facebook_group_scraper")
    args = parser.parse_args()

    run_mgr = RunManager(args.run_id)
    gid, canonical_url = extract_group_info(args.group_url)
    start_time = datetime.now(timezone.utc)

    run_mgr.update_run(
        status="running",
        group_id=gid,
        group_url=canonical_url,
        start_time=start_time.isoformat(),
        pid=os.getpid(),
        scraped_count=0
    )
    run_mgr.log("INFO", f"Starting Facebook scraping run {args.run_id} for group {gid} (Limit: {args.post_limit})")

    # Connect to isolated PocketBase for post storage
    pb = fb_scraper.PocketBase()

    driver = None
    try:
        run_mgr.log("INFO", "Initializing Chrome browser instance...")
        profile_dir = args.profile_dir.strip() if args.profile_dir else None
        profile_cookie_file = os.path.join(profile_dir, "facebook-cookies.json") if profile_dir else None

        if profile_cookie_file and os.path.exists(profile_cookie_file):
            run_mgr.log("INFO", "Using authenticated session cookies from profile...")
            fb_scraper.COOKIE_FILE = profile_cookie_file
            driver = fb_scraper.make_driver()
            fb_scraper.login_with_cookies(driver)
        elif profile_dir:
            run_mgr.log("INFO", "Using authenticated browser profile for Facebook session...")
            driver = fb_scraper.make_driver(profile_dir=profile_dir)
            driver.get("https://www.facebook.com/")
            time.sleep(2.5)
        else:
            driver = fb_scraper.make_driver()
            run_mgr.log("INFO", "Logging into Facebook using cookies...")
            fb_scraper.login_with_cookies(driver)
        run_mgr.log("INFO", "Facebook authentication ready. Navigating to group feed...")

        target_feed = f"{canonical_url.rstrip('/')}/?sorting_setting=CHRONOLOGICAL"
        driver.get(target_feed)
        time.sleep(3.5)

        title = driver.title or ""
        clean_group_name = re.sub(r"^\(\d+\+?\)\s*", "", title).replace(" | Facebook", "").strip()
        run_mgr.log("INFO", f"Group page loaded: {clean_group_name}")
        run_mgr.update_run(group_name=clean_group_name)

        known = pb.existing(gid)
        run_mgr.log("INFO", f"Preloaded {len(known)} existing records for deduplication.")

        posts_saved = 0
        scroll_attempt = 0
        seen_bodies = set()
        stagnant_count = 0
        max_scrolls = max(args.post_limit * 5, 40)
        scroll_state = {"maxcount": None, "maxheight": 0}
        stop_reason = "Completed"

        while posts_saved < args.post_limit:
            scroll_attempt += 1
            if scroll_attempt > max_scrolls:
                stop_reason = f"Safety scroll limit ({max_scrolls}) reached"
                run_mgr.log("WARN", stop_reason)
                break

            cur_url = (driver.current_url or "").lower()
            if "/login" in cur_url or "/checkpoint" in cur_url:
                raise RuntimeError("Facebook session expired or hit a checkpoint during scraping.")

            # Extract posts using the engine's EXTRACT_JS (flush=False leaves tail for rendering)
            res = driver.execute_script(fb_scraper.EXTRACT_JS, False, fb_scraper.TAIL_KEEP, False, True, True)
            try:
                raws = json.loads(res) if res else []
            except Exception:
                raws = []

            new_in_pass = 0
            dup_in_pass = 0
            now_dt = datetime.now(timezone.utc)

            for raw in raws:
                if posts_saved >= args.post_limit:
                    break
                body = (raw.get("body") or "").strip()[:5000]
                if not body:
                    continue
                body_hash = fb_scraper.hashlib.md5(body.encode("utf-8", "replace")).hexdigest()
                if body_hash in seen_bodies:
                    dup_in_pass += 1
                    continue
                seen_bodies.add(body_hash)

                permalink = fb_scraper.normalize_permalink(raw.get("permalink", ""))
                author = (raw.get("author") or "Facebook User").strip()
                fb_id = fb_scraper.extract_fb_id(permalink)
                temp_id = fb_scraper.body_hash(gid, body)

                keys = []
                if fb_id:
                    keys.append(("facebook_post_id", fb_id))
                if permalink != "[no shared link]":
                    keys.append(("permalink", permalink))
                keys.append(("temporary_id", temp_id))

                hit = next((k for k in keys if k in known), None)
                if hit:
                    dup_in_pass += 1
                    continue

                # Parse post date
                dt = None
                for cand in list(raw.get("ts") or []) + [(v or {}).get("t", "") for v in (raw.get("vts") or [])]:
                    parsed, _ = fb_scraper.parse_fb_time(cand, now_dt)
                    if parsed:
                        dt = parsed
                        break

                images = raw.get("images") or []
                now_iso = fb_scraper.pb_date(datetime.now(timezone.utc))
                actor_type = args.actor_type or "facebook_group_scraper"
                actor_name = "Facebook Scheduled Scraper" if actor_type == "facebook_scheduled_scraper" else "Facebook Group Scraper"
                post_record = {
                    "run_id": args.run_id,
                    "schedule_id": args.schedule_id or "",
                    "batch_id": args.batch_id or "",
                    "actor_type": actor_type,
                    "actor_name": actor_name,
                    "post_id_source": "facebook" if fb_id else "generated",
                    "dedupe_key": fb_id or temp_id,
                    "group_id": gid,
                    "group_name": clean_group_name,
                    "group_url": canonical_url,
                    "body": body,
                    "author": author,
                    "author_profile_url": raw.get("author_profile_url", ""),
                    "post_type": "facebook_post",
                    "permalink": permalink,
                    "post_url": permalink,
                    "facebook_post_id": fb_id or "",
                    "temporary_id": temp_id,
                    "image_urls": images,
                    "images": images,
                    "image_count": len(images),
                    "source": "fb_platform_runner",
                    "scraped_at": now_iso,
                    "first_seen_at": now_iso,
                    "last_seen_at": now_iso,
                }
                if dt:
                    post_record["posted_at"] = fb_scraper.pb_date(dt)

                try:
                    created = pb.create(post_record)
                    posts_saved += 1
                    new_in_pass += 1
                    for k in keys:
                        known[k] = post_record.get("posted_at", "")
                    try:
                        run_mgr.session.post(f"{PB_URL}/api/collections/post_observations/records", json={
                            "post_id": created.get("id", fb_id or temp_id),
                            "actor_type": args.actor_type or "facebook_group_scraper",
                            "run_id": args.run_id,
                            "batch_id": args.batch_id or "",
                            "group_id": gid,
                            "observed_at": now_iso,
                            "is_new_post": True,
                        }, timeout=5)
                    except Exception:
                        pass
                    run_mgr.log("INFO", f"Saved post {posts_saved}/{args.post_limit} | Author: {author} | Post ID: {fb_id or ('temp:' + temp_id[:8])}")
                    run_mgr.update_run(scraped_count=posts_saved)
                except Exception as ex:
                    run_mgr.log("WARN", f"Could not save post: {ex}")

            run_mgr.log("INFO", f"Scroll {scroll_attempt} | Detected: {len(raws)} | New: {new_in_pass} | Duplicates: {dup_in_pass} | Empty: {stagnant_count}/15")

            if posts_saved >= args.post_limit:
                stop_reason = f"Requested limit of {args.post_limit} posts reached"
                run_mgr.log("INFO", stop_reason)
                break

            # Execute prune to free DOM nodes and trigger lazy load as in original script
            driver.execute_script(fb_scraper.PRUNE_JS, "hide")

            if new_in_pass == 0:
                stagnant_count += 1
                if stagnant_count == 1 and posts_saved == 0:
                    diag = save_failure_diagnostics(driver, args.run_id, run_mgr)
                    reason_code = classify_empty_feed(diag)
                    if reason_code in ("SESSION_EXPIRED", "AUTHENTICATION_FAILED", "GROUP_MEMBERSHIP_REQUIRED", "GROUP_ACCESS_DENIED"):
                        stop_reason = reason_code
                        run_mgr.log("ERROR", f"Stopping early: {reason_code}")
                        raise RuntimeError(reason_code)
                if stagnant_count >= 15:
                    # Final flush before giving up
                    flush_res = driver.execute_script(fb_scraper.EXTRACT_JS, True, 0, False, True, True)
                    try:
                        flush_raws = json.loads(flush_res) if flush_res else []
                    except Exception:
                        flush_raws = []
                    for raw in flush_raws:
                        if posts_saved >= args.post_limit:
                            break
                        body = (raw.get("body") or "").strip()[:5000]
                        if not body:
                            continue
                        body_hash = fb_scraper.hashlib.md5(body.encode("utf-8", "replace")).hexdigest()
                        if body_hash in seen_bodies:
                            continue
                        seen_bodies.add(body_hash)
                        permalink = fb_scraper.normalize_permalink(raw.get("permalink", ""))
                        author = (raw.get("author") or "Facebook User").strip()
                        fb_id = fb_scraper.extract_fb_id(permalink)
                        temp_id = fb_scraper.body_hash(gid, body)
                        keys = [("temporary_id", temp_id)]
                        if fb_id:
                            keys.append(("facebook_post_id", fb_id))
                        if next((k for k in keys if k in known), None):
                            continue
                        post_record = {
                            "run_id": args.run_id,
                            "group_id": gid,
                            "group_name": title,
                            "group_url": canonical_url,
                            "body": body,
                            "author": author,
                            "post_type": "facebook_post",
                            "permalink": permalink,
                            "post_url": permalink,
                            "facebook_post_id": fb_id or "",
                            "temporary_id": temp_id,
                            "image_urls": raw.get("images") or [],
                            "images": raw.get("images") or [],
                            "image_count": len(raw.get("images") or []),
                            "source": "fb_platform_runner",
                            "scraped_at": fb_scraper.pb_date(datetime.now(timezone.utc))
                        }
                        try:
                            pb.create(post_record)
                            posts_saved += 1
                            run_mgr.log("INFO", f"Saved post {posts_saved}/{args.post_limit} | Author: {author} | Post ID: {fb_id or 'temp'}")
                            run_mgr.update_run(scraped_count=posts_saved)
                        except Exception:
                            pass
                    run_mgr.log("WARN", "Feed reached end or no more new posts loading.")
                    break
            else:
                stagnant_count = 0

            # Use proven scroll_and_wait from fb_scraper
            if not fb_scraper.scroll_and_wait(driver, scroll_state):
                driver.execute_script("window.scrollTo(0, document.body.scrollHeight);")
                time.sleep(1.0)

        end_time = datetime.now(timezone.utc)
        dur = str(end_time - start_time).split(".")[0]
        run_mgr.update_run(
            status="completed",
            scraped_count=posts_saved,
            end_time=end_time.isoformat(),
            duration=dur
        )
        run_mgr.log("INFO", f"Run {args.run_id} completed successfully! Extracted {posts_saved} posts in {dur}.")

    except Exception as e:
        end_time = datetime.now(timezone.utc)
        dur = str(end_time - start_time).split(".")[0]
        run_mgr.log("ERROR", f"Scraper error: {e}")
        run_mgr.update_run(
            status="failed",
            error=str(e),
            end_time=end_time.isoformat(),
            duration=dur
        )
        sys.exit(1)
    finally:
        if driver:
            try:
                driver.quit()
            except Exception:
                pass

if __name__ == "__main__":
    main()
