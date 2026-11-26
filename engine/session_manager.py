#!/usr/bin/env python3
"""
Actor 2: Facebook Cookie & Session Manager
Launches an isolated Chrome browser profile, allows direct Facebook login
(including manual 2FA and CAPTCHA), verifies authentication, and stores
redacted Selenium-compatible cookie metadata in PocketBase (port 8092).
"""

import argparse
import os
import sys
import time
from datetime import datetime, timezone
import requests
from selenium import webdriver

for _s in (sys.stdout, sys.stderr):
    try:
        _s.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

PB_URL = os.environ.get("POCKETBASE_URL", "http://127.0.0.1:8092")
EMAIL = os.environ.get("PB_EMAIL", "admin@test.com")
PASSWORD = os.environ.get("PB_PASSWORD", "admin@123")


class SessionRunManager:
    def __init__(self, run_id, account_id):
        self.run_id = run_id
        self.account_id = account_id
        self.session = requests.Session()
        r = self.session.post(
            f"{PB_URL}/api/collections/_superusers/auth-with-password",
            json={"identity": EMAIL, "password": PASSWORD},
            timeout=15,
        )
        r.raise_for_status()
        self.session.headers["Authorization"] = r.json()["token"]

    def log(self, level, message):
        timestamp = datetime.now(timezone.utc).isoformat()
        print(f"[{level}] {message}", flush=True)
        try:
            self.session.post(
                f"{PB_URL}/api/collections/scraping_run_logs/records",
                json={
                    "run_id": self.run_id,
                    "level": level,
                    "message": message,
                    "timestamp": timestamp,
                },
                timeout=5,
            )
        except Exception as e:
            print(f"Error logging to PB: {e}", file=sys.stderr)

    def update_run(self, **kwargs):
        try:
            self.session.patch(
                f"{PB_URL}/api/collections/scraping_runs/records/{self.run_id}",
                json=kwargs,
                timeout=10,
            )
        except Exception as e:
            print(f"Error updating run {self.run_id}: {e}", file=sys.stderr)

    def update_account(self, **kwargs):
        if not self.account_id:
            return
        try:
            self.session.patch(
                f"{PB_URL}/api/collections/facebook_accounts/records/{self.account_id}",
                json=kwargs,
                timeout=10,
            )
        except Exception as e:
            print(f"Error updating account {self.account_id}: {e}", file=sys.stderr)


def map_same_site(val):
    if not val:
        return "no_restriction"
    v = str(val).strip().lower()
    if v in ("none", "no_restriction"):
        return "no_restriction"
    if v == "lax":
        return "lax"
    if v == "strict":
        return "strict"
    return "no_restriction"


def build_cookies_json(raw_cookies, redact=True):
    """Convert Selenium cookies to browser-extension-compatible JSON metadata."""
    result = []
    for c in raw_cookies:
        domain = str(c.get("domain", ".facebook.com"))
        has_expiry = "expiry" in c and c["expiry"] is not None
        item = {
            "domain": domain,
        }
        if has_expiry:
            item["expirationDate"] = float(c["expiry"])
        item["hostOnly"] = not domain.startswith(".")
        item["httpOnly"] = bool(c.get("httpOnly", False))
        item["name"] = str(c.get("name", ""))
        item["path"] = str(c.get("path", "/"))
        item["sameSite"] = map_same_site(c.get("sameSite"))
        item["secure"] = bool(c.get("secure", True))
        item["session"] = not has_expiry
        item["storeId"] = None
        item["value"] = "<redacted>" if redact else str(c.get("value", ""))
        result.append(item)
    return result


def is_facebook_authenticated(driver):
    """Check if c_user and xs cookies exist and user is not on login/checkpoint."""
    try:
        cookies = driver.get_cookies()
        names = {c.get("name") for c in cookies if c.get("value")}
        if "c_user" not in names or "xs" not in names:
            return False, cookies
        cur_url = (driver.current_url or "").lower()
        if "/login" in cur_url or "/checkpoint" in cur_url or "two_step_verification" in cur_url:
            return False, cookies
        return True, cookies
    except Exception:
        return False, []


def verify_authenticated_access(driver):
    """Verify actual authenticated Facebook access beyond cookie presence."""
    driver.get("https://www.facebook.com/")
    time.sleep(3)
    cur_url = (driver.current_url or "").lower()
    if "/login" in cur_url or "/checkpoint" in cur_url or "two_step_verification" in cur_url:
        return False, []
    has_login_form = driver.execute_script(
        "return Boolean(document.querySelector('input[name=\"email\"]') && document.querySelector('input[name=\"pass\"]'));"
    )
    if has_login_form:
        return False, []
    return is_facebook_authenticated(driver)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--account-id", required=True)
    parser.add_argument("--account-label", required=True)
    parser.add_argument("--profile-dir", required=True)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--headless", action="store_true")
    args = parser.parse_args()

    mgr = SessionRunManager(args.run_id, args.account_id)
    start_time = datetime.now(timezone.utc)

    mgr.update_run(
        status="running",
        start_time=start_time.isoformat(),
        pid=os.getpid(),
        auth_status="pending",
    )
    mgr.log("INFO", f"Starting Facebook Cookie & Session Manager for account '{args.account_label}'")
    mgr.log("INFO", f"Isolated browser profile: {args.profile_dir}")

    os.makedirs(args.profile_dir, exist_ok=True)
    options = webdriver.ChromeOptions()
    options.add_argument(f"--user-data-dir={args.profile_dir}")
    options.add_argument("--disable-gpu")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--window-size=1280,900")
    options.add_argument("--lang=en-US")
    if args.headless:
        options.add_argument("--headless=new")

    driver = None
    try:
        mgr.log("INFO", "Launching isolated Chrome browser...")
        driver = webdriver.Chrome(options=options)
        driver.get("https://www.facebook.com/")
        time.sleep(2.5)

        authenticated, cookies = is_facebook_authenticated(driver)
        if not authenticated:
            mgr.log("INFO", f"Waiting up to {args.timeout}s for manual Facebook login, 2FA, or CAPTCHA completion...")
            deadline = time.time() + args.timeout
            last_notice = 0
            while time.time() < deadline:
                time.sleep(2)
                authenticated, cookies = is_facebook_authenticated(driver)
                if authenticated:
                    break
                elapsed = int(time.time() - (deadline - args.timeout))
                if elapsed - last_notice >= 15:
                    last_notice = elapsed
                    remaining = max(0, int(deadline - time.time()))
                    mgr.log("INFO", f"Waiting for Facebook authentication... ({remaining}s remaining)")

        if not authenticated:
            raise TimeoutError(f"Facebook login was not completed within {args.timeout} seconds.")

        mgr.log("INFO", "Verifying actual authenticated Facebook access...")
        verified, cookies = verify_authenticated_access(driver)
        if not verified:
            raise RuntimeError("Facebook session could not be verified (redirected to login/checkpoint).")

        mgr.log("INFO", "Facebook authentication verified! Inspecting cookie metadata...")
        redacted_cookies = build_cookies_json(cookies, redact=True)
        # Save live cookies locally inside the isolated profile directory (gitignored, never exposed via API/UI)
        local_cookie_file = os.path.join(args.profile_dir, "facebook-cookies.json")
        with open(local_cookie_file, "w", encoding="utf-8") as f:
            import json
            json.dump(build_cookies_json(cookies, redact=False), f, indent=2)
        cookie_count = len(redacted_cookies)
        validated_at = datetime.now(timezone.utc).isoformat()

        mgr.update_account(
            auth_status="authenticated",
            cookie_count=cookie_count,
            cookie_metadata=redacted_cookies,
            last_validated_at=validated_at,
            last_error="",
        )

        end_time = datetime.now(timezone.utc)
        dur_secs = int((end_time - start_time).total_seconds())
        duration_str = f"{dur_secs // 3600}:{(dur_secs % 3600) // 60:02d}:{dur_secs % 60:02d}"

        mgr.update_run(
            status="completed",
            auth_status="authenticated",
            cookie_count=cookie_count,
            output_data=redacted_cookies,
            end_time=end_time.isoformat(),
            duration=duration_str,
        )
        mgr.log("INFO", f"Session saved! Extracted {cookie_count} redacted cookie metadata entries in {duration_str}.")

    except Exception as e:
        end_time = datetime.now(timezone.utc)
        dur_secs = int((end_time - start_time).total_seconds())
        duration_str = f"{dur_secs // 3600}:{(dur_secs % 3600) // 60:02d}:{dur_secs % 60:02d}"
        err_msg = str(e)
        mgr.log("ERROR", f"Session Manager failed: {err_msg}")
        mgr.update_account(
            auth_status="failed",
            last_error=err_msg[:500],
        )
        mgr.update_run(
            status="failed",
            auth_status="failed",
            end_time=end_time.isoformat(),
            duration=duration_str,
        )
        sys.exit(1)
    finally:
        if driver is not None:
            mgr.log("INFO", "Closing Chrome browser safely...")
            try:
                driver.quit()
            except Exception:
                pass


if __name__ == "__main__":
    main()

