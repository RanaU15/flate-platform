import os
import time
from selenium.webdriver.common.by import By


def is_truly_authenticated(driver):
    """Verify actual authenticated page state (cookies + URL + no login form)."""
    try:
        cur = (driver.current_url or "").lower()
        if "/login" in cur or "/checkpoint" in cur or "two_step_verification" in cur:
            return False, "verification_required" if ("/checkpoint" in cur or "two_step_verification" in cur) else "login_required"
        names = {c.get("name") for c in driver.get_cookies() if c.get("value")}
        if "c_user" not in names or "xs" not in names:
            return False, "session_expired"
        has_login_form = driver.execute_script(
            "return Boolean(document.querySelector('input[name=\"email\"]') && document.querySelector('input[name=\"pass\"]'));"
        )
        if has_login_form:
            return False, "login_required"
        return True, "authenticated"
    except Exception:
        return False, "authentication_failed"


def attempt_env_login(driver):
    """Attempt normal Facebook login using server-side env vars (never logged)."""
    email = os.environ.get("FB_CRON_EMAIL", "").strip()
    password = os.environ.get("FB_CRON_PASSWORD", "").strip()
    if not email or not password:
        return False, "login_required"

    driver.get("https://www.facebook.com/login")
    time.sleep(2.5)
    try:
        email_el = driver.find_element(By.NAME, "email")
        pass_el = driver.find_element(By.NAME, "pass")
        email_el.clear()
        email_el.send_keys(email)
        pass_el.clear()
        pass_el.send_keys(password)
        driver.find_element(By.NAME, "login").click()
        time.sleep(5)
    except Exception:
        return False, "authentication_failed"

    ok, status = is_truly_authenticated(driver)
    return ok, status


def ensure_authenticated(driver):
    """Validate session; if expired, attempt normal login if env credentials exist."""
    ok, status = is_truly_authenticated(driver)
    if ok:
        return True, "authenticated"
    if status == "verification_required":
        return False, "verification_required"
    return attempt_env_login(driver)

