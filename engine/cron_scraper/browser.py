import os
from selenium import webdriver


def make_cron_driver(profile_dir, headless=True):
    os.makedirs(profile_dir, exist_ok=True)
    o = webdriver.ChromeOptions()
    for a in [
        "--disable-gpu", "--no-sandbox", "--disable-dev-shm-usage",
        "--window-size=1440,1000", "--lang=en-US", f"--user-data-dir={profile_dir}"
    ]:
        o.add_argument(a)
    if headless:
        o.add_argument("--headless=new")
    o.add_experimental_option("prefs", {"profile.default_content_setting_values.notifications": 2})
    d = webdriver.Chrome(options=o)
    d.set_page_load_timeout(35)
    d.set_script_timeout(25)
    return d

