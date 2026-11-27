import os

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
PB_URL = os.environ.get("POCKETBASE_URL", "http://127.0.0.1:8092")
PB_EMAIL = os.environ.get("PB_EMAIL", "")
PB_PASSWORD = os.environ.get("PB_PASSWORD", "")
DEFAULT_CSV = os.environ.get("CRON_CSV_PATH", os.path.join(ROOT_DIR, "data", "facebook_groups.csv"))
DEFAULT_PROFILE = os.environ.get("CRON_PROFILE_DIR", os.path.join(ROOT_DIR, "profiles", "cron_facebook"))

