from datetime import datetime, timezone
import requests


class CronStorage:
    ALLOWED_WRITE_COLLECTIONS = {
        "cron_posts", "cron_batches", "cron_group_jobs",
        "cron_group_state", "cron_config", "cron_logs"
    }

    def __init__(self, pb_url, email, password):
        self.pb_url = pb_url
        self.s = requests.Session()
        r = self.s.post(
            f"{pb_url}/api/collections/_superusers/auth-with-password",
            json={"identity": email, "password": password},
            timeout=15,
        )
        r.raise_for_status()
        self.s.headers["Authorization"] = r.json()["token"]

    def log(self, batch_id, gid, level, event_type, msg):
        print(f"[{level}] [{gid}] {msg}", flush=True)
        try:
            self.s.post(f"{self.pb_url}/api/collections/cron_logs/records", json={
                "batch_id": batch_id, "group_id": gid, "log_level": level,
                "event_type": event_type, "message": msg,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }, timeout=5)
        except Exception:
            pass

    def get_all_dedupe_keys(self, collection, gid, fields):
        keys = set()
        page = 1
        while True:
            r = self.s.get(
                f"{self.pb_url}/api/collections/{collection}/records",
                params={"filter": f'group_id="{gid}"', "page": page, "perPage": 200, "fields": fields},
                timeout=10,
            ).json()
            items = r.get("items", [])
            for item in items:
                for f in fields.split(","):
                    if item.get(f):
                        keys.add(item[f])
            if page >= r.get("totalPages", 1) or not items:
                break
            page += 1
        return keys

    def insert_cron_post(self, payload):
        return self.s.post(f"{self.pb_url}/api/collections/cron_posts/records", json=payload, timeout=10)

