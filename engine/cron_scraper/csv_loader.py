import csv
import re


def load_csv_groups(csv_path, limit=0):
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
            groups.append({
                "group_id": gid,
                "group_name": (row.get("name") or gid).strip(),
                "group_url": norm,
            })
            if limit > 0 and len(groups) >= limit:
                break
    return groups

