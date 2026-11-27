import { cronPostsToCsv } from "../cron/scheduler.js";

function computeTimeRange(q) {
  const now = Date.now();
  const preset = q.timePreset || "all";
  if (preset === "all") return { startIso: q.startIso || "", endIso: q.endIso || "" };
  const mins = { "15m": 15, "30m": 30, "1h": 60, "3h": 180, "6h": 360, "12h": 720, "24h": 1440, "7d": 10080, "30d": 43200 };
  if (mins[preset]) return { startIso: new Date(now - mins[preset] * 60000).toISOString(), endIso: "" };
  if (preset === "today") {
    const d = new Date(); d.setHours(0, 0, 0, 0);
    return { startIso: d.toISOString(), endIso: "" };
  }
  if (preset === "yesterday") {
    const d1 = new Date(); d1.setDate(d1.getDate() - 1); d1.setHours(0, 0, 0, 0);
    const d2 = new Date(); d2.setHours(0, 0, 0, 0);
    return { startIso: d1.toISOString(), endIso: d2.toISOString() };
  }
  return { startIso: q.startIso || "", endIso: q.endIso || "" };
}

function normalizeRecord(r, sourceCol) {
  const isCron = sourceCol === "cron_posts";
  return {
    ...r,
    body: r.body || r.content || "",
    actor_type: r.actor_type || (isCron ? "facebook_cron_scraper" : "unknown_legacy"),
    actor_name: r.actor_name || (isCron ? "Facebook Cron Scraper" : "Unknown / Legacy"),
    source_collection: sourceCol,
  };
}

export function registerDatasetRoutes(app, { pb, ensureAuth }) {
  app.get("/api/datasets/stats", async (req, res) => {
    try {
      await ensureAuth();
      const [manualAll, cronAll] = await Promise.all([
        pb.collection("posts").getFullList({ fields: "id,actor_type,group_id,scraped_at,created" }).catch(() => []),
        pb.collection("cron_posts").getFullList({ fields: "id,actor_type,group_id,scraped_at,created" }).catch(() => []),
      ]);
      const now = Date.now();
      const todayStart = new Date(); todayStart.setHours(0, 0, 0, 0);
      const min30Ago = new Date(now - 30 * 60000);
      const groups = new Set();
      let todayCount = 0, min30Count = 0;

      for (const p of [...manualAll, ...cronAll]) {
        if (p.group_id) groups.add(p.group_id);
        const t = new Date(p.scraped_at || p.created);
        if (t >= todayStart) todayCount++;
        if (t >= min30Ago) min30Count++;
      }

      res.json({
        totalUniquePosts: manualAll.length + cronAll.length,
        todayPosts: todayCount,
        last30MinPosts: min30Count,
        manualPosts: manualAll.length,
        scheduledPosts: cronAll.length,
        totalUniqueGroups: groups.size,
      });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get("/api/datasets/groups", async (req, res) => {
    try {
      await ensureAuth();
      const [m, c] = await Promise.all([
        pb.collection("posts").getFullList({ fields: "group_id,group_name" }).catch(() => []),
        pb.collection("cron_posts").getFullList({ fields: "group_id,group_name" }).catch(() => []),
      ]);
      const map = new Map();
      for (const r of [...c, ...m]) {
        if (r.group_id && !map.has(r.group_id)) map.set(r.group_id, { group_id: r.group_id, group_name: r.group_name || r.group_id });
      }
      res.json({ items: Array.from(map.values()) });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  async function queryCombined(q) {
    await ensureAuth();
    const actor = q.actorType || "all";
    const { startIso, endIso } = computeTimeRange(q);
    const tf = ["scraped_at", "posted_at", "last_seen_at"].includes(q.timeField) ? q.timeField : "scraped_at";
    const search = (q.search || "").toLowerCase();

    let items = [];
    if (actor === "facebook_cron_scraper") {
      const c = await pb.collection("cron_posts").getFullList({ sort: "-scraped_at" }).catch(() => []);
      items = c.map((r) => normalizeRecord(r, "cron_posts"));
    } else if (actor === "facebook_group_scraper" || actor === "unknown_legacy") {
      const m = await pb.collection("posts").getFullList({ sort: "-scraped_at" }).catch(() => []);
      items = m.map((r) => normalizeRecord(r, "posts")).filter((r) => actor === "unknown_legacy" ? r.actor_type === "unknown_legacy" : r.actor_type === "facebook_group_scraper");
    } else {
      const [c, m] = await Promise.all([
        pb.collection("cron_posts").getFullList({ sort: "-scraped_at" }).catch(() => []),
        pb.collection("posts").getFullList({ sort: "-scraped_at" }).catch(() => []),
      ]);
      const seen = new Set();
      for (const r of c.map((x) => normalizeRecord(x, "cron_posts"))) {
        const k = r.facebook_post_id || r.dedupe_key || r.id;
        if (!seen.has(k)) { seen.add(k); items.push(r); }
      }
      for (const r of m.map((x) => normalizeRecord(x, "posts"))) {
        const k = r.facebook_post_id || r.dedupe_key || r.id;
        if (!seen.has(k)) { seen.add(k); items.push(r); }
      }
    }

    items = items.filter((p) => {
      if (q.groupId && p.group_id !== q.groupId) return false;
      if (q.hasImages === "true" && !(p.images?.length > 0 || p.image_count > 0)) return false;
      if (q.hasImages === "false" && (p.images?.length > 0 || p.image_count > 0)) return false;
      if (search && !`${p.body} ${p.author} ${p.group_name} ${p.facebook_post_id}`.toLowerCase().includes(search)) return false;
      const tv = p[tf] || p.created || "";
      if (startIso && tv < startIso) return false;
      if (endIso && tv > endIso) return false;
      return true;
    });

    const sortKey = (q.sort || "-scraped_at").replace("-", "");
    const desc = (q.sort || "-scraped_at").startsWith("-");
    items.sort((a, b) => {
      const va = a[sortKey] || a.created || "";
      const vb = b[sortKey] || b.created || "";
      return desc ? vb.localeCompare(va) : va.localeCompare(vb);
    });
    return items;
  }

  app.get("/api/datasets/filtered", async (req, res) => {
    try {
      const all = await queryCombined(req.query);
      const page = Math.max(1, parseInt(req.query.page) || 1);
      const perPage = Math.min(100, parseInt(req.query.perPage) || 25);
      const totalItems = all.length;
      const totalPages = Math.max(1, Math.ceil(totalItems / perPage));
      const items = all.slice((page - 1) * perPage, page * perPage);
      res.json({ page, perPage, totalItems, totalPages, items });
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.get("/api/datasets/export-v2", async (req, res) => {
    try {
      const all = await queryCombined(req.query);
      const format = (req.query.format || "csv").toLowerCase();
      const dateStr = new Date().toISOString().slice(0, 10);
      if (format === "json") {
        res.setHeader("Content-Type", "application/json");
        res.setHeader("Content-Disposition", `attachment; filename="dataset_${dateStr}.json"`);
        return res.send(JSON.stringify(all, null, 2));
      }
      res.setHeader("Content-Type", "text/csv; charset=utf-8");
      res.setHeader("Content-Disposition", `attachment; filename="dataset_${dateStr}.csv"`);
      return res.send(cronPostsToCsv(all));
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });
}

