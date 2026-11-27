import fs from "fs";
import path from "path";
import { cronPostsToCsv } from "./scheduler.js";

function readLocalCsv() {
  const csvPath = process.env.CRON_CSV_PATH || path.resolve(process.cwd(), "../data/facebook_groups.csv");
  if (!fs.existsSync(csvPath)) return { error: `CSV not found: ${csvPath}`, groups: [] };
  const lines = fs.readFileSync(csvPath, "utf-8").replace(/^\uFEFF/, "").split(/\r?\n/).filter((l) => l.trim());
  const seen = new Set();
  const groups = [];
  let invalidCount = 0, duplicateCount = 0;
  for (let i = 1; i < lines.length; i++) {
    const m = lines[i].match(/facebook\.com\/groups\/([^/?#,\s]+)/i);
    if (!m) { invalidCount++; continue; }
    const gid = m[1];
    const norm = `https://www.facebook.com/groups/${gid}/`;
    if (seen.has(norm)) { duplicateCount++; continue; }
    seen.add(norm);
    const cols = lines[i].split(",");
    groups.push({ group_id: gid, group_name: (cols[1] || gid).trim(), group_url: norm });
  }
  return { filename: path.basename(csvPath), totalLines: lines.length, validCount: groups.length, invalidCount, duplicateCount, loadedAt: new Date().toISOString(), groups };
}

function requireAdminKey(req, res, next) {
  const expected = process.env.ADMIN_API_KEY;
  if (!expected) return next();
  if (req.headers["x-api-key"] === expected) return next();
  return res.status(401).json({ error: "Unauthorized: invalid or missing x-api-key" });
}

export function registerCronRoutes(app, { pb, ensureAuth, cronScheduler }) {
  app.get("/api/cron/config", async (req, res) => {
    try { res.json(await cronScheduler.getOrCreateConfig()); } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.patch("/api/cron/config", async (req, res) => {
    try {
      const cfg = await cronScheduler.getOrCreateConfig();
      const updated = await pb.collection("cron_config").update(cfg.id, req.body);
      res.json(updated);
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/groups", (req, res) => res.json(readLocalCsv()));
  app.post("/api/cron/groups/reload", (req, res) => res.json(readLocalCsv()));

  app.get("/api/cron/status", async (req, res) => {
    try {
      const config = await cronScheduler.getOrCreateConfig();
      const batches = await pb.collection("cron_batches").getList(1, 1, { sort: "-batch_number" });
      res.json({ config, latestBatch: batches.items[0] || null });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/authenticate", requireAdminKey, async (req, res) => {
    try { res.json(await cronScheduler.authenticate()); } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/start", requireAdminKey, async (req, res) => {
    try { await cronScheduler.start(); res.json({ message: "Cron Scraper started" }); } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/resume", requireAdminKey, async (req, res) => {
    try { await cronScheduler.resume(); res.json({ message: "Cron Scraper resumed" }); } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/stop", requireAdminKey, async (req, res) => {
    try { await cronScheduler.stop(); res.json({ message: "Cron Scraper stopped" }); } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/batches", async (req, res) => {
    try {
      await ensureAuth();
      res.json({ items: await pb.collection("cron_batches").getFullList({ sort: "-batch_number" }) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/batches/:id/logs", async (req, res) => {
    try {
      await ensureAuth();
      res.json({ items: await pb.collection("cron_logs").getFullList({ filter: `batch_id = "${req.params.id}"`, sort: "-timestamp" }) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/posts", async (req, res) => {
    try {
      await ensureAuth();
      const page = parseInt(req.query.page) || 1;
      const perPage = Math.min(100, parseInt(req.query.perPage) || 25);
      const parts = [];
      if (req.query.batchId) parts.push(`batch_id = "${req.query.batchId}"`);
      if (req.query.groupId) parts.push(`group_id = "${req.query.groupId}"`);
      if (req.query.mode) parts.push(`collection_mode = "${req.query.mode}"`);
      res.json(await pb.collection("cron_posts").getList(page, perPage, { filter: parts.join(" && "), sort: "-scraped_at" }));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/posts/export", async (req, res) => {
    try {
      await ensureAuth();
      const format = (req.query.format || "csv").toLowerCase();
      const parts = [];
      if (req.query.batchId) parts.push(`batch_id = "${req.query.batchId}"`);
      const posts = await pb.collection("cron_posts").getFullList({ filter: parts.join(" && "), sort: "-scraped_at" });
      if (format === "json") {
        res.setHeader("Content-Type", "application/json");
        res.setHeader("Content-Disposition", `attachment; filename="cron_posts_${new Date().toISOString().slice(0, 10)}.json"`);
        return res.send(JSON.stringify(posts, null, 2));
      }
      res.setHeader("Content-Type", "text/csv; charset=utf-8");
      res.setHeader("Content-Disposition", `attachment; filename="cron_posts_${new Date().toISOString().slice(0, 10)}.csv"`);
      return res.send(cronPostsToCsv(posts));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
}

