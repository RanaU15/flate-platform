import fs from "fs";
import path from "path";
import os from "os";
import { execFile } from "child_process";
import { promisify } from "util";

const execFileAsync = promisify(execFile);
const DB_PATH = process.env.CRON_STATE_DB || "/opt/flate-platform/data/cron_state.db";
const CSV_PATH = process.env.CRON_CSV_PATH || "/opt/flate-platform/data/facebook_groups.csv";
const PROFILE_DIR = process.env.CRON_PROFILE_DIR || "/opt/flate-platform/profiles/cron_facebook";
const PB_URL = (process.env.POCKETBASE_URL || "https://findmyflat.formics.online").replace(/\/$/, "");

const CITY_KEYWORDS = [
  ["bangalore", "Bangalore"], ["bengaluru", "Bangalore"], ["blr", "Bangalore"],
  ["mumbai", "Mumbai"], ["bombay", "Mumbai"], ["navi mumbai", "Mumbai"], ["thane", "Mumbai"],
  ["hyderabad", "Hyderabad"], ["hyd", "Hyderabad"],
  ["pune", "Pune"],
  ["delhi", "Delhi NCR"], ["ncr", "Delhi NCR"], ["gurgaon", "Delhi NCR"], ["gurugram", "Delhi NCR"], ["noida", "Delhi NCR"],
  ["chennai", "Chennai"], ["kolkata", "Kolkata"], ["ahmedabad", "Ahmedabad"],
  ["jaipur", "Jaipur"], ["chandigarh", "Chandigarh"], ["kochi", "Kochi"], ["goa", "Goa"],
];

function inferCity(name = "", url = "", body = "") {
  const hay = `${name} ${url}`.toLowerCase();
  for (const [kw, city] of CITY_KEYWORDS) {
    if (hay.includes(kw)) return city;
  }
  const b = (body || "").slice(0, 400).toLowerCase();
  for (const [kw, city] of CITY_KEYWORDS) {
    if (b.includes(kw)) return city;
  }
  return "Unknown";
}

function readLocalCsv() {
  if (!fs.existsSync(CSV_PATH)) return { error: `CSV not found: ${CSV_PATH}`, groups: [], validCount: 0, invalidCount: 0, duplicateCount: 0 };
  const lines = fs.readFileSync(CSV_PATH, "utf-8").replace(/^\uFEFF/, "").split(/\r?\n/).filter((l) => l.trim());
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
    const gname = (cols[1] || gid).trim();
    const explicitCity = (cols[2] || "").trim();
    groups.push({ group_id: gid, group_name: gname, group_url: norm, city: explicitCity || inferCity(gname, norm) });
  }
  return { filename: path.basename(CSV_PATH), totalLines: lines.length, validCount: groups.length, invalidCount, duplicateCount, loadedAt: new Date().toISOString(), groups };
}

async function queryDb(sql) {
  if (!fs.existsSync(DB_PATH)) return [];
  try {
    const { stdout } = await execFileAsync("sqlite3", ["-json", DB_PATH, sql], { maxBuffer: 10 * 1024 * 1024 });
    return stdout.trim() ? JSON.parse(stdout) : [];
  } catch {
    return [];
  }
}

async function execDb(sql) {
  if (!fs.existsSync(DB_PATH)) return;
  await execFileAsync("sqlite3", [DB_PATH, sql], { maxBuffer: 2 * 1024 * 1024 });
}

function sqlEsc(val) {
  return String(val ?? "").replace(/'/g, "''");
}

function redactSecrets(text = "") {
  return String(text)
    .replace(/(Bearer\s+)[A-Za-z0-9\-._~+/]+=*/gi, "$1[REDACTED]")
    .replace(/(password|token|secret|cookie|authorization)[=:]\s*\S+/gi, "$1=[REDACTED]");
}

async function getSystemdStatus() {
  try {
    const { stdout: active } = await execFileAsync("systemctl", ["is-active", "flate-cron-worker.service"]);
    const { stdout: enabled } = await execFileAsync("systemctl", ["is-enabled", "flate-cron-worker.service"]).catch(() => ({ stdout: "unknown" }));
    return { active: active.trim(), enabled: enabled.trim() };
  } catch (e) {
    return { active: (e.stdout || "inactive").trim(), enabled: "unknown" };
  }
}

function requireAdminKey(req, res, next) {
  const expected = process.env.ADMIN_API_KEY;
  if (!expected) return res.status(503).json({ error: "Server misconfigured: ADMIN_API_KEY not set" });
  if (req.headers["x-api-key"] === expected) return next();
  return res.status(401).json({ error: "Unauthorized: invalid or missing x-api-key" });
}

export function registerCronRoutes(app) {
  app.get("/api/cron/status", async (req, res) => {
    try {
      const [sys, hbRows, batchRows, pendRows] = await Promise.all([
        getSystemdStatus(),
        queryDb("SELECT * FROM worker_heartbeat WHERE id=1"),
        queryDb("SELECT * FROM batches ORDER BY id DESC LIMIT 2"),
        queryDb("SELECT COUNT(*) as c FROM pending_posts WHERE status='pending'"),
      ]);
      const hb = hbRows[0] || null;
      const latest = batchRows[0] || null;
      const csv = readLocalCsv();
      let status = sys.active === "active" ? (hb?.status || latest?.status || "RUNNING") : "STOPPED";
      if (hb?.auth_status === "manual_required") status = "AUTH_REQUIRED";
      res.json({
        status,
        systemd: sys,
        heartbeat: hb,
        latestBatch: latest,
        previousBatch: batchRows[1] || null,
        totalConfiguredGroups: csv.validCount,
        pendingCount: pendRows[0]?.c || 0,
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/dashboard", async (req, res) => {
    try {
      const [sys, hbRows, batchRows, seenTotal, seenToday, pendCount, failCount, avgGroup, avgBatch, gState] = await Promise.all([
        getSystemdStatus(),
        queryDb("SELECT * FROM worker_heartbeat WHERE id=1"),
        queryDb("SELECT * FROM batches ORDER BY id DESC LIMIT 10"),
        queryDb("SELECT COUNT(*) as c FROM seen_posts"),
        queryDb("SELECT COUNT(*) as c FROM seen_posts WHERE date(created_at) = date('now')"),
        queryDb("SELECT COUNT(*) as c FROM pending_posts WHERE status='pending'"),
        queryDb("SELECT COUNT(*) as c FROM group_attempts WHERE status IN ('failed','error')"),
        queryDb("SELECT ROUND(AVG(duration_sec), 1) as avg_sec FROM group_attempts WHERE duration_sec > 0"),
        queryDb("SELECT COUNT(*) as c FROM batches WHERE status='COMPLETED'"),
        queryDb("SELECT COUNT(*) as total, SUM(CASE WHEN last_status='completed' THEN 1 ELSE 0 END) as ok FROM group_state"),
      ]);
      const csv = readLocalCsv();
      const latest = batchRows[0] || {};
      const totalSaved = seenTotal[0]?.c || 0;
      const pending = pendCount[0]?.c || 0;
      const totalGroups = csv.validCount || 111;
      const completedGroups = Math.min(latest.completed_groups || 0, totalGroups);
      res.json({
        status: sys.active === "active" ? (hbRows[0]?.status || latest.status || "RUNNING") : "STOPPED",
        systemd: sys,
        heartbeat: hbRows[0] || null,
        kpis: {
          totalSaved,
          savedToday: seenToday[0]?.c || 0,
          savedCurrentBatch: latest.new_posts || 0,
          dupCurrentBatch: latest.dup_posts || 0,
          pendingPosts: pending,
          totalConfiguredGroups: totalGroups,
          completedGroups,
          remainingGroups: Math.max(0, totalGroups - completedGroups),
          failedGroups: failCount[0]?.c || 0,
          completedBatches: avgBatch[0]?.c || 0,
          avgGroupDurationSec: avgGroup[0]?.avg_sec || 0,
          successRate: totalSaved + pending > 0 ? Math.round((totalSaved / (totalSaved + pending)) * 100) : 100,
          initializedGroups: gState[0]?.total || 0,
        },
        latestBatch: latest,
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/posts", async (req, res) => {
    try {
      const page = Math.max(1, parseInt(req.query.page) || 1);
      const limit = Math.min(100, Math.max(1, parseInt(req.query.limit) || 25));
      const offset = (page - 1) * limit;
      const sort = req.query.sort === "oldest" ? "ASC" : "DESC";
      const search = (req.query.search || "").trim().toLowerCase();
      const groupFilter = (req.query.group || "").trim();
      const where = [];
      if (groupFilter) where.push(`s.group_id = '${sqlEsc(groupFilter)}'`);
      if (search) where.push(`(lower(s.group_id) LIKE '%${sqlEsc(search)}%' OR lower(s.pb_record_id) LIKE '%${sqlEsc(search)}%' OR lower(COALESCE(p.payload,'')) LIKE '%${sqlEsc(search)}%')`);
      const whereSql = where.length ? `WHERE ${where.join(" AND ")}` : "";
      const [rows, cntRows] = await Promise.all([
        queryDb(`SELECT s.dedupe_key, s.group_id, s.pb_record_id, s.created_at, p.payload FROM seen_posts s LEFT JOIN pending_posts p ON s.dedupe_key = p.dedupe_key ${whereSql} ORDER BY s.created_at ${sort} LIMIT ${limit} OFFSET ${offset}`),
        queryDb(`SELECT COUNT(*) as c FROM seen_posts s LEFT JOIN pending_posts p ON s.dedupe_key = p.dedupe_key ${whereSql}`),
      ]);
      const csv = readLocalCsv();
      const gMap = Object.fromEntries(csv.groups.map((g) => [g.group_id, g]));
      const items = rows.map((r, idx) => {
        let parsed = {};
        try { if (r.payload) parsed = JSON.parse(r.payload); } catch {}
        const gInfo = gMap[r.group_id] || {};
        return {
          serial: offset + idx + 1,
          dedupe_key: r.dedupe_key,
          pb_record_id: r.pb_record_id,
          group_id: r.group_id,
          group_name: parsed.group_name || gInfo.group_name || r.group_id,
          group_url: parsed.group_url || gInfo.group_url || `https://www.facebook.com/groups/${r.group_id}/`,
          city: gInfo.city || inferCity(parsed.group_name, parsed.group_url, parsed.body),
          author: parsed.author || "Facebook User",
          body: parsed.body || "(Saved before local payload cache)",
          permalink: parsed.permalink || "",
          facebook_post_id: parsed.facebook_post_id || "",
          created_at: r.created_at,
          status: "saved",
        };
      });
      res.json({ page, limit, total: cntRows[0]?.c || 0, items });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/cities", async (req, res) => {
    try {
      const csv = readLocalCsv();
      const [seenByGroup, pendByGroup] = await Promise.all([
        queryDb("SELECT group_id, COUNT(*) as saved, SUM(CASE WHEN date(created_at)=date('now') THEN 1 ELSE 0 END) as today FROM seen_posts GROUP BY group_id"),
        queryDb("SELECT group_id, COUNT(*) as pending FROM pending_posts WHERE status='pending' GROUP BY group_id"),
      ]);
      const sMap = Object.fromEntries(seenByGroup.map((r) => [r.group_id, r]));
      const pMap = Object.fromEntries(pendByGroup.map((r) => [r.group_id, r.pending]));
      const cities = {};
      for (const g of csv.groups) {
        const c = g.city || "Unknown";
        if (!cities[c]) cities[c] = { city: c, groups: 0, saved: 0, savedToday: 0, pending: 0 };
        cities[c].groups += 1;
        cities[c].saved += sMap[g.group_id]?.saved || 0;
        cities[c].savedToday += sMap[g.group_id]?.today || 0;
        cities[c].pending += pMap[g.group_id] || 0;
      }
      const items = Object.values(cities).sort((a, b) => b.saved - a.saved);
      res.json({ totalCities: items.length, items });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/groups", async (req, res) => {
    try {
      const csv = readLocalCsv();
      const [states, seenByGroup, pendByGroup] = await Promise.all([
        queryDb("SELECT * FROM group_state"),
        queryDb("SELECT group_id, COUNT(*) as total_saved FROM seen_posts GROUP BY group_id"),
        queryDb("SELECT group_id, COUNT(*) as pending FROM pending_posts WHERE status='pending' GROUP BY group_id"),
      ]);
      const stMap = Object.fromEntries(states.map((s) => [s.group_id, s]));
      const svMap = Object.fromEntries(seenByGroup.map((s) => [s.group_id, s.total_saved]));
      const pMap = Object.fromEntries(pendByGroup.map((p) => [p.group_id, p.pending]));
      const items = csv.groups.map((g) => {
        const st = stMap[g.group_id] || {};
        return {
          ...g,
          initialized: !!st.initialized,
          last_status: st.last_status || "pending",
          last_new: st.last_new || 0,
          last_dup: st.last_dup || 0,
          total_saved: svMap[g.group_id] || 0,
          pending: pMap[g.group_id] || 0,
          updated_at: st.updated_at || null,
        };
      });
      res.json({ ...csv, groups: items });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/groups/:id", async (req, res) => {
    try {
      const gid = sqlEsc(req.params.id);
      const [attempts, recentPosts] = await Promise.all([
        queryDb(`SELECT * FROM group_attempts WHERE group_id='${gid}' ORDER BY id DESC LIMIT 20`),
        queryDb(`SELECT dedupe_key, pb_record_id, created_at FROM seen_posts WHERE group_id='${gid}' ORDER BY created_at DESC LIMIT 20`),
      ]);
      res.json({ group_id: req.params.id, attempts, recentPosts });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/batches", async (req, res) => {
    try {
      const items = await queryDb("SELECT id, status, total_groups, completed_groups, new_posts, dup_posts, started_at, completed_at, next_run_at FROM batches ORDER BY id DESC LIMIT 50");
      res.json({ items });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/batches/:id", async (req, res) => {
    try {
      const id = parseInt(req.params.id) || 0;
      const [batch, attempts] = await Promise.all([
        queryDb(`SELECT * FROM batches WHERE id=${id}`),
        queryDb(`SELECT * FROM group_attempts WHERE batch_id=${id} ORDER BY id ASC`),
      ]);
      res.json({ batch: batch[0] || null, attempts });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/failures", async (req, res) => {
    try {
      const items = await queryDb("SELECT * FROM group_attempts WHERE status IN ('failed','error','partial') ORDER BY id DESC LIMIT 100");
      res.json({ items: items.map((i) => ({ ...i, error_message: redactSecrets(i.error_message || "") })) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/pending", async (req, res) => {
    try {
      const status = (req.query.status || "pending").trim();
      const rows = await queryDb(`SELECT dedupe_key, group_id, status, attempts, last_error, pb_record_id, created_at, updated_at, substr(payload,1,400) as preview FROM pending_posts WHERE status='${sqlEsc(status)}' ORDER BY updated_at DESC LIMIT 200`);
      res.json({ items: rows.map((r) => ({ ...r, last_error: redactSecrets(r.last_error || "") })) });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/logs", async (req, res) => {
    try {
      const lines = Math.min(300, Math.max(20, parseInt(req.query.lines) || 120));
      const { stdout } = await execFileAsync("journalctl", ["-u", "flate-cron-worker.service", "-n", String(lines), "--no-pager", "-o", "short-iso"]);
      const entries = stdout.split(/\r?\n/).filter(Boolean).map((line) => {
        const clean = redactSecrets(line);
        let level = "INFO";
        if (clean.includes("[SAVED]") || clean.includes("AUTH_SESSION_VALID") || clean.includes("AUTH_RELOGIN_SUCCESS")) level = "SUCCESS";
        else if (clean.includes("[PB ERR]") || clean.includes("[GROUP ERR]") || clean.includes("FAILED") || clean.includes("Error")) level = "ERROR";
        else if (clean.includes("WARN") || clean.includes("TIMEOUT") || clean.includes("Stopping")) level = "WARNING";
        return { line: clean, level };
      });
      res.json({ entries });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/auth/status", async (req, res) => {
    try {
      const [hbRows, events] = await Promise.all([
        queryDb("SELECT auth_status, updated_at FROM worker_heartbeat WHERE id=1"),
        queryDb("SELECT * FROM auth_events ORDER BY id DESC LIMIT 20"),
      ]);
      res.json({
        auth_status: hbRows[0]?.auth_status || "unknown",
        last_checked: hbRows[0]?.updated_at || null,
        profile_exists: fs.existsSync(PROFILE_DIR),
        events,
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/pocketbase/status", async (req, res) => {
    try {
      const [hbRows, pendRows, savedRows] = await Promise.all([
        queryDb("SELECT last_pb_id, last_pb_at, last_error FROM worker_heartbeat WHERE id=1"),
        queryDb("SELECT COUNT(*) as c FROM pending_posts WHERE status='pending'"),
        queryDb("SELECT COUNT(*) as c FROM seen_posts"),
      ]);
      let healthOk = false;
      try {
        const r = await fetch(`${PB_URL}/api/health`);
        healthOk = r.ok;
      } catch {}
      res.json({
        url: PB_URL,
        collection: "posts",
        healthOk,
        lastSavedId: hbRows[0]?.last_pb_id || null,
        lastSavedAt: hbRows[0]?.last_pb_at || null,
        lastError: redactSecrets(hbRows[0]?.last_error || ""),
        pendingCount: pendRows[0]?.c || 0,
        totalSaved: savedRows[0]?.c || 0,
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/server-health", async (req, res) => {
    try {
      const [sys, hbRows, memOut, dfOut, psOut] = await Promise.all([
        getSystemdStatus(),
        queryDb("SELECT pid, updated_at FROM worker_heartbeat WHERE id=1"),
        execFileAsync("free", ["-m"]).then((r) => r.stdout).catch(() => ""),
        execFileAsync("df", ["-h", "/"]).then((r) => r.stdout).catch(() => ""),
        execFileAsync("pgrep", ["-c", "chrom"]).then((r) => r.stdout.trim()).catch(() => "0"),
      ]);
      const memLines = memOut.split(/\r?\n/);
      const ramCols = (memLines[1] || "").trim().split(/\s+/);
      const swapCols = (memLines[2] || "").trim().split(/\s+/);
      const dfCols = (dfOut.split(/\r?\n/)[1] || "").trim().split(/\s+/);
      res.json({
        systemd: sys,
        uptimeSec: Math.floor(os.uptime()),
        loadAvg: os.loadavg(),
        ram: { totalMb: Number(ramCols[1] || 0), usedMb: Number(ramCols[2] || 0), availableMb: Number(ramCols[6] || 0) },
        swap: { totalMb: Number(swapCols[1] || 0), usedMb: Number(swapCols[2] || 0) },
        disk: { size: dfCols[1] || "-", used: dfCols[2] || "-", avail: dfCols[3] || "-", usePct: dfCols[4] || "-" },
        chromiumProcesses: Number(psOut || 0),
        workerPid: hbRows[0]?.pid || null,
        lastHeartbeat: hbRows[0]?.updated_at || null,
      });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.get("/api/cron/export", async (req, res) => {
    try {
      const format = (req.query.format || "json").toLowerCase();
      const rows = await queryDb("SELECT s.pb_record_id, s.group_id, s.dedupe_key, s.created_at, p.payload FROM seen_posts s LEFT JOIN pending_posts p ON s.dedupe_key = p.dedupe_key ORDER BY s.created_at DESC LIMIT 5000");
      const items = rows.map((r) => {
        let parsed = {};
        try { if (r.payload) parsed = JSON.parse(r.payload); } catch {}
        return { pb_record_id: r.pb_record_id, group_id: r.group_id, group_name: parsed.group_name || "", author: parsed.author || "", body: parsed.body || "", permalink: parsed.permalink || "", created_at: r.created_at };
      });
      if (format === "csv") {
        const header = "pb_record_id,group_id,group_name,author,body,permalink,created_at\n";
        const esc = (v) => `"${String(v ?? "").replace(/"/g, '""').replace(/\r?\n/g, " ")}"`;
        const body = items.map((i) => [i.pb_record_id, i.group_id, i.group_name, i.author, i.body, i.permalink, i.created_at].map(esc).join(",")).join("\n");
        res.setHeader("Content-Type", "text/csv");
        res.setHeader("Content-Disposition", "attachment; filename=actor3_posts.csv");
        return res.send(header + body);
      }
      res.setHeader("Content-Type", "application/json");
      res.setHeader("Content-Disposition", "attachment; filename=actor3_posts.json");
      res.json(items);
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/start", requireAdminKey, async (req, res) => {
    try {
      await execFileAsync("systemctl", ["start", "flate-cron-worker.service"]);
      res.json({ message: "flate-cron-worker.service started" });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/stop", requireAdminKey, async (req, res) => {
    try {
      await execFileAsync("systemctl", ["stop", "flate-cron-worker.service"]);
      res.json({ message: "flate-cron-worker.service stopped" });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/resume", requireAdminKey, async (req, res) => {
    try {
      await execDb("UPDATE batches SET status='RUNNING', completed_at=NULL, next_run_at=NULL WHERE id=(SELECT id FROM batches ORDER BY id DESC LIMIT 1);");
      await execFileAsync("systemctl", ["start", "flate-cron-worker.service"]);
      res.json({ message: "Resumed latest batch and started flate-cron-worker.service" });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/pause", requireAdminKey, async (req, res) => {
    try {
      await execFileAsync("systemctl", ["stop", "flate-cron-worker.service"]);
      res.json({ message: "Worker paused (service stopped, checkpoint preserved)" });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/retry-failed", requireAdminKey, async (req, res) => {
    try {
      const gid = (req.body?.group_id || "").trim();
      if (gid) {
        await execDb(`UPDATE group_attempts SET status='retry_queued' WHERE group_id='${sqlEsc(gid)}' AND status IN ('failed','error');`);
      } else {
        await execDb("UPDATE group_attempts SET status='retry_queued' WHERE status IN ('failed','error');");
      }
      res.json({ message: gid ? `Queued retry for ${gid}` : "Queued retry for all failed groups" });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post("/api/cron/retry-pending", requireAdminKey, async (req, res) => {
    try {
      const rows = await queryDb("SELECT COUNT(*) as c FROM pending_posts WHERE status='pending'");
      res.json({ message: `Pending posts ready for recovery: ${rows[0]?.c || 0}`, pending: rows[0]?.c || 0 });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
}
