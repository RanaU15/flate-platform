import { spawn } from "child_process";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PYTHON_EXE = process.env.PYTHON_EXE || "D:\\fb group scrpe\\venv\\Scripts\\python.exe";
const CRON_SCRIPT = path.resolve(__dirname, "../../engine/cron_scraper/cron_fb_scraper.py");
const PROFILE_DIR = path.resolve(__dirname, "../../profiles/cron_facebook");
const EXPORTS_DIR = path.resolve(__dirname, "../../exports/cron");

function loadServerEnv() {
  const envPath = path.resolve(__dirname, "../.env");
  if (!fs.existsSync(envPath)) return {};
  const out = {};
  for (const line of fs.readFileSync(envPath, "utf-8").split(/\r?\n/)) {
    const idx = line.indexOf("=");
    if (idx > 0 && !line.trim().startsWith("#")) {
      out[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
    }
  }
  return out;
}

export function cronPostsToCsv(posts) {
  const esc = (v) => {
    let s = v === null || v === undefined ? "" : String(v);
    if (/^[=+\-@\t\r]/.test(s)) s = "'" + s;
    return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const headers = ["facebook_post_id", "actor_type", "collection_mode", "batch_number", "group_id", "group_name", "author", "content", "posted_at", "scraped_at", "permalink"];
  const rows = [headers.join(",")];
  for (const p of posts) {
    rows.push([p.facebook_post_id || p.dedupe_key, p.actor_type, p.collection_mode, p.batch_number, p.group_id, p.group_name, p.author, p.content, p.posted_at || "", p.scraped_at || "", p.permalink || ""].map(esc).join(","));
  }
  return "\uFEFF" + rows.join("\r\n");
}

export function createCronScheduler({ pb, ensureAuth, PB_URL, PB_EMAIL, PB_PASSWORD }) {
  let timer = null;
  let activeChild = null;
  let isRunning = false;
  let stopRequested = false;

  async function getOrCreateConfig() {
    await ensureAuth();
    const list = await pb.collection("cron_config").getFullList();
    if (list.length > 0) return list[0];
    return await pb.collection("cron_config").create({
      enabled: false, status: "IDLE", initial_posts_per_group: 10,
      delay_minutes: 30, workers: 1, retry_limit: 2, current_batch_number: 0,
      authentication_status: "unknown", stop_requested: false,
      auto_export_csv: false, auto_export_json: false,
    });
  }

  async function runBatch(resumeBatch = null) {
    if (isRunning) return;
    isRunning = true;
    stopRequested = false;
    if (timer) { clearTimeout(timer); timer = null; }

    const cfg = await getOrCreateConfig();
    const batchNum = resumeBatch ? resumeBatch.batch_number : (cfg.current_batch_number || 0) + 1;
    const startedAt = resumeBatch && resumeBatch.started_at ? new Date(resumeBatch.started_at) : new Date();
    const batch = resumeBatch
      ? await pb.collection("cron_batches").update(resumeBatch.id, { status: "RUNNING" })
      : await pb.collection("cron_batches").create({
          batch_number: batchNum, status: "RUNNING", collection_mode: batchNum === 1 ? "initial" : "mixed",
          total_groups: 111, completed_groups: 0, successful_groups: 0, failed_groups: 0,
          new_posts: 0, cron_duplicates: 0, cross_actor_duplicates: 0, started_at: startedAt.toISOString(),
        });

    await pb.collection("cron_config").update(cfg.id, {
      status: "RUNNING", current_batch_id: batch.id, current_batch_number: batchNum,
      heartbeat_at: new Date().toISOString(),
    });

    const args = [CRON_SCRIPT, "--batch-id", batch.id, "--batch-number", String(batchNum), "--initial-limit", String(cfg.initial_posts_per_group || 10), "--profile-dir", PROFILE_DIR, "--cross-actor-dedupe"];
    activeChild = spawn(PYTHON_EXE, args, {
      cwd: path.resolve(__dirname, "../../engine/cron_scraper"),
      env: { ...process.env, ...loadServerEnv(), POCKETBASE_URL: PB_URL, PB_EMAIL, PB_PASSWORD },
    });

    activeChild.stderr.on("data", async (data) => {
      const msg = data.toString().trim();
      if (!msg) return;
      console.error(`[Cron ERR] ${msg}`);
      try {
        await pb.collection("cron_logs").create({
          batch_id: batch.id, group_id: "WORKER", log_level: "ERROR",
          event_type: "stderr", message: msg.slice(0, 500), timestamp: new Date().toISOString(),
        });
      } catch {}
    });

    activeChild.on("close", async (code) => {
      activeChild = null;
      isRunning = false;
      await ensureAuth();
      const completedAt = new Date();
      const durSec = Math.round((completedAt.getTime() - startedAt.getTime()) / 1000);
      const delayMs = (cfg.delay_minutes || 30) * 60 * 1000;
      const nextRunAt = new Date(completedAt.getTime() + delayMs);
      const finalStatus = stopRequested ? "STOPPED" : code === 2 ? "PAUSED" : code !== 0 ? "FAILED" : "COMPLETED";

      await pb.collection("cron_batches").update(batch.id, {
        status: finalStatus, completed_at: completedAt.toISOString(),
        duration_seconds: durSec, next_run_at: finalStatus === "COMPLETED" ? nextRunAt.toISOString() : "",
      });

      if (finalStatus === "COMPLETED" && (cfg.auto_export_csv || cfg.auto_export_json)) {
        try {
          const posts = await pb.collection("cron_posts").getFullList({ filter: `batch_id = "${batch.id}"` });
          const dir = path.join(EXPORTS_DIR, completedAt.toISOString().slice(0, 10));
          fs.mkdirSync(dir, { recursive: true });
          const prefix = `cron_batch_${String(batchNum).padStart(3, "0")}_${batch.collection_mode}`;
          if (cfg.auto_export_csv) fs.writeFileSync(path.join(dir, `${prefix}.csv`), cronPostsToCsv(posts), "utf-8");
          if (cfg.auto_export_json) fs.writeFileSync(path.join(dir, `${prefix}.json`), JSON.stringify(posts, null, 2), "utf-8");
        } catch {}
      }

      if (stopRequested) {
        await pb.collection("cron_config").update(cfg.id, { enabled: false, status: "STOPPED", next_run_at: "", stop_requested: true });
      } else if (code === 2) {
        await pb.collection("cron_config").update(cfg.id, { status: "PAUSED", authentication_status: "expired", last_error: "Facebook authentication required" });
      } else if (code !== 0) {
        await pb.collection("cron_config").update(cfg.id, { status: "FAILED", next_run_at: "", last_error: `Scraper exited with code ${code}` });
      } else {
        await pb.collection("cron_config").update(cfg.id, {
          status: "WAITING", last_completed_at: completedAt.toISOString(),
          next_run_at: nextRunAt.toISOString(), authentication_status: "authenticated",
        });
        timer = setTimeout(runBatch, delayMs);
      }
    });
  }

  async function start() {
    const cfg = await getOrCreateConfig();
    await pb.collection("cron_config").update(cfg.id, { enabled: true, stop_requested: false });
    runBatch();
  }

  async function resume() {
    if (isRunning) return;
    const cfg = await getOrCreateConfig();
    await pb.collection("cron_config").update(cfg.id, { enabled: true, stop_requested: false });
    if (cfg.next_run_at && new Date(cfg.next_run_at) > new Date()) {
      await pb.collection("cron_config").update(cfg.id, { status: "WAITING" });
      const rem = new Date(cfg.next_run_at).getTime() - Date.now();
      timer = setTimeout(() => runBatch(), Math.max(1000, rem));
      return;
    }
    if (cfg.current_batch_id) {
      try {
        const b = await pb.collection("cron_batches").getOne(cfg.current_batch_id);
        if (b.status === "STOPPED" || b.status === "RUNNING") {
          return runBatch(b);
        }
      } catch {}
    }
    return runBatch();
  }

  async function stop() {
    stopRequested = true;
    if (timer) { clearTimeout(timer); timer = null; }
    if (activeChild) { try { spawn("taskkill", ["/pid", String(activeChild.pid), "/f", "/t"]); } catch {} }
    const cfg = await getOrCreateConfig();
    await pb.collection("cron_config").update(cfg.id, { enabled: false, status: "STOPPED", stop_requested: true, next_run_at: "" });
  }

  async function authenticate() {
    return new Promise((resolve, reject) => {
      const child = spawn(PYTHON_EXE, [CRON_SCRIPT, "--batch-id", "auth", "--auth-only", "--profile-dir", PROFILE_DIR]);
      child.on("close", async (code) => {
        const cfg = await getOrCreateConfig();
        const ok = code === 0;
        await pb.collection("cron_config").update(cfg.id, { authentication_status: ok ? "authenticated" : "failed" });
        if (ok) resolve({ authenticated: true }); else reject(new Error("Authentication timed out"));
      });
    });
  }

  async function recover() {
    try {
      const cfg = await getOrCreateConfig();
      if (cfg.enabled && !cfg.stop_requested && cfg.status === "WAITING" && cfg.next_run_at) {
        const rem = Math.max(2000, new Date(cfg.next_run_at).getTime() - Date.now());
        timer = setTimeout(runBatch, rem);
      }
    } catch {}
  }

  return { getOrCreateConfig, start, resume, stop, authenticate, recover };
}

