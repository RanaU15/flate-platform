import express from "express";
import cors from "cors";
import { spawn } from "child_process";
import path from "path";
import { fileURLToPath } from "url";
import PocketBase from "pocketbase";
import { createCronScheduler } from "./cron/scheduler.js";
import { registerCronRoutes } from "./cron/routes.js";
import { registerDatasetRoutes } from "./datasets/routes.js";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = process.env.PORT || 4000;
const PB_URL = process.env.POCKETBASE_URL || "http://127.0.0.1:8092";
const PB_EMAIL = process.env.PB_EMAIL || "admin@test.com";
const PB_PASSWORD = process.env.PB_PASSWORD || "admin@123";

const pb = new PocketBase(PB_URL);
pb.autoCancellation(false);

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Private-Network", "true");
  next();
});
app.use(cors());
app.use(express.json());

// Track running processes by runId: { pid, child, profileDir }
const runningProcesses = new Map();
// Prevent concurrent access to the same Chrome browser profile
const activeProfileLocks = new Set();
let schemaInitialized = false;

const cronScheduler = createCronScheduler({ pb, ensureAuth, PB_URL, PB_EMAIL, PB_PASSWORD });
registerCronRoutes(app, { pb, ensureAuth, cronScheduler });
registerDatasetRoutes(app, { pb, ensureAuth });
cronScheduler.recover();

async function ensureSchema() {
  if (schemaInitialized) return;
  try {
    const collections = await pb.collections.getFullList();
    const byName = new Map(collections.map((c) => [c.name, c]));

    // 1. Ensure scraping_runs has multi-actor fields
    const runsCol = byName.get("scraping_runs");
    if (runsCol) {
      const existingFields = new Set((runsCol.fields || runsCol.schema || []).map((f) => f.name));
      const newFields = [];
      if (!existingFields.has("actor_type")) newFields.push({ name: "actor_type", type: "text" });
      if (!existingFields.has("account_id")) newFields.push({ name: "account_id", type: "text" });
      if (!existingFields.has("input_config")) newFields.push({ name: "input_config", type: "json" });
      if (!existingFields.has("output_data")) newFields.push({ name: "output_data", type: "json" });
      if (!existingFields.has("cookie_count")) newFields.push({ name: "cookie_count", type: "number" });
      if (!existingFields.has("auth_status")) newFields.push({ name: "auth_status", type: "text" });

      if (newFields.length > 0) {
        const currentFields = runsCol.fields || runsCol.schema || [];
        await pb.collections.update(runsCol.id, {
          fields: [...currentFields, ...newFields],
        });
        console.log("[Server] Updated scraping_runs schema with multi-actor fields");
      }
    }

    // 2. Ensure facebook_accounts collection exists
    if (!byName.has("facebook_accounts")) {
      await pb.collections.create({
        name: "facebook_accounts",
        type: "base",
        fields: [
          { name: "label", type: "text", required: true },
          { name: "profile_dir", type: "text", required: true },
          { name: "auth_status", type: "text" },
          { name: "cookie_count", type: "number" },
          { name: "cookie_metadata", type: "json" },
          { name: "last_validated_at", type: "text" },
          { name: "last_error", type: "text" },
        ],
      });
      console.log("[Server] Created facebook_accounts collection in PocketBase 8092");
    }

    // 3. Extend posts collection for multi-actor & batch tracking
    const postsCol = byName.get("posts");
    if (postsCol) {
      const existing = new Set((postsCol.fields || postsCol.schema || []).map((f) => f.name));
      const addFields = [];
      for (const fname of ["dedupe_key", "post_id_source", "actor_type", "actor_name", "run_id", "schedule_id", "batch_id", "first_seen_at", "last_seen_at"]) {
        if (!existing.has(fname)) addFields.push({ name: fname, type: "text" });
      }
      if (addFields.length > 0) {
        const cur = postsCol.fields || postsCol.schema || [];
        await pb.collections.update(postsCol.id, { fields: [...cur, ...addFields] });
        console.log("[Server] Extended posts schema for multi-actor tracking");
      }
    }

    // 4. Ensure facebook_groups collection exists
    if (!byName.has("facebook_groups")) {
      await pb.collections.create({
        name: "facebook_groups",
        type: "base",
        fields: [
          { name: "group_id", type: "text", required: true },
          { name: "group_name", type: "text" },
          { name: "group_url", type: "text", required: true },
          { name: "normalized_url", type: "text", required: true },
          { name: "enabled", type: "bool" },
          { name: "last_attempted_at", type: "text" },
          { name: "last_successful_at", type: "text" },
          { name: "last_status", type: "text" },
          { name: "total_posts", type: "number" },
          { name: "failure_count", type: "number" },
          { name: "last_error", type: "text" },
        ],
      });
      console.log("[Server] Created facebook_groups collection");
    }

    // 5. Ensure scraping_schedules collection exists
    if (!byName.has("scraping_schedules")) {
      await pb.collections.create({
        name: "scraping_schedules",
        type: "base",
        fields: [
          { name: "schedule_name", type: "text", required: true },
          { name: "account_reference", type: "text" },
          { name: "delay_minutes", type: "number" },
          { name: "posts_per_group", type: "number" },
          { name: "max_workers", type: "number" },
          { name: "retry_limit", type: "number" },
          { name: "enabled", type: "bool" },
          { name: "auto_repeat", type: "bool" },
          { name: "auto_export_csv", type: "bool" },
          { name: "auto_export_json", type: "bool" },
          { name: "status", type: "text" },
          { name: "current_batch", type: "number" },
          { name: "last_completed_at", type: "text" },
          { name: "next_run_at", type: "text" },
        ],
      });
      console.log("[Server] Created scraping_schedules collection");
    }

    // 6. Ensure scheduled_batches collection exists
    if (!byName.has("scheduled_batches")) {
      await pb.collections.create({
        name: "scheduled_batches",
        type: "base",
        fields: [
          { name: "schedule_id", type: "text", required: true },
          { name: "batch_number", type: "number" },
          { name: "total_groups", type: "number" },
          { name: "completed_groups", type: "number" },
          { name: "successful_groups", type: "number" },
          { name: "failed_groups", type: "number" },
          { name: "pending_groups", type: "number" },
          { name: "new_posts", type: "number" },
          { name: "duplicate_posts", type: "number" },
          { name: "started_at", type: "text" },
          { name: "completed_at", type: "text" },
          { name: "next_run_at", type: "text" },
          { name: "duration_seconds", type: "number" },
          { name: "status", type: "text" },
          { name: "stopping_reason", type: "text" },
        ],
      });
      console.log("[Server] Created scheduled_batches collection");
    }

    // 7. Ensure scheduled_group_jobs collection exists
    if (!byName.has("scheduled_group_jobs")) {
      await pb.collections.create({
        name: "scheduled_group_jobs",
        type: "base",
        fields: [
          { name: "batch_id", type: "text", required: true },
          { name: "group_reference", type: "text", required: true },
          { name: "group_url", type: "text" },
          { name: "group_name", type: "text" },
          { name: "run_id", type: "text" },
          { name: "status", type: "text" },
          { name: "attempts", type: "number" },
          { name: "posts_detected", type: "number" },
          { name: "new_posts", type: "number" },
          { name: "duplicate_posts", type: "number" },
          { name: "started_at", type: "text" },
          { name: "completed_at", type: "text" },
          { name: "duration_seconds", type: "number" },
          { name: "error_message", type: "text" },
        ],
      });
      console.log("[Server] Created scheduled_group_jobs collection");
    }

    // 8. Ensure post_observations collection exists
    if (!byName.has("post_observations")) {
      await pb.collections.create({
        name: "post_observations",
        type: "base",
        fields: [
          { name: "post_id", type: "text", required: true },
          { name: "actor_type", type: "text" },
          { name: "run_id", type: "text" },
          { name: "batch_id", type: "text" },
          { name: "group_id", type: "text" },
          { name: "observed_at", type: "text" },
          { name: "is_new_post", type: "bool" },
        ],
      });
      console.log("[Server] Created post_observations collection");
    }

    // 9. Actor 3 dedicated collections: scheduled_posts, scheduled_group_state, scheduled_logs
    if (!byName.has("scheduled_posts")) {
      await pb.collections.create({
        name: "scheduled_posts",
        type: "base",
        fields: [
          { name: "facebook_post_id", type: "text" },
          { name: "dedupe_key", type: "text", required: true },
          { name: "post_id_source", type: "text" },
          { name: "actor_type", type: "text" },
          { name: "actor_name", type: "text" },
          { name: "group_id", type: "text" },
          { name: "group_name", type: "text" },
          { name: "group_url", type: "text" },
          { name: "author", type: "text" },
          { name: "content", type: "text" },
          { name: "permalink", type: "text" },
          { name: "images", type: "json" },
          { name: "posted_at", type: "text" },
          { name: "scraped_at", type: "text" },
          { name: "first_seen_at", type: "text" },
          { name: "last_seen_at", type: "text" },
          { name: "batch_id", type: "text" },
          { name: "batch_number", type: "number" },
          { name: "run_id", type: "text" },
          { name: "collection_mode", type: "text" },
        ],
      });
      console.log("[Server] Created scheduled_posts collection");
    }

    if (!byName.has("scheduled_group_state")) {
      await pb.collections.create({
        name: "scheduled_group_state",
        type: "base",
        fields: [
          { name: "group_id", type: "text", required: true },
          { name: "group_name", type: "text" },
          { name: "group_url", type: "text" },
          { name: "initialized", type: "bool" },
          { name: "initial_collection_completed_at", type: "text" },
          { name: "last_attempted_at", type: "text" },
          { name: "last_successful_at", type: "text" },
          { name: "last_checkpoint_at", type: "text" },
          { name: "last_known_post_id", type: "text" },
          { name: "checkpoint_post_ids", type: "json" },
          { name: "last_batch_id", type: "text" },
          { name: "total_unique_posts", type: "number" },
          { name: "last_new_posts_count", type: "number" },
          { name: "last_duplicate_count", type: "number" },
          { name: "last_status", type: "text" },
          { name: "consecutive_failures", type: "number" },
          { name: "last_error", type: "text" },
        ],
      });
      console.log("[Server] Created scheduled_group_state collection");
    }

    if (!byName.has("scheduled_logs")) {
      await pb.collections.create({
        name: "scheduled_logs",
        type: "base",
        fields: [
          { name: "batch_id", type: "text" },
          { name: "group_id", type: "text" },
          { name: "level", type: "text" },
          { name: "message", type: "text" },
          { name: "timestamp", type: "text" },
        ],
      });
      console.log("[Server] Created scheduled_logs collection");
    }

    // Dedicated Actor 3 Cron collections
    const cronCollections = [
      { name: "cron_posts", fields: [
        { name: "facebook_post_id", type: "text" }, { name: "dedupe_key", type: "text", required: true },
        { name: "post_id_source", type: "text" }, { name: "actor_type", type: "text" }, { name: "actor_name", type: "text" },
        { name: "batch_id", type: "text" }, { name: "batch_number", type: "number" },
        { name: "group_id", type: "text" }, { name: "group_name", type: "text" }, { name: "group_url", type: "text" },
        { name: "author", type: "text" }, { name: "content", type: "text" }, { name: "permalink", type: "text" },
        { name: "images", type: "json" }, { name: "posted_at", type: "text" }, { name: "scraped_at", type: "text" },
        { name: "first_seen_at", type: "text" }, { name: "last_seen_at", type: "text" }, { name: "collection_mode", type: "text" }
      ]},
      { name: "cron_batches", fields: [
        { name: "batch_number", type: "number" }, { name: "status", type: "text" }, { name: "collection_mode", type: "text" },
        { name: "total_groups", type: "number" }, { name: "completed_groups", type: "number" },
        { name: "successful_groups", type: "number" }, { name: "failed_groups", type: "number" },
        { name: "new_posts", type: "number" }, { name: "cron_duplicates", type: "number" },
        { name: "cross_actor_duplicates", type: "number" }, { name: "started_at", type: "text" },
        { name: "completed_at", type: "text" }, { name: "next_run_at", type: "text" }, { name: "duration_seconds", type: "number" },
        { name: "completed_group_ids", type: "json" }
      ]},
      { name: "cron_group_state", fields: [
        { name: "group_id", type: "text", required: true }, { name: "group_name", type: "text" }, { name: "group_url", type: "text" },
        { name: "initialized", type: "bool" }, { name: "last_attempted_at", type: "text" }, { name: "last_successful_at", type: "text" },
        { name: "last_batch_id", type: "text" }, { name: "last_new_posts", type: "number" }, { name: "last_duplicate_posts", type: "number" },
        { name: "last_status", type: "text" }, { name: "failure_count", type: "number" }
      ]},
      { name: "cron_config", fields: [
        { name: "enabled", type: "bool" }, { name: "status", type: "text" }, { name: "initial_posts_per_group", type: "number" },
        { name: "delay_minutes", type: "number" }, { name: "workers", type: "number" }, { name: "retry_limit", type: "number" },
        { name: "current_batch_id", type: "text" }, { name: "current_batch_number", type: "number" },
        { name: "next_run_at", type: "text" }, { name: "last_completed_at", type: "text" },
        { name: "authentication_status", type: "text" }, { name: "heartbeat_at", type: "text" },
        { name: "stop_requested", type: "bool" }, { name: "last_error", type: "text" },
        { name: "auto_export_csv", type: "bool" }, { name: "auto_export_json", type: "bool" }
      ]},
      { name: "cron_logs", fields: [
        { name: "batch_id", type: "text" }, { name: "group_id", type: "text" },
        { name: "log_level", type: "text" }, { name: "event_type", type: "text" },
        { name: "message", type: "text" }, { name: "timestamp", type: "text" }
      ]}
    ];
    for (const col of cronCollections) {
      if (!byName.has(col.name)) {
        await pb.collections.create({ name: col.name, type: "base", fields: col.fields });
        console.log(`[Server] Created ${col.name} collection`);
      } else if (col.name === "cron_batches") {
        const existing = byName.get("cron_batches");
        const curFields = existing.fields || existing.schema || [];
        if (!curFields.some((f) => f.name === "completed_group_ids")) {
          await pb.collections.update(existing.id, { fields: [...curFields, { name: "completed_group_ids", type: "json" }] });
          console.log("[Server] Added completed_group_ids to cron_batches");
        }
      }
    }

    schemaInitialized = true;
  } catch (err) {
    console.error("[Server] Schema migration warning:", err.message);
  }
}

// Authenticate to PocketBase
async function ensureAuth() {
  if (!pb.authStore.isValid) {
    try {
      await pb.collection("_superusers").authWithPassword(PB_EMAIL, PB_PASSWORD);
      console.log("[Server] Superuser authenticated to PocketBase 8092");
    } catch (err) {
      console.error("[Server] PB auth error:", err.message);
    }
  }
  await ensureSchema();
}

// Stats endpoint
app.get("/api/stats", async (req, res) => {
  try {
    await ensureAuth();
    const runsResult = await pb.collection("scraping_runs").getList(1, 100, { sort: "-start_time" });
    const postsCount = await pb.collection("posts").getList(1, 1);

    const runs = runsResult.items || [];
    const totalRuns = runsResult.totalItems || runs.length;
    const successfulRuns = runs.filter((r) => r.status === "completed").length;
    const failedRuns = runs.filter((r) => r.status === "failed").length;
    const activeRuns = runs.filter((r) => r.status === "running").length;

    res.json({
      totalRuns,
      successfulRuns,
      failedRuns,
      activeRuns,
      totalPosts: postsCount.totalItems || 0,
      recentRuns: runs.slice(0, 5),
    });
  } catch (err) {
    console.error("[Stats Error]", err);
    res.status(500).json({ error: err.message, details: err.data || err });
  }
});

// List runs
app.get("/api/runs", async (req, res) => {
  try {
    await ensureAuth();
    const page = parseInt(req.query.page) || 1;
    const perPage = parseInt(req.query.perPage) || 20;
    const result = await pb.collection("scraping_runs").getList(page, perPage, {
      sort: "-start_time",
    });
    res.json(result);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Get single run
app.get("/api/runs/:id", async (req, res) => {
  try {
    await ensureAuth();
    const run = await pb.collection("scraping_runs").getOne(req.params.id);
    const logs = await pb.collection("scraping_run_logs").getFullList({
      filter: `run_id = "${req.params.id}"`,
      sort: "timestamp",
    });
    res.json({ run, logs });
  } catch (err) {
    res.status(404).json({ error: "Run not found" });
  }
});

// Export live cookies from local profile directory (never stored in PocketBase/logs)
app.get("/api/runs/:id/cookies/export", async (req, res) => {
  try {
    await ensureAuth();
    const run = await pb.collection("scraping_runs").getOne(req.params.id);
    if (!run.account_id) {
      return res.status(404).json({ error: "No account linked to this run." });
    }
    const acc = await pb.collection("facebook_accounts").getOne(run.account_id);
    const cookiePath = path.join(acc.profile_dir, "facebook-cookies.json");
    const fs = await import("fs");
    if (!fs.existsSync(cookiePath)) {
      return res.status(404).json({ error: "Local cookie file not found. Run Session Manager first." });
    }
    const raw = fs.readFileSync(cookiePath, "utf-8");
    res.setHeader("Content-Type", "application/json");
    res.send(raw);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// List Facebook accounts (redacted metadata only)
app.get("/api/accounts", async (req, res) => {
  try {
    await ensureAuth();
    const items = await pb.collection("facebook_accounts").getFullList();
    res.json({ items });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Delete Facebook account record
app.delete("/api/accounts/:id", async (req, res) => {
  try {
    await ensureAuth();
    await pb.collection("facebook_accounts").delete(req.params.id);
    res.json({ message: "Account deleted" });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Start new run (supports both facebook_group_scraper and facebook_session_manager)
app.post("/api/runs", async (req, res) => {
  const actorType = req.body.actorType || "facebook_group_scraper";
  const pythonExe = "D:\\fb group scrpe\\venv\\Scripts\\python.exe";

  try {
    await ensureAuth();

    if (actorType === "facebook_session_manager") {
      const { accountLabel, existingAccountId, timeoutSeconds, headless } = req.body;
      const timeout = Math.min(Math.max(parseInt(timeoutSeconds) || 180, 30), 600);
      let accountRecord = null;
      let profileDir = "";
      let finalLabel = (accountLabel || "").trim();

      if (existingAccountId) {
        accountRecord = await pb.collection("facebook_accounts").getOne(existingAccountId);
        profileDir = accountRecord.profile_dir;
        if (!finalLabel) finalLabel = accountRecord.label;
      } else {
        if (!finalLabel) {
          return res.status(400).json({ error: "Account label is required for a new session." });
        }
        const safeSlug = finalLabel.toLowerCase().replace(/[^a-z0-9_-]/g, "_").slice(0, 32) || "account";
        profileDir = path.resolve(__dirname, `../engine/profiles/${safeSlug}_${Date.now()}`);
        accountRecord = await pb.collection("facebook_accounts").create({
          label: finalLabel,
          profile_dir: profileDir,
          auth_status: "pending",
          cookie_count: 0,
        });
      }

      if (activeProfileLocks.has(profileDir)) {
        return res.status(409).json({
          error: "This browser profile is already in use by another active run. Please wait for it to finish.",
        });
      }

      const record = await pb.collection("scraping_runs").create({
        actor_name: "Facebook Cookie & Session Manager",
        actor_type: "facebook_session_manager",
        account_id: accountRecord.id,
        group_url: "https://www.facebook.com/",
        post_limit: 1,
        scraped_count: 0,
        status: "pending",
        auth_status: "pending",
        input_config: { accountLabel: finalLabel, existingAccountId: existingAccountId || null, timeoutSeconds: timeout, headless: Boolean(headless) },
        start_time: new Date().toISOString(),
      });

      const runId = record.id;
      const workerScript = path.resolve(__dirname, "../engine/session_manager.py");
      const spawnArgs = [
        workerScript,
        "--run-id", runId,
        "--account-id", accountRecord.id,
        "--account-label", finalLabel,
        "--profile-dir", profileDir,
        "--timeout", String(timeout),
      ];
      if (headless) spawnArgs.push("--headless");

      activeProfileLocks.add(profileDir);
      console.log(`[Worker] Spawning session manager for run ${runId} (profile: ${profileDir})`);
      const child = spawn(pythonExe, spawnArgs, {
        cwd: path.resolve(__dirname, "../engine"),
        env: { ...process.env, POCKETBASE_URL: PB_URL, PB_EMAIL, PB_PASSWORD },
      });

      runningProcesses.set(runId, { child, pid: child.pid, profileDir });
      await pb.collection("scraping_runs").update(runId, { pid: child.pid, status: "running" });

      child.stdout.on("data", (d) => console.log(`[Session ${runId}] ${d.toString().trim()}`));
      child.stderr.on("data", (d) => console.error(`[Session ${runId} ERR] ${d.toString().trim()}`));
      child.on("close", async (code) => {
        activeProfileLocks.delete(profileDir);
        runningProcesses.delete(runId);
        try {
          await ensureAuth();
          const cur = await pb.collection("scraping_runs").getOne(runId);
          if (cur.status === "running") {
            await pb.collection("scraping_runs").update(runId, {
              status: code === 0 ? "completed" : "failed",
              end_time: new Date().toISOString(),
            });
          }
        } catch (e) {
          console.error("Error updating session run on close:", e.message);
        }
      });

      return res.status(201).json({
        message: "Session Manager run started",
        runId,
        accountId: accountRecord.id,
        status: "running",
      });
    }

    // Actor 1: Facebook Group Scraper
    const { groupUrl, postLimit, accountId } = req.body;

    if (!groupUrl || !groupUrl.includes("facebook.com")) {
      return res.status(400).json({ error: "A valid Facebook group URL is required." });
    }

    const validLimits = [10, 20, 50, 100];
    const limit = parseInt(postLimit) || 10;
    if (!validLimits.includes(limit)) {
      return res.status(400).json({ error: "Post limit must be 10, 20, 50, or 100." });
    }

    let profileDir = "";
    if (accountId) {
      const acc = await pb.collection("facebook_accounts").getOne(accountId);
      profileDir = acc.profile_dir || "";
      if (profileDir && activeProfileLocks.has(profileDir)) {
        return res.status(409).json({
          error: "Selected Facebook account profile is currently locked by another run.",
        });
      }
    }

    const record = await pb.collection("scraping_runs").create({
      actor_name: "Facebook Groups Scraper",
      actor_type: "facebook_group_scraper",
      account_id: accountId || "",
      group_url: groupUrl.trim(),
      post_limit: limit,
      scraped_count: 0,
      status: "pending",
      input_config: { groupUrl: groupUrl.trim(), postLimit: limit, accountId: accountId || null },
      start_time: new Date().toISOString(),
    });

    const runId = record.id;
    const workerScript = path.resolve(__dirname, "../engine/run_worker.py");
    const spawnArgs = [
      workerScript,
      "--group-url", groupUrl.trim(),
      "--post-limit", String(limit),
      "--run-id", runId,
    ];
    if (profileDir) {
      spawnArgs.push("--profile-dir", profileDir);
      activeProfileLocks.add(profileDir);
    }

    console.log(`[Worker] Spawning scraper for run ${runId}`);
    const child = spawn(pythonExe, spawnArgs, {
      cwd: path.resolve(__dirname, "../engine"),
      env: { ...process.env, POCKETBASE_URL: PB_URL, PB_EMAIL, PB_PASSWORD },
    });

    runningProcesses.set(runId, { child, pid: child.pid, profileDir });

    await pb.collection("scraping_runs").update(runId, {
      pid: child.pid,
      status: "running",
    });

    child.stdout.on("data", (data) => {
      console.log(`[Run ${runId}] ${data.toString().trim()}`);
    });

    child.stderr.on("data", (data) => {
      console.error(`[Run ${runId} ERR] ${data.toString().trim()}`);
    });

    child.on("close", async (code) => {
      console.log(`[Run ${runId}] Process exited with code ${code}`);
      if (profileDir) activeProfileLocks.delete(profileDir);
      runningProcesses.delete(runId);
      try {
        await ensureAuth();
        const cur = await pb.collection("scraping_runs").getOne(runId);
        if (cur.status === "running") {
          await pb.collection("scraping_runs").update(runId, {
            status: code === 0 ? "completed" : "failed",
            end_time: new Date().toISOString(),
          });
        }
      } catch (e) {
        console.error("Error updating run on close:", e.message);
      }
    });

    res.status(201).json({
      message: "Scraping run started successfully",
      runId,
      status: "running",
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Cancel active run
app.post("/api/runs/:id/cancel", async (req, res) => {
  const runId = req.params.id;
  try {
    await ensureAuth();
    const run = await pb.collection("scraping_runs").getOne(runId);

    const proc = runningProcesses.get(runId);
    if (proc && proc.child) {
      if (proc.profileDir) activeProfileLocks.delete(proc.profileDir);
      try {
        spawn("taskkill", ["/pid", String(proc.child.pid), "/f", "/t"]);
      } catch (e) {
        proc.child.kill("SIGKILL");
      }
      runningProcesses.delete(runId);
    } else if (run.pid) {
      try {
        spawn("taskkill", ["/pid", String(run.pid), "/f", "/t"]);
      } catch (e) {}
    }

    await pb.collection("scraping_runs").update(runId, {
      status: "cancelled",
      end_time: new Date().toISOString(),
    });

    await pb.collection("scraping_run_logs").create({
      run_id: runId,
      level: "WARN",
      message: "Scraping run cancelled by user.",
      timestamp: new Date().toISOString(),
    });

    res.json({ message: "Run cancelled successfully", runId });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Retry run
app.post("/api/runs/:id/retry", async (req, res) => {
  const runId = req.params.id;
  try {
    await ensureAuth();
    const originalRun = await pb.collection("scraping_runs").getOne(runId);
    const actorType = originalRun.actor_type || "facebook_group_scraper";
    const pythonExe = "D:\\fb group scrpe\\venv\\Scripts\\python.exe";

    if (actorType === "facebook_session_manager") {
      const accountId = originalRun.account_id;
      const acc = await pb.collection("facebook_accounts").getOne(accountId);
      const profileDir = acc.profile_dir;
      if (activeProfileLocks.has(profileDir)) {
        return res.status(409).json({ error: "This browser profile is already in use." });
      }
      const timeout = originalRun.input_config?.timeoutSeconds || 180;
      const headless = Boolean(originalRun.input_config?.headless);

      const newRecord = await pb.collection("scraping_runs").create({
        actor_name: "Facebook Cookie & Session Manager",
        actor_type: "facebook_session_manager",
        account_id: accountId,
        group_url: originalRun.group_url,
        post_limit: 0,
        scraped_count: 0,
        status: "pending",
        auth_status: "pending",
        input_config: originalRun.input_config || {},
        start_time: new Date().toISOString(),
      });

      const newRunId = newRecord.id;
      const workerScript = path.resolve(__dirname, "../engine/session_manager.py");
      const spawnArgs = [
        workerScript,
        "--run-id", newRunId,
        "--account-id", accountId,
        "--account-label", acc.label,
        "--profile-dir", profileDir,
        "--timeout", String(timeout),
      ];
      if (headless) spawnArgs.push("--headless");

      activeProfileLocks.add(profileDir);
      const child = spawn(pythonExe, spawnArgs, {
        cwd: path.resolve(__dirname, "../engine"),
        env: { ...process.env, POCKETBASE_URL: PB_URL, PB_EMAIL, PB_PASSWORD },
      });

      runningProcesses.set(newRunId, { child, pid: child.pid, profileDir });
      await pb.collection("scraping_runs").update(newRunId, { pid: child.pid, status: "running" });

      child.on("close", async (code) => {
        activeProfileLocks.delete(profileDir);
        runningProcesses.delete(newRunId);
        try {
          await ensureAuth();
          const cur = await pb.collection("scraping_runs").getOne(newRunId);
          if (cur.status === "running") {
            await pb.collection("scraping_runs").update(newRunId, {
              status: code === 0 ? "completed" : "failed",
              end_time: new Date().toISOString(),
            });
          }
        } catch (e) {}
      });

      return res.json({ message: "Retry session run launched", newRunId, status: "running" });
    }

    // Retry Actor 1: Facebook Group Scraper
    let profileDir = "";
    if (originalRun.account_id) {
      try {
        const acc = await pb.collection("facebook_accounts").getOne(originalRun.account_id);
        profileDir = acc.profile_dir || "";
        if (profileDir && activeProfileLocks.has(profileDir)) {
          return res.status(409).json({ error: "Selected account profile is currently locked." });
        }
      } catch (e) {}
    }

    const newRecord = await pb.collection("scraping_runs").create({
      actor_name: originalRun.actor_name || "Facebook Groups Scraper",
      actor_type: "facebook_group_scraper",
      account_id: originalRun.account_id || "",
      group_url: originalRun.group_url,
      post_limit: originalRun.post_limit,
      scraped_count: 0,
      status: "pending",
      input_config: originalRun.input_config || {},
      start_time: new Date().toISOString(),
    });

    const newRunId = newRecord.id;
    const workerScript = path.resolve(__dirname, "../engine/run_worker.py");
    const spawnArgs = [
      workerScript,
      "--group-url", originalRun.group_url,
      "--post-limit", String(originalRun.post_limit),
      "--run-id", newRunId,
    ];
    if (profileDir) {
      spawnArgs.push("--profile-dir", profileDir);
      activeProfileLocks.add(profileDir);
    }

    const child = spawn(pythonExe, spawnArgs, {
      cwd: path.resolve(__dirname, "../engine"),
      env: { ...process.env, POCKETBASE_URL: PB_URL, PB_EMAIL, PB_PASSWORD },
    });

    runningProcesses.set(newRunId, { child, pid: child.pid, profileDir });

    await pb.collection("scraping_runs").update(newRunId, {
      pid: child.pid,
      status: "running",
    });

    child.on("close", async (code) => {
      if (profileDir) activeProfileLocks.delete(profileDir);
      runningProcesses.delete(newRunId);
      try {
        await ensureAuth();
        const cur = await pb.collection("scraping_runs").getOne(newRunId);
        if (cur.status === "running") {
          await pb.collection("scraping_runs").update(newRunId, {
            status: code === 0 ? "completed" : "failed",
            end_time: new Date().toISOString(),
          });
        }
      } catch (e) {}
    });

    res.json({
      message: "Retry run launched",
      newRunId,
      status: "running",
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// SSE Live logs stream
app.get("/api/runs/:id/logs/stream", async (req, res) => {
  const runId = req.params.id;
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders();

  let lastLogTime = new Date(0).toISOString();
  let interval = setInterval(async () => {
    try {
      await ensureAuth();
      const logs = await pb.collection("scraping_run_logs").getFullList({
        filter: `run_id = "${runId}" && created > "${lastLogTime}"`,
        sort: "created",
      });

      if (logs.length > 0) {
        lastLogTime = logs[logs.length - 1].created;
        res.write(`data: ${JSON.stringify(logs)}\n\n`);
      }

      // Check run status
      const run = await pb.collection("scraping_runs").getOne(runId);
      if (run.status === "completed" || run.status === "failed" || run.status === "cancelled") {
        res.write(`event: done\ndata: ${JSON.stringify({ status: run.status })}\n\n`);
        clearInterval(interval);
        res.end();
      }
    } catch (e) {
      // client disconnected
      clearInterval(interval);
      res.end();
    }
  }, 1000);

  req.on("close", () => {
    clearInterval(interval);
  });
});

// Datasets: list posts with filters
app.get("/api/datasets", async (req, res) => {
  try {
    await ensureAuth();
    const page = parseInt(req.query.page) || 1;
    const perPage = parseInt(req.query.perPage) || 20;
    const runId = req.query.runId;
    const search = req.query.search;

    let filter = "";
    if (runId) {
      filter += `run_id = "${runId}"`;
    }
    if (search) {
      const searchFilter = `(body ~ "${search}" || author ~ "${search}" || group_name ~ "${search}")`;
      filter = filter ? `${filter} && ${searchFilter}` : searchFilter;
    }

    const posts = await pb.collection("posts").getList(page, perPage, {
      filter,
      sort: "-scraped_at",
    });

    res.json(posts);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Export dataset CSV or JSON
app.get("/api/datasets/export", async (req, res) => {
  try {
    await ensureAuth();
    const format = req.query.format || "json";
    const runId = req.query.runId;

    let filter = runId ? `run_id = "${runId}"` : "";
    const items = await pb.collection("posts").getFullList({
      filter,
      sort: "-scraped_at",
    });

    if (format === "csv") {
      res.setHeader("Content-Type", "text/csv");
      res.setHeader("Content-Disposition", `attachment; filename=facebook_posts_${Date.now()}.csv`);

      const headers = [
        "Facebook Post ID",
        "Author",
        "Description",
        "Posted Date",
        "Post URL",
        "Image URLs",
        "Group Name",
        "Scraped At",
      ];
      let csv = headers.join(",") + "\n";

      for (const item of items) {
        const row = [
          `"${(item.facebook_post_id || "").replace(/"/g, '""')}"`,
          `"${(item.author || "").replace(/"/g, '""')}"`,
          `"${(item.body || "").replace(/"/g, '""').replace(/\n/g, " ")}"`,
          `"${(item.posted_at || "").replace(/"/g, '""')}"`,
          `"${(item.post_url || "").replace(/"/g, '""')}"`,
          `"${(JSON.stringify(item.image_urls || [])).replace(/"/g, '""')}"`,
          `"${(item.group_name || "").replace(/"/g, '""')}"`,
          `"${(item.scraped_at || "").replace(/"/g, '""')}"`,
        ];
        csv += row.join(",") + "\n";
      }
      return res.send(csv);
    }

    // Default JSON
    res.setHeader("Content-Type", "application/json");
    res.setHeader("Content-Disposition", `attachment; filename=facebook_posts_${Date.now()}.json`);
    res.json(items);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.listen(PORT, () => {
  console.log(`[API Server] Running at http://127.0.0.1:${PORT}`);
  console.log(`[API Server] Target PocketBase: ${PB_URL}`);
});
