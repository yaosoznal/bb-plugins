// bb-plugin-agent-stats — sessions and tokens for a shareable story card.
//
// Two sources. "bb": BB's own threads (each is a session) and the tokens of
// their provider sessions, read from the harness logs. "all": every Claude Code
// and Codex session on this Mac, BB's included — tokens and list-price cost
// from CodexBar's local log scan (`codexbar cost`), sessions counted from the
// harnesses' session files. Codex rollouts are read compressed (.jsonl.zst via
// `zstd -dc`), so older months count too. "all" also adds Codex sessions from
// an SSH host (`ssh <host> python3 -`, same rollout scan over there) and Codex
// Cloud tasks as sessions — OpenAI exposes no cloud token counts on Plus plans.
import { execFile, spawn } from "node:child_process";
import { createReadStream } from "node:fs";
import { readdir, readFile, stat } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { defineRpcContract, type BbPluginApi } from "@get-bb/plugin-sdk";
import { z } from "zod";

const run = promisify(execFile);

const providerSchema = z.object({
  id: z.enum(["claude", "codex", "other"]),
  tokens: z.number(),
  sessions: z.number(),
  costUSD: z.number().nullable(),
  /** Tokens per bucket, aligned with Stats.buckets. */
  series: z.array(z.number()),
});
const statsSchema = z.object({
  source: z.enum(["bb", "all"]),
  /** Days (YYYY-MM-DD) or, for the last 24 hours, hours (YYYY-MM-DDTHH), oldest first, all local time. */
  unit: z.enum(["day", "hour"]),
  buckets: z.array(z.string()),
  tokens: z.number(),
  sessions: z.number(),
  costUSD: z.number().nullable(),
  providers: z.array(providerSchema),
  generatedAt: z.string(),
  /** The card's header line, from the plugin settings. */
  handle: z.string(),
  /** What the remote sources added, for --json and reports; the card ignores it. */
  remote: z.string().optional(),
});
export type Stats = z.infer<typeof statsSchema>;
export type ProviderStats = z.infer<typeof providerSchema>;
type ProviderId = ProviderStats["id"];
type Period = z.infer<typeof querySchema>["period"];

const querySchema = z.object({
  source: z.enum(["bb", "all"]),
  /** Calendar days ending today, or the last 24 hours. */
  period: z.union([z.literal("24h"), z.number().int().min(1).max(365)]),
  refresh: z.boolean().optional(),
});

export const rpcContract = defineRpcContract({
  // A cold «Все сессии» scan takes 1–2.5 min; a phone over LTE drops an HTTP
  // request that long («Load failed»). So the call answers within RPC_WAIT_MS:
  // the stats, or `pending` while the scan goes on, and the page asks again.
  stats_get: { input: querySchema, output: z.union([statsSchema, z.object({ pending: z.literal(true) })]) },
});

const PROVIDERS: ProviderId[] = ["claude", "codex", "other"];
const compact = new Intl.NumberFormat("ru-RU", { notation: "compact", maximumFractionDigits: 1 });

/** Local calendar day (the machine's time zone), YYYY-MM-DD. */
function day(ms: number): string {
  const d = new Date(ms);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}

const hourKey = (ms: number) => `${day(ms)}T${String(new Date(ms).getHours()).padStart(2, "0")}`;

/** The period's buckets, where it starts, and which bucket a moment falls in (null outside the period). */
function buckets(period: Period) {
  const start = new Date();
  const keys: string[] = [];
  if (period === "24h") {
    start.setMinutes(0, 0, 0);
    start.setHours(start.getHours() - 23);
    const startMs = start.getTime();
    for (let i = 0; i < 24; i++) keys.push(hourKey(startMs + i * 3_600_000));
    const at = (ms: number) => {
      const i = Math.floor((ms - startMs) / 3_600_000);
      return i >= 0 && i < 24 ? i : null;
    };
    return { unit: "hour" as const, keys, startMs, at };
  }
  start.setHours(0, 0, 0, 0);
  start.setDate(start.getDate() - (period - 1));
  for (let i = 0; i < period; i++) {
    const d = new Date(start);
    d.setDate(start.getDate() + i);
    keys.push(day(d.getTime()));
  }
  const index = new Map(keys.map((k, i) => [k, i]));
  const startMs = start.getTime();
  return { unit: "day" as const, keys, startMs, at: (ms: number) => (ms >= startMs ? index.get(day(ms)) ?? null : null) };
}
type Buckets = ReturnType<typeof buckets>;

function emptyProviders(n: number) {
  return Object.fromEntries(
    PROVIDERS.map((id) => [id, { id, tokens: 0, sessions: 0, costUSD: null as number | null, series: Array(n).fill(0) as number[] }]),
  ) as Record<ProviderId, ProviderStats>;
}

function finish(source: Stats["source"], b: Buckets, byId: Record<ProviderId, ProviderStats>, remote?: string): Stats {
  for (const p of Object.values(byId)) p.tokens = p.series.reduce((a, v) => a + v, 0);
  const providers = PROVIDERS.map((id) => byId[id]).filter((p) => p.tokens > 0 || p.sessions > 0);
  const costs = providers.map((p) => p.costUSD).filter((c): c is number => c != null);
  return {
    source,
    unit: b.unit,
    buckets: b.keys,
    tokens: providers.reduce((a, p) => a + p.tokens, 0),
    sessions: providers.reduce((a, p) => a + p.sessions, 0),
    costUSD: costs.length ? costs.reduce((a, c) => a + c, 0) : null,
    providers,
    generatedAt: new Date().toISOString(),
    handle: "",
    ...(remote ? { remote } : {}),
  };
}

const bbProvider = (providerId: string): ProviderId =>
  providerId === "claude-code" ? "claude" : providerId === "codex" ? "codex" : "other";

async function pool<T>(items: T[], limit: number, work: (item: T) => Promise<void>) {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) await work(items[next++]);
  }));
}

// ---- Harness logs ----
//
// One usage record per model call: a dedupe key (a forked session copies its
// parent's history, so the same call can sit in two files), its moment, and
// the tokens counted the way CodexBar counts them (cache reads included).
/** One usage record per model call: ... */
type Usage = { key: string; ts: number; tokens: number };
const fileCache = new Map<string, { size: number; mtimeMs: number; usage: Usage[] }>();

/** Lines of a harness log; Codex rollouts may be zstd-compressed (.jsonl.zst). */
function lineStream(path: string) {
  if (!path.endsWith(".zst")) return createInterface({ input: createReadStream(path), crlfDelay: Infinity });
  // The plugin host's PATH may lack Homebrew, where zstd lives.
  const child = spawn("zstd", ["-dc", path], {
    stdio: ["ignore", "pipe", "ignore"],
    env: { ...process.env, PATH: `/opt/homebrew/bin:/usr/local/bin:${process.env.PATH ?? ""}` },
  });
  child.on("error", () => child.stdout.destroy());
  return createInterface({ input: child.stdout, crlfDelay: Infinity });
}

async function readUsage(path: string, kind: "claude" | "codex"): Promise<Usage[]> {
  const s = await stat(path).catch(() => null);
  if (!s) return [];
  const hit = fileCache.get(path);
  if (hit && hit.size === s.size && hit.mtimeMs === s.mtimeMs) return hit.usage;
  const usage: Usage[] = [];
  const lines = lineStream(path);
  let prev: number | null = null;
  for await (const line of lines) {
    if (kind === "claude") {
      if (!line.includes('"usage"') || !line.includes('"assistant"')) continue;
      let o: { type?: string; timestamp?: string; requestId?: string; message?: { id?: string; usage?: Record<string, number | null> } };
      try { o = JSON.parse(line); } catch { continue; }
      const u = o.message?.usage;
      if (o.type !== "assistant" || !u || !o.timestamp) continue;
      const tokens = (u.input_tokens ?? 0) + (u.output_tokens ?? 0) + (u.cache_read_input_tokens ?? 0) + (u.cache_creation_input_tokens ?? 0);
      usage.push({ key: `${o.message?.id}:${o.requestId}`, ts: Date.parse(o.timestamp), tokens });
    } else {
      if (!line.includes('"token_count"')) continue;
      let o: { timestamp?: string; payload?: { type?: string; info?: { total_token_usage?: { total_tokens: number }; last_token_usage?: { total_tokens: number } } | null } };
      try { o = JSON.parse(line); } catch { continue; }
      const info = o.payload?.info;
      if (o.payload?.type !== "token_count" || !info?.total_token_usage || !o.timestamp) continue;
      const total = info.total_token_usage.total_tokens, last = info.last_token_usage?.total_tokens ?? 0;
      // A running total: the first report (a resumed or forked session starts high) and a reset count their own call.
      const tokens = prev == null || total < prev ? last : total - prev;
      prev = total;
      if (tokens > 0) usage.push({ key: `${o.timestamp}:${total}`, ts: Date.parse(o.timestamp), tokens });
    }
  }
  // Claude writes one line per content block of a message, each with the same usage: keep the last.
  const deduped = kind === "claude" ? [...new Map(usage.map((u) => [u.key, u])).values()] : usage;
  fileCache.set(path, { size: s.size, mtimeMs: s.mtimeMs, usage: deduped });
  return deduped;
}

/** Session id → its log files: Claude's transcript and subagent transcripts, Codex's rollout. */
async function indexLogs(startMs = 0) {
  const home = homedir();
  const files = new Map<string, { kind: "claude" | "codex"; paths: string[] }>();
  const projects = join(home, ".claude", "projects");
  const dirs = await readdir(projects, { withFileTypes: true }).catch(() => []);
  await pool(dirs.filter((d) => d.isDirectory()), 16, async (d) => {
    const dir = join(projects, d.name);
    for (const e of await readdir(dir, { withFileTypes: true }).catch(() => [])) {
      if (e.isFile() && e.name.endsWith(".jsonl")) {
        const path = join(dir, e.name);
        // A log's last write bounds its events; older files hold nothing in the period.
        if (startMs) {
          const s = await stat(path).catch(() => null);
          if (s && s.mtimeMs < startMs) continue;
        }
        const id = e.name.slice(0, -6);
        const subagents = await readdir(join(dir, id, "subagents")).catch(() => [] as string[]);
        files.set(id, { kind: "claude", paths: [path, ...subagents.filter((f) => f.endsWith(".jsonl")).map((f) => join(dir, id, "subagents", f))] });
      }
    }
  });
  const walk = async (dir: string): Promise<void> => {
    for (const e of await readdir(dir, { withFileTypes: true }).catch(() => [])) {
      if (e.isDirectory()) await walk(join(dir, e.name));
      // rollout-…-.jsonl or .jsonl.zst; the session id is the trailing uuid. A
      // file named before the period cannot hold an event inside it.
      else if (e.name.startsWith("rollout-") && /\.jsonl(\.zst)?$/.test(e.name)) {
        if (startMs) {
          const m = /rollout-(\d{4})-(\d{2})-(\d{2})T/.exec(e.name);
          if (m && new Date(+m[1], +m[2] - 1, +m[3], 23, 59, 59, 999).getTime() < startMs) continue;
        }
        const id = e.name.replace(/\.jsonl(\.zst)?$/, "").slice(-36);
        files.set(id, { kind: "codex", paths: [join(dir, e.name)] });
      }
    }
  };
  await walk(join(home, ".codex", "sessions"));
  await walk(join(home, ".codex", "archived_sessions"));
  return files;
}

async function bbStats(bb: BbPluginApi, period: Period): Promise<Stats> {
  const b = buckets(period);
  const { startMs } = b;
  const byId = emptyProviders(b.keys.length);

  type Thread = Awaited<ReturnType<typeof bb.sdk.threads.list>>[number];
  const threads: Thread[] = [];
  for (const archived of [false, true]) {
    for (let offset = 0; ; offset += 500) {
      const page = await bb.sdk.threads.list({ archived, includeHidden: true, limit: 500, offset });
      threads.push(...page);
      if (page.length < 500) break;
    }
  }
  for (const t of threads) if (t.createdAt >= startMs) byId[bbProvider(t.providerId)].sessions++;

  // A thread's provider sessions come from its identity and usage events. Each
  // session's tokens come from the harness log when it is still on disk; BB's
  // own usage events (kept since 2026-10-10, and not for every turn) stand in
  // for a session whose log is gone, so archived threads still count.
  const logs = await indexLogs(startMs);
  const seenSessions = new Set<string>();
  const seenCalls = new Set<string>();
  const add = (p: ProviderStats, ms: number, tokens: number) => {
    const i = b.at(ms);
    if (i != null) p.series[i] += tokens;
  };
  await pool(threads.filter((t) => t.updatedAt >= startMs), 6, async (t) => {
    const provider = byId[bbProvider(t.providerId)];
    type UsageRow = { providerThreadId: string; createdAt: number; total: number; last: number };
    const sessions = new Set<string>();
    const fromEvents: UsageRow[] = [];
    let afterSeq: string | undefined;
    for (;;) {
      const rows = await bb.sdk.threads.events.list({
        threadId: t.id, types: ["thread/identity", "thread/tokenUsage/updated"], order: "asc", limit: "100", ...(afterSeq ? { afterSeq } : {}),
      });
      for (const row of rows) {
        if (row.type === "thread/identity") sessions.add(row.data.providerThreadId);
        else if (row.type === "thread/tokenUsage/updated") {
          sessions.add(row.data.providerThreadId);
          const u = row.data.tokenUsage;
          fromEvents.push({ providerThreadId: row.data.providerThreadId, createdAt: row.createdAt, total: u.total.totalTokens, last: u.last.totalTokens });
        }
      }
      if (rows.length < 100) break;
      afterSeq = String(rows[rows.length - 1].seq);
    }
    for (const session of sessions) {
      if (seenSessions.has(session)) continue;
      seenSessions.add(session);
      const log = logs.get(session);
      if (log) {
        for (const path of log.paths) {
          for (const u of await readUsage(path, log.kind)) {
            if (seenCalls.has(u.key)) continue;
            seenCalls.add(u.key);
            add(provider, u.ts, u.tokens);
          }
        }
        continue;
      }
      let before: number | undefined;
      for (const e of fromEvents.filter((r) => r.providerThreadId === session)) {
        const tokens = before == null || e.total < before ? e.last : Math.min(e.last, e.total - before);
        before = e.total;
        add(provider, e.createdAt, tokens);
      }
    }
  });

  return finish("bb", b, byId);
}

// CodexBar's `cost` JSON: one entry per provider with per-day totals.
const codexbarSchema = z.array(z.object({
  provider: z.string(),
  daily: z.array(z.object({ date: z.string(), totalTokens: z.number().optional(), totalCost: z.number().optional() })),
}));

async function codexbarCost(binary: string, days: number) {
  const { stdout } = await run(binary, ["cost", "--provider", "both", "--format", "json", "--days", String(days)], {
    timeout: 180_000,
    maxBuffer: 64 * 1024 * 1024,
    env: { ...process.env, PATH: `${process.env.PATH ?? ""}:/opt/homebrew/bin:/usr/local/bin` },
  });
  return codexbarSchema.parse(JSON.parse(stdout));
}

/** Session files started inside the period, by the timestamp in their name or their birth time. */
async function countSessions(startMs: number) {  const home = homedir();
  const sessions = { claude: 0, codex: 0 };

  // Claude Code: one JSONL per session directly in each project folder (subagents live deeper).
  const projects = join(home, ".claude", "projects");
  const dirs = await readdir(projects, { withFileTypes: true }).catch(() => []);
  await pool(dirs.filter((d) => d.isDirectory()), 16, async (d) => {
    const files = await readdir(join(projects, d.name)).catch(() => [] as string[]);
    for (const f of files) {
      if (!f.endsWith(".jsonl")) continue;
      const s = await stat(join(projects, d.name, f)).catch(() => null);
      if (s && (s.birthtimeMs || s.mtimeMs) >= startMs) sessions.claude++;
    }
  });

  // Codex: rollout-YYYY-MM-DDThh-mm-ss-<id>.jsonl (local time) under sessions/YYYY/MM/DD and archived_sessions.
  const rollout = /^rollout-(\d{4})-(\d{2})-(\d{2})T(\d{2})-(\d{2})-(\d{2})/;
  const walk = async (dir: string): Promise<void> => {
    const entries = await readdir(dir, { withFileTypes: true }).catch(() => []);
    for (const e of entries) {
      if (e.isDirectory()) { await walk(join(dir, e.name)); continue; }
      const m = rollout.exec(e.name);
      if (m && new Date(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]).getTime() >= startMs) sessions.codex++;
    }
  };
  await walk(join(home, ".codex", "sessions"));
  await walk(join(home, ".codex", "archived_sessions"));
  return sessions;
}

// ---- SSH host ----
//
// The same rollout scan, run on the remote host: python3 parses token_count
// events from .jsonl and .jsonl.zst (zstd -dc) under ~/.codex/{sessions,
// archived_sessions} and prints per-day and per-hour token totals plus the
// session count, bucketed in the caller's local time. Resumed or forked
// sessions copy their history, so the same (timestamp, total) pair seen in two
// files counts once.
const REMOTE_SCAN = String.raw`
import json, os, re, subprocess, sys
from collections import defaultdict
from datetime import datetime, timedelta

START = sys.argv[1]          # YYYY-MM-DD, inclusive, in the caller's local time
OFF = int(sys.argv[2])       # caller's tz offset, minutes east of UTC
HOME = os.path.expanduser("~/.codex")
ROLL = re.compile(r"^rollout-(\d{4})-(\d{2})-(\d{2})T")
days = defaultdict(int)
hours = defaultdict(int)
sessions = 0
files = 0
bad = 0
seen = set()

def keys(ts):
    try:
        dt = datetime.fromisoformat(ts[:19]) + timedelta(minutes=OFF)
    except Exception:
        return None
    return (dt.strftime("%Y-%m-%d"), dt.strftime("%Y-%m-%dT%H"))

def scan(path):
    global bad
    prev = None
    if path.endswith(".zst"):
        try:
            p = subprocess.Popen(["zstd", "-dc", path], stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, text=True, errors="replace")
        except Exception:
            bad += 1
            return
        out = p.stdout
    else:
        try:
            out = open(path, errors="replace")
        except Exception:
            bad += 1
            return
    try:
        for line in out:
            if '"token_count"' not in line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            pl = o.get("payload") or {}
            if pl.get("type") != "token_count":
                continue
            info = pl.get("info") or {}
            tot = (info.get("total_token_usage") or {}).get("total_tokens")
            if tot is None:
                continue
            ts = o.get("timestamp")
            if not ts:
                continue
            key = f"{ts}:{tot}"
            if key in seen:
                prev = tot
                continue
            seen.add(key)
            last = (info.get("last_token_usage") or {}).get("total_tokens") or 0
            tokens = last if prev is None or tot < prev else tot - prev
            prev = tot
            if tokens <= 0:
                continue
            k = keys(ts)
            if k:
                days[k[0]] += tokens
                hours[k[1]] += tokens
    finally:
        try:
            out.close()
        except Exception:
            pass
        if path.endswith(".zst"):
            try:
                p.wait(timeout=10)
            except Exception:
                pass

for root in (os.path.join(HOME, "sessions"), os.path.join(HOME, "archived_sessions")):
    for dirpath, dirnames, filenames in os.walk(root):
        for name in filenames:
            m = ROLL.match(name)
            if not m:
                continue
            files += 1
            start = f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
            if start >= START:
                sessions += 1
            if start < START:
                continue
            scan(os.path.join(dirpath, name))

print(json.dumps({"days": dict(days), "hours": dict(hours), "sessions": sessions,
                  "files": files, "bad": bad}))
`;

async function sshRun(host: string, args: string[], input: string, timeoutMs: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn("ssh", ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, ...args], { stdio: ["pipe", "pipe", "pipe"] });
    let out = "", err = "";
    const timer = setTimeout(() => child.kill("SIGKILL"), timeoutMs);
    child.stdout.on("data", (c) => (out += c));
    child.stderr.on("data", (c) => (err += c));
    child.on("error", (e) => { clearTimeout(timer); reject(e); });
    child.on("close", (code) => {
      clearTimeout(timer);
      if (code === 0) resolve(out);
      else reject(new Error(`ssh exited ${code}: ${err.slice(-200)}`));
    });
    child.stdin.end(input);
  });
}

const remoteSchema = z.object({
  days: z.record(z.string(), z.number()),
  hours: z.record(z.string(), z.number()),
  sessions: z.number(),
  files: z.number(),
  bad: z.number(),
});

/** Codex tokens from the SSH host's own rollout logs, merged into the codex series. */
async function remoteCodex(host: string, b: Buckets, byId: Record<ProviderId, ProviderStats>, warn: (m: string) => void): Promise<{ tokens: number; sessions: number } | undefined> {
  if (!host) return undefined;
  const start = day(b.startMs);
  const offset = -new Date().getTimezoneOffset();
  let out: string;
  try {
    out = await sshRun(host, ["python3", "-", start, String(offset)], REMOTE_SCAN, 150_000);
  } catch (e) {
    warn(`ssh ${host}: ${e instanceof Error ? e.message : String(e)}`);
    return undefined;
  }
  let parsed: z.infer<typeof remoteSchema>;
  try {
    parsed = remoteSchema.parse(JSON.parse(out));
  } catch (e) {
    warn(`ssh ${host}: bad scan output: ${e instanceof Error ? e.message : String(e)}`);
    return undefined;
  }
  let tokens = 0;
  const add = (key: string, v: number) => {
    const ms = Date.parse(key.length === 10 ? `${key}T12:00:00` : `${key}:00`);
    const i = b.at(ms);
    if (i == null) return;
    byId.codex.series[i] += v;
    tokens += v;
  };
  for (const [k, v] of Object.entries(b.unit === "hour" ? parsed.hours : parsed.days)) add(k, v);
  return { tokens, sessions: parsed.sessions };
}


// ---- Price estimate for Codex days CodexBar cannot price ----
//
// CodexBar prices only the logs it can read (plain .jsonl, Nov 21 on here); the
// older zstd rollouts have tokens but no price. Estimate those from per-model
// token splits and the list prices in CodexBar's own models.dev cache. Base
// tier only, "codex-auto-review" unpriced (as in CodexBar), so a lower bound.
const PRICE_SCAN = String.raw`
import glob, json, os, re, subprocess, sys
low, high = sys.argv[1], sys.argv[2]
files = {}
for d in ("sessions", "archived_sessions"):
    for f in glob.glob(os.path.expanduser("~/.codex/%s/**/rollout-*" % d), recursive=True):
        m = re.search(r"rollout-(\d{4}-\d\d-\d\d)T", f)
        if m and m.group(1) >= high: continue
        files.setdefault(os.path.basename(f).replace(".zst", ""), f)
agg = {}
for f in files.values():
    try:
        if f.endswith(".zst"):
            lines = subprocess.run(["zstd", "-dc", f], capture_output=True).stdout.decode("utf8", "ignore").splitlines()
        else:
            lines = open(f, errors="ignore").read().splitlines()
    except Exception:
        continue
    model, prev = "unknown", None
    for l in lines:
        if '"turn_context"' in l:
            try: model = json.loads(l)["payload"].get("model") or model
            except Exception: pass
        elif '"token_count"' in l:
            try: o = json.loads(l)
            except Exception: continue
            info = (o.get("payload") or {}).get("info")
            if not info or not info.get("total_token_usage"): continue
            t, la = info["total_token_usage"], info.get("last_token_usage") or {}
            cur = (t.get("input_tokens", 0), t.get("cached_input_tokens", 0), t.get("output_tokens", 0))
            if prev is None or cur[0] < prev[0]:
                d = (la.get("input_tokens", 0), la.get("cached_input_tokens", 0), la.get("output_tokens", 0))
            else:
                d = tuple(a - b for a, b in zip(cur, prev))
            prev = cur
            day = o["timestamp"][:10]
            if day < low or day >= high: continue
            a = agg.setdefault(model, [0, 0, 0])
            a[0] += d[0] - d[1]; a[1] += d[1]; a[2] += d[2]
print(json.dumps(agg))
`;

async function procRun(cmd: string, args: string[], input: string, timeoutMs: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, { stdio: ["pipe", "pipe", "pipe"] });
    let out = "", err = "";
    const timer = setTimeout(() => child.kill("SIGKILL"), timeoutMs);
    child.stdout.on("data", (c) => (out += c));
    child.stderr.on("data", (c) => (err += c));
    child.on("error", (e) => { clearTimeout(timer); reject(e); });
    child.on("close", (code) => { clearTimeout(timer); code === 0 ? resolve(out) : reject(new Error(`${cmd} exited ${code}: ${err.slice(-200)}`)); });
    child.stdin.end(input);
  });
}

type ModelTokens = Record<string, [number, number, number]>;

/** Estimated list-price cost of Codex tokens in [low, high), local + ssh host. Null when nothing can be priced. */
async function estimateCodexCost(sshHost: string, low: string, high: string, warn: (m: string) => void): Promise<number | null> {
  const prices = await readFile(join(homedir(), "Library", "Caches", "codexbar", "model-pricing", "models-dev-v1.json"), "utf8")
    .then((t) => (JSON.parse(t).catalog?.providers?.openai?.models ?? {}) as Record<string, { cost?: { input: number; output: number; cache_read?: number } }>)
    .catch(() => null);
  if (!prices) return null;
  const tot: ModelTokens = {};
  const merge = (t: ModelTokens) => { for (const [m, v] of Object.entries(t)) { const a = (tot[m] ??= [0, 0, 0]); for (let i = 0; i < 3; i++) a[i] += v[i]; } };
  const jobs = [
    procRun("python3", ["-", low, high], PRICE_SCAN, 240_000).then((o) => merge(JSON.parse(o))).catch((e) => warn(`price scan: ${e}`)),
    sshHost ? procRun("ssh", ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", sshHost, "python3", "-", low, high], PRICE_SCAN, 240_000).then((o) => merge(JSON.parse(o))).catch((e) => warn(`ssh ${sshHost} price scan: ${e}`)) : Promise.resolve(),
  ];
  await Promise.all(jobs);
  let sum = 0, any = false;
  for (const [m, [i, c, o]] of Object.entries(tot)) {
    const p = prices[m]?.cost;
    if (!p) continue;
    any = true;
    sum += (i * p.input + c * (p.cache_read ?? p.input) + o * p.output) / 1e6;
  }
  return any ? sum : null;
}


// ---- Pi and Antigravity (provider "other") ----
//
// Pi keeps no logs of its own: its tokens exist only as BB usage events. Antigravity
// keeps per-call usage in protobuf blobs of ~/.gemini/antigravity*/conversations/*.db
// (field 1.4: 1 input, 2 cache read, 3 output, 6 reasoning; layout read off the data,
// not documented), stamped with the file's mtime. Only a few conversations survive on disk.
const OTHER_SCAN = String.raw`
import glob, json, os, re, sqlite3
out = []
try:
    c = sqlite3.connect("file:" + os.path.expanduser("~/.bb/bb.db") + "?mode=ro", uri=True)
    for ts, d in c.execute("select e.created_at, e.data from events e join threads t on t.id = e.thread_id where e.type = 'thread/tokenUsage/updated' and t.provider_id in ('pi', 'antigravity-plus')"):
        out.append([ts, "", json.loads(d)["tokenUsage"]["last"]["totalTokens"], 0, 0])
except Exception:
    pass
def rv(b, i):
    r = s = 0
    while True:
        x = b[i]; i += 1; r |= (x & 0x7f) << s; s += 7
        if x < 0x80: return r, i
def fields(b):
    i = 0; o = []
    while i < len(b):
        k, i = rv(b, i); f, w = k >> 3, k & 7
        if w == 0: v, i = rv(b, i)
        elif w == 2:
            l, i = rv(b, i); v = b[i:i + l]; i += l
        elif w == 1: v = b[i:i + 8]; i += 8
        elif w == 5: v = b[i:i + 4]; i += 4
        else: raise ValueError
        o.append((f, v))
    return o
for f in glob.glob(os.path.expanduser("~/.gemini/antigravity*/conversations/*.db")):
    ts = int(os.path.getmtime(f) * 1000)
    try:
        for (d,) in sqlite3.connect("file:" + f + "?mode=ro", uri=True).execute("select data from gen_metadata"):
            try:
                u = dict(fields(dict(fields(d))[1]))[4]; u = dict(fields(u))
                ms = re.findall(rb"(?:gemini|claude)-[a-z0-9.-]+", d)
                out.append([ts, ms[0].decode() if ms else "", u.get(1, 0), u.get(2, 0), u.get(3, 0) + u.get(6, 0)])
            except Exception:
                pass
    except Exception:
        pass
print(json.dumps(out))
`;

async function otherAgents(b: Buckets, byId: Record<ProviderId, ProviderStats>, warn: (m: string) => void): Promise<{ tokens: number; cost: number | null }> {
  let rows: [number, string, number, number, number][];
  try {
    rows = JSON.parse(await procRun("python3", ["-"], OTHER_SCAN, 60_000));
  } catch (e) {
    warn(`pi/antigravity scan: ${e}`);
    return { tokens: 0, cost: null };
  }
  // List prices by model name: the longest catalog key that prefixes the name found in the log.
  type Cost = { input: number; output: number; cache_read?: number };
  const catalog = await readFile(join(homedir(), "Library", "Caches", "codexbar", "model-pricing", "models-dev-v1.json"), "utf8")
    .then((t) => JSON.parse(t).catalog?.providers as Record<string, { models?: Record<string, { cost?: Cost }> }>)
    .catch(() => undefined);
  const keys: [string, Cost][] = [];
  for (const p of ["google", "anthropic"]) for (const [k, v] of Object.entries(catalog?.[p]?.models ?? {})) if (v.cost) keys.push([k, v.cost]);
  const priceOf = (m: string) => keys.filter(([k]) => m.startsWith(k)).sort((a, c) => c[0].length - a[0].length)[0]?.[1];
  let tokens = 0, cost = 0, priced = false;
  for (const [ts, model, inp, cache, out] of rows) {
    const i = b.at(ts);
    if (i == null) continue;
    byId.other.series[i] += inp + cache + out;
    tokens += inp + cache + out;
    const p = model ? priceOf(model) : undefined;
    if (p) { priced = true; cost += (inp * p.input + cache * (p.cache_read ?? p.input) + out * p.output) / 1e6; }
  }
  return { tokens, cost: priced ? cost : null };
}

// ---- Codex Cloud ----
//
// Cloud tasks are sessions, counted from the same task list the CLI uses.
// OpenAI's APIs expose no cloud token counts on consumer plans (thread_usage
// needs enterprise, task usage answers in percents, analytics in percents), so
// tokens stay local-only.
const cloudTasksSchema = z.object({ items: z.array(z.object({ id: z.string(), created_at: z.number() })), cursor: z.string().nullish() });

async function cloudSessions(b: Buckets, byId: Record<ProviderId, ProviderStats>, warn: (m: string) => void): Promise<number | undefined> {
  const authPath = join(homedir(), ".codex", "auth.json");
  const auth = await readFile(authPath, "utf8").then((t) => JSON.parse(t)).catch(() => null);
  const token = auth?.tokens?.access_token, account = auth?.tokens?.account_id;
  if (!token || !account) return undefined;
  let count = 0;
  let cursor: string | undefined;
  for (let page = 0; page < 100; page++) {
    const url = `https://chatgpt.com/backend-api/wham/tasks/list?limit=20${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
    let body: unknown;
    try {
      const res = await fetch(url, { headers: { Authorization: `Bearer ${token}`, "chatgpt-account-id": account, "User-Agent": "codex-cli" }, signal: AbortSignal.timeout(30_000) });
      if (res.status === 401 || res.status === 403) {
        warn(`codex cloud: ${res.status}, skipping cloud sessions`);
        return undefined;
      }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      body = await res.json();
    } catch (e) {
      warn(`codex cloud: ${e instanceof Error ? e.message : String(e)}`);
      return undefined;
    }
    const parsed = cloudTasksSchema.safeParse(body);
    if (!parsed.success) {
      warn("codex cloud: unexpected task list shape");
      return undefined;
    }
    for (const t of parsed.data.items) if (t.created_at * 1000 >= b.startMs) count++;
    cursor = parsed.data.cursor ?? undefined;
    if (!cursor || parsed.data.items.length === 0) break;
  }
  return count;
}

async function allStats(binary: string, sshHost: string, period: Period, warn: (m: string) => void, withCloud = true): Promise<Stats> {
  const b = buckets(period);
  const byId = emptyProviders(b.keys.length);
  const [, sessions, remote, cloud] = await Promise.all([
    period === "24h"
      ? hourlyFromLogs(b, byId)
      : Promise.all([dailyFromCodexbar(binary, period, b, byId), localZstDaily(b, byId)]),
    countSessions(b.startMs),
    remoteCodex(sshHost, b, byId, warn),
    withCloud ? cloudSessions(b, byId, warn) : Promise.resolve(undefined),
  ]);
  byId.claude.sessions = sessions.claude;
  byId.codex.sessions = sessions.codex + (remote?.sessions ?? 0) + (cloud ?? 0);
  const notes: string[] = [];
  const other = await otherAgents(b, byId, warn);
  if (other.cost != null) byId.other.costUSD = other.cost;
  if (other.tokens) notes.push(`Pi и Antigravity: ${compact.format(other.tokens)} токенов${other.cost != null ? `, цена ≈ $${other.cost.toFixed(2)} (по названию модели; Pi без цены)` : ""}`);
  const codexFrom = costFrom.codex;
  if (period !== "24h" && codexFrom && codexFrom > b.keys[0]) {
    const est = await estimateCodexCost(sshHost, b.keys[0], codexFrom, warn);
    if (est != null) {
      byId.codex.costUSD = (byId.codex.costUSD ?? 0) + est;
      notes.push(`Codex ${b.keys[0]} — ${codexFrom}: цена оценена по токенам и прайсу моделей ≈ $${Math.round(est)} (нижняя граница)`);
    }
  }
  if (remote) notes.push(`ssh ${sshHost}: ${compact.format(remote.tokens)} токенов, сессий: ${remote.sessions}`);
  for (const [id, from] of Object.entries(costFrom)) {
    if (from > b.keys[0] && !(id === "codex" && notes.some((n) => n.startsWith("Codex ")))) notes.push(`цена ${id === "claude" ? "Claude Code" : id === "codex" ? "Codex" : id} считается с ${from} (старые логи удалены или сжаты)`);
  }
  if (cloud != null) notes.push(`Codex Cloud: сессий: ${cloud} (OpenAI на Plus токены облака не отдаёт)`);
  return finish("all", b, byId, notes.join("; ") || undefined);
}

let costFrom: Record<string, string> = {};

async function dailyFromCodexbar(binary: string, days: number, b: Buckets, byId: Record<ProviderId, ProviderStats>) {
  costFrom = {};
  const index = new Map(b.keys.map((k, i) => [k, i]));
  for (const entry of await codexbarCost(binary, days)) {
    const p = byId[entry.provider === "claude" ? "claude" : entry.provider === "codex" ? "codex" : "other"];
    for (const d of entry.daily) {
      const i = index.get(d.date);
      if (i == null) continue;
      p.series[i] += d.totalTokens ?? 0;
      if (d.totalCost != null) p.costUSD = (p.costUSD ?? 0) + d.totalCost;
      if (d.totalCost != null && (!costFrom[p.id] || d.date < costFrom[p.id])) costFrom[p.id] = d.date;
    }
  }
}

/** Tokens from local Codex rollouts CodexBar cannot read (zstd-compressed), by bucket. */
async function localZstDaily(b: Buckets, byId: Record<ProviderId, ProviderStats>) {
  const home = homedir();
  const paths: string[] = [];
  const collect = async (dir: string): Promise<void> => {
    for (const e of await readdir(dir, { withFileTypes: true }).catch(() => [])) {
      if (e.isDirectory()) { await collect(join(dir, e.name)); continue; }
      if (!e.name.endsWith(".jsonl.zst")) continue;
      // A file named before the period cannot hold an event inside it.
      const m = /rollout-(\d{4})-(\d{2})-(\d{2})T/.exec(e.name);
      if (m && new Date(+m[1], +m[2] - 1, +m[3], 23, 59, 59, 999).getTime() < b.startMs) continue;
      paths.push(join(dir, e.name));
    }
  };
  await collect(join(home, ".codex", "sessions"));
  await collect(join(home, ".codex", "archived_sessions"));
  const seen = new Set<string>();
  await pool(paths, 8, async (path) => {
    for (const u of await readUsage(path, "codex")) {
      if (seen.has(u.key)) continue;
      seen.add(u.key);
      const i = b.at(u.ts);
      if (i != null) byId.codex.series[i] += u.tokens;
    }
  });
}

// CodexBar reports whole days, so the last 24 hours come from the logs written in them (no price).
async function hourlyFromLogs(b: Buckets, byId: Record<ProviderId, ProviderStats>) {
  const seen = new Set<string>();
  const logs = [...(await indexLogs()).values()];
  await pool(logs, 8, async (log) => {
    for (const path of log.paths) {
      const s = await stat(path).catch(() => null);
      if (!s || s.mtimeMs < b.startMs) continue;
      for (const u of await readUsage(path, log.kind)) {
        const i = b.at(u.ts);
        if (i == null || seen.has(u.key)) continue;
        seen.add(u.key);
        byId[log.kind].series[i] += u.tokens;
      }
    }
  });
}

export default async function plugin(bb: BbPluginApi) {
  const settings = bb.settings.define({
    handle: {
      type: "string",
      label: "Подпись на карточке",
      description: "Ник или имя в шапке карточки, например @yourname.",
      default: "",
    },
    codexbarPath: {
      type: "string",
      label: "CodexBar CLI",
      description: "Путь к codexbar для режима «Все сессии» (из CodexBar.app → Install CLI).",
      default: "codexbar",
    },
    sshHost: {
      type: "string",
      label: "SSH-хост с Codex",
      description: "Хост, чьи ~/.codex логи прибавлять к режиму «Все сессии» (пусто — выключено).",
      default: "",
    },
    cloudSessions: {
      type: "boolean",
      label: "Сессии Codex Cloud",
      description: "Прибавлять задачи Codex Cloud к сессиям режима «Все сессии» (токены облака OpenAI на Plus не отдаёт).",
      default: true,
    },
  });

  // CodexBar's scan takes up to half a minute; a card redrawn with another
  // format or theme reuses the last numbers for a few minutes.
  const cache = new Map<string, { at: number; stats: Promise<Stats> }>();
  async function getStats(source: Stats["source"], period: Period, refresh = false): Promise<Stats> {
    const key = `${source}:${period}`;
    const hit = cache.get(key);
    if (!refresh && hit && Date.now() - hit.at < 5 * 60_000) return hit.stats;
    const { codexbarPath, sshHost, cloudSessions: withCloud } = await settings.get();
    const warn = (m: string) => bb.log.warn(`agent-stats: ${m}`);
    const stats = source === "bb" ? bbStats(bb, period) : allStats(codexbarPath || "codexbar", sshHost, period, warn, withCloud);
    cache.set(key, { at: Date.now(), stats });
    stats.catch(() => cache.delete(key));
    return stats;
  }

  bb.rpc.register(rpcContract, {
    stats_get: async ({ source, period, refresh }) => {
      const RPC_WAIT_MS = 15_000;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const stats = await Promise.race([
        getStats(source, period, refresh),
        new Promise<null>((r) => { timer = setTimeout(() => r(null), RPC_WAIT_MS); }),
      ]).finally(() => clearTimeout(timer));
      if (!stats) return { pending: true as const };
      return { ...stats, handle: (await settings.get()).handle.trim() };
    },
  });

  const usage = [
    "Usage:",
    "  bb agent-stats show [--source bb|all] [--days N | --hours 24] [--json]",
    "",
    "  --source bb   BB threads and the tokens BB recorded on them (default)",
    "  --source all  every Claude Code and Codex session on this Mac, via CodexBar;",
    "                plus Codex sessions from the configured SSH host and Codex Cloud tasks",
    "  --days N      calendar days ending today, 1-365 (default 30)",
    "  --hours 24    the last 24 hours, hour by hour (no price for --source all)",
  ].join("\n");
  const NAMES: Record<ProviderId, string> = { claude: "Claude Code", codex: "Codex", other: "Другие" };

  bb.cli.register({
    name: "agent-stats",
    summary: "Sessions and tokens for the period, as on the Agent Stats card",
    commands: [{ name: "show", summary: "Print the period's sessions, tokens and cost", usage: "bb agent-stats show [--source bb|all] [--days N | --hours 24] [--json]" }],
    async run(argv) {
      if (argv.includes("--help") || argv.includes("help")) return { exitCode: 0, stdout: usage };
      const opt = (name: string) => {
        const i = argv.indexOf(name);
        return i >= 0 ? argv[i + 1] : undefined;
      };
      const hours = opt("--hours");
      if (hours !== undefined && hours !== "24") return { exitCode: 1, stderr: usage };
      const parsed = querySchema.safeParse({ source: opt("--source") ?? "bb", period: hours ? "24h" : Number(opt("--days") ?? 30) });
      if (!parsed.success) return { exitCode: 1, stderr: usage };
      const s = await getStats(parsed.data.source, parsed.data.period);
      if (argv.includes("--json")) return { exitCode: 0, stdout: JSON.stringify(s) };
      const lines = [
        `${s.buckets[0]} — ${s.buckets.at(-1)} (${s.source === "bb" ? "BB" : "все сессии"})`,
        `Токенов: ${compact.format(s.tokens)}  Сессий: ${s.sessions}${s.costUSD != null ? `  ≈ $${Math.round(s.costUSD)} по прайсу API` : ""}`,
        ...s.providers.map((p) => `  ${NAMES[p.id]}: ${compact.format(p.tokens)} токенов, сессий: ${p.sessions}${p.costUSD != null ? `, ≈ $${Math.round(p.costUSD)}` : ""}`),
        ...(s.remote ? [`  ${s.remote}`] : []),
      ];
      return { exitCode: 0, stdout: lines.join("\n") };
    },
  });
}
