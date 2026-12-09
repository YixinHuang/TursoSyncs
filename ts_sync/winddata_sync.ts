/**
 * winddata_sync.ts — TypeScript 读写本地 winddata.db 并与 Turso Cloud 同步
 *
 * 参考:
 *   - project.MD 中的数据库结构 (4 张快照表)
 *   - https://docs.turso.tech/sdk/ts/quickstart  "Recommended: @tursodatabase/database"
 *
 * 用法:
 *   npx tsx winddata_sync.ts init      # 创建表结构
 *   npx tsx winddata_sync.ts write     # 写入测试数据并 push
 *   npx tsx winddata_sync.ts read      # 读取本地数据
 *   npx tsx winddata_sync.ts pull      # 从远程 pull 并读取
 *   npx tsx winddata_sync.ts sync      # push + pull 完整同步
 *   npx tsx winddata_sync.ts stats     # 查看同步统计
 */

import { connect, Database } from "@tursodatabase/sync";
import { config } from "dotenv";
import { resolve } from "path";
import { existsSync } from "fs";

// ── 加载 .env（从项目根目录） ──────────────────────────────────────────────
config({ path: resolve(import.meta.dirname, "..", ".env") });

const LOCAL_DB_PATH = resolve(import.meta.dirname, "..", process.env.LOCAL_DB_PATH || "./data/winddata.db");
const TURSO_URL = process.env.TURSO_URL || "";
const TURSO_AUTH_TOKEN = process.env.TURSO_AUTH_TOKEN || "";

if (!TURSO_URL || !TURSO_AUTH_TOKEN) {
  console.error("缺少 TURSO_URL 或 TURSO_AUTH_TOKEN，请检查 .env");
  process.exit(1);
}

console.log(`本地库: ${LOCAL_DB_PATH}`);
console.log(`远程库: ${TURSO_URL}`);

// ── 表定义（来自 project.MD 1.2） ─────────────────────────────────────────
const TABLES = [
  "wind_consensus_snapshots",
  "wind_moneyflow_snapshots",
  "wind_risk_snapshots",
  "wind_technical_snapshots",
] as const;

const CREATE_TABLE_SQL = (table: string) => `
  CREATE TABLE IF NOT EXISTS ${table} (
    code       TEXT NOT NULL,
    date       TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now', 'localtime')),
    PRIMARY KEY (code, date)
  );
`;

// ── 辅助函数 ───────────────────────────────────────────────────────────────

async function createTables(db: Database): Promise<void> {
  for (const table of TABLES) {
    await db.exec(CREATE_TABLE_SQL(table));
    console.log(`  表已就绪: ${table}`);
  }
}

async function showRowCount(db: Database, table: string): Promise<number> {
  const stmt = await db.prepare(`SELECT COUNT(*) as cnt FROM ${table}`);
  const rows = await stmt.all() as Array<{ cnt: number }>;
  return rows[0]?.cnt ?? 0;
}

async function showSampleRows(
  db: Database,
  table: string,
  limit = 3,
): Promise<void> {
  const stmt = await db.prepare(
    `SELECT code, date, substr(payload, 1, 80) as payload_preview FROM ${table} LIMIT ?`,
  );
  const rows = await stmt.all(...[limit]) as Array<{
    code: string;
    date: string;
    payload_preview: string;
  }>;
  console.log(`\n  ${table} (${rows.length} rows shown):`);
  for (const r of rows) {
    console.log(
      `    ${r.code}  ${r.date}  ${r.payload_preview}...`,
    );
  }
}

// ── 命令实现 ───────────────────────────────────────────────────────────────

async function cmdInit(): Promise<void> {
  console.log("\n=== 初始化表结构 ===");
  const db = await connect({ path: LOCAL_DB_PATH });
  await createTables(db);
  await db.close();
  console.log("初始化完成。");
}

async function cmdWrite(): Promise<void> {
  console.log("\n=== 写入测试数据 ===");
  const db = await connect({
    path: LOCAL_DB_PATH,
    url: TURSO_URL,
    authToken: TURSO_AUTH_TOKEN,
  });

  await createTables(db);

  // 写入一行测试数据（使用 INSERT OR REPLACE 避免重复主键报错）
  const testCode = "sh600519";
  const testDate = "2026-12-09";
  const testPayload = JSON.stringify({
    consensus: { rating: "买入", target_price: 2000 },
    error: "",
  });

  const insert = await db.prepare(
    `INSERT OR REPLACE INTO wind_consensus_snapshots (code, date, payload) VALUES (?, ?, ?)`,
  );
  await insert.run(testCode, testDate, testPayload);
  console.log(`  已写入: ${testCode} @ ${testDate}`);

  // 再写一张表的测试数据
  const testPayload2 = JSON.stringify({
    moneyflow: { trade_date: "2026-12-09", sections: {} },
    error: "",
  });
  const insert2 = await db.prepare(
    `INSERT OR REPLACE INTO wind_moneyflow_snapshots (code, date, payload) VALUES (?, ?, ?)`,
  );
  await insert2.run(testCode, testDate, testPayload2);
  console.log(`  已写入: ${testCode} @ ${testDate} (moneyflow)`);

  // Push 到远程
  console.log("\n  推送到远程...");
  await db.push();
  console.log("  push 完成。");

  // 查看统计
  const stats = await db.stats();
  console.log(
    `  stats: cdc_operations=${stats.cdcOperations}, wal=${stats.mainWalSize}B, revision=${stats.revision}`,
  );

  await db.checkpoint();
  console.log("  checkpoint 完成。");

  await db.close();
  console.log("写入并推送完成。");
}

async function cmdRead(): Promise<void> {
  console.log("\n=== 读取本地数据 ===");
  const db = await connect({ path: LOCAL_DB_PATH });

  for (const table of TABLES) {
    const count = await showRowCount(db, table);
    console.log(`\n  ${table}: ${count} 行`);
    if (count > 0) {
      await showSampleRows(db, table);
    }
  }

  await db.close();
}

async function cmdPull(): Promise<void> {
  console.log("\n=== 从远程 pull ===");
  const db = await connect({
    path: LOCAL_DB_PATH,
    url: TURSO_URL,
    authToken: TURSO_AUTH_TOKEN,
  });

  const changed = await db.pull();
  console.log(`  pull 结果: ${changed ? "有变化" : "无变化"}`);

  if (changed) {
    for (const table of TABLES) {
      const count = await showRowCount(db, table);
      console.log(`  ${table}: ${count} 行`);
      if (count > 0) {
        await showSampleRows(db, table);
      }
    }
  }

  await db.close();
}

async function cmdSync(): Promise<void> {
  console.log("\n=== 完整同步 (push + pull) ===");
  const db = await connect({
    path: LOCAL_DB_PATH,
    url: TURSO_URL,
    authToken: TURSO_AUTH_TOKEN,
  });

  // 先 push 本地改动
  console.log("  push...");
  await db.push();
  console.log("  push 完成。");

  // 再 pull 远程改动
  console.log("  pull...");
  const changed = await db.pull();
  console.log(`  pull 结果: ${changed ? "有变化" : "无变化"}`);

  // checkpoint
  await db.checkpoint();
  console.log("  checkpoint 完成。");

  // 查看同步后各表行数
  for (const table of TABLES) {
    const count = await showRowCount(db, table);
    console.log(`  ${table}: ${count} 行`);
  }

  const stats = await db.stats();
  console.log(
    `\n  stats: cdc=${stats.cdcOperations}, wal=${stats.mainWalSize}B, ` +
      `sent=${stats.networkSentBytes}B, recv=${stats.networkReceivedBytes}B, ` +
      `revision=${stats.revision}`,
  );

  await db.close();
  console.log("同步完成。");
}

async function cmdStats(): Promise<void> {
  console.log("\n=== 同步统计 ===");
  const db = await connect({
    path: LOCAL_DB_PATH,
    url: TURSO_URL,
    authToken: TURSO_AUTH_TOKEN,
  });

  const stats = await db.stats();
  console.log(`  cdc_operations:    ${stats.cdcOperations}`);
  console.log(`  main_wal_size:    ${stats.mainWalSize} bytes`);
  console.log(`  revert_wal_size:  ${stats.revertWalSize} bytes`);
  console.log(`  last_pull:        ${stats.lastPullUnixTime || "never"}`);
  console.log(`  last_push:        ${stats.lastPushUnixTime || "never"}`);
  console.log(`  revision:         ${stats.revision || "none"}`);
  console.log(`  network_sent:     ${stats.networkSentBytes} bytes`);
  console.log(`  network_recv:     ${stats.networkReceivedBytes} bytes`);

  await db.close();
}

// ── 主入口 ─────────────────────────────────────────────────────────────────

const command = process.argv[2] || "sync";

const COMMANDS: Record<string, () => Promise<void>> = {
  init: cmdInit,
  write: cmdWrite,
  read: cmdRead,
  pull: cmdPull,
  sync: cmdSync,
  stats: cmdStats,
};

const fn = COMMANDS[command];
if (!fn) {
  console.error(`未知命令: ${command}`);
  console.error(`可用命令: ${Object.keys(COMMANDS).join(", ")}`);
  process.exit(1);
}

fn()
  .then(() => process.exit(0))
  .catch((err) => {
    console.error(`\n错误: ${err.message || err}`);
    process.exit(1);
  });
