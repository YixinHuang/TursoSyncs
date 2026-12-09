import { connect } from "@tursodatabase/sync";
import { config } from "dotenv";
import { resolve } from "path";

config({ path: resolve(import.meta.dirname, "..", ".env") });

const TURSO_URL = process.env.TURSO_URL;
const TURSO_AUTH_TOKEN = process.env.TURSO_AUTH_TOKEN;
const LOCAL_DB_PATH = resolve(import.meta.dirname, "..", process.env.LOCAL_DB_PATH);

// 1. Verify local has the written row
const localDb = await connect({ path: LOCAL_DB_PATH });
const stmt = await localDb.prepare(
  "SELECT code, date, substr(payload,1,100) as p FROM wind_consensus_snapshots WHERE date='2026-12-09'",
);
const rows = await stmt.all();
console.log("=== 本地验证: 2026-12-09 写入的行 ===");
console.log(JSON.stringify(rows, null, 2));
await localDb.close();

// 2. Connect with sync and pull to verify remote has it too
const db = await connect({
  path: LOCAL_DB_PATH,
  url: TURSO_URL,
  authToken: TURSO_AUTH_TOKEN,
});

console.log("\n=== Pull 验证 ===");
const changed = await db.pull();
console.log("pull 结果:", changed ? "有变化" : "无变化");

// Check remote data via local (after pull, local reflects remote)
for (const table of [
  "wind_consensus_snapshots",
  "wind_moneyflow_snapshots",
  "wind_risk_snapshots",
  "wind_technical_snapshots",
]) {
  const s = await db.prepare(`SELECT COUNT(*) as cnt FROM ${table}`);
  const r = await s.all();
  console.log(`  ${table}: ${r[0].cnt} 行`);
}

// Specifically check the written row is on remote
const checkStmt = await db.prepare(
  "SELECT code, date FROM wind_consensus_snapshots WHERE date='2026-12-09'",
);
const checkRows = await checkStmt.all();
console.log("\n远程可见的 2026-12-09 行:", JSON.stringify(checkRows));

const stats = await db.stats();
console.log(
  `\nstats: cdc=${stats.cdcOperations}, sent=${stats.networkSentBytes}B, recv=${stats.networkReceivedBytes}B`,
);

await db.checkpoint();
await db.close();
console.log("\n验证完成。");
