# ts_sync — TypeScript 读写本地 winddata.db 并与 Turso Cloud 同步

- 记录日期：2026-12-09
- 开发环境：Ubuntu 24, Node.js v20.18.0, npm 10.8.2
- 位置：`/home/hyx/project/zcode/TursoSyncs/ts_sync/`

---

## 一、任务背景

### 1.1 需求

参考 Turso 官方文档中 `Recommended: @tursodatabase/database (Local / Embedded)` 章节的示例代码，用 TypeScript 编写一个程序，能够：

1. 读写本地 SQLite 数据库 `data/winddata.db`
2. 将本地改动推送到远程 Turso Cloud 数据库 `libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io`
3. 从远程拉取改动到本地
4. 配置从项目根目录 `.env` 文件读取（路径、URL、auth token 均已配置）

### 1.2 项目.MD 中的数据库结构

本地库 `data/winddata.db` 是万得数据的按日快照库，包含 4 张结构完全相同的表：

| 表名 | payload 内容 |
|---|---|
| `wind_consensus_snapshots` | JSON：`WindConsensusData`（机构一致预期） |
| `wind_moneyflow_snapshots` | JSON：`WindMoneyFlowData`（资金面数据） |
| `wind_risk_snapshots` | JSON：`{ tables }`（风险指标表） |
| `wind_technical_snapshots` | JSON：`stock_get_technical_analysis` 返回 |

四张表的 DDL 完全一样，只有表名不同：

```sql
CREATE TABLE wind_consensus_snapshots (
  code       TEXT NOT NULL,   -- 小写市场前缀 + 代码，如 sh600519、hk00100
  date       TEXT NOT NULL,   -- 快照日期，YYYY-MM-DD
  payload    TEXT NOT NULL,   -- JSON 文本
  created_at TEXT DEFAULT (datetime('now', 'localtime')),
  PRIMARY KEY (code, date)
);
```

### 1.3 .env 配置

项目根目录 `.env` 中已配置三个变量：

| 变量 | 含义 | 值 |
|---|---|---|
| `LOCAL_DB_PATH` | 本地文件路径 | `./data/winddata.db` |
| `TURSO_URL` | 远程 URL | `libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io` |
| `TURSO_AUTH_TOKEN` | auth token | 数据库读写 token |

### 1.4 参考文档

https://docs.turso.tech/sdk/ts/quickstart 中 `Recommended: @tursodatabase/database (Local / Embedded)` 章节，核心示例：

```ts
import { connect } from "@tursodatabase/sync";

const db = await connect({
  path: "./app.db",
  url: process.env.TURSO_DATABASE_URL,
  authToken: process.env.TURSO_AUTH_TOKEN,
});

await db.exec("INSERT INTO users (username) VALUES ('bob')");

// Push local writes to Turso Cloud
await db.push();

// Pull remote changes to local database
const changed = await db.pull();
```

### 1.5 关键发现

1. **`@tursodatabase/sync` 是 ESM-only 包**（`"type": "module"`），不能用 `require()` 导入，必须用 `import` 语法。
2. **tsx 在 CJS 模式下无法解析该包**，需要在 `package.json` 中设置 `"type": "module"`。
3. **ESM 中没有 `__dirname`**，需用 `import.meta.dirname` 替代。
4. **首次连接时本地库为空**，引擎会自动从远程 bootstrap（拉取全部数据）。如果先用 `connect({path})` 创建了空表再连接同步引擎，pull 会因页面不一致报错。正确做法是直接 `connect({path, url, authToken})` 首次运行时让引擎引导。
5. **token 必须是数据库级别的读写 token**，平台管理类 token 访问数据库接口会返回 401。

---

## 二、目录结构

```
ts_sync/
├── winddata_sync.ts    # TypeScript 主程序（推荐使用）
├── winddata_sync.mjs   # 等价的纯 JavaScript/ESM 版本（无需编译）
├── verify.mjs          # 端到端验证脚本（写入 → push → pull → 确认）
├── package.json        # npm 项目定义
├── package-lock.json   # 依赖锁定
├── tsconfig.json       # TypeScript 编译配置
└── node_modules/       # 依赖（git 忽略）
```

---

## 三、各文件说明

### 3.1 `winddata_sync.ts` — TypeScript 主程序

**行数**：279 行

**用途**：读写本地 `winddata.db` 并与 Turso Cloud 同步的完整工具。

**依赖**：
- `@tursodatabase/sync` — Turso 同步引擎 SDK
- `dotenv` — 加载 `.env` 文件
- Node.js 内置 `path`、`fs`

**命令列表**：

| 命令 | 说明 |
|---|---|
| `init` | 只创建 4 张表结构（不连接远程） |
| `write` | 写入测试数据并 push 到远程 |
| `read` | 读取本地数据，显示各表行数和样本行 |
| `pull` | 从远程 pull 改动并显示结果 |
| `sync` | push + pull 完整同步 + checkpoint |
| `stats` | 查看同步统计信息 |

**核心流程**：

1. 加载 `.env`（从项目根目录）
2. 解析 `LOCAL_DB_PATH` 为绝对路径
3. 根据命令创建 `connect()` 连接（`init`/`read` 不带 url，其余带 url + authToken）
4. 执行对应操作
5. 关闭连接

**关键代码**：

```ts
// 连接（带同步）
const db = await connect({
  path: LOCAL_DB_PATH,
  url: TURSO_URL,
  authToken: TURSO_AUTH_TOKEN,
});

// 写入
const insert = await db.prepare(
  "INSERT OR REPLACE INTO wind_consensus_snapshots (code, date, payload) VALUES (?, ?, ?)",
);
await insert.run(testCode, testDate, testPayload);

// 推送
await db.push();

// 拉取
const changed = await db.pull();

// checkpoint（同步库必须手动调用，否则 WAL 无限增长）
await db.checkpoint();

// 统计
const stats = await db.stats();
```

### 3.2 `winddata_sync.mjs` — 纯 JavaScript/ESM 版本

**行数**：271 行

**用途**：与 `winddata_sync.ts` 完全等价，不依赖 TypeScript 编译器，直接用 `node` 运行。

**与 TypeScript 版的区别**：
- 没有类型注解（`string`、`number` 等）
- `TABLES` 是普通数组而非 `as const`
- 函数参数没有类型声明
- `showSampleRows` 中 `stmt.all(limit)` 直接传参而非 `stmt.all(...[limit])`

**运行方式**：

```bash
node winddata_sync.mjs sync
```

### 3.3 `verify.mjs` — 端到端验证脚本

**行数**：59 行

**用途**：验证写入 → push → pull 的完整链路是否正常。

**验证内容**：
1. 用只读连接确认本地有写入的行（`date='2026-12-09'`）
2. 用同步连接 pull，确认远程也有该行
3. 显示各表行数
4. 显示同步统计

**运行方式**：

```bash
node verify.mjs
```

**输出示例**：

```
=== 本地验证: 2026-12-09 写入的行 ===
[
  {
    "code": "sh600519",
    "date": "2026-12-09",
    "p": "{\"consensus\":{\"rating\":\"买入\",\"target_price\":2000},\"error\":\"\"}"
  }
]

=== Pull 验证 ===
pull 结果: 有变化
  wind_consensus_snapshots: 18 行
  wind_moneyflow_snapshots: 32 行
  wind_risk_snapshots: 18 行
  wind_technical_snapshots: 24 行

远程可见的 2026-12-09 行: [{"code":"sh600519","date":"2026-12-09"}]
```

### 3.4 `package.json` — npm 项目定义

```json
{
  "name": "ts_sync",
  "version": "1.0.0",
  "type": "module",
  "dependencies": {
    "@tursodatabase/sync": "^0.8.4",
    "dotenv": "^18.0.10"
  },
  "devDependencies": {
    "tsx": "^4.23.15",
    "typescript": "^7.0.2"
  }
}
```

**关键点**：
- `"type": "module"` — 必须设置，否则 tsx 无法用 ESM 模式解析 `@tursodatabase/sync`
- `@tursodatabase/sync` 0.8.4 — 与 Python 版 `pyturso` 0.8.4 同版本
- `tsx` — 用于直接运行 `.ts` 文件，无需预编译

### 3.5 `tsconfig.json` — TypeScript 编译配置

```json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "ESNext",
    "moduleResolution": "bundler",
    "esModuleInterop": true,
    "strict": true,
    "skipLibCheck": true,
    "outDir": "./dist",
    "rootDir": "."
  },
  "include": ["*.ts"]
}
```

**关键点**：
- `module: "ESNext"` + `moduleResolution: "bundler"` — 适配 `@tursodatabase/sync` 的 ESM 导出
- `strict: true` — 严格模式
- `skipLibCheck: true` — 跳过依赖包的 `.d.ts` 类型检查（避免 `@tursodatabase/serverless` 的 exports 问题）

### 3.6 `package-lock.json` — 依赖锁定

npm 自动生成，记录所有依赖的精确版本和哈希，确保可复现安装。

---

## 四、测试验证结果

### 4.1 测试环境

| 项目 | 值 |
|---|---|
| 操作系统 | Ubuntu 24 (linux 7.0.0-44-generic x64) |
| Node.js | v20.18.0 |
| npm | 10.8.2 |
| `@tursodatabase/sync` | 0.8.4 |
| 远程库 | `libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io` |

### 4.2 测试步骤与结果

| 步骤 | 命令 | 结果 |
|---|---|---|
| 1. 初始化表结构 | `npx tsx winddata_sync.ts init` | ✅ 4 张表创建成功 |
| 2. 首次同步（空本地 → 引导） | `npx tsx winddata_sync.ts sync` | ✅ 从远程拉取 92 行（consensus 18, moneyflow 32, risk 18, technical 24） |
| 3. 写入测试数据 | `npx tsx winddata_sync.ts write` | ✅ 写入 sh600519 @ 2026-12-09，push 成功 |
| 4. 读取本地 | `npx tsx winddata_sync.ts read` | ✅ 本地可见写入行 |
| 5. Pull 验证 | `node verify.mjs` | ✅ 远程也有 2026-12-09 行 |
| 6. 完整同步幂等 | `npx tsx winddata_sync.ts sync` | ✅ 无变化，幂等 |
| 7. 查看统计 | `npx tsx winddata_sync.ts stats` | ✅ 统计正常 |

### 4.3 同步统计（最终状态）

```
cdc_operations:    0
main_wal_size:    0 bytes
revert_wal_size:  32992 bytes
last_pull:        1796796880
last_push:        1796796867
revision:         {"generation":999999999999999994,"wal_fragment_no":2}
network_sent:     0 bytes
network_recv:     0 bytes
```

---

## 五、使用指南

### 5.1 安装依赖

```bash
cd ts_sync
npm install
```

### 5.2 运行命令

```bash
# TypeScript 版（推荐）
npx tsx winddata_sync.ts sync

# 纯 JS 版
node winddata_sync.mjs sync

# 可用命令
npx tsx winddata_sync.ts init     # 创建表结构
npx tsx winddata_sync.ts write     # 写入测试数据并 push
npx tsx winddata_sync.ts read     # 读取本地数据
npx tsx winddata_sync.ts pull     # 从远程 pull
npx tsx winddata_sync.ts sync     # push + pull 完整同步
npx tsx winddata_sync.ts stats    # 查看同步统计
```

### 5.3 注意事项

1. **首次使用直接 `sync`**，不要先 `init` 再 `sync`。引擎首次连接会自动从远程 bootstrap 本地库。
2. **同一时刻只能有一个进程打开本地库**（文件锁）。同步和写入不能并发。
3. **同步库禁用了自动 checkpoint**，程序在 `sync` 和 `write` 命令末尾会调用 `checkpoint()`。
4. **`.env` 中的 token 必须是数据库读写 token**，平台管理类 token 会返回 401。用 `turso db tokens create winddata` 生成。
5. **本地库旁边会生成附属文件**（`winddata.db-info`、`winddata.db-wal` 等），这些是同步引擎必需的，不要删除。
6. **网络偶发超时**，程序遇到网络错误会退出，重跑即可。

---

## 六、与 Python 版的关系

项目根目录下的 `winddata_sync.py` 是 Python 版同步工具（基于 `pyturso`），功能更完善：

- 自动收编外部程序的写入
- 首次运行自动备份
- 状态文件跟踪
- 23 个测试场景

`ts_sync/` 是 TypeScript 版的简化示例，核心演示了 `@tursodatabase/sync` SDK 的用法。两者操作同一个本地库和远程库。

---

## 七、文件清单

| 文件 | 行数 | 说明 |
|---|---|---|
| `winddata_sync.ts` | 279 | TypeScript 主程序 |
| `winddata_sync.mjs` | 271 | 纯 JavaScript/ESM 版本 |
| `verify.mjs` | 59 | 端到端验证脚本 |
| `package.json` | 22 | npm 项目定义 |
| `tsconfig.json` | 13 | TypeScript 配置 |
| `package-lock.json` | — | 依赖锁定（npm 自动生成） |
