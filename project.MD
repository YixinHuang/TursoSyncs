# TursoSyncs 项目工作记录

- 记录日期：2026-12-06
- 项目路径：`/Users/huang/zcode/TursoSyncs`
- 记录范围：本地数据库 `data/winddata.db` 的结构分析；Turso 本地与远程数据库同步机制的调研与实测；同步程序 `winddata_sync.py` 的设计、实现与测试
- 当前状态：同步程序已完成，209 项检查全部通过；已在真实的本地库上用最终代码运行过 `download` 和 `upload`，本地与远程内容都与原始文件逐行一致；`.env` 里的 token 已换成数据库的读写 token；所有改动都没有提交 git

本文中“已核实”“已实测”表示在本次工作中实际运行、查询或阅读确认过；“推断”“未验证”会单独标明。

## 摘要

1. 本地库 `data/winddata.db` 是一个万得数据的按日快照库：4 张表列结构完全相同，主键为 `(code, date)`，真正的数据在 `payload` 列的 JSON 里，共 90 行。
2. 远程库 `winddata` 是本地库的一份副本。已逐行核实：远程 4 张表的每一行、每个值都与本地原始文件一致。
3. 同步程序是 `winddata_sync.py`，两个命令：`download` 上传本地改动并下载远程更新，`upload` 只上传。按 Turso 文档 Offline-first writes 的方式使用 `pyturso` 0.8.4，连接时 `bootstrap_if_empty=False`。
4. 关键发现：同步引擎只上传“通过同步连接写入”的改动。现有的写入程序不需要修改，工具每次运行时先把外部写入的变化“收编”成引擎认可的本地改动，再推送。
5. 视图和触发器完全不经过同步引擎（创建和删除都不记录），工具用同一个 token 直接在远程库上执行这两类对象的 SQL。
6. 原先 `.env` 里的 token 是平台管理类的，访问数据库会返回 401，已用 `turso db tokens create winddata` 重新生成并写入。
7. 原始本地库有两份一模一样的备份：`data/winddata.backup.db`（手工备份）和 `data/winddata.db.before-first-sync.bak`（工具首次运行时自动备份）。

---

## 一、本地数据库结构分析

本节记录的是 2026-12-06 分析时（运行同步工具之前）的状态。现在 `data/` 下的文件见 3.6。

### 1.1 物理信息

| 项目 | 值 |
|---|---|
| 路径 | `data/winddata.db` |
| 大小 | 331,776 字节（324 KB，81 页 × 4096 字节） |
| 最后修改 | 2026-11-30 05:36 |
| SHA-256 | `67d0038f1e4c02365f2ec65ce7fcb76d1210f33c7bd3dc03d3db7554a6e68e4d` |
| 编码 | UTF-8 |
| 日志模式 | WAL（文件头读写版本均为 2），目录下没有 `-wal`、`-shm` 文件 |
| 最后写入的 SQLite 版本 | 3.49.2（文件头版本号 3049002） |
| `user_version` / `application_id` | 0 / 0 |
| 空闲页 | 0 |
| 完整性检查 | `PRAGMA integrity_check` 结果为 ok |

库内对象：

- 4 张表，没有视图、触发器、外键。
- 索引只有 4 个，都是各表复合主键自带的自动索引（`sqlite_autoindex_<表名>_1`）。
- 共 90 行，7 个代码，快照日期为 2026-11-21 至 2026-11-29。
- 仓库里没有任何源码引用这些表，以下结论全部来自库内数据。

### 1.2 表结构

四张表的 DDL 完全一样，只有表名和 `payload` 的注释不同：

```sql
CREATE TABLE wind_consensus_snapshots (
  code       TEXT NOT NULL,   -- 小写市场前缀 + 代码，如 sh600519、hk00100
  date       TEXT NOT NULL,   -- 快照日期（抓取当天的自然日），YYYY-MM-DD
  payload    TEXT NOT NULL,   -- JSON 文本
  created_at TEXT DEFAULT (datetime('now', 'localtime')),  -- 写入时间
  PRIMARY KEY (code, date)    -- 每个代码每天最多一行
);
```

| 表 | payload 内容 |
|---|---|
| `wind_consensus_snapshots` | JSON：`WindConsensusData`（万得 MCP 机构一致预期） |
| `wind_moneyflow_snapshots` | JSON：`WindMoneyFlowData`（万得 MCP 资金面数据） |
| `wind_risk_snapshots` | JSON：`{ tables }`（万得 MCP 风险指标表） |
| `wind_technical_snapshots` | JSON：`stock_get_technical_analysis` 返回 |

`payload` 列是普通 `TEXT`，没有 `json_valid` 约束，JSON 的结构完全由写入方决定。分析时 90 行的 JSON 全部能正常解析。

### 1.3 数据概况

**各表概况**

| 表 | 行数 | 代码数 | 有快照的日期 | payload 顶层键 | payload 长度（字符，最小 ~ 最大） |
|---|---|---|---|---|---|
| `wind_consensus_snapshots` | 17 | 6 | 11-21、11-22、11-28 | `consensus`、`error` | 58 ~ 2928 |
| `wind_moneyflow_snapshots` | 31 | 7 | 11-21、11-22、11-23、11-28、11-29 | `moneyflow`、`error` | 922 ~ 1925 |
| `wind_risk_snapshots` | 18 | 6 | 11-21、11-23、11-28 | `tables`、`error` | 182 ~ 8201 |
| `wind_technical_snapshots` | 24 | 6 | 11-21、11-23、11-25、11-28 | `data`、`error` | 2654 ~ 2939 |

**快照日期分布（各表行数）**

| 日期 | 星期 | consensus | moneyflow | risk | technical |
|---|---|---|---|---|---|---|
| 2026-11-21 | 六 | 5 | 6 | 6 | 6 |
| 2026-11-22 | 日 | 6 | 6 | 0 | 0 |
| 2026-11-23 | 一 | 0 | 6 | 6 | 6 |
| 2026-11-25 | 三 | 0 | 0 | 0 | 6 |
| 2026-11-28 | 六 | 6 | 6 | 6 | 6 |
| 2026-11-29 | 日 | 0 | 7 | 0 | 0 |

快照不是每个交易日都有，中间有断档（11-24、11-26、11-27 没有），并且包含周末。

**代码清单与各表行数**

| 代码 | 名称 | 类型 | consensus | moneyflow | risk | technical |
|---|---|---|---|---|---|---|
| `hk00100` | MINIMAX-W | 港股 | 3 | 5 | 3 | 4 |
| `hk02513` | 智谱 | 港股 | 3 | 5 | 3 | 4 |
| `sh600519` | 贵州茅台 | A 股 | 3 | 5 | 3 | 4 |
| `sh688111` | 金山办公 | A 股 | 3 | 5 | 3 | 4 |
| `sz159530` | 机器人ETF易方达 | 深交所 ETF | 2 | 5 | 3 | 4 |
| `sz159636` | （库内没有它的名称） | 深交所基金 | 0 | 1 | 0 | 0 |
| `sz300253` | 卫宁健康 | A 股 | 3 | 5 | 3 | 4 |

名称取自技术面 payload 里的 `证券简称`。`sz159636` 只在资金面表有 1 行（11-29）。

**payload 的重复情况（按字符串完全相同来算）**

| 表 | 行数 | 内容不同的 payload 数 |
|---|---|---|
| `wind_consensus_snapshots` | 17 | 16 |
| `wind_moneyflow_snapshots` | 31 | 23 |
| `wind_risk_snapshots` | 18 | 18 |
| `wind_technical_snapshots` | 24 | 21 |

### 1.4 payload 内部结构

**一致预期** `wind_consensus_snapshots`

```
consensus              对象；抓取失败时为 null
├─ wind_code            Wind 格式代码，如 600519.SH
├─ rating               综合评级，如 "买入-"
├─ rating_count         参与评级的机构数
├─ target_price         一致目标价
├─ current_price        现价
├─ upside               目标价相对现价的空间（%）
├─ forecast             对象，键名形如 "2026年预测归母净利润"，共 33~36 个键
│     营业收入 / 归母净利润 / EBITDA：带单位的字符串（"… 百万元"，港股为 "百万美元"）
│     同比增长率 / EPS / ROE / ROA / PE：数值
└─ details              数组，每项一条研报：日期、研究机构、研究员、评级、前次评级、
                       各年预测营收与净利润及其变化方向；"目标价"、"前次目标价" 是可选键
error                  字符串，可选键；成功时为 ""
```

`forecast` 的键数随代码变化（11-28 快照）：`sh600519` 和 `sh688111` 各 36 个，`hk00100` 35 个（缺 2025年PE），`hk02513` 34 个（缺 2025年EBITDA、2025年PE），`sz300253` 33 个（缺 2026~2028 年的 ROA）。

`details` 在 11-28 快照里：4 只股票各有 5 条，`sz300253` 为空数组（只有 1 家机构评级）。

**资金面** `wind_moneyflow_snapshots`

```
moneyflow
├─ wind_code, trade_date, trade_time
└─ sections             对象，键是板块名，随市场和品种变化
   ├─ 成交活跃度         所有代码都有
   ├─ 主力资金           所有代码都有
   ├─ 融资融券           A 股（个股和基金）
   ├─ 陆股通             仅 A 股个股
   ├─ 基金机构持仓       仅 A 股个股
   ├─ 十大流通股东变化   仅 A 股个股
   ├─ 港股通             仅港股
   ├─ 全球股东持仓       仅港股，且只在个别快照出现
   └─ 股东行为           只在 sz300253 的部分快照出现
error                  字符串，可选键
```

板块内部有三种形状：

- **表格型**：`{字段: [列名], 最近5日: [[一行数据]], 近20日: {指标: 值}}`。十大流通股东变化、全球股东持仓没有 `近20日`，基金机构持仓多一个 `报告期`。
- **扁平对象**：陆股通，键为日期、区间净买入量、持股数量、持股占比、市值变化。
- **对象数组**：股东行为，每项为日期、类型、回购金额。

**风险指标** `wind_risk_snapshots`

```
tables                  数组，每项是一张列式表
├─ category             系统性风险、收益质量（所有代码都有）；
│                       波动与损失（仅 sz159530、hk02513，各 100 行，所以这两者 payload 特别大）
├─ columns              列名数组，每个代码的列不完全相同（4~9 列）
└─ rows                 行数组，每行与 columns 按位置对齐，单元格可能是 null
error                  字符串，可选键
```

**技术面** `wind_technical_snapshots`

```
data.技术面数据
├─ tool, 入参{windCode}, 复权方式, 交易日期, 交易时间, 证券代码, 证券简称
├─ 趋势分析             价格表现、区间涨跌幅、均线系统、MACD、OBV
├─ 动能指标             KDJ、RSI、CCI
├─ 波动与通道           BOLL、ATR
├─ 关键价位             近 20/60/250 日最高价、最低价，近 250 日最大回撤
└─ 乖离率与心理线       只在 11-28 的 5 个代码上出现，ETF 没有
error                  字符串，可选键
```

8 个指标块（均线系统、MACD、OBV、KDJ、RSI、CCI、BOLL、ATR）形状统一，都是 `{字段, 最近5日, 技术特征}`。价格表现是 `{字段, 最近5日, 近20日}`；区间涨跌幅和关键价位是扁平对象。港股缺少 250 日涨跌幅和年初至今涨跌幅。

### 1.5 使用注意点

- **`error` 键是后来才加的**：一致预期从 11-22 起带这个键；资金面和风险从 11-23 起；技术面在 11-23 当天新旧各一半（3 行没有、3 行有），11-25 起才有。读取时应把它当可选键。
- **失败行只看 `error` 是否有文字**：全库只有 2 行失败，都是 `sz159530` 的一致预期，报错为“159530.SZ不是一个有效的股票代码”，此时 `consensus` 为 null。同一代码在另外三张表里都有数据。
- **有两种日期**：`date` 是抓取的自然日，payload 里的 `trade_date` 或 `交易日期` 才是数据所属交易日。非交易日的快照重复上一交易日的内容。
- **同一交易日的两份快照也不完全一致**：`hk00100` 的 11-28 和 11-29 快照都是 `trade_date` 11-27，但主力资金的行数和累计值不同。
- **数字格式不统一**：一致预期的营收、净利润、EBITDA 是带单位的字符串，需要去掉单位才能计算。JSON 数值有时是整数有时是小数（如 `current_price` 13 行是小数、2 行是整数），应一律按实数处理。
- **键名不能写死**：`forecast` 的键数随代码在 33 到 36 之间变化；港股通 `近20日` 的键名里嵌着期数（近16期、近17期）；风险表的列每个代码都不同。应先读 `字段` 或 `columns` 再取值。
- **代码格式有两种**：列里是 `sh600519`，payload 里是 `600519.SH`，关联时要转换。
- 所有行的 `created_at` 日期都与 `date` 相同。

### 1.6 取数示例

以下查询已实际跑通，取出每个代码最新快照的评级和目标价：

```sql
SELECT t.code, t.date,
       json_extract(t.payload, '$.consensus.rating')      AS rating,
       json_extract(t.payload, '$.consensus.target_price') AS target_price,
       COALESCE(json_extract(t.payload, '$.error'), '')   AS error
FROM wind_consensus_snapshots t
WHERE t.date = (SELECT MAX(date) FROM wind_consensus_snapshots r WHERE r.code = t.code);
```

### 1.7 分析方法

- 全程只读，没有对数据库做任何写入。分析前后 `data/` 目录下都只有 `winddata.db` 一个文件，SHA-256 前后一致。
- 打开方式是 `sqlite3 'file:data/winddata.db?immutable=1'`。直接用 `sqlite3 -readonly` 打开会报 `unable to open database file`，推测是这个库是 WAL 模式、只读打开需要创建 `-shm` 文件而被环境阻止。
- JSON 结构用 SQLite 的 `json_each`、`json_extract` 和一段 Python 遍历脚本梳理，数组下标已折叠。

---

## 二、Turso 同步机制

### 2.1 阅读的文档

| 文档 | 链接 |
|---|---|
| Sync / Usage（本次学习的主题页） | https://docs.turso.tech/sync/usage |
| Sync / Conflict Resolution | https://docs.turso.tech/sync/conflict-resolution |
| Sync / Checkpoint | https://docs.turso.tech/sync/checkpoint |
| Sync / Partial sync | https://docs.turso.tech/sync/partial |
| Sync / Local Sync Server | https://docs.turso.tech/sync/local-sync-server |
| SDK / Python Quickstart | https://docs.turso.tech/sdk/python/quickstart |
| SDK / Python Reference | https://docs.turso.tech/sdk/python/reference |
| TursoDB / Change Data Capture | https://docs.turso.tech/tursodb/cdc |
| CLI / `turso db create` | https://docs.turso.tech/cli/db/create |
| CLI / `turso group update` | https://docs.turso.tech/cli/group/update |
| 源码（`tursodatabase/turso`，`main` 分支） | https://github.com/tursodatabase/turso |

Usage 页是完整读取的；Conflict Resolution、Checkpoint、Local Sync Server 三页读取了全文；Partial sync、Python Quickstart、CDC 三页只拿到了工具生成的摘要。

### 2.2 机制要点（来自文档）

**基本模型**

- 启用同步需要三要素：本地文件路径、远程 URL、auth token（用 `turso db tokens create <db>` 生成）。
- 三种语言的 SDK：TypeScript `@tursodatabase/sync`、Python `turso.sync`（包名 `pyturso`）、Go `turso.tech/database/tursogo`。
- 所有读写都发生在本地，由程序显式调用 `push()` 和 `pull()`。文档称它是 `@libsql/client` Embedded Replicas 中 `offline: true` 的现代等价物。

**首次连接**

- 默认情况下本地库会自动从远程引导（bootstrap），所以首次连接时远程必须可达。
- 设 `bootstrap_if_empty=False` 可以跳过引导，之后用 `pull()` 引导。

**`push()`**

- 把本地改动以逻辑语句推到远程。
- 冲突策略是“后 push 的一方获胜”：两个客户端改了同一行，最终以最后一次 push 为准。
- 文档示例都是先 `commit()` 再 `push()`。

**`pull()`**

- 拉取远程改动并应用到本地，返回布尔值表示是否有变化。
- 如果本地有未推送的改动，会按三步处理：回滚到上次同步的状态，应用远程改动，把本地改动重放上去。整个过程是原子的，失败时数据库保持原状。
- 刚 push 过之后再 pull，仍可能返回“有变化”，这是服务端的冲突解决帧。
- `long_poll_timeout_ms` 可让服务端在有变化前等待，避免空回复。

**`checkpoint()`**

- 同步库禁用了自动 checkpoint，必须手动调用，否则 WAL 无限增长。
- 建议时机：批量插入之后、按固定周期、`stats().main_wal_size` 过大时。

**`stats()`**

- 字段：`cdc_operations`、`main_wal_size`、`revert_wal_size`、`network_received_bytes`、`network_sent_bytes`、`last_pull_unix_time`、`last_push_unix_time`、`revision`。

**部分同步（实验性）**

- 不下载整个文件，查询用到哪些页面再按需拉取。
- 两种引导方式：前缀引导（下载文件开头 N 字节，如 128 KiB）、查询引导（下载某条 SQL 触及的页面）。
- 可调项：段大小（默认 128 KiB）和预取。Python 参数名是 `partial_sync_experimental`。

**本地同步服务器**

- `tursodb ./server.db --sync-server 0.0.0.0:8080` 启动，客户端连 `http://localhost:8080`，不需要 token。
- 与 Turso Cloud 使用同一套同步协议，用于本地开发和测试。

**Change Data Capture（与同步的关系）**

- CDC 把提交的数据变更记录到 `turso_cdc` 表，用 `PRAGMA capture_data_changes_conn('full')` 开启。
- 同步的 `push()` 发送的就是 CDC 记录的逻辑操作。

**CLI 开关**

- `turso db create` 和 `turso group update` 的文档里都没有与同步、CDC 相关的开关，同步不需要在数据库或组上单独启用。
- `turso db create` 支持 `--from-file`（从本地 SQLite 兼容文件创建数据库）。

### 2.3 阅读源码得到的结论，以及实测核对的结果

来源是 `main` 分支，可能领先于已发布的 0.8.4。原先是只读代码得出的推断，现在都已在 0.8.4 上实测。

| 阅读源码的结论 | 实测结果 |
|---|---|
| `bootstrap_if_empty=True` 时，本地没有同步元数据就直接把远程页面写进本地文件，原有内容不保留 | 工具用的是 `False`，不走这条路。实测 `False` 时连接不联网、不改本地内容，第一次 `pull()` 才引导 |
| 页面协议下延迟引导可能报 `wait_changes_from_remote does not support replace-base page streams yet` | 没有出现。Turso Cloud 用的是页面协议（`remote_pull_protocol: "pages"`），第一次 `pull()` 在本地为空和非空时都正常完成 |
| `libsql://` 和 `turso://` 都转成 `https://` | 已核实，工具直接访问远程时用了同样的转换 |
| 同步会在本地库旁边生成附属文件 | 已核实，实际出现的文件见 3.5 |
| 只有通过同步连接写入的改动才会被推送 | 已核实，并且补充了一个重要细节：带回远程更新的 `pull()` 会把这些未跟踪的本地改动冲掉 |

### 2.4 环境核实

| 项目 | 结果 |
|---|---|
| 机器 | Intel Mac（i7-8850H，x86_64），macOS darwin 24.6.0 |
| `turso` CLI | v1.0.34，位于 `~/.turso/turso` |
| 系统 Python | 3.9.6（`/usr/bin/python3`），不满足 `pyturso` 的要求 |
| uv | 已安装（`~/.local/bin/uv`），版本 0.12.19 |
| 项目虚拟环境 | `.venv/`，Python 3.12.14（`.python-version` 指定 3.12） |
| 已安装的包 | `pyturso` 0.8.4、`python-dotenv` 1.2.4、`typing-extensions` 4.16.0 |
| Node | v24.17.0（WPS 灵犀自带的 portable-node），npm 11.13.0 |
| `@tursodatabase/sync`（npm） | 最新 0.8.4，预编译平台没有 darwin-x64，不能在这台机器上直接用 |

两点补充：

- `turso` 不在 agent 所用 shell 的 `PATH` 里，需要用绝对路径，或先执行 `export PATH="$HOME/.turso:$PATH"`。工具本身不依赖这个 CLI，只有测试和诊断用到。
- 本机网络偶发 TLS 握手超时和 SSL EOF（完整跑一遍测试会遇到 3～5 次）。工具会自动重试：`push()` 和 `pull()` 遇到网络错误时隔 2 秒、5 秒各换连接再试一次，直接访问远程最多试 3 次。仍然失败才以退出码 2 结束，重跑即可。

### 2.5 远程库现状

`turso db show winddata` 的结果（全部测试和真实库同步之后）：

| 项目 | 值 |
|---|---|
| 名称 | `winddata` |
| URL | `libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io` |
| ID | `01a2493b-6801-732b-aa68-4c8564d3ddd5` |
| Group | `maingroup` |
| 位置 | `aws-ap-northeast-1`（primary） |
| 大小 | 340 kB |
| 类型 | SQLite |
| Bytes Synced | 32 MB（测试期间同步的数据量） |
| Archived / Is Schema / Delete Protection | No / No / No |

与本地原始文件的比对（已核实）：

- 用户对象相同：4 张表和 4 个自动索引，没有别的对象。
- 四张表逐行比对，每一个值都相同，没有多出来的行。比对用了两种方式：独立的同步客户端 pull 之后计算指纹，以及工具通过 HTTP 接口直接读取。
- 远程上另有引擎的内部表 `turso_sync_last_change_id`。
- 测试期间在远程创建过的所有测试对象和测试行都已清除，并由测试套件最后一项 `CLEAN` 核对过。

### 2.6 实测得到的引擎行为（pyturso 0.8.4，Turso Cloud）

这些结论来自十几个实验和 23 个测试场景，是同步程序设计的依据。

**连接与引导**

1. `connect(..., bootstrap_if_empty=False)` 不联网，离线也能打开本地库。打开后会建出引擎的内部表（`turso_cdc`、`turso_cdc_version`、`__turso_internal_seq___turso_internal_autoincrement_turso_cdc`、`sqlite_sequence`），并生成附属文件。
2. 第一次 `pull()` 完成引导，把远程状态写到本地。本地库为空和非空都可以。
3. 本地库从没接触过引擎时，先 `push()` 再 `pull()` 也可以（场景 S15、S22）。

**哪些改动会被上传**

4. 只有通过同步连接写入的改动才会被 `push()` 上传。普通 `sqlite3` 写入的改动不会上传。
5. `pull()` 带回远程更新时，会把这些未被跟踪的本地改动冲掉；远程没有新变化时，`pull()` 是空操作，不动它们。
6. 引擎记录并同步的 DDL：`CREATE TABLE`、`CREATE INDEX`、`DROP TABLE`、`DROP INDEX`。不记录的：`CREATE VIEW`、`DROP VIEW`、`CREATE TRIGGER`、`DROP TRIGGER`。不管对象是 pull 下来的，还是同一个会话里建的，都一样（实验 X）。

**删对象、删行时的坑**

7. 引擎把跟踪到的 `DROP TABLE` / `DROP INDEX` 原样推给远程，`IF EXISTS` 不保留。远程没有这个对象时 `push()` 在服务端报错。反过来，对象在本地已经不存在时，引擎执行 `DROP` 是空操作，什么也不记录。
8. 被外部程序删掉的行，引擎再执行 `DELETE` 匹配不到行，什么也不记录。先补一行只含主键和占位值的空壳再删，远程上这一行才会被删掉（实验 D）。

**会话与稳定性**

9. 关掉引擎、用普通 `sqlite3` 改文件、再打开引擎并在同一个会话里 `checkpoint()`，会留下损坏的元数据（salt 为空而 watermark 大于 0），之后的运行报 `unable to checkpoint synced portion of WAL`。所以一次运行只开一个引擎会话，需要普通 `sqlite3` 做的调整都放在会话开始之前。
10. 刚做完结构调整，同一个会话里 `push()` 偶尔失败，报服务端的 SQL 解析错误；换一个新会话重推同样的改动就能成功。工具遇到这种错误会自动重连重试一次。
11. 同一时刻只能有一个进程打开本地库（文件锁）。写入程序和同步不能并发。
12. 冲突时后 push 的一方获胜。工具总是先 push 再 pull，所以同一行两边都改过时，本地这一版是最终结果。

**在远程绕过引擎直接改动**

13. 用 `turso db shell` 或 HTTP 接口直接改远程（行、索引、视图、触发器都试过），`pull()` 能取到，之后的 `push()` 也不受影响。
14. HTTP 接口是 `POST /v2/pipeline`，请求体是 `{"requests": [{"type": "execute", "stmt": {"sql": ..., "args": [], "named_args": []}}, {"type": "close"}]}`，结果在 `results[].response.result`，错误在 `results[].error.message`。一批语句不是原子的：后面的语句失败时，前面的已经生效。

### 2.7 token：原来那个为什么不能用，怎么换的

- 用户最初写进 `.env` 的 token 是平台管理类的（解码 JWT 看到 group、org 和 `db:create` 之类的 scopes，没有绑定到具体数据库）。用它访问数据库接口，同步引擎返回 `401 invalid JWT token`（实验 E1）。
- 用 `turso db tokens create winddata` 重新生成了一个数据库的读写 token（claims 是 `a: rw`，`id` 等于 `winddata` 的 ID），写回 `.env` 的 `TURSO_AUTH_TOKEN`。之后同步和直接访问都正常。
- 旧 token 保留在 `.env` 的两行注释里（“旧 token：平台/管理类，无法用于访问数据库（数据库接口返回 401），保留备查”）。
- 两个 token 的值都没有打印过，也没有写进任何文档或日志。

### 2.8 同步三要素的配置

三要素在项目根目录的 `.env` 里（2026-12-06 19:11 更新，共 3 个变量和 2 行注释，1069 字节）：

| 变量 | 含义 | 值 |
|---|---|---|
| `LOCAL_DB_PATH` | 本地文件路径 | `./data/winddata.db` |
| `TURSO_URL` | 远程 URL | `libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io` |
| `TURSO_AUTH_TOKEN` | auth token | 数据库读写 token，值没有打印（见 2.7） |

- `.env` 已被 `.gitignore` 忽略，没有被 git 跟踪（已用 `git check-ignore` 核实）。
- `LOCAL_DB_PATH` 是相对路径。工具以项目根目录为基准解析它，所以不用先 `cd` 到项目根目录。
- 已经存在的环境变量优先于 `.env`，所以可以用环境变量临时把 `LOCAL_DB_PATH` 指到别处。测试就是这样做的。

### 2.9 对本项目的关键结论

1. **写入程序不需要修改。** 只要它在同步工具运行的时候没有开着库，工具就能把它写的改动收编并上传。
2. **首次运行前要备份本地库。** 工具现在会自动做这件事。
3. **同步之后本地库多了引擎的内部表和附属文件。** 普通 `sqlite3` 仍然可以正常读写，完整性检查为 ok。
4. **视图和触发器要靠直接访问远程库。** 所以 token 必须能直接访问这个数据库。

---

## 三、同步程序 winddata_sync.py

### 3.1 交付物

| 文件 | 说明 |
|---|---|
| `winddata_sync.py` | 同步工具，1155 行，只依赖 `pyturso` 和 `python-dotenv` |
| `tests/sync_scenarios.py` | 集成测试，723 行，手工运行 |
| `pyproject.toml`、`uv.lock`、`.python-version` | uv 项目定义，Python 3.12 |
| `.gitignore` | 追加了 `.venv/`、`__pycache__/`，以及引擎和工具在库旁边生成的文件 |
| `.env` | token 已更换（见 2.7） |

### 3.2 用法

```bash
uv run winddata_sync.py download    # 上传本地改动，并下载远程更新
uv run winddata_sync.py upload      # 只上传本地改动
```

配置读取项目根目录的 `.env`（见 2.8）。`uv run` 会自动使用项目的虚拟环境。

| 退出码 | 含义 |
|---|---|
| 0 | 成功 |
| 2 | 网络问题（工具已经自动重试过），没有丢数据，联网后重新运行同样的命令即可 |
| 1 | 其他错误，提示里带着原始的错误信息 |

关于 `download` 的语义：它的作用是“同步”，不是单纯的“用远程覆盖本地”。如果本地有还没上传的改动，它先上传再下载，所以同一行两边都改过时，本地这一版会成为最终结果。如果确实要让远程覆盖本地，等本地没有未上传的改动时再运行 `download`。

### 3.3 设计：一次运行的流程

核心问题是 2.6 的第 4、5 条：引擎只认自己连接上的写入，而本地库是被别的程序用普通 `sqlite3` 写的。所以工具每次运行做三件事。

**第一步：收编。** 用只读连接读本地库，和上次运行保存的状态比较，找出外部程序做了哪些变化。然后把这些变化通过同步连接重新做一遍，引擎就把它们记成了本地改动。各种变化的处理办法：

| 变化 | 处理办法 |
|---|---|
| 行的新增、修改 | 用 upsert 通过同步连接重写 |
| 行的删除 | 先补一个空壳，再通过同步连接删除（见 2.6 第 8 条） |
| 新表、新索引 | 先用普通 `sqlite3` 删掉，再让引擎重建，引擎只记录“创建” |
| 删除表、删除索引 | 先用普通 `sqlite3` 按旧定义重建一个空壳，再让引擎删除（见 2.6 第 7 条） |
| 表结构变化 | 让引擎删表重建并写回全部行 |
| 索引定义变化 | 让引擎删除再重建 |
| 视图、触发器的增删改 | 不经过引擎，直接在远程库上执行 SQL |

为了让“重建空壳”和“只开一个引擎会话”这两件事同时成立，需要普通 `sqlite3` 做的调整都放在引擎会话开始之前。

**第二步：同步。** 本地有待上传的改动时先 `push()`；`download` 再 `pull()`。先 push 再 pull 有两个原因：本地库被外部程序写过之后，带着未推送的改动直接 `pull()` 可能失败；另外这样本地改动总是先被上传。

**第三步：保存状态。** `checkpoint()`，然后把本地库每一行的指纹和每个对象的定义写进状态文件。

几个保护措施：

- 收编新表之前先把它们的行另存到 `<库名>.sync-new-rows.json`。收编的过程是先删掉本地的新表再由引擎重建，如果中间出错或者进程被打断，这些行不会只存在于内存里。
- 收编提交之后先保存一次状态，再去 `push()`。这样进程在 push 成功之后、保存状态之前被打断，下次运行也不会把已经上传的表当成新表再建一遍。
- `checkpoint()` 失败不算致命错误：同步已经完成，改动留在 WAL 文件里，下次运行会再试。
- 网络错误自动重试：`push()` 和 `pull()` 遇到网络错误时隔 2 秒、5 秒各换一个连接再试；直接访问远程最多试 3 次。
- `push()` 遇到非网络错误时换一个新会话重试一次（见 2.6 第 10 条）。

### 3.4 首次运行

没有状态文件时，工具没有上次运行的记录。它不依赖 `pull()` 会不会覆盖本地（2.6 第 5 条说明这并不可靠），而是：

1. 把本地库备份为 `<库名>.before-first-sync.bak`。已经有这份备份就不再覆盖。
2. 通过 HTTP 接口读取远程库的实际内容（每个对象、每一行），把它当作“上次同步结束时的状态”。
3. 用普通 `sqlite3` 把远程上独有的内容写到本地：表、行、索引、视图、触发器。两边都有的表结构对不上时，本地改成远程的结构，原本地独有的行尽量并回去。
4. 写好状态文件，然后走 3.3 的常规流程。只存在于本地的表、行、对象，在那里被收编成待上传的改动。

规则是**首次运行不做任何删除**：

| 情况 | `upload` | `download` |
|---|---|---|
| 远程有、本地没有的表、行、对象 | 下载到本地 | 下载到本地 |
| 两边都有的行内容不同 | 保留本地这一版并上传 | 采用远程版本 |
| 只存在于本地的表、行、对象 | 上传 | 上传 |
| 本地的表比远程多了列 | 用本地的结构重建远程上的表 | 同左 |
| 本地的表缺远程的列 | 以远程的结构为准，并提示 | 同左 |

远程是空库时，本地的全部内容都作为待上传的改动。本地什么表都没有时，两个命令都先下载。

### 3.5 状态文件与附属文件

同步之后 `data/` 下有这些文件：

| 文件 | 来源 | 说明 |
|---|---|---|
| `winddata.db` | 原有 | 主数据库文件，368,640 字节。多了 5 张引擎内部表，用户数据不变 |
| `winddata.db-info` | 引擎 | 元数据：同步到的版本、回滚 WAL 的 salt 和水位线、远程协议（`pages`） |
| `winddata.db-changes` | 引擎 | 本地待推送的改动 |
| `winddata.db-wal-revert` | 引擎 | pull() 时用来回滚本地改动的 WAL |
| `winddata.db-wal`、`winddata.db-shm` | 引擎 | 普通 SQLite 的 WAL 文件，运行结束后是 0 字节 |
| `winddata.db.syncstate.json` | 工具 | 状态文件：版本号、每个对象的定义和是否在远程上、每张表每一行的指纹，8363 字节 |
| `winddata.db.before-first-sync.bak` | 工具 | 首次运行前的自动备份 |
| `winddata.backup.db` | 手工 | 测试用的原始副本 |

- 自动备份与原文件只有第 1 页的文件头计数器和版本号不同，数据、结构、完整性完全一样。
- 状态文件和附属文件都不能手动删除：删了状态文件，下次按首次运行处理（规则见 3.4，不会丢数据）；删了引擎的元数据，待推送的改动会丢。
- 这些文件都被 `.gitignore` 覆盖。库放在 `data/` 之外时，`.gitignore` 里的 `*.db-info` 等规则同样适用。

### 3.6 在真实本地库上的运行

运行之前核对过：`data/winddata.db` 的 SHA-256 与原始值一致，`data/winddata.backup.db` 相同，没有进程占用。

```
$ uv run winddata_sync.py download
本地库: /Users/huang/zcode/TursoSyncs/data/winddata.db
远程库: libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io
首次运行：本地库已备份为 /Users/huang/zcode/TursoSyncs/data/winddata.db.before-first-sync.bak
首次运行：以远程库当前的内容为基线，不做任何删除（download）
[download] 远程有更新，已拉取到本地，耗时 3.8 秒
完成。状态已保存到 /Users/huang/zcode/TursoSyncs/data/winddata.db.syncstate.json

$ uv run winddata_sync.py upload
本地库: /Users/huang/zcode/TursoSyncs/data/winddata.db
远程库: libsql://winddata-yixinhuang.aws-ap-northeast-1.turso.io
没有需要上传的本地改动
完成。状态已保存到 /Users/huang/zcode/TursoSyncs/data/winddata.db.syncstate.json
```

运行之后的核对（都已通过）：

- 本地 4 张表 90 行与原始文件逐行一致，用户对象与原始文件相同。
- 普通 `sqlite3` 以读写方式打开：完整性 ok，日志模式仍是 wal。
- 引擎元数据正常（salt 有值，watermark 为 109）。
- 状态文件里 4 个对象都标记为已在远程上。
- 远程 4 张表的每一行每个值与原始文件一致，没有多余的对象。

给工具加上网络重试之后，又用最终代码在真实库上各跑了一遍，结果相同：`upload` 仍然没有改动可传；`download` 报“远程有更新”，因为测试期间远程的对象有过增删，引擎把这些版本变化拉了下来，内容没有变化。

### 3.7 测试

**方法**

- 测试对象是工具本身（`uv run winddata_sync.py`），通过子进程运行，和真实使用方式一致。
- 本地库用临时目录里的副本（原始文件复制），**远程是 `.env` 里真实的库**。
- “别的程序写本地库”用普通 `sqlite3` 模拟；“别的客户端改远程”用 `turso db shell` 模拟。
- 每次运行之后检查引擎元数据有没有损坏（salt 为空而 watermark 大于 0 就算失败）。
- 远程命令失败会直接报错，不会静默通过。从 S1 开始的运行会先清理远程，并核对远程结构与原始文件一致。
- 最后一项 `CLEAN` 通过工具本身清理远程，并核对远程的内容和结构与原始文件逐行一致。

**怎么跑**

```bash
uv run python tests/sync_scenarios.py          # 全部场景，约 7 分钟；S22 需要临时空库，没有提供时跳过
uv run python tests/sync_scenarios.py S6 S7    # 只跑指定场景
```

测试需要 `data/winddata.backup.db`（原始副本）和 `turso` CLI。运行期间不要让写入程序写库。

**场景与结果**

| 场景 | 内容 | 结果 |
|---|---|---|
| S1 | 首次运行 `download`，本地与远程内容相同 | 通过。本地和远程都与原始文件逐行一致，没有多余动作，自动生成了备份 |
| S2 | 外部新增一行，`upload` | 通过 |
| S3 | 外部修改一行，`upload` | 通过 |
| S4 | 远程被别的客户端改了，`download` | 通过 |
| S5 | 外部新增一行后直接 `download` | 通过。先上传再下载，两边的行都在 |
| S6 | 外部新建表（含索引），`upload` | 通过 |
| S7 | 外部新建表后 `download` | 通过 |
| S8 | 外部给表加一列，`upload` | 通过。远程按新结构重建，行和索引都在 |
| S9 | 外部删除表，`upload` | 通过。之后 `download` 不会把它带回来 |
| S10 | 视图和触发器 | 通过。创建、表重建后重新创建、修改定义、`download` 之后都保留 |
| S11 | 同一行两边都改了，`download` | 通过。本地这一版胜出 |
| S12 | 连续重复运行 | 通过。没有多余改动，远程行数不变 |
| S13 | 离线 | 通过。退出码 2，本地文件没有变化；联网后重跑成功。离线的首次运行、只有 `pull()` 的离线运行也一样，重试次数符合预期 |
| S14 | 首次运行时本地有远程没有的表，`download` | 通过 |
| S15 | 首次运行时本地有远程没有的表，`upload` | 通过。远程独有的内容也下载到了本地 |
| S16 | 新表还没上传成功就被删 | 通过。远程没有这张表 |
| S17 | 外部删除已上传的行 | 通过 |
| S18 | 删除远程已有的视图和触发器，同一轮还上传新表 | 通过 |
| S19 | 同名对象换类型（表变成视图，再变回表） | 通过 |
| S20 | 首次运行时同一行两边内容不同 | 通过。`upload` 采用本地版，`download` 采用远程版，远程其余行都在本地 |
| S21 | 状态文件丢了，引擎元数据还在 | 通过。没上传过的本地改动被识别并上传 |
| S22 | 远程是空库时的首次运行 | 通过（12 项，单独跑）。需要临时空库，用完已销毁 |
| S23 | 状态文件丢了时的结构变化 | 通过。本地多列、本地缺列、本地独有的索引/视图/触发器 |
| CLEAN | 清理并核对 | 通过。远程与原始文件逐行一致 |

合计 209 项检查，全部通过：项目内的测试套件完整跑一遍是 197 项，S22 单独跑是 12 项。

最后一次完整运行共调用了 58 次工具。其中只有 5 次以退出码 2 结束，都是 S13 和 S16 里故意制造的离线场景，意外失败为 0。运行期间本机的网络出现了好几次 SSL EOF，都被工具的自动重试消化掉了。作为对比，给工具加重试之前，在同样的网络条件下跑同一套测试有 12 项连锁失败。

### 3.8 已知限制

- **每次运行都会读取所有表的全部行**来计算指纹，首次运行还要通过 HTTP 读一遍远程库。现在的库只有 90 行，没有问题；表非常大时会慢。
- **没有主键的表只能按 rowid 跟踪**，删除可能对不上远程的行；首次运行时不逐行比对。
- **同一时刻只能有一个进程打开这个库。** 同步期间不要让写入程序写库，也不要同时运行两个同步。
- **首次运行时如果本地的表比远程旧**（缺列），这个表会改成远程的结构，原本地这一版只在备份里。
- **表上的 CHECK 或 UNIQUE 约束可能不接受占位值**，这时个别行的删除同步不到远程，工具会提示有多少行没同步。
- **只测试过 `pyturso` 0.8.4 和现在的 Turso Cloud。** 引擎或服务端的行为变了，2.6 里的结论需要重新验证。

---

## 四、仓库现状（2026-12-06）

| 文件 | 状态 | 说明 |
|---|---|---|
| `winddata_sync.py` | 新增，未跟踪 | 同步工具 |
| `tests/sync_scenarios.py` | 新增，未跟踪 | 集成测试 |
| `pyproject.toml`、`uv.lock`、`.python-version` | 新增，未跟踪 | uv 项目定义 |
| `.gitignore` | 已暂存，之后又有修改 | 追加了 `.venv/`、`__pycache__/` 和库旁边的附属文件 |
| `.env` | 被 `.gitignore` 忽略，未跟踪 | token 已更换，3 个变量（见 2.8） |
| `project.MD` | 未跟踪 | 本文件 |
| `README.md` | 已跟踪 | 内容是 `// first`，没有改动 |
| `data/` | 被 `.gitignore` 忽略 | 见 3.5 |

- 分支 `main`，只有 1 个提交（`789dc6e first commit`）。本次所有改动都没有提交。
- `.venv/` 和 `__pycache__/` 被 `.gitignore` 忽略。
- 一个小观察：`.gitignore` 里写的是 `.evn.example`，疑似 `.env.example` 的笔误，没有改动。

---

## 五、未做与未验证的事项

**没有做的事**

- 没有修改写入 `winddata.db` 的程序。它的代码不在仓库里，也没有和它一起做过测试。
- 没有提交 git。
- 没有设置定时任务。

**没有验证的事**

- 没有主键的表、含 BLOB 或实数列的表：代码里做了处理，但没有专门的场景测试。
- CHECK 或 UNIQUE 约束导致“补空壳再删”失败的情况：只有代码里的提示，没有实测。
- 进程在 `push()` 成功之后、保存状态之前被强制终止，以及 `checkpoint()` 失败：保护措施已写进代码，没有实测。
- 多个客户端同时写入的压力测试。只测了“同一行两边各改一次”。
- 很大的库上的性能。
- `pyturso` 0.8.4 以外的版本。

---

## 六、下一步建议

1. **接入写入流程。** 写入程序结束之后运行 `uv run winddata_sync.py download`。两者不要同时运行。
2. **决定是否提交。** 建议提交 `winddata_sync.py`、`tests/`、`pyproject.toml`、`uv.lock`、`.python-version`、`.gitignore`。`data/` 和 `.env` 不要提交。
3. **备份可以留一份。** `data/winddata.backup.db` 和 `data/winddata.db.before-first-sync.bak` 内容相同。测试套件依赖前者。
4. **升级 `pyturso` 之后重跑测试**：`uv run python tests/sync_scenarios.py`。引擎的行为（2.6）是工具设计的基础。
