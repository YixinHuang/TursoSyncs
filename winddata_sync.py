#!/usr/bin/env python3
"""winddata 本地数据库与 Turso Cloud 之间的同步工具（Offline-first 模式）。

用法：
    uv run winddata_sync.py download    # 上传本地改动，并下载远程更新
    uv run winddata_sync.py upload      # 只上传本地改动

配置读取项目根目录的 .env（已经存在的环境变量优先）：
    LOCAL_DB_PATH=./data/winddata.db    本地数据库文件，相对路径以项目根目录为基准
    TURSO_URL=libsql://xxx.turso.io     远程数据库
    TURSO_AUTH_TOKEN=...                数据库的读写 token（turso db tokens create <db>）

工作方式
--------
连接同步引擎时使用 bootstrap_if_empty=False：连接本身不联网，离线也能打开本地库；同步由
download / upload 显式触发。这是 Turso 文档 Offline-first writes 一节的做法。

Turso 同步引擎只上传“通过同步连接写入”的改动。如果本地库是被别的程序（例如普通 sqlite3）
写入的，直接 push() 什么都不会上传；之后 pull() 带回远程更新时，还会把这些没被引擎跟踪的
改动冲掉。所以每次运行都先做一步“收编”：把上次运行之后外部写入的变化（行的增删改、表和
索引等结构变化）通过同步连接重新应用一遍，让引擎把它们记为本地改动，然后 push() 上传。

视图和触发器是例外：引擎既不记录它们的创建，也不记录它们的删除。对这两类对象，工具用
同一个 token 直接在远程库上执行相应的 SQL（和 turso db shell 用的是同一个接口）。

为此需要在本地库旁边保存一份状态文件 <库名>.syncstate.json，记录上次运行结束时每一行的
指纹、每一个对象的定义，以及视图和触发器是否已经存在于远程。

- download：收编之后，如果本地有没上传的改动，先 push() 再 pull()。本地改动总是先于远程
  更新被上传，所以同一行两边都改过时，本地这一版会成为最终结果。
- upload：收编之后 push()，不下载。
- 首次运行（没有状态文件）：工具没有上次运行的记录，所以先通过直接访问读取远程库的实际
  内容，把它当作“上次同步结束时的状态”，再走常规流程。本地库是全新的、还是只是状态文件
  丢了，处理方式都一样。首次运行不做任何删除：
  - 远程上有的表、行、索引、视图、触发器，本地没有的，下载到本地；
  - 两边都有的行内容不同时，upload 保留本地这一版并上传，download 采用远程版本；
  - 只存在于本地的表、行、对象，照常作为本地改动上传。

  运行前先把本地库备份为 <库名>.before-first-sync.bak（已经有这份备份就不再覆盖）。

已知限制
--------
- 每次运行都会读取所有表的全部行来计算指纹，首次运行还要通过直接访问读一遍远程库。对现在
  的快照库（几十行）没有问题，表非常大时会慢。
- 没有主键的表只能按 rowid 跟踪，删除可能对不上远程的行；首次运行时也不逐行比对。
- 首次运行时，本地某个表的列不包含远程的全部列（本地更旧，或者两边各改各的），这个表改成
  远程的结构，原本地这一版只在备份里。本地比远程多了列的，用本地的结构重建远程上的表。
- 同一时刻只能有一个进程打开这个库：同步期间不要让写入程序写库，也不要同时运行两个同步。
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent
STATE_VERSION = 1
# 引擎自己的内部对象以这些前缀开头，不属于用户数据
INTERNAL_PREFIXES = ("turso_", "__turso_", "sqlite_")
ENV_KEYS = ("LOCAL_DB_PATH", "TURSO_URL", "TURSO_AUTH_TOKEN")
# 创建和删除对象时，先处理索引，再处理触发器和视图
OBJECT_ORDER = {"index": 0, "trigger": 1, "view": 2}
# 同步引擎不记录这两类对象的创建和删除，它们由工具直接在远程库上执行
UNSYNCABLE = ("view", "trigger")


class SyncError(Exception):
    """需要原样展示给用户的错误。"""

    def __init__(self, message, exit_code=1):
        super().__init__(message)
        self.exit_code = exit_code


class RemoteError(Exception):
    """直接访问远程库失败。network 为真表示是网络问题，远程没有被改动。"""

    def __init__(self, message, network=False):
        super().__init__(message)
        self.network = network


class Config:
    def __init__(self, db_path, url, token):
        self.db_path = db_path
        self.url = url
        self.token = token


class Table:
    """一张用户表某一时刻的内容。"""

    def __init__(self, name, sql, columns, pk, rows, info=None):
        self.name = name
        self.sql = sql
        self.columns = columns    # 列名，按定义顺序
        self.pk = pk              # 主键列，按主键顺序；没有主键时为空列表
        self.rows = rows          # [(行的键, 各列的值, rowid 或 None, 指纹)]
        self.info = info or []    # [(列名, 类型, 是否 NOT NULL, 默认值表达式, 是否主键)]


class Plan:
    """比较当前本地结构和上次运行记录的结构之后，得到的变化清单。"""

    def __init__(self, schema):
        self.schema = schema              # 当前本地的用户对象
        self.on_remote = {}               # 上次运行时各对象是否已存在于远程
        self.new_tables = []              # 本地新增的表
        self.new_objects = []             # 本地新增的索引
        self.new_rows = {}                # 新增表的当前内容，重建时要写回
        self.dropped_tables = []          # 本地已删除的表
        self.dropped_objects = []         # 本地已删除、但远程上还有的索引
        self.altered_tables = []          # 建表语句变了的表
        self.changed_objects = []         # 定义变了的索引
        self.remote_drops = []            # [(对象名, 类型)]：本地已删除、远程上可能还有的视图和触发器
        self.remote_creates = []          # 需要直接在远程上创建的视图和触发器

    def needs_external_step(self):
        """这些变化需要先在引擎之外调整本地库，引擎才能记录下来。"""
        return bool(self.new_tables or self.new_objects
                    or self.dropped_tables or self.dropped_objects)


def q(name):
    """SQL 标识符加引号。"""
    return '"' + name.replace('"', '""') + '"'


def lit(text):
    """SQL 字符串字面量。"""
    return "'" + text.replace("'", "''") + "'"


def tag(value):
    """给单元格的值加上类型标记，保证 1、1.0、'1' 互不混淆。"""
    if value is None:
        return "n"
    if isinstance(value, int):
        return "i:%d" % value
    if isinstance(value, float):
        return "f:%r" % value
    if isinstance(value, str):
        return "s:" + value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "b:" + bytes(value).hex()
    return "o:%r" % (value,)


def untag(text):
    kind, _, rest = text.partition(":")
    if kind == "n":
        return None
    if kind == "i":
        return int(rest)
    if kind == "f":
        return float(rest)
    if kind == "s":
        return rest
    if kind == "b":
        return bytes.fromhex(rest)
    raise SyncError("无法还原主键值：%r" % text)


def row_key(pk_values):
    return json.dumps([tag(v) for v in pk_values], ensure_ascii=False, separators=(",", ":"))


def row_hash(values):
    return hashlib.sha256("\x1f".join(tag(v) for v in values).encode("utf-8")).hexdigest()[:20]


def describe(error):
    return "%s: %s" % (type(error).__name__, error)


def load_config():
    """读取 .env。已存在的环境变量优先，所以可以用环境变量把 LOCAL_DB_PATH 指到别处。"""
    load_dotenv(PROJECT_ROOT / ".env")
    missing = [k for k in ENV_KEYS if not os.environ.get(k)]
    if missing:
        raise SyncError("缺少配置项 %s，请写入 %s" % (", ".join(missing), PROJECT_ROOT / ".env"))
    path = Path(os.environ["LOCAL_DB_PATH"]).expanduser()
    if not path.is_absolute():
        path = PROJECT_ROOT / path    # .env 里的相对路径以项目根目录为基准
    path.parent.mkdir(parents=True, exist_ok=True)
    return Config(str(path), os.environ["TURSO_URL"].strip(), os.environ["TURSO_AUTH_TOKEN"].strip())


# ---------------------------------------------------------------- 直接访问远程库

def remote_url_base(url):
    for scheme in ("libsql://", "turso://"):
        if url.startswith(scheme):
            return "https://" + url[len(scheme):]
    return url


def remote_exec(cfg, statements, attempts=3):
    """绕过同步引擎，直接在远程库上按顺序执行一组语句，返回每个语句的结果。

    两个用途：首次运行时读取远程库的实际内容；同步引擎带不动的视图和触发器。
    注意一批语句不是原子的：其中一条失败时，前面的已经生效。
    """
    url = remote_url_base(cfg.url).rstrip("/") + "/v2/pipeline"
    body = json.dumps(
        {"requests": [{"type": "execute", "stmt": {"sql": s, "args": [], "named_args": []}}
                      for s in statements] + [{"type": "close"}]}
    ).encode("utf-8")
    request = urllib.request.Request(url, data=body, headers={
        "Content-Type": "application/json", "Authorization": "Bearer " + cfg.token})
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
            break
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace").replace(cfg.token, "***")
            if e.code < 500 or attempt + 1 == attempts:
                raise RemoteError("远程返回 HTTP %s：%s" % (e.code, detail[:300] or e.reason)) from e
        except (urllib.error.URLError, OSError, http.client.HTTPException, ValueError) as e:
            if attempt + 1 == attempts:
                raise RemoteError("网络错误：%s" % describe(e), network=True) from e
        time.sleep(2 * (attempt + 1))
    for result in payload.get("results", []):
        if result.get("type") == "error":
            error = result.get("error")
            message = error.get("message") if isinstance(error, dict) else error
            raise RemoteError("远程执行出错：%s" % str(message or result.get("message") or error)
                              .replace(cfg.token, "***")[:300])
    return [((r.get("response") or {}).get("result") or r.get("result") or {})
            for r in payload.get("results", [])]


def remote_value(cell):
    """把远程返回的一个单元格转成 Python 值。"""
    if not cell or cell.get("type") in (None, "null"):
        return None
    kind, value = cell.get("type"), cell.get("value")
    if kind == "integer":
        return int(value)
    if kind == "float":
        return float(value)
    if kind == "blob":
        return base64.b64decode(cell.get("base64", ""))
    return value


def norm_sql(sql):
    """忽略空白差异之后的 SQL 文本。"""
    return " ".join((sql or "").split())


def remote_table(name, obj, rt):
    """把远程读到的一张表包装成 Table，方便复用 insert_rows() 和 upsert_sql()。"""
    return Table(name, obj["sql"], rt["columns"], rt["pk"],
                 [(key, values, None, digest) for key, (values, digest) in rt["rows"].items()])


def remote_snapshot(cfg, log):
    """通过直接访问读取远程库的用户对象和每一行，也就是“远程上现在有什么”。

    返回 {"schema": {对象名: {type, table, sql}}, "tables": {表名: {columns, pk, rows}}}，
    rows 是 {行的键: (各列的值, 指纹)}，键和指纹的算法与本地一致，可以直接比较。
    读不到（不是网络问题）时返回 None。
    """
    try:
        rows = remote_exec(cfg, ["SELECT type, name, tbl_name, sql FROM sqlite_master"])[0].get("rows", [])
        schema = {}
        for row in rows:
            typ, name, tbl, sql = (remote_value(c) for c in row)
            if sql is None or name.startswith(INTERNAL_PREFIXES):
                continue    # 自动索引和引擎的内部对象
            schema[name] = {"type": typ, "table": tbl, "sql": sql}
        tables = {}
        for name in sorted(schema):
            if schema[name]["type"] != "table":
                continue
            try:
                result = remote_exec(cfg, [
                    'SELECT name, "notnull", pk FROM pragma_table_info(%s)' % lit(name),
                    "SELECT * FROM %s" % q(name)])
            except RemoteError as e:
                if e.network:
                    raise
                log("[提示] 远程表 %s 读取失败（%s），首次运行不比对它的行" % (name, e))
                continue
            info = [[remote_value(c) for c in r] for r in result[0].get("rows", [])]
            columns = [r[0] for r in info]
            pk = [r[0] for r in sorted((r for r in info if r[2]), key=lambda r: r[2])]
            tables[name] = {"columns": columns, "pk": pk, "rows": {
                (row_key([row[columns.index(c)] for c in pk]) if pk else "r%d" % i): (row, row_hash(row))
                for i, row in enumerate([[remote_value(c) for c in r] for r in result[1].get("rows", [])])}}
    except RemoteError as e:
        if e.network:
            raise SyncError("%s\n还没有改动任何数据，联网后重新运行同样的命令即可。" % e,
                            exit_code=2) from e
        log("[提示] 没法直接读取远程库（%s）" % e)
        return None
    return {"schema": schema, "tables": tables}


# ---------------------------------------------------------------- 读取本地状态

def engine_connect(cfg):
    import turso.sync    # 延迟导入：--help 和配置报错不依赖它

    # bootstrap_if_empty=False：连接时不联网，同步由 pull() / push() 完成
    return turso.sync.connect(
        path=cfg.db_path, remote_url=cfg.url, auth_token=cfg.token, bootstrap_if_empty=False
    )


def sqlite_connect_readonly(db_path):
    """普通 sqlite3 的只读连接，用来看本地库的现状，不产生任何写入。"""
    return sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)


def read_schema(conn):
    """返回 {对象名: {"type", "table", "sql"}}，只含用户对象。"""
    schema = {}
    for row in conn.execute("SELECT type, name, tbl_name, sql FROM sqlite_master"):
        typ, name, tbl, sql = tuple(row)
        # 自动索引没有 SQL；turso_* / sqlite_* 是引擎内部对象
        if sql is None or name.startswith(INTERNAL_PREFIXES):
            continue
        schema[name] = {"type": typ, "table": tbl, "sql": sql}
    return schema


def read_table(conn, name, sql):
    info = [tuple(r) for r in conn.execute(
        "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(%s)" % lit(name))]
    columns = [c[0] for c in info]
    pk = [c[0] for c in sorted((c for c in info if c[4]), key=lambda c: c[4])]
    cols = ", ".join(map(q, columns))
    if pk:
        pos = [columns.index(c) for c in pk]
        rows = [
            (row_key([row[i] for i in pos]), list(row), None, row_hash(row))
            for row in (tuple(r) for r in conn.execute("SELECT %s FROM %s" % (cols, q(name))))
        ]
    else:
        # 没有主键的表只能按 rowid 识别行
        rows = [
            ("r%d" % row[0], list(row[1:]), row[0], row_hash(row[1:]))
            for row in (tuple(r) for r in conn.execute("SELECT rowid, %s FROM %s" % (cols, q(name))))
        ]
    return Table(name, sql, columns, pk, rows, info)


def read_all(conn):
    schema = read_schema(conn)
    tables = {
        name: read_table(conn, name, obj["sql"])
        for name, obj in schema.items()
        if obj["type"] == "table"
    }
    return {"schema": schema, "tables": tables}


def state_file(db_path):
    return Path(db_path + ".syncstate.json")


def write_state(path, data):
    """原子地写入状态文件。"""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def save_state(path, cur, on_remote):
    """保存状态。on_remote 记录每个对象是否已经存在于远程。"""
    schema = {}
    for name, obj in cur["schema"].items():
        schema[name] = dict(obj, remote=on_remote.get(name, False))
    write_state(path, {
        "version": STATE_VERSION,
        "saved_at": datetime.now().isoformat(timespec="seconds"),
        "schema": schema,
        "tables": {
            name: {"columns": t.columns, "pk": t.pk, "rows": {k: h for k, _v, _r, h in t.rows}}
            for name, t in cur["tables"].items()
        },
    })


def load_state(path, log):
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data["version"] == STATE_VERSION and isinstance(data["schema"], dict) and isinstance(data["tables"], dict):
            return data
        reason = "版本不符"
    except (OSError, ValueError, KeyError, TypeError) as e:
        reason = "无法解析（%s）" % type(e).__name__
    log("[提示] 状态文件%s，按首次运行处理: %s" % (reason, path))
    return None


def was_on_remote(prev, name):
    """上次运行结束时这个对象是否已经存在于远程。旧版状态文件没有这项记录，按“在”处理。"""
    return prev["schema"][name].get("remote", True)


# ---------------------------------------------------------------- 规划与收编

def make_plan(con, prev):
    """用只读连接比较当前结构和上次运行记录的结构。"""
    plan = Plan(read_schema(con))
    old_schema = prev["schema"]
    plan.on_remote = {n: o.get("remote", True) for n, o in old_schema.items()}
    # 先看表，再看挂在表上的对象
    names = sorted(plan.schema, key=lambda n: plan.schema[n]["type"] != "table")
    for name in names:
        obj, old = plan.schema[name], old_schema.get(name)
        kind = obj["type"]
        if old is None or old["type"] != kind:
            # 本地新增的对象；或者同名对象换了类型（旧的那个在下面算作被删除）
            if kind == "table":
                plan.new_tables.append(name)
            else:
                plan.new_objects.append(name)
                if kind in UNSYNCABLE:
                    plan.remote_creates.append(name)
        elif old["sql"] != obj["sql"]:
            if kind == "table":
                plan.altered_tables.append(name)
            elif obj["table"] in plan.altered_tables:
                continue    # 挂在结构变了的表上的索引和触发器，会在重建那张表时一并重建
            elif kind in UNSYNCABLE:
                plan.remote_creates.append(name)
            else:
                plan.changed_objects.append(name)
        elif kind in UNSYNCABLE and not plan.on_remote[name]:
            plan.remote_creates.append(name)    # 上次没能在远程上创建成功，再试一次
    plan.dropped_tables = [n for n, o in old_schema.items()
                           if o["type"] == "table" and n not in plan.schema]
    for name, old in old_schema.items():
        if old["type"] == "table" or name in plan.schema or old["table"] in plan.dropped_tables:
            # 表被删时，挂在它上面的索引和触发器已经一起没了
            continue
        if old["type"] in UNSYNCABLE:
            plan.remote_drops.append((name, old["type"]))
        elif plan.on_remote[name]:
            plan.dropped_objects.append(name)
    for name in plan.new_tables + plan.new_objects:
        if name in old_schema:
            # 同名对象换了类型：旧的那个也算被删除
            old = old_schema[name]
            if old["type"] == "table":
                plan.dropped_tables.append(name)
            elif old["type"] in UNSYNCABLE:
                plan.remote_drops.append((name, old["type"]))
            elif plan.on_remote[name]:
                plan.dropped_objects.append(name)
    # 表被删掉重建之后，挂在它上面的触发器在远程上就没有了，需要重新创建
    for name, obj in plan.schema.items():
        if obj["type"] == "trigger" and obj["table"] in plan.altered_tables and name not in plan.remote_creates:
            plan.remote_creates.append(name)
    for name in plan.new_tables:
        plan.new_rows[name] = read_table(con, name, plan.schema[name]["sql"])
    return plan


def keep_new_rows(cfg, plan):
    """收编新表之前，先把它们的行另存一份。

    external_step() 会先删掉本地新增的表，再由引擎重建并写回；如果中间出错或者进程被打断，
    这些行就不能只存在于内存里。返回另存文件的路径，没有需要另存的内容时返回 None。
    """
    tables = {name: {"sql": t.sql, "columns": t.columns,
                     "rows": [[tag(v) for v in values] for _k, values, _r, _d in t.rows]}
              for name, t in plan.new_rows.items() if t.rows}
    if not tables:
        return None
    path = Path(cfg.db_path + ".sync-new-rows.json")
    path.write_text(json.dumps(tables, ensure_ascii=False), encoding="utf-8")
    return path


def external_step(cfg, prev, plan, log):
    """在引擎之外用普通 sqlite3 调整本地库，让引擎随后能记录下“新增”和“删除”。

    引擎会把跟踪到的 DROP TABLE / DROP INDEX 原样推给远程，语句里的 IF EXISTS 不会保留；
    远程没有这个对象时 push() 就会报错。反过来，对象在本地已经不存在时，引擎执行 DROP 是
    空操作，什么也不会记录。所以：
    - 本地新增的对象：先在这里删掉，稍后由引擎重建，引擎只记录“创建”；
    - 本地已删除的表和索引（远程还有）：先在这里按旧定义重建一个空壳，稍后由引擎删除。
    这一步必须在引擎会话开始之前做完：一次运行里只开一个引擎会话。
    """
    ext = sqlite3.connect(cfg.db_path)
    try:
        for name in sorted(plan.new_objects, key=lambda n: (OBJECT_ORDER[plan.schema[n]["type"]], n)):
            ext.execute("DROP %s IF EXISTS %s" % (plan.schema[name]["type"].upper(), q(name)))
        for name in plan.new_tables:
            ext.execute("DROP TABLE IF EXISTS " + q(name))
        for name in plan.dropped_tables:
            ext.execute(prev["schema"][name]["sql"])
        for name in list(plan.dropped_objects):
            obj = prev["schema"][name]
            try:
                ext.execute(obj["sql"])
            except sqlite3.Error as e:
                # 重建不了（例如它依赖的列已经没了），只能放弃：远程上的同名对象会保留
                plan.dropped_objects.remove(name)
                log("[提示] 已删除的 index %s 无法重建，远程上的同名对象不会被删除（%s）" % (name, e))
        ext.commit()
    finally:
        ext.close()


def upsert_sql(table):
    target, cols = q(table.name), ", ".join(map(q, table.columns))
    marks = ", ".join("?" * len(table.columns))
    if not table.pk:
        return "INSERT INTO %s (%s) VALUES (%s)" % (target, cols, marks)
    if len(table.pk) == len(table.columns):
        return "INSERT OR REPLACE INTO %s (%s) VALUES (%s)" % (target, cols, marks)
    conflict = ", ".join(map(q, table.pk))
    updates = ", ".join("%s = excluded.%s" % (q(c), q(c)) for c in table.columns if c not in table.pk)
    return "INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s" % (
        target, cols, marks, conflict, updates)


def delete_sql(table):
    if table.pk:
        where = " AND ".join("%s IS ?" % q(c) for c in table.pk)
        return "DELETE FROM %s WHERE %s" % (q(table.name), where)
    return "DELETE FROM %s WHERE rowid = ?" % q(table.name)


def revive_sql(table):
    """生成一条语句：按主键（或 rowid）补回一行只含最小占位值的“空壳”。

    行已经被外部程序在本地删掉了，引擎再执行 DELETE 时匹配不到任何行，什么也不会
    记录。所以先补回一个空壳，让引擎随后的 DELETE 有行可删。这两个操作推到远程时，
    空壳会先覆盖远程上的那一行，再被删掉，最终结果就是远程上的这一行被删除。
    """
    # NOT NULL 且没有默认值的非主键列必须给出值，其余列交给默认值
    fill = []
    for name, typ, notnull, dflt, _pk in table.info:
        if name in table.pk or not notnull or dflt is not None:
            continue
        kind = (typ or "").upper()
        fill.append((name, "''" if ("CHAR" in kind or "CLOB" in kind or "TEXT" in kind) else "0"))
    if not table.pk:
        cols = ["rowid"] + [name for name, _value in fill]
        return "INSERT OR REPLACE INTO %s (%s) VALUES (%s)" % (
            q(table.name), ", ".join(map(q, cols)), ", ".join(["?"] + [value for _n, value in fill]))
    cols = list(table.pk) + [name for name, _value in fill]
    marks = ["?"] * len(table.pk) + [value for _n, value in fill]
    if len(table.pk) == len(table.columns):
        return "INSERT OR REPLACE INTO %s (%s) VALUES (%s)" % (
            q(table.name), ", ".join(map(q, cols)), ", ".join(marks))
    # DO UPDATE 至少要设置一列：优先用已经给了占位值的列，否则用第一个非主键列的默认值
    target = fill[0][0] if fill else [c for c in table.columns if c not in table.pk][0]
    return "INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s = excluded.%s" % (
        q(table.name), ", ".join(map(q, cols)), ", ".join(marks),
        ", ".join(map(q, table.pk)), q(target), q(target))


def row_params(table, key):
    """由行的键还原出定位这一行的参数：主键各列的值，或者 rowid。"""
    if table.pk:
        return [untag(x) for x in json.loads(key)]
    return [int(key[1:])]


def adopt_rows(conn, table, prev_rows):
    """把相对上次运行发生变化的行通过同步连接重写一遍。

    prev_rows 是上次运行结束时的 {行的键: 指纹}。返回 (新增或更新的行数, 删除的行数,
    没能同步的删除)。新增和修改的行用 upsert，已经被外部程序删掉的行先补一个空壳再
    删除。这些语句会被 push() 推到远程，作用在什么状态上都不能报错，所以不能用会
    冲突的写法。
    """
    changed = [values for key, values, _rowid, digest in table.rows if prev_rows.get(key) != digest]
    if changed:
        conn.executemany(upsert_sql(table), changed)
    current = {key for key, _values, _rowid, _digest in table.rows}
    gone = [key for key in prev_rows if key not in current]
    failed = 0
    if gone:
        revive = revive_sql(table)
        for key in gone:
            params = row_params(table, key)
            try:
                conn.execute(revive, params)
                conn.execute(delete_sql(table), params)
            except Exception:
                # 多半是表上的 CHECK 约束不接受占位值；本地已经是想要的状态，只是远程删不掉
                failed += 1
    return len(changed), len(gone) - failed, failed


def insert_rows(conn, table):
    if not table.rows:
        return
    sql = "INSERT INTO %s (%s) VALUES (%s)" % (
        q(table.name), ", ".join(map(q, table.columns)), ", ".join("?" * len(table.columns)))
    conn.executemany(sql, [values for _key, values, _rowid, _digest in table.rows])


def create_dependent(conn, schema, table_name):
    """重建挂在某张表上的索引和触发器。"""
    for kind in ("index", "trigger"):
        for name, obj in schema.items():
            if obj["type"] == kind and obj["table"] == table_name:
                conn.execute(obj["sql"])


def rebuild_table(conn, cur, name):
    """表结构变了：通过引擎删表重建并写回全部行，引擎会把这组操作记为本地改动。"""
    table = cur["tables"][name]
    conn.execute("DROP TABLE IF EXISTS " + q(name))
    conn.execute(table.sql)
    insert_rows(conn, table)
    create_dependent(conn, cur["schema"], name)


def adopt_in_engine(conn, prev, plan, cur, log):
    """在引擎会话里把 plan 中的变化重做一遍，让引擎把它们记为本地改动。"""
    for name in plan.dropped_tables:
        conn.execute("DROP TABLE IF EXISTS " + q(name))
        log("[收编] 表 %s 已在本地删除" % name)
    for name in plan.dropped_objects:
        conn.execute("DROP INDEX IF EXISTS " + q(name))
        log("[收编] index %s 已在本地删除" % name)
    for name in plan.new_tables:
        table = plan.new_rows[name]
        conn.execute(table.sql)
        insert_rows(conn, table)
        log("[收编] 新表 %s：%d 行待上传" % (name, len(table.rows)))
    for name in sorted(plan.new_objects, key=lambda n: (OBJECT_ORDER[plan.schema[n]["type"]], n)):
        kind = plan.schema[name]["type"]
        # 同名的表换成视图时，这个视图也在这里：external_step() 先把它删掉，好让引擎删那张表
        conn.execute(plan.schema[name]["sql"])
        if kind not in UNSYNCABLE:
            log("[收编] 新 %s %s：待上传" % (kind, name))
    for name in plan.altered_tables:
        rebuild_table(conn, cur, name)
        log("[收编] 表 %s 的结构变了：已删表重建并写回 %d 行" % (name, len(cur["tables"][name].rows)))
    for name in plan.changed_objects:
        obj = plan.schema[name]
        conn.execute("DROP INDEX IF EXISTS " + q(name))
        conn.execute(obj["sql"])
        log("[收编] index %s 的定义变了：已重建" % name)
    # cur 是在这些调整之前读到的，已经删掉的和刚重建的表不能再按行收编
    skip = set(plan.altered_tables) | set(plan.dropped_tables) | set(plan.new_tables)
    for name, table in cur["tables"].items():
        old = prev["tables"].get(name)
        if old is None or name in skip:
            continue
        ups, dels, failed = adopt_rows(conn, table, old["rows"])
        if ups or dels:
            log("[收编] %s：新增或更新 %d 行，删除 %d 行" % (name, ups, dels))
        if failed:
            log("[提示] %s：有 %d 行的删除没能同步到远程" % (name, failed))


# ---------------------------------------------------------------- 视图和触发器（直接访问远程库）

def drop_remote_objects(cfg, plan, log):
    """在远程上直接删除本地已经删掉的视图和触发器。

    放在最前面做：网络不通时这里就退出，本地库还没有任何改动。
    """
    for name, kind in plan.remote_drops:
        sql = "DROP %s IF EXISTS %s" % (kind.upper(), q(name))
        try:
            remote_exec(cfg, [sql])
        except RemoteError as e:
            if e.network:
                raise SyncError("%s\n还没有改动任何数据，联网后重新运行同样的命令即可。" % e,
                                exit_code=2) from e
            log("[提示] 远程上的 %s %s 没能删除（%s）；可以在远程手工执行：%s" % (kind, name, e, sql))
        else:
            log("[upload] 已在远程删除 %s %s" % (kind, name))


def restore_local_objects(conn, plan, log):
    """pull() 之后，保证需要上传的视图和触发器在本地还是这一版的定义。返回本地定义已就绪的对象。

    视图和触发器不经过同步引擎。pull() 带回远程更新时，会把远程上没有的从本地删掉、定义
    不一样的改回远程的版本；pull() 没有更新时什么都不动。所以不能从 pull() 之后本地还有没有
    来推断远程上有没有：返回的对象一律还要去远程上创建。
    """
    if plan is None:
        return set()
    now = read_schema(conn)
    ready = set()
    for name in plan.remote_creates:
        obj = plan.schema[name]
        if name in now and now[name]["sql"] == obj["sql"]:
            ready.add(name)
            continue
        try:
            if name in now:
                conn.execute("DROP %s IF EXISTS %s" % (obj["type"].upper(), q(name)))
            conn.execute(obj["sql"])
        except Exception as e:
            log("[提示] %s %s 在 pull() 之后没能恢复成本地这一版：%s" % (obj["type"], name, describe(e)))
            continue
        ready.add(name)
    return ready


def create_remote_objects(cfg, schema, names, log):
    """直接在远程库上创建这些视图和触发器，定义取自 schema。

    返回 (创建成功的对象名, 是否有对象因为网络问题没能创建)。
    """
    created = set()
    offline = False
    for name in sorted(names):
        obj = schema[name]
        try:
            # 先 DROP 再 CREATE：重试时不会因为对象已经存在而失败
            remote_exec(cfg, ["DROP %s IF EXISTS %s" % (obj["type"].upper(), q(name)), obj["sql"]])
        except RemoteError as e:
            if e.network:
                offline = True
                log("[提示] %s %s 没能创建到远程（%s）" % (obj["type"], name, e))
            else:
                log("[提示] %s %s 没能创建到远程（%s）；可以在远程手工执行：%s"
                    % (obj["type"], name, e, obj["sql"]))
            continue
        created.add(name)
        log("[upload] 已在远程创建 %s %s" % (obj["type"], name))
    return created, offline


# ---------------------------------------------------------------- 联网与主流程

def network_step(command, conn, log):
    """执行 push() 或 pull()；离线或远程出错时转成给用户看的提示。"""
    label = "push()（本地 -> 远程）" if command == "push" else "pull()（远程 -> 本地）"
    started = time.time()
    try:
        changed = conn.pull() if command == "pull" else conn.push()
    except Exception as e:
        raise SyncError(
            "%s 失败：%s\n本地数据都还在本地库里；如果是网络问题，联网后重新运行同样的命令即可。"
            % (label, describe(e)), exit_code=2) from e
    elapsed = time.time() - started
    if command == "pull":
        log("[download] %s，耗时 %.1f 秒" % ("远程有更新，已拉取到本地" if changed else "远程没有新变化", elapsed))
    else:
        log("[upload] 本地改动已推送到远程，耗时 %.1f 秒" % elapsed)


# push() / pull() 遇到网络错误时，隔这么多秒再试
RETRY_DELAYS = (2, 5)


class Session:
    """一次运行里唯一的引擎连接。重试时会换成新的连接。

    引擎用文件锁独占本地库，所以一次运行里不能同时有两个连接；需要先用普通 sqlite3
    调整本地库的步骤，都要在创建 Session 之前做完。
    """

    def __init__(self, cfg):
        self.cfg = cfg
        self.conn = engine_connect(cfg)

    def run(self, command, log):
        """执行 push() 或 pull()，失败时按情况重试。

        - 网络错误：隔几秒换个连接再试。这台机器偶发 TLS 握手超时和 SSL EOF，重试通常就好了。
        - push() 的其他错误：换一个新连接再试一次。引擎偶尔会在同一个会话里刚刚做过结构
          调整之后 push() 失败，报一个服务端的 SQL 解析错误；换一个新会话再推就能成功。
        - pull() 的其他错误：不重试。
        """
        tries = 0
        while True:
            tries += 1
            try:
                network_step(command, self.conn, log)
                return
            except SyncError as e:
                text = str(e)
                network = "network error" in text or "SSL" in text or "timeout" in text.lower()
                limit = len(RETRY_DELAYS) if network else (1 if command == "push" else 0)
                if tries > limit:
                    raise
                self.conn.close()
                if network:
                    delay = RETRY_DELAYS[tries - 1]
                    log("[提示] 网络错误，%d 秒后重试（第 %d 次）：%s" % (delay, tries, text.splitlines()[0]))
                    time.sleep(delay)
                else:
                    log("[提示] push() 出错（%s），重新连接后再试一次" % text.splitlines()[0])
                self.conn = engine_connect(self.cfg)

    def close(self):
        self.conn.close()


def pending_changes(conn):
    return conn.stats().cdc_operations


def remote_flags(prev, schema, uploaded, pulled, creates, created):
    """算出每个对象现在是否存在于远程。

    - 表和索引经过同步引擎：pull() 成功之后还在本地的，远程上都有；否则上次运行时就在
      远程上的仍然在，这次新收编的要等 push() 成功才在。
    - 视图和触发器不经过引擎：pull() 之后还在、而且不是 pull() 之后重新恢复的，远程上就有；
      其余看这次有没有直接创建成功。

    uploaded / pulled：这次运行的 push() / pull() 成功过；
    creates：这次运行需要直接在远程上创建的视图和触发器；created：其中创建成功的。
    """
    on_remote = {}
    for name, obj in schema.items():
        known = name in prev["schema"]
        was = was_on_remote(prev, name) if known else False
        if obj["type"] in UNSYNCABLE:
            on_remote[name] = (name in created or (pulled and name not in creates)
                               or (not pulled and known and was and name not in creates))
        else:
            on_remote[name] = pulled or was or uploaded
    return on_remote


def finish(conn, spath, command, log, cur, on_remote):
    """checkpoint，保存状态，汇报结果。cur 是本地库当前的状态。"""
    try:
        conn.checkpoint()
    except Exception as e:
        # 同步已经完成，改动留在 WAL 文件里，下次运行时会再 checkpoint
        log("[提示] checkpoint 失败（%s），改动留在 WAL 文件里，下次运行时会再试" % describe(e))
    save_state(spath, cur, on_remote)
    if command == "upload" and pending_changes(conn):
        log("[提示] 本地还有改动没有上传成功，请重新运行 upload")
    log("完成。状态已保存到 %s" % spath)


# ---------------------------------------------------------------- 首次运行

def backup_before_first_sync(cfg, log):
    """首次运行会改写本地库，所以先留一份原样的备份（已经有过的不再覆盖）。"""
    path = Path(cfg.db_path + ".before-first-sync.bak")
    if not os.path.exists(cfg.db_path) or os.path.getsize(cfg.db_path) == 0 or path.exists():
        return None
    src = sqlite_connect_readonly(cfg.db_path)
    try:
        dst = sqlite3.connect(str(path))
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    log("首次运行：本地库已备份为 %s" % path)
    return path


def reconcile_table(ext, command, name, lt, rt, robj, log):
    """两边都有、主键相同的表：把远程独有的行写到本地；内容不同的行按命令的方向处理。

    lt 是本地的 Table，rt 和 robj 是远程上这张表的内容和建表语句。
    """
    same = rt["columns"] == lt.columns     # 不相同就是本地在远程的列后面又加了列
    digest_of = {key: digest for key, _v, _r, digest in lt.rows}
    extra, changed = [], []      # 远程独有的行；两边都有但内容不同的行
    for key, (values, digest) in rt["rows"].items():
        if key not in digest_of:
            extra.append(values)
        elif digest != digest_of[key]:
            changed.append(values)
    if extra:
        sql = "INSERT INTO %s (%s) VALUES (%s)" % (
            q(name), ", ".join(map(q, rt["columns"])), ", ".join("?" * len(rt["columns"])))
        try:
            ext.executemany(sql, extra)      # 本地多出来的列取默认值
        except sqlite3.Error as e:
            log("[提示] %s：远程独有的 %d 行没能下载到本地（%s）" % (name, len(extra), describe(e)))
        else:
            log("[首次运行] %s：远程独有的 %d 行已下载到本地" % (name, len(extra)))
    if not changed:
        return
    if command != "download":
        log("[首次运行] %s：有 %d 行本地与远程的内容不同，将按本地这一版上传" % (name, len(changed)))
        return
    if same:
        ext.executemany(upsert_sql(Table(name, robj["sql"], rt["columns"], rt["pk"], [])), changed)
    else:
        # 本地多出来的列保留本地的值，只改两边都有的列
        sets = [c for c in rt["columns"] if c not in rt["pk"]]
        sql = "UPDATE %s SET %s WHERE %s" % (
            q(name), ", ".join("%s = ?" % q(c) for c in sets), " AND ".join("%s IS ?" % q(c) for c in rt["pk"]))
        ext.executemany(sql, [[row[rt["columns"].index(c)] for c in sets + rt["pk"]] for row in changed])
    log("[首次运行] %s：有 %d 行本地与远程的内容不同，采用了远程版本" % (name, len(changed)))


def rewrite_table(ext, name, lt, rt, robj, local_schema, log):
    """两边都有这张表，但结构对不上（本地更旧，或者两边各改各的）：本地改成远程的结构。"""
    ext.execute("DROP TABLE IF EXISTS " + q(name))
    ext.execute(robj["sql"])
    insert_rows(ext, remote_table(name, robj, rt))
    merged = failed = 0
    if rt["pk"] and rt["pk"] == lt.pk:
        # 本地独有的行尽量并回来：只取两边都有的列
        cols = [c for c in rt["columns"] if c in lt.columns]
        sql = "INSERT INTO %s (%s) VALUES (%s)" % (q(name), ", ".join(map(q, cols)), ", ".join("?" * len(cols)))
        for key, values, _r, _d in lt.rows:
            if key in rt["rows"]:
                continue
            try:
                ext.execute(sql, [values[lt.columns.index(c)] for c in cols])
                merged += 1
            except sqlite3.Error:
                failed += 1
    else:
        failed = len(lt.rows)
    log("[提示] 表 %s 的结构和远程对不上，以远程的结构为准；原本地这一版的 %d 行里，%d 行已并入，%d 行没有并入"
        % (name, len(lt.rows), merged, failed))
    # 挂在这张表上的本地索引和触发器：能重建的重建回来，之后由常规流程收编
    for dep, obj in local_schema.items():
        if obj["table"] == name and obj["type"] in ("index", "trigger"):
            try:
                ext.execute(obj["sql"])
            except sqlite3.Error as e:
                log("[提示] 本地的 %s %s 依赖的列在远程的结构里没有，没能保留（%s）" % (obj["type"], dep, e))


def reconcile_local(cfg, command, local, remote, log):
    """首次运行、打开引擎之前，用普通 sqlite3 把远程上独有的内容写到本地，并处理结构不一致的表。

    首次运行不做任何删除。远程上有的表、行、索引、视图、触发器，本地没有的，在本地建出来；
    两边都有的行内容不同时，download 直接改成远程这一版，upload 保留本地的（随后作为本地
    改动上传）。只存在于本地的表、行、对象留给常规流程去收编。
    """
    ext = sqlite3.connect(cfg.db_path)
    try:
        for name in sorted(remote["tables"]):
            rt, robj = remote["tables"][name], remote["schema"][name]
            lt = local["tables"].get(name)
            if lt is None:
                # 远程独有的表：原样建出来（不经过引擎，不会产生待上传的改动）
                ext.execute(robj["sql"])
                insert_rows(ext, remote_table(name, robj, rt))
                log("[首次运行] 远程独有的表 %s 已下载到本地（%d 行）" % (name, len(rt["rows"])))
            elif rt["pk"] and rt["pk"] == lt.pk and (rt["columns"] == lt.columns
                                                     or lt.columns[:len(rt["columns"])] == rt["columns"]):
                reconcile_table(ext, command, name, lt, rt, robj, log)
            elif rt["pk"]:
                rewrite_table(ext, name, lt, rt, robj, local["schema"], log)
            # 远程的这张表没有主键：没法逐行比对，只能靠之后的 pull()
        for name in sorted(remote["schema"]):
            robj = remote["schema"][name]
            if robj["type"] == "table":
                continue
            lobj = local["schema"].get(name)
            if lobj is not None and (lobj["type"] != robj["type"]
                                     or norm_sql(lobj["sql"]) == norm_sql(robj["sql"])):
                continue
            if lobj is not None and command != "download":
                continue    # upload：本地的定义为准，由常规流程处理
            try:
                if lobj is not None:
                    ext.execute("DROP %s IF EXISTS %s" % (lobj["type"].upper(), q(name)))
                ext.execute(robj["sql"])
            except sqlite3.Error as e:
                log("[提示] 远程的 %s %s 没能下载到本地：%s" % (robj["type"], name, describe(e)))
                continue
            if lobj is None:
                log("[首次运行] 远程独有的 %s %s 已下载到本地" % (robj["type"], name))
            else:
                log("[首次运行] %s %s 的定义和远程不同，采用了远程的定义" % (robj["type"], name))
        ext.commit()
    finally:
        ext.close()


def first_contact(command, cfg, spath, log):
    """没有状态文件时的开场：把远程库的实际内容当作“上次同步结束时的状态”，然后走常规流程。

    不依赖 pull() 会不会覆盖本地：本地库是全新的、还是只是状态文件丢了，处理方式都一样。
    返回接下来按哪个命令继续。本地什么表都没有时改为 download（先把远程的内容下载下来）。
    """
    backup_before_first_sync(cfg, log)
    remote = remote_snapshot(cfg, log)
    if remote is None:
        raise SyncError(
            "首次运行要先直接读取远程库，才能逐行比对。请确认 TURSO_AUTH_TOKEN 是这个数据库的读写 "
            "token（turso db tokens create <数据库名>）。还没有改动任何数据。")
    log("首次运行：以远程库当前的内容为基线，不做任何删除（%s）" % command)
    local = None
    if os.path.exists(cfg.db_path):
        con = sqlite_connect_readonly(cfg.db_path)
        try:
            local = read_all(con)
        finally:
            con.close()
    if not remote["schema"]:
        log("远程库里没有表，本地的全部内容都会作为待上传的改动")
        save_state(spath, {"schema": {}, "tables": {}}, {})
        return command
    if local is not None and local["schema"]:
        reconcile_local(cfg, command, local, remote, log)
    else:
        log("本地库里没有表，改为 download：先把远程的内容下载下来")
        command = "download"
    # 状态文件记录“远程上有的对象和行”；之后常规流程会把只存在于本地的内容收编成待上传的改动。
    # 只记本地也有的对象：本地没有的交给随后的 pull()，免得被当成“本地已删除”。
    con = sqlite_connect_readonly(cfg.db_path)
    try:
        now = read_all(con)
    finally:
        con.close()
    prev = {"version": STATE_VERSION, "schema": {}, "tables": {}}
    for name, obj in remote["schema"].items():
        cur = now["schema"].get(name)
        if cur is None or cur["type"] != obj["type"]:
            continue
        sql = cur["sql"]      # 沿用本地的语句原文，免得只因空白不同就重建
        table, rt = now["tables"].get(name), remote["tables"].get(name)
        if obj["type"] == "table" and table is not None and rt is not None and rt["pk"] and table.pk == rt["pk"] \
                and table.columns != rt["columns"] and table.columns[:len(rt["columns"])] == rt["columns"]:
            sql = obj["sql"]   # 本地在远程的列后面又加了列：记成“结构变了”，常规流程会重建远程上的表
        elif obj["type"] != "table" and norm_sql(cur["sql"]) != norm_sql(obj["sql"]):
            sql = obj["sql"]   # 定义不同：upload 以本地为准，由常规流程处理
        prev["schema"][name] = dict(obj, sql=sql, remote=True)
    for name, rt in remote["tables"].items():
        if name in prev["schema"] and rt["pk"]:
            prev["tables"][name] = {"columns": rt["columns"], "pk": rt["pk"],
                                    "rows": {k: d for k, (_v, d) in rt["rows"].items()}}
    prev["saved_at"] = datetime.now().isoformat(timespec="seconds")
    write_state(spath, prev)
    return command


# ---------------------------------------------------------------- 主流程

def sync(command, cfg, log):
    spath = state_file(cfg.db_path)
    prev = load_state(spath, log)
    log("本地库: %s" % cfg.db_path)
    log("远程库: %s" % cfg.url)
    if prev is None:
        command = first_contact(command, cfg, spath, log)
        prev = load_state(spath, log)

    plan = None
    if os.path.exists(cfg.db_path):
        con = sqlite_connect_readonly(cfg.db_path)
        try:
            plan = make_plan(con, prev)
        finally:
            con.close()
    kept = None
    if plan is not None:
        drop_remote_objects(cfg, plan, log)
        if plan.needs_external_step():
            kept = keep_new_rows(cfg, plan)
            external_step(cfg, prev, plan, log)

    session = Session(cfg)
    uploaded = False
    pulled = False
    created = set()
    creates = set(plan.remote_creates) if plan is not None else set()
    try:
        cur = read_all(session.conn)
        if plan is None:
            session.conn.commit()
        else:
            try:
                adopt_in_engine(session.conn, prev, plan, cur, log)
                session.conn.commit()
            except Exception:
                if kept:
                    log("[提示] 新增表的行另存在 %s" % kept)
                raise
            if kept:
                os.remove(kept)    # 行已经写回本地库并提交，另存的一份不再需要
        try:
            # 先 push 再 pull：本地有没上传的改动时直接 pull()，在本地库被外部程序写过之后
            # 可能失败；而且先上传的本地改动会成为同一行两边都改过时的最终结果
            if pending_changes(session.conn):
                # 先把收编结果记下来：之后 push() 成功、失败还是被打断，下次运行都不必重新收编
                now = read_all(session.conn)
                save_state(spath, now, remote_flags(prev, now["schema"], False, False, creates, created))
                session.run("push", log)
                uploaded = True
            elif command == "upload" and not creates:
                log("没有需要上传的本地改动")
            if command == "download":
                session.run("pull", log)
                pulled = True
                creates = restore_local_objects(session.conn, plan, log)
                session.conn.commit()
        except SyncError as error:
            # 收编已经完成：把状态记下来，下次不必重复；读不出来就保持原样
            try:
                now = read_all(session.conn)
                save_state(spath, now, remote_flags(prev, now["schema"], uploaded, pulled, creates, created))
            except Exception as read_error:
                log("[提示] 状态没有保存（%s），下次运行会重新收编" % describe(read_error))
            raise error
        created, offline = create_remote_objects(cfg, plan.schema if plan is not None else {}, creates, log)
        final = read_all(session.conn)
        finish(session.conn, spath, command, log, final,
               remote_flags(prev, final["schema"], uploaded, pulled, creates, created))
        if offline:
            raise SyncError("有视图或触发器因为网络问题没能创建到远程，联网后重新运行同样的命令即可。",
                            exit_code=2)
    finally:
        session.close()


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="winddata 本地数据库与 Turso Cloud 之间的同步工具。",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="配置读取项目根目录的 .env：%s" % "、".join(ENV_KEYS))
    parser.add_argument("command", choices=("download", "upload"),
                        help="download: 上传本地改动并下载远程更新；upload: 只上传本地改动")
    args = parser.parse_args(argv)

    def log(message):
        print(message, flush=True)

    try:
        cfg = load_config()
        sync(args.command, cfg, log)
    except SyncError as e:
        print("\n失败: %s" % e, file=sys.stderr)
        return e.exit_code
    except Exception as e:    # 没有预料到的错误：原样报出来，方便排查
        print("\n失败: %s" % describe(e), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
