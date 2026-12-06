"""winddata_sync.py 的集成测试，需要手工运行。

    uv run python tests/sync_scenarios.py            # 全部场景，约 6 分钟
    uv run python tests/sync_scenarios.py S6 S7      # 只跑指定场景
    uv run python tests/sync_scenarios.py S22        # 需要先设置 ZURL / ZTOK，指向一个临时的空库

测试在临时目录里用真实本地库的副本，连接的却是 .env 里真实的远程库：会在远程创建并删除
以 _t 开头的测试对象、code 以 zztest 开头的测试行，结束时清理干净，并核对远程与备份逐行一致。
只有从 S1 开始的运行才会先清理远程。运行期间不要让写入程序写库。

S22 另外需要一个空的临时远程库，用完自行销毁：
    turso db create zz-sync-test --group maingroup --wait
    ZURL=$(turso db show zz-sync-test --url) ZTOK=$(turso db tokens create zz-sync-test) \\
        uv run python tests/sync_scenarios.py S22
    turso db destroy --yes zz-sync-test
"""
import hashlib, json, os, re, shutil, sqlite3, subprocess, sys, tempfile, time
from pathlib import Path

PROJ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJ))
PY = sys.executable
TOOL = str(PROJ / "winddata_sync.py")
BACKUP = str(PROJ / "data" / "winddata.backup.db")     # the pristine copy the tests compare against
TEST_TABLES = ("_t_new", "_t_new2", "_t_new3", "_t_new4", "_t_localonly", "_t_localonly2", "_t_ghost")
TEST_VIEWS = ("_t_v", "_t_rv", "_t_v4")
TEST_TRIGGERS = ("_t_tr", "_t_rt", "_t_tr4")
TEST_INDEXES = ("_t_idx", "_t_i4")
OFFLINE = {"TURSO_URL": "https://127.0.0.1:9/"}
T = "wind_consensus_snapshots"
ROW = "INSERT INTO wind_consensus_snapshots(code,date,payload) VALUES ('%s','2026-12-06','%s')"
TABLES = ["wind_consensus_snapshots", "wind_moneyflow_snapshots", "wind_risk_snapshots", "wind_technical_snapshots"]
INTERNAL = ("turso_", "__turso_", "sqlite_")

env = dict(os.environ)
env["PATH"] = os.path.expanduser("~/.turso") + ":" + env["PATH"]     # the turso CLI is not on PATH by default
results = []
skipped = []
work = Path(tempfile.mkdtemp(prefix="winddata-scenarios-"))          # scratch directory, removed at the end
W1, W2, W3, W4 = (str(work / n) for n in ("t1", "t2", "t3", "t4"))   # scratch local databases
WZ, WZ2 = str(work / "tz"), str(work / "tz2")                         # against the scratch remote (S22)


def check(name, ok, detail=""):
    results.append((name, bool(ok)))
    print("  %s %s%s" % ("PASS" if ok else "FAIL", name, (" -- " + str(detail)) if detail else ""), flush=True)
    return ok


def health(workdir):
    """The engine metadata must not carry a positive watermark with no salt (it breaks later runs)."""
    path = workdir + "/winddata.db-info"
    if not os.path.exists(path):
        return True, ""
    info = json.load(open(path))
    salt, wm = info.get("revert_since_wal_salt"), info.get("revert_since_wal_watermark", 0)
    return (salt is not None or wm == 0), "salt=%s watermark=%s" % (salt, wm)


def tool(cmd, workdir=W1, extra_env=None, tag=""):
    e = dict(env, LOCAL_DB_PATH=workdir + "/winddata.db")
    e.update(extra_env or {})
    offline = OFFLINE["TURSO_URL"] in (extra_env or {}).values()
    for attempt in range(3):
        p = subprocess.run([PY, TOOL, cmd], cwd=str(PROJ), env=e, capture_output=True, text=True)
        print("$ winddata_sync.py %s%s  -> exit %d" % (cmd, tag, p.returncode))
        for line in (p.stdout + p.stderr).strip().splitlines():
            print("    | " + line[:200])
        # A run that only failed for network reasons (exit 2) is simply run again, as the tool suggests.
        if p.returncode != 2 or offline or attempt == 2:
            break
        print("    (exit 2: network trouble, running it again in 5 seconds)")
        time.sleep(5)
    check("元数据健康 (%s%s)" % (cmd, tag), *health(workdir))
    return p


def writer(sql_list, workdir=W1):       # the "external" program: plain sqlite3
    con = sqlite3.connect(workdir + "/winddata.db")
    for s in sql_list:
        con.execute(s)
    con.commit()
    con.close()


def localq(sql, workdir=W1):            # read-only, ignores the (truncated) WAL: valid after the tool's checkpoint
    con = sqlite3.connect("file:%s/winddata.db?immutable=1" % workdir, uri=True)
    try:
        return [tuple(r) for r in con.execute(sql).fetchall()]
    finally:
        con.close()


def remoteq(sql, attempts=4):
    """One statement on the remote through the CLI. A failed call raises instead of passing silently."""
    for i in range(attempts):
        p = subprocess.run(["turso", "db", "shell", "winddata", sql], capture_output=True, text=True, env=env)
        if p.returncode == 0:
            return p.stdout.strip()
        err = (p.stderr or p.stdout).strip()
        time.sleep(3 * (i + 1))
    raise RuntimeError("remote statement failed after %d attempts: %s -> %s" % (attempts, sql[:80], err[:200]))


def user_objects(rows):
    return sorted("%s|%s" % (r[0], r[1]) for r in rows if not str(r[1]).startswith(INTERNAL))


def backup_objects():
    """User-defined objects of the pristine database, as sorted 'type|name' strings."""
    con = sqlite3.connect("file:%s?immutable=1" % BACKUP, uri=True)
    try:
        return user_objects(con.execute("SELECT type, name FROM sqlite_master").fetchall())
    finally:
        con.close()


def remote_objects(scratch=False):
    """User-defined objects on the remote (or on the scratch remote), through the tool's own access."""
    import winddata_sync as w
    cfg = w.Config("", env["ZURL"], env["ZTOK"]) if scratch else w.load_config()
    out = w.remote_exec(cfg, ["SELECT type, name FROM sqlite_master ORDER BY 1, 2"])[0].get("rows", [])
    return user_objects([[w.remote_value(c) for c in row] for row in out])


def local_objects(path):
    con = sqlite3.connect("file:%s?immutable=1" % path, uri=True)
    try:
        return user_objects(con.execute("SELECT type, name FROM sqlite_master").fetchall())
    finally:
        con.close()


def scalar(text):
    m = re.search(r"^\s*(\d+)\s*$", text, re.M)
    return int(m.group(1)) if m else None


def cell(text):
    return text.splitlines()[-1].strip() if text.strip() else ""


def norm(text):
    return " ".join((text or "").split())


def sha(path):
    return hashlib.sha256(open(path, "rb").read()).hexdigest()


def fresh(workdir):
    shutil.rmtree(workdir, ignore_errors=True)
    os.makedirs(workdir)
    shutil.copy2(BACKUP, workdir + "/winddata.db")


def remote_count(name, typ=None):
    where = "name='%s'%s" % (name, " AND type='%s'" % typ if typ else "")
    return scalar(remoteq("SELECT COUNT(*) FROM sqlite_master WHERE %s" % where))


# ---- fingerprints of the four wind tables: {table: (row count, sha256)}, comparable across engines

def _norm(v):
    if isinstance(v, bytes):
        return "b64:" + v.hex()
    if isinstance(v, float) and v.is_integer():
        return "f:%r" % v
    return "%s:%r" % (type(v).__name__, v)


def fingerprint_rows(fetch):
    out = {}
    for t in TABLES:
        rows = [tuple(r) for r in fetch('SELECT * FROM "%s" ORDER BY code, date' % t)]
        h = hashlib.sha256()
        for r in rows:
            h.update(("\x1f".join(_norm(v) for v in r) + "\x1e").encode("utf-8"))
        out[t] = (len(rows), h.hexdigest()[:16])
    return out


def fingerprint_file(path):
    con = sqlite3.connect("file:%s?immutable=1" % path, uri=True)
    try:
        return fingerprint_rows(lambda sql: con.execute(sql).fetchall())
    finally:
        con.close()


def diff(a, b, la, lb):
    same = True
    for t in TABLES:
        if a[t] == b[t]:
            print("  = %-30s %s" % (t, a[t][0]))
        else:
            same = False
            print("  X %-30s %s: %s rows/%s   %s: %s rows/%s" % (t, la, a[t][0], a[t][1], lb, b[t][0], b[t][1]))
    return same


def remote_fingerprint(scratch=False):
    """Pull the remote into an independent client and fingerprint the four wind tables."""
    import turso.sync
    workdir = work / ("rfz" if scratch else "rf")
    shutil.rmtree(str(workdir), ignore_errors=True)
    workdir.mkdir()
    if scratch:
        url, tok = env["ZURL"], env["ZTOK"]
    else:
        import winddata_sync as w
        cfg = w.load_config()
        url, tok = cfg.url, cfg.token
    conn = turso.sync.connect(path=str(workdir / "winddata.db"), remote_url=url, auth_token=tok,
                              bootstrap_if_empty=False)
    conn.pull()
    fp = fingerprint_rows(lambda sql: conn.execute(sql).fetchall())
    conn.close()
    return fp


def same_as_backup(workdir):
    return diff(fingerprint_file(workdir + "/winddata.db"), fingerprint_file(BACKUP), "local", "backup")


def remote_same_as_backup(scratch=False):
    return diff(remote_fingerprint(scratch), fingerprint_file(BACKUP), "remote", "backup")


def rows_of(path, table):
    con = sqlite3.connect("file:%s?immutable=1" % path, uri=True)
    try:
        return {tuple(r)[:2]: tuple(r) for r in con.execute("SELECT * FROM %s" % table)}
    finally:
        con.close()


def original_rows_intact(workdir):
    """The local database must still contain every row of the backup, unchanged (extra rows from the remote are fine)."""
    ok = True
    for t in TABLES:
        base, now = rows_of(BACKUP, t), rows_of(workdir + "/winddata.db", t)
        lost = [k for k in base if now.get(k) != base[k]]
        ok = ok and not lost
        print("  %s %-30s %d rows intact, %d missing/changed" % ("=" if not lost else "X", t, len(base) - len(lost), len(lost)))
    return ok


def remote_rows_present_locally(workdir):
    """Every (code, date) the remote has in the four wind tables must exist locally too."""
    local = set()
    for t in TABLES:
        local.update((t,) + k for k in rows_of(workdir + "/winddata.db", t))
    missing = 0
    for t in TABLES:
        out = remoteq("SELECT code || '|' || date FROM %s" % t)
        missing += sum(1 for line in out.splitlines()[1:] if line.strip()
                       and (t,) + tuple(line.strip().split("|")) not in local)
    return missing == 0, missing


def remote_clean_of_tests():
    for n in TEST_TRIGGERS:
        remoteq("DROP TRIGGER IF EXISTS %s" % n)
    for v in TEST_VIEWS:
        remoteq("DROP VIEW IF EXISTS %s" % v)
    remoteq("DROP INDEX IF EXISTS _t_idx")
    for t in TEST_TABLES:
        remoteq("DROP TABLE IF EXISTS %s" % t)
    for t in TABLES:
        remoteq("DELETE FROM %s WHERE code LIKE 'zztest%%'" % t)
    left = [o for o in remote_objects() if o not in backup_objects()]
    if left:
        sys.exit("remote still carries test objects after the clean-up: %s" % left)


def first_backup_row():
    con = sqlite3.connect("file:%s?immutable=1" % BACKUP, uri=True)
    try:
        return con.execute("SELECT code, date, payload FROM %s ORDER BY code, date LIMIT 1" % T).fetchone()
    finally:
        con.close()


# ---------------------------------------------------------------- scenarios

def S1():
    print("\n=== S1 首次运行 download（本地与远程内容相同）===")
    fresh(W1)
    p = tool("download")
    check("exit 0", p.returncode == 0)
    check("状态文件已生成", os.path.exists(W1 + "/winddata.db.syncstate.json"))
    check("本地内容与备份逐行一致", same_as_backup(W1))
    check("没有多余的收编动作", "[收编]" not in p.stdout)
    check("没有产生待上传的改动", "push()" not in p.stdout and "[upload]" not in p.stdout)
    check("远程内容与备份逐行一致", remote_same_as_backup())
    check("本地结构与备份一致（没有从远程带进多余对象）", local_objects(W1 + "/winddata.db") == backup_objects(),
          set(local_objects(W1 + "/winddata.db")) ^ set(backup_objects()))
    check("运行前备份了本地库", os.path.exists(W1 + "/winddata.db.before-first-sync.bak"))


def S2():
    print("\n=== S2 外部写入程序新增一行，然后 upload ===")
    writer([ROW % ("zztest-a", '{"n":1}')])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("识别到 1 行变化", "新增或更新 1 行，删除 0 行" in p.stdout)
    check("远程已有该行", cell(remoteq("SELECT payload FROM %s WHERE code='zztest-a'" % T)) == '{"n":1}')


def S3():
    print("\n=== S3 外部修改一行，然后 upload ===")
    writer(["UPDATE %s SET payload='{\"n\":2}' WHERE code='zztest-a'" % T])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("远程该行已是最新内容", cell(remoteq("SELECT payload FROM %s WHERE code='zztest-a'" % T)) == '{"n":2}')


def S4():
    print("\n=== S4 远程被别的客户端改了，然后 download ===")
    remoteq(ROW % ("zztest-remote", '{"from":"remote"}'))
    p = tool("download")
    check("exit 0", p.returncode == 0)
    check("远程有更新", "远程有更新" in p.stdout)
    check("本地拿到远程新增的行", localq("SELECT payload FROM %s WHERE code='zztest-remote'" % T) == [('{"from":"remote"}',)])


def S5():
    print("\n=== S5 外部新增一行后运行 download（之前没有 upload）===")
    writer([ROW % ("zztest-b", '{"n":1}')])
    p = tool("download")
    check("exit 0", p.returncode == 0)
    check("先收编", "新增或更新 1 行" in p.stdout)
    check("本地两边的行都在", localq("SELECT COUNT(*) FROM %s WHERE code IN ('zztest-b','zztest-remote')" % T) == [(2,)])
    check("本地改动已随 download 上传", scalar(remoteq("SELECT COUNT(*) FROM %s WHERE code='zztest-b'" % T)) == 1)


def S6():
    print("\n=== S6 外部新建一张表（含索引），然后 upload ===")
    writer(["CREATE TABLE _t_new(id INTEGER PRIMARY KEY, note TEXT)",
            "CREATE INDEX _t_idx ON _t_new(note)", "INSERT INTO _t_new(note) VALUES ('a'),('b')"])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("输出: 新表", "新表 _t_new" in p.stdout and "新 index _t_idx" in p.stdout)
    check("远程有这张表和 2 行", cell(remoteq("SELECT COUNT(*) FROM _t_new")) == "2")
    check("远程有这个索引", remote_count("_t_idx") == 1)


def S7():
    print("\n=== S7 外部新建一张表后运行 download（回归：旧 T8）===")
    writer(["CREATE TABLE _t_new2(id INTEGER PRIMARY KEY, note TEXT)", "INSERT INTO _t_new2(note) VALUES ('x')"])
    p = tool("download")
    check("exit 0", p.returncode == 0)
    check("本地的新表完好", localq("SELECT note FROM _t_new2") == [("x",)])
    check("远程有这张表", cell(remoteq("SELECT COUNT(*) FROM _t_new2")) == "1")


def S8():
    print("\n=== S8 外部给已有的表加一列，然后 upload ===")
    writer(["ALTER TABLE _t_new ADD COLUMN extra TEXT", "UPDATE _t_new SET extra='e' WHERE id=1"])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("输出: 结构变了", "_t_new 的结构变了" in p.stdout)
    check("远程有新列及其值", cell(remoteq("SELECT extra FROM _t_new WHERE id=1")) == "e")
    check("表上的索引还在", remote_count("_t_idx") == 1)


def S9():
    print("\n=== S9 外部删除一张表，然后 upload（回归：旧 T10）===")
    writer(["DROP TABLE _t_new2"])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("远程已没有这张表", remote_count("_t_new2") == 0)
    p = tool("download")
    check("之后 download 不会把它拉回来", localq("SELECT COUNT(*) FROM sqlite_master WHERE name='_t_new2'") == [(0,)])


def S10():
    print("\n=== S10 视图和触发器：引擎带不动，由工具直接在远程上执行 ===")
    both = "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('_t_v','_t_tr')"
    writer(["CREATE VIEW _t_v AS SELECT id FROM _t_new",
            "CREATE TRIGGER _t_tr AFTER INSERT ON _t_new BEGIN SELECT 1; END"])
    p = tool("download")
    check("exit 0", p.returncode == 0)
    check("输出: 已在远程创建", "已在远程创建 view _t_v" in p.stdout and "已在远程创建 trigger _t_tr" in p.stdout)
    check("download 之后它们仍在本地", localq(both) == [(2,)])
    check("远程有了这个视图和触发器", [remote_count(n) for n in ("_t_v", "_t_tr")] == [1, 1])
    p = tool("download")
    check("再次 download 之后仍在本地", localq(both) == [(2,)])
    p = tool("upload")
    check("之后的 upload 没有重复动作", p.returncode == 0 and "已在远程创建" not in p.stdout and "[提示]" not in p.stdout)
    # a trigger has to be re-created on the remote whenever its table is rebuilt
    writer(["ALTER TABLE _t_new ADD COLUMN extra2 TEXT"])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("表重建之后触发器在远程上重新创建", "已在远程创建 trigger _t_tr" in p.stdout and remote_count("_t_tr") == 1)
    check("新列在远程", cell(remoteq("SELECT COUNT(*) FROM pragma_table_info('_t_new') WHERE name='extra2'")) == "1")
    check("表上的索引还在", remote_count("_t_idx") == 1)
    p = tool("download")
    check("download 之后本地仍有触发器和视图", localq(both) == [(2,)])
    # a changed definition
    newdef = "CREATE VIEW _t_v AS SELECT id, note FROM _t_new"
    writer(["DROP VIEW _t_v", newdef])
    p = tool("download")
    check("视图的新定义传到了远程", norm(cell(remoteq("SELECT sql FROM sqlite_master WHERE name='_t_v'"))) == newdef)
    check("本地也是新定义", norm(localq("SELECT sql FROM sqlite_master WHERE name='_t_v'")[0][0]) == newdef)
    p = tool("download")
    check("再 download 一次仍是新定义", norm(localq("SELECT sql FROM sqlite_master WHERE name='_t_v'")[0][0]) == newdef)
    check("这一轮没有任何错误提示", "[提示]" not in p.stdout)


def S11():
    print("\n=== S11 同一行两边都改了，然后 download ===")
    writer(["UPDATE %s SET payload='{\"side\":\"local\"}' WHERE code='zztest-a'" % T])
    remoteq("UPDATE %s SET payload='{\"side\":\"remote\"}' WHERE code='zztest-a'" % T)
    p = tool("download")
    check("exit 0", p.returncode == 0)
    check("本地是本地这一版", localq("SELECT payload FROM %s WHERE code='zztest-a'" % T) == [('{"side":"local"}',)])
    check("远程也是本地这一版（先上传的本地改动胜出）", cell(remoteq("SELECT payload FROM %s WHERE code='zztest-a'" % T)) == '{"side":"local"}')


def S12():
    print("\n=== S12 重复运行不应产生多余改动 ===")
    before = [scalar(remoteq("SELECT COUNT(*) FROM %s" % t)) for t in TABLES]
    outs = [tool("upload").stdout, tool("upload").stdout, tool("download").stdout, tool("download").stdout]
    check("没有任何收编动作", not any("[收编]" in o or "[提示]" in o or "[upload]" in o for o in outs))
    check("upload 没有东西可传", all("没有需要上传的本地改动" in o for o in outs[:2]))
    check("远程行数不变", [scalar(remoteq("SELECT COUNT(*) FROM %s" % t)) for t in TABLES] == before)
    check("没有留下另存文件", not os.path.exists(W1 + "/winddata.db.sync-new-rows.json"))


def S13():
    print("\n=== S13 离线（远程地址不可达），以及恢复联网之后 ===")
    writer([ROW % ("zztest-c", '{"n":1}')])
    sig = sha(W1 + "/winddata.db")
    p = tool("download", extra_env=OFFLINE, tag=" 离线")
    check("download exit 2", p.returncode == 2)
    check("说明本地数据仍在", "本地数据都还在本地库里" in p.stderr and "push()" in p.stderr)
    p = tool("upload", extra_env=OFFLINE, tag=" 离线")
    check("upload exit 2", p.returncode == 2)
    check("主数据库文件没有变化", sha(W1 + "/winddata.db") == sig)
    p = tool("upload")
    check("联网后 upload 成功", p.returncode == 0)
    check("远程收到这一行", scalar(remoteq("SELECT COUNT(*) FROM %s WHERE code='zztest-c'" % T)) == 1)
    p = tool("download")
    check("本地这一行还在", localq("SELECT COUNT(*) FROM %s WHERE code='zztest-c'" % T) == [(1,)])
    # the very first run while offline
    fresh(W4)
    sig = sha(W4 + "/winddata.db")
    p = tool("upload", workdir=W4, extra_env=OFFLINE, tag=" 离线首次运行")
    check("离线首次运行 exit 2", p.returncode == 2)
    check("离线首次运行没有改动本地库", sha(W4 + "/winddata.db") == sig)
    check("离线首次运行没有留下状态文件", not os.path.exists(W4 + "/winddata.db.syncstate.json"))
    # nothing to upload, only a pull(): the retries for a failing pull() end the same way
    tool("download", workdir=W4)
    sig = sha(W4 + "/winddata.db")
    p = tool("download", workdir=W4, extra_env=OFFLINE, tag=" 离线")
    check("离线 download exit 2", p.returncode == 2 and "pull()" in p.stderr)
    check("离线 download 没有改动本地库", sha(W4 + "/winddata.db") == sig)
    check("离线 download 的重试次数", p.stdout.count("秒后重试") == 2, p.stdout.count("秒后重试"))


def S14():
    print("\n=== S14 首次运行时本地有一张远程没有的表：download ===")
    fresh(W2)
    writer(["CREATE TABLE _t_localonly(id INTEGER PRIMARY KEY, note TEXT)",
            "INSERT INTO _t_localonly(note) VALUES ('only here')"], workdir=W2)
    p = tool("download", workdir=W2)
    check("exit 0", p.returncode == 0)
    check("这张表被保留", localq("SELECT note FROM _t_localonly", workdir=W2) == [("only here",)])
    check("本地原有数据完好", original_rows_intact(W2))
    check("远程有这张表", remote_count("_t_localonly") == 1)


def S15():
    print("\n=== S15 首次运行时本地有一张远程没有的表：upload ===")
    fresh(W3)
    writer(["CREATE TABLE _t_localonly2(id INTEGER PRIMARY KEY, note TEXT)",
            "INSERT INTO _t_localonly2(note) VALUES ('only here')"], workdir=W3)
    p = tool("upload", workdir=W3)
    check("exit 0", p.returncode == 0)
    check("本地原有数据完好", original_rows_intact(W3))
    check("远程有这张表", remote_count("_t_localonly2") == 1)


def S16():
    print("\n=== S16 新表还没上传成功就被删了 ===")
    writer(["CREATE TABLE _t_ghost(id INTEGER PRIMARY KEY, note TEXT)", "INSERT INTO _t_ghost(note) VALUES ('g')"])
    p = tool("upload", extra_env=OFFLINE, tag=" 离线")
    check("离线 upload exit 2", p.returncode == 2)
    writer(["DROP TABLE _t_ghost"])
    p = tool("upload")
    check("联网后 upload exit 0", p.returncode == 0)
    check("远程没有这张表", remote_count("_t_ghost") == 0)
    p = tool("download")
    check("之后 download 也没有把它带回来", localq("SELECT COUNT(*) FROM sqlite_master WHERE name='_t_ghost'") == [(0,)])
    check("没有留下另存文件", not os.path.exists(W1 + "/winddata.db.sync-new-rows.json"))


def S17():
    print("\n=== S17 外部删除已上传的行（回归）===")
    before = scalar(remoteq("SELECT COUNT(*) FROM %s WHERE code LIKE 'zztest%%'" % T))
    check("远程有测试行", before >= 4, before)
    writer(["DELETE FROM %s WHERE code LIKE 'zztest%%'" % T])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("确实做了推送", "[upload]" in p.stdout)
    check("远程的这些行已删除", scalar(remoteq("SELECT COUNT(*) FROM %s WHERE code LIKE 'zztest%%'" % T)) == 0)
    p = tool("download")
    check("download 之后这些行没有回来", localq("SELECT COUNT(*) FROM %s WHERE code LIKE 'zztest%%'" % T) == [(0,)])


def S18():
    print("\n=== S18 删除远程上已有的视图和触发器（同一轮里还要上传一张新表）===")
    both = "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('_t_rv','_t_rt')"
    for sql in ("DROP TRIGGER IF EXISTS _t_rt", "DROP VIEW IF EXISTS _t_rv",
                "CREATE VIEW _t_rv AS SELECT code FROM wind_consensus_snapshots",
                "CREATE TRIGGER _t_rt AFTER INSERT ON _t_new BEGIN SELECT 1; END"):
        remoteq(sql)
    p = tool("download")
    check("download 之后本地有它们", p.returncode == 0 and localq(both) == [(2,)])
    writer(["DROP VIEW _t_rv", "DROP TRIGGER _t_rt",
            "CREATE TABLE _t_new3(id INTEGER PRIMARY KEY)", "INSERT INTO _t_new3(id) VALUES (1)"])
    p = tool("upload")
    check("exit 0", p.returncode == 0)
    check("远程的视图和触发器已删除", [remote_count(n) for n in ("_t_rv", "_t_rt")] == [0, 0])
    check("同一轮里的新表也上传了", cell(remoteq("SELECT COUNT(*) FROM _t_new3")) == "1")
    p = tool("download")
    check("之后 download 不会把它们带回来", localq(both) == [(0,)])


def S19():
    print("\n=== S19 同名对象换类型 ===")
    writer(["DROP TABLE _t_new3", "CREATE VIEW _t_new3 AS SELECT code FROM wind_consensus_snapshots"])
    p = tool("upload")
    check("表换成视图: exit 0", p.returncode == 0)
    check("表换成视图: 远程表没了、视图有了", [remote_count("_t_new3", "table"), remote_count("_t_new3", "view")] == [0, 1])
    p = tool("download")
    check("表换成视图: download 之后本地仍是视图", localq("SELECT type FROM sqlite_master WHERE name='_t_new3'") == [("view",)])
    writer(["DROP VIEW _t_new3", "CREATE TABLE _t_new3(id INTEGER PRIMARY KEY, note TEXT)",
            "INSERT INTO _t_new3(note) VALUES ('again')"])
    p = tool("upload")
    check("视图换成表: exit 0", p.returncode == 0)
    check("视图换成表: 远程视图没了、表有了且有 1 行",
          [remote_count("_t_new3", "view"), remote_count("_t_new3", "table"),
           cell(remoteq("SELECT COUNT(*) FROM _t_new3"))] == [0, 1, "1"])


def S20():
    print("\n=== S20 首次运行时同一行两边内容不同 ===")
    code, date, payload = first_backup_row()
    where = "code='%s' AND date='%s'" % (code, date)
    set_local = "UPDATE %s SET payload='%s' WHERE %s" % (T, payload.replace("'", "''"), where)

    def remote_payload():
        return cell(remoteq("SELECT payload FROM %s WHERE %s" % (T, where)))

    remoteq("UPDATE %s SET payload='{\"side\":\"remote\"}' WHERE %s" % (T, where))
    check("准备：远程的这一行改成了一个版本", remote_payload() == '{"side":"remote"}')
    fresh(W2)
    writer(["UPDATE %s SET payload='{\"side\":\"local\"}' WHERE %s" % (T, where)], W2)
    p = tool("upload", workdir=W2)
    check("upload: exit 0", p.returncode == 0)
    check("upload: 远程采用本地这一版", remote_payload() == '{"side":"local"}')
    check("upload: 本地这一版没有变", localq("SELECT payload FROM %s WHERE %s" % (T, where), W2) == [('{"side":"local"}',)])
    check("upload: 运行前备份了本地库", os.path.exists(W2 + "/winddata.db.before-first-sync.bak"))
    base, now = rows_of(BACKUP, T), rows_of(W2 + "/winddata.db", T)
    changed = [k for k in base if now.get(k) != base[k]]
    check("upload: 除了有意修改的那一行，备份里的行都完好", changed == [(code, date)], changed)
    check("upload: 远程的每一行本地都有", remote_rows_present_locally(W2))
    remoteq("UPDATE %s SET payload='{\"side\":\"remote2\"}' WHERE %s" % (T, where))
    fresh(W3)
    writer(["UPDATE %s SET payload='{\"side\":\"local2\"}' WHERE %s" % (T, where)], W3)
    p = tool("download", workdir=W3)
    check("download: exit 0", p.returncode == 0)
    check("download: 本地采用远程这一版", localq("SELECT payload FROM %s WHERE %s" % (T, where), W3) == [('{"side":"remote2"}',)])
    check("download: 输出里说明了这一点", "采用了远程版本" in p.stdout)
    check("download: 远程没有被改动", remote_payload() == '{"side":"remote2"}')
    check("download: 远程的每一行本地都有", remote_rows_present_locally(W3))
    # put the remote row back through the tool itself
    writer([set_local], W3)
    p = tool("upload", workdir=W3)
    check("恢复: exit 0", p.returncode == 0)
    check("恢复: 远程内容与备份逐行一致", remote_same_as_backup())


def S21():
    print("\n=== S21 状态文件丢失（引擎元数据还在）：按首次运行处理 ===")
    code, date, payload = first_backup_row()
    where = "code='%s' AND date='%s'" % (code, date)
    D = W4
    fresh(D)
    tool("download", workdir=D)
    os.remove(D + "/winddata.db.syncstate.json")
    writer([ROW % ("zztest-lost", '{"n":1}'),
            "UPDATE %s SET payload='{\"side\":\"lost-local\"}' WHERE %s" % (T, where)], D)
    p = tool("download", workdir=D)
    check("download: exit 0", p.returncode == 0)
    check("download: 按首次运行处理", "首次运行" in p.stdout)
    check("download: 本地新增的行保留并上传", scalar(remoteq("SELECT COUNT(*) FROM %s WHERE code='zztest-lost'" % T)) == 1)
    check("download: 内容不同的行采用远程版本", "采用了远程版本" in p.stdout)
    check("download: 远程的这一行没被改动", cell(remoteq("SELECT payload LIKE '%%lost-local%%' FROM %s WHERE %s" % (T, where))) == "0")
    os.remove(D + "/winddata.db.syncstate.json")
    writer(["UPDATE %s SET payload='{\"side\":\"lost-local2\"}' WHERE %s" % (T, where)], D)
    p = tool("upload", workdir=D)
    check("upload: exit 0", p.returncode == 0)
    check("upload: 本地这一版被上传", cell(remoteq("SELECT payload LIKE '%%lost-local2%%' FROM %s WHERE %s" % (T, where))) == "1")
    writer(["UPDATE %s SET payload='%s' WHERE %s" % (T, payload.replace("'", "''"), where)], D)
    p = tool("upload", workdir=D)
    check("恢复: exit 0", p.returncode == 0)
    check("恢复: 远程的这一行回到了备份里的内容",
          cell(remoteq("SELECT length(payload) FROM %s WHERE %s" % (T, where))) == str(len(payload))
          and cell(remoteq("SELECT payload LIKE '%%lost-local%%' FROM %s WHERE %s" % (T, where))) == "0")


def S23():
    print("\n=== S23 状态文件丢失时的结构变化和本地独有的对象 ===")
    D = W4
    fresh(D)
    writer(["CREATE TABLE _t_new4(id INTEGER PRIMARY KEY, note TEXT)",
            "INSERT INTO _t_new4(note) VALUES ('a'),('b')"], D)
    p = tool("upload", workdir=D)
    check("准备: exit 0", p.returncode == 0 and cell(remoteq("SELECT COUNT(*) FROM _t_new4")) == "2")
    # (a) the state file is gone; locally the table gained a column
    os.remove(D + "/winddata.db.syncstate.json")
    writer(["ALTER TABLE _t_new4 ADD COLUMN extra TEXT", "UPDATE _t_new4 SET extra='x' WHERE id=1"], D)
    p = tool("upload", workdir=D)
    check("本地多了列: exit 0", p.returncode == 0)
    check("本地多了列: 远程上的表按本地的结构重建",
          cell(remoteq("SELECT COUNT(*) FROM pragma_table_info('_t_new4')")) == "3"
          and cell(remoteq("SELECT extra FROM _t_new4 WHERE id=1")) == "x")
    check("本地多了列: 行数不变", cell(remoteq("SELECT COUNT(*) FROM _t_new4")) == "2")
    # (b) the state file is gone; locally the table is older and has an extra row
    os.remove(D + "/winddata.db.syncstate.json")
    writer(["DROP TABLE _t_new4", "CREATE TABLE _t_new4(id INTEGER PRIMARY KEY, note TEXT)",
            "INSERT INTO _t_new4(id, note) VALUES (1, 'a'), (2, 'b'), (3, 'only-local')"], D)
    p = tool("upload", workdir=D)
    check("本地缺列: exit 0", p.returncode == 0)
    check("本地缺列: 远程的结构没有被降级",
          cell(remoteq("SELECT COUNT(*) FROM pragma_table_info('_t_new4')")) == "3"
          and cell(remoteq("SELECT extra FROM _t_new4 WHERE id=1")) == "x")
    check("本地缺列: 远程的结构下载到了本地", localq("SELECT COUNT(*) FROM pragma_table_info('_t_new4')", D) == [(3,)])
    check("本地缺列: 本地独有的行也上传了", cell(remoteq("SELECT COUNT(*) FROM _t_new4 WHERE id=3")) == "1")
    check("本地缺列: 给出了提示", "以远程的结构为准" in p.stdout)
    # (c) the state file is gone; locally an index, a view and a trigger appeared
    os.remove(D + "/winddata.db.syncstate.json")
    writer(["CREATE INDEX _t_i4 ON _t_new4(note)", "CREATE VIEW _t_v4 AS SELECT id FROM _t_new4",
            "CREATE TRIGGER _t_tr4 AFTER INSERT ON _t_new4 BEGIN SELECT 1; END"], D)
    p = tool("upload", workdir=D)
    check("本地独有的对象: exit 0", p.returncode == 0)
    check("本地独有的索引、视图、触发器都传到了远程", [remote_count(n) for n in ("_t_i4", "_t_v4", "_t_tr4")] == [1, 1, 1])
    p = tool("download", workdir=D)
    check("之后 download 它们仍在本地",
          localq("SELECT COUNT(*) FROM sqlite_master WHERE name IN ('_t_i4','_t_v4','_t_tr4')", D) == [(3,)])


def S22():
    print("\n=== S22 远程是空库时的首次运行（临时远程库）===")
    if not (env.get("ZURL") and env.get("ZTOK")):
        print("  SKIP 没有设置 ZURL / ZTOK，这一项没有跑（见文件开头的说明）")
        skipped.append("S22")
        return
    e = {"TURSO_URL": env["ZURL"], "TURSO_AUTH_TOKEN": env["ZTOK"]}
    check("准备：临时远程库是空的", remote_objects(scratch=True) == [])
    fresh(WZ)
    p = tool("upload", workdir=WZ, extra_env=e, tag=" 空库")
    check("upload: exit 0", p.returncode == 0)
    check("upload: 输出说明远程是空库", "远程库里没有表" in p.stdout)
    check("upload: 远程结构与备份一致", remote_objects(scratch=True) == backup_objects(),
          set(remote_objects(scratch=True)) ^ set(backup_objects()))
    check("upload: 远程内容与备份逐行一致", remote_same_as_backup(scratch=True))
    check("upload: 本地结构与备份一致", local_objects(WZ + "/winddata.db") == backup_objects())
    fresh(WZ2)
    p = tool("download", workdir=WZ2, extra_env=e, tag=" 空库")
    check("download: exit 0", p.returncode == 0)
    check("download: 远程内容仍与备份逐行一致", remote_same_as_backup(scratch=True))
    check("download: 本地内容与备份逐行一致", same_as_backup(WZ2))


def CLEAN():
    print("\n=== 清理远程测试数据（通过工具本身）===")
    writer(["DROP VIEW IF EXISTS _t_v", "DROP TRIGGER IF EXISTS _t_tr", "DROP TABLE IF EXISTS _t_new",
            "DROP TABLE IF EXISTS _t_new3", "DELETE FROM %s WHERE code LIKE 'zztest%%'" % T])
    p = tool("upload")
    check("W1: exit 0", p.returncode == 0)
    writer(["DROP TABLE IF EXISTS _t_localonly"], W2)
    p = tool("upload", workdir=W2)
    check("W2: exit 0", p.returncode == 0)
    writer(["DROP TABLE IF EXISTS _t_localonly2"], W3)
    p = tool("upload", workdir=W3)
    check("W3: exit 0", p.returncode == 0)
    writer(["DROP TRIGGER IF EXISTS _t_tr4", "DROP VIEW IF EXISTS _t_v4", "DROP TABLE IF EXISTS _t_new4",
            "DELETE FROM %s WHERE code LIKE 'zztest%%'" % T], W4)
    p = tool("upload", workdir=W4)
    check("W4: exit 0", p.returncode == 0)
    names = TEST_TABLES + TEST_INDEXES + TEST_VIEWS + TEST_TRIGGERS
    check("远程测试对象已清除", [remote_count(n) for n in names] == [0] * len(names), names)
    check("远程测试行已清除", [scalar(remoteq("SELECT COUNT(*) FROM %s WHERE code LIKE 'zztest%%'" % t))
                           for t in TABLES] == [0, 0, 0, 0])
    check("远程内容与备份逐行一致", remote_same_as_backup())
    check("远程结构与备份一致", remote_objects() == backup_objects(), set(remote_objects()) ^ set(backup_objects()))


if __name__ == "__main__":
    if not os.path.exists(BACKUP):
        sys.exit("missing %s: the tests compare against this pristine copy of the database" % BACKUP)
    names = [a for a in sys.argv[1:] if not a.startswith("-")] or ["S%d" % i for i in range(1, 24)] + ["CLEAN"]
    try:
        if names[0] == "S1":          # only a fresh run may reset the remote directly
            remote_clean_of_tests()
        for n in names:
            globals()[n]()
    finally:
        bad = [r for r in results if not r[1]]
        print("\n==== %d checks, %d failed, %d skipped%s ====" % (
            len(results), len(bad), len(skipped), (" (" + ", ".join(skipped) + ")") if skipped else ""))
        for name, _ in bad:
            print("  FAILED:", name)
        if bad:
            print("scratch directory kept for inspection: %s" % work)
        else:
            shutil.rmtree(str(work), ignore_errors=True)
    sys.exit(1 if bad else 0)
