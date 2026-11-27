"""SQLite 连接与库结构。

备份库与现库使用完全相同的配线库结构，各自对应一个独立的 SQLite 文件。
匹配链路两端时只使用 (设备资产号, 端口名)，绝不使用 links.id —— 备份中的
记录号在现库可能已经被新链路复用。
"""
from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from typing import Iterator, Union

PathLike = Union[str, os.PathLike]

SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

-- 每个数据库实例一个随机标识：文件被重建（重置演示数据 / 更换备份库）
-- 后标识随之改变，读取方可据此丢弃旧缓存。
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
INSERT OR IGNORE INTO meta (key, value)
VALUES ('instance_id', lower(hex(randomblob(16))));

CREATE TABLE IF NOT EXISTS devices (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    asset_no TEXT    NOT NULL UNIQUE,          -- 设备资产号
    name     TEXT    NOT NULL,                 -- 设备名称
    model    TEXT,                             -- 设备型号
    location TEXT                              -- 机房/机柜位置
);

CREATE TABLE IF NOT EXISTS ports (
    id        INTEGER PRIMARY KEY AUTOINCREMENT, -- 现库端口记录号
    device_id INTEGER NOT NULL REFERENCES devices(id),
    port_name TEXT    NOT NULL,                  -- 端口名
    port_type TEXT,                              -- 端口类型（电口/光口）
    speed     TEXT,                              -- 速率
    status    TEXT    NOT NULL DEFAULT '在用',
    remark    TEXT,
    UNIQUE (device_id, port_name)
);

CREATE TABLE IF NOT EXISTS links (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT, -- 链路记录号
    link_no                 TEXT,                               -- 链路编号
    a_port_id               INTEGER NOT NULL REFERENCES ports(id),
    b_port_id               INTEGER NOT NULL REFERENCES ports(id),
    cable_type              TEXT,
    remark                  TEXT,
    source                  TEXT NOT NULL DEFAULT 'manual',
    restored_from_backup_id INTEGER,
    created_at              TEXT NOT NULL DEFAULT (datetime('now', 'localtime')),
    CHECK (a_port_id <> b_port_id)
);

CREATE INDEX IF NOT EXISTS idx_links_a_port ON links(a_port_id);
CREATE INDEX IF NOT EXISTS idx_links_b_port ON links(b_port_id);
CREATE INDEX IF NOT EXISTS idx_ports_device_port ON ports(device_id, port_name);

-- 现库变更日志：记录每一次可能影响“待补链路核对结果”的写入所涉及的
-- 端口 / 链路记录号。读取方据此只重算受影响的备份行，无需扫描整库。
--   scope='port'   target=端口记录号（端口新增/删除/改字段，或链路增删导致占用变化）
--   scope='link'   target=现库链路记录号（链路增删/改线，含同号提示与占用）
CREATE TABLE IF NOT EXISTS change_log (
    seq    INTEGER PRIMARY KEY AUTOINCREMENT,
    scope  TEXT    NOT NULL,
    target INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_change_log_seq ON change_log(seq);

-- 每个端口最多接一条链路：无论它出现在 A 端还是 B 端都算占用。
-- 应用层在事务内预先检查，触发器作为最终兜底，防止任何写入（含直接写库）
-- 造成一个端口出现在两条链路上。
CREATE TRIGGER IF NOT EXISTS trg_links_port_unique_insert
AFTER INSERT ON links
BEGIN
    SELECT CASE WHEN EXISTS (
        SELECT 1 FROM links x
        WHERE x.id <> NEW.id
          AND (x.a_port_id IN (NEW.a_port_id, NEW.b_port_id)
               OR x.b_port_id IN (NEW.a_port_id, NEW.b_port_id))
    )
    THEN RAISE(ABORT, 'PORT_ALREADY_OCCUPIED')
    END;
END;

-- 变更日志单独成触发器：旧版本库里占用触发器已存在且被
-- CREATE TRIGGER IF NOT EXISTS 跳过，独立命名可确保日志一定生效。
CREATE TRIGGER IF NOT EXISTS trg_links_log_insert
AFTER INSERT ON links
BEGIN
    INSERT INTO change_log (scope, target) VALUES ('link', NEW.id);
    INSERT INTO change_log (scope, target) VALUES ('port', NEW.a_port_id);
    INSERT INTO change_log (scope, target) VALUES ('port', NEW.b_port_id);
END;

CREATE TRIGGER IF NOT EXISTS trg_links_log_delete
AFTER DELETE ON links
BEGIN
    INSERT INTO change_log (scope, target) VALUES ('link', OLD.id);
    INSERT INTO change_log (scope, target) VALUES ('port', OLD.a_port_id);
    INSERT INTO change_log (scope, target) VALUES ('port', OLD.b_port_id);
END;

CREATE TRIGGER IF NOT EXISTS trg_links_log_update
AFTER UPDATE OF a_port_id, b_port_id, link_no, cable_type, remark ON links
BEGIN
    INSERT INTO change_log (scope, target) VALUES ('link', NEW.id);
    INSERT INTO change_log (scope, target) VALUES ('link', OLD.id);
    INSERT INTO change_log (scope, target) VALUES ('port', NEW.a_port_id);
    INSERT INTO change_log (scope, target) VALUES ('port', NEW.b_port_id);
    INSERT INTO change_log (scope, target) VALUES ('port', OLD.a_port_id);
    INSERT INTO change_log (scope, target) VALUES ('port', OLD.b_port_id);
END;

CREATE TRIGGER IF NOT EXISTS trg_links_port_unique_update
BEFORE UPDATE OF a_port_id, b_port_id ON links
BEGIN
    SELECT CASE WHEN EXISTS (
        SELECT 1 FROM links x
        WHERE x.id <> NEW.id
          AND (x.a_port_id IN (NEW.a_port_id, NEW.b_port_id)
               OR x.b_port_id IN (NEW.a_port_id, NEW.b_port_id))
    )
    THEN RAISE(ABORT, 'PORT_ALREADY_OCCUPIED')
    END;
END;

-- 端口 / 设备字段变化（备注、状态、资产号、端口名等）都会影响预览所列记录
-- 与按资产号+端口名匹配的结果，因此按端口记录号记入变更日志。
CREATE TRIGGER IF NOT EXISTS trg_ports_log_insert
AFTER INSERT ON ports
BEGIN
    INSERT INTO change_log (scope, target) VALUES ('port', NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS trg_ports_log_update
AFTER UPDATE ON ports
BEGIN
    INSERT INTO change_log (scope, target) VALUES ('port', OLD.id);
    INSERT INTO change_log (scope, target) VALUES ('port', NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS trg_ports_log_delete
AFTER DELETE ON ports
BEGIN
    INSERT INTO change_log (scope, target) VALUES ('port', OLD.id);
END;

CREATE TRIGGER IF NOT EXISTS trg_devices_log_update
AFTER UPDATE ON devices
BEGIN
    INSERT INTO change_log (scope, target)
    SELECT 'port', id FROM ports WHERE device_id = NEW.id;
    INSERT INTO change_log (scope, target)
    SELECT 'port', id FROM ports WHERE device_id = OLD.id;
END;

CREATE TRIGGER IF NOT EXISTS trg_devices_log_delete
AFTER DELETE ON devices
BEGIN
    INSERT INTO change_log (scope, target)
    SELECT 'port', id FROM ports WHERE device_id = OLD.id;
END;
"""


def connect(path: PathLike, *, readonly: bool = False) -> sqlite3.Connection:
    """打开一个配置好的 SQLite 连接。

    isolation_level=None 使用自动提交模式；需要事务时显式执行
    BEGIN IMMEDIATE，以便确认操作拿到写锁并读到最新已提交数据。

    ``readonly=True`` 时以只读方式打开（备份库只读使用），不会改动文件。
    """
    path = os.fspath(path)
    if readonly:
        from urllib.parse import quote

        uri = f"file:{quote(os.path.abspath(path))}?mode=ro"
        conn = sqlite3.connect(
            uri, timeout=30, isolation_level=None, uri=True
        )
    else:
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")
    if not readonly:
        # WAL 让读事务（例如生成恢复列表）与现库写入并行：读者看到一致的已提交
        # 快照，写者不必等待读者结束，改线可以照常提交。
        try:
            conn.execute("PRAGMA journal_mode = WAL")
        except sqlite3.DatabaseError:
            # 个别文件系统不支持 WAL 时退回默认日志模式，功能不受影响
            pass
    return conn


def init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_SQL)


def ensure_meta(conn: sqlite3.Connection) -> None:
    """为旧版本创建的库补建 meta 表（幂等）。"""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
    )
    conn.execute(
        "INSERT OR IGNORE INTO meta (key, value) "
        "VALUES ('instance_id', lower(hex(randomblob(16))))"
    )


def read_instance_id(conn: sqlite3.Connection) -> str:
    """只读地取库实例标识；旧库或不可写库可能返回空字符串。"""
    try:
        row = conn.execute(
            "SELECT value FROM meta WHERE key = 'instance_id'"
        ).fetchone()
    except sqlite3.DatabaseError:
        return ""
    return row["value"] if row else ""


def instance_id(conn: sqlite3.Connection) -> str:
    """读取库实例标识；缺失时补建 meta 表。库被重建/替换后标识随之变化。"""
    iid = read_instance_id(conn)
    if not iid:
        ensure_meta(conn)
        iid = read_instance_id(conn)
    return iid


def ensure_runtime_schema(conn: sqlite3.Connection) -> None:
    """确保运行时所需的对象（meta、变更日志、触发器）存在（幂等）。

    供旧库或运行中被替换的库在首次读取前升级；必须在事务之外调用。
    """
    conn.executescript(SCHEMA_SQL)


@contextmanager
def read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """把随后的多条读取固定在同一份已提交状态上。

    使用 ``BEGIN`` 开启读事务并立刻发一条读语句固定快照；WAL 库读取已提交
    快照且不阻塞写入，因而“生成列表期间现库照常提交改线”不受影响。
    """
    conn.execute("BEGIN")
    conn.execute("SELECT 1 FROM sqlite_master LIMIT 1")  # 固定快照
    try:
        yield conn
    finally:
        try:
            conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass


def is_initialized(path: PathLike) -> bool:
    if not os.path.exists(path):
        return False
    try:
        conn = connect(path)
        try:
            row = conn.execute(
                "SELECT count(*) AS n FROM sqlite_master "
                "WHERE type='table' AND name IN ('devices','ports','links')"
            ).fetchone()
            return bool(row and row["n"] == 3)
        finally:
            conn.close()
    except sqlite3.DatabaseError:
        return False
