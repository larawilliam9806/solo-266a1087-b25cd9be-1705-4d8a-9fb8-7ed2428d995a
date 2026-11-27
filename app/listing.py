"""恢复页 / ``/api/backup/links`` 的增量核对缓存。

首次加载时完整核对一遍全部备份链路；之后的请求只依据现库的变更日志
（``change_log``）重算**受影响的备份行**，其余行直接复用缓存结果，
因此不再反复扫描现库，也不需要逐条重新核对所有备份链路。

一致性
------
- 变更日志由触发器在现库写入时记录受影响的端口记录号 / 现库链路记录号，
  配合内存里的“资产号+端口名 → 备份链路”“端口号 → 坐标”索引，可在
  O(变更数) 内定位相关备份行，无需扫描整库。
- 每个请求对现库开启一个只读快照事务（同一份已提交状态）；变更日志、端口
  与链路详情都在该快照内读取，因此列表、同号提示与统计彼此一致，并纳入
  请求开始前已提交的改动。
- WAL + ``busy_timeout`` 让读取不阻塞现库提交：生成列表期间值班员仍可正常
  改线，改动会在下一次请求被增量纳入。
- 现库或备份库被整体替换（重置演示数据 / 更换备份库）会改变库的
  ``instance_id``，缓存随之整体作废并按新库重新核对。
"""
from __future__ import annotations

import os
import sqlite3
import threading
from typing import Any, Dict, List, Optional, Set, Tuple

from . import core
from .db import connect, ensure_runtime_schema, read_instance_id, read_snapshot

_PORT_BY_ID_SQL = """
SELECT p.id AS port_id, d.asset_no AS asset_no, p.port_name AS port_name
FROM ports p JOIN devices d ON d.id = p.device_id
WHERE p.id = ?
"""

_ALL_PORT_COORDS_SQL = """
SELECT p.id AS port_id, d.asset_no AS asset_no, p.port_name AS port_name
FROM ports p JOIN devices d ON d.id = p.device_id
"""

_ALL_BACKUP_LINKS_SQL = """
SELECT l.id,
       pa.port_name AS a_port_name, da.asset_no AS a_asset_no,
       pb.port_name AS b_port_name, db.asset_no AS b_asset_no
FROM links l
JOIN ports pa ON pa.id = l.a_port_id
JOIN devices da ON da.id = pa.device_id
JOIN ports pb ON pb.id = l.b_port_id
JOIN devices db ON db.id = pb.device_id
ORDER BY l.id
"""

_HAS_CHANGE_LOG_SQL = (
    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='change_log'"
)


def _has_change_log(conn: sqlite3.Connection) -> bool:
    try:
        return conn.execute(_HAS_CHANGE_LOG_SQL).fetchone() is not None
    except sqlite3.DatabaseError:
        return False


def _max_change_seq(conn: sqlite3.Connection) -> int:
    """变更日志的分配水位（单调递增，删除旧行后也不会回退）。"""
    if not _has_change_log(conn):
        return 0
    row = conn.execute(
        "SELECT seq FROM sqlite_sequence WHERE name = 'change_log'"
    ).fetchone()
    allocated = int(row["seq"]) if row and row["seq"] is not None else 0
    current = conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM change_log").fetchone()
    return max(allocated, int(current["m"]))


def _oldest_change_seq(conn: sqlite3.Connection) -> Optional[int]:
    row = conn.execute("SELECT MIN(seq) AS m FROM change_log").fetchone()
    return int(row["m"]) if row and row["m"] is not None else None


def _file_identity(path: str) -> Tuple[int, int, int, int]:
    """文件 (设备, inode, 大小, mtime) 的 O(1) 指纹；文件不存在时全 0。"""
    try:
        st = os.stat(path)
    except OSError:
        return (0, 0, 0, 0)
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def _lookup_port(conn: sqlite3.Connection, port_id: int):
    return conn.execute(_PORT_BY_ID_SQL, (port_id,)).fetchone()


class _State:
    """某个 (现库, 备份库) 组合的缓存快照。"""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.ready = False
        self.live_iid = ""
        self.backup_iid = ""
        self.backup_sig: Optional[Tuple[int, int, int, int]] = None
        self.seq = 0
        self.order: List[int] = []
        self.items: Dict[int, Dict[str, Any]] = {}
        self.backup_ids: Set[int] = set()
        # (资产号, 端口名) 坐标 -> 使用该坐标的备份链路号
        self.coord_index: Dict[str, Set[int]] = {}
        # 现库端口记录号 -> 坐标；用于端口被删除/改名后仍能找到旧坐标
        self.port_coord: Dict[int, str] = {}


_states: Dict[Tuple[str, str], _State] = {}
_states_lock = threading.Lock()


def _state_for(live_path: str, backup_path: str) -> _State:
    key = (os.path.abspath(live_path), os.path.abspath(backup_path))
    with _states_lock:
        state = _states.get(key)
        if state is None:
            state = _State()
            _states[key] = state
        return state


def _ensure_schemas(
    state: _State, live: sqlite3.Connection
) -> None:
    """首次读取或现库被替换/升级时补齐变更日志与触发器。

    备份库只读使用：它是否需要重新核对靠文件身份与实例标识判断，不依赖
    其变更日志，因此无需（也不能在只读挂载上）为其建表。
    """
    live_iid = read_instance_id(live)
    live_has_log = _has_change_log(live)
    known_live = state.ready and bool(state.live_iid)
    same_live = bool(known_live and live_iid and live_iid == state.live_iid)
    # 同一个现库被外部删掉变更日志：旧水位无从推导，先作废缓存再补建
    if same_live and not live_has_log:
        state.ready = False
    if not state.ready or not live_iid or not same_live or not live_has_log:
        ensure_runtime_schema(live)


def _rebuild(
    state: _State,
    live: sqlite3.Connection,
    backup: sqlite3.Connection,
    live_iid: str,
    backup_iid: str,
    backup_sig: Tuple[int, int, int, int],
    live_seq: int,
) -> None:
    """完整核对：仅在首次加载或库被整体替换后执行。"""
    rows = backup.execute(_ALL_BACKUP_LINKS_SQL).fetchall()
    order = [r["id"] for r in rows]
    port_coord = {
        r["port_id"]: core.coord_key(r["asset_no"], r["port_name"])
        for r in live.execute(_ALL_PORT_COORDS_SQL)
    }

    items: Dict[int, Dict[str, Any]] = {}
    coord_index: Dict[str, Set[int]] = {}
    for row in rows:
        bid = row["id"]
        items[bid] = core.evaluate_link(live, bid, core.fetch_backup_link(backup, bid))
        for asset_no, port_name in (
            (row["a_asset_no"], row["a_port_name"]),
            (row["b_asset_no"], row["b_port_name"]),
        ):
            coord_index.setdefault(core.coord_key(asset_no, port_name), set()).add(bid)

    state.ready = True
    state.live_iid = live_iid
    state.backup_iid = backup_iid
    state.backup_sig = backup_sig
    state.seq = live_seq
    state.order = order
    state.items = items
    state.backup_ids = set(order)
    state.coord_index = coord_index
    state.port_coord = port_coord


def _apply_changes(
    state: _State, live: sqlite3.Connection, backup: sqlite3.Connection
) -> None:
    """只重算被变更日志点名的备份行。"""
    changes = live.execute(
        "SELECT scope, target FROM change_log WHERE seq > ? ORDER BY seq",
        (state.seq,),
    ).fetchall()
    if not changes:
        return
    port_ids: Set[int] = set()
    link_ids: Set[int] = set()
    for ch in changes:
        try:
            target = int(ch["target"])
        except (TypeError, ValueError):
            continue
        if ch["scope"] == "port":
            port_ids.add(target)
        elif ch["scope"] == "link":
            link_ids.add(target)

    # 端口记录可能被删除/改名/改资产号：旧坐标与新坐标都要纳入影响范围。
    affected_coords: Set[str] = set()
    for pid in port_ids:
        old = state.port_coord.get(pid)
        row = _lookup_port(live, pid)
        if row is None:
            new = None
            state.port_coord.pop(pid, None)
        else:
            new = core.coord_key(row["asset_no"], row["port_name"])
            state.port_coord[pid] = new
        if old is not None:
            affected_coords.add(old)
        if new is not None:
            affected_coords.add(new)

    affected: Set[int] = set()
    for coord in affected_coords:
        affected.update(state.coord_index.get(coord, ()))
    # 同号提示按现库链路记录号关联，与它接在哪里无关。
    affected.update(lid for lid in link_ids if lid in state.backup_ids)

    for bid in affected:
        state.items[bid] = core.evaluate_link(
            live, bid, core.fetch_backup_link(backup, bid)
        )


def _refresh(
    state: _State,
    live: sqlite3.Connection,
    backup: sqlite3.Connection,
    live_path: str,
    backup_path: str,
) -> None:
    """在两侧只读事务内把缓存推进到同一份已提交状态。"""
    live_iid = read_instance_id(live)
    # 备份库只读打开，它是否需要重新核对由文件身份与实例标识判断。
    backup_iid = read_instance_id(backup)
    live_seq = _max_change_seq(live)
    # 文件指纹 O(1)：即使备份库被替换成同样带旧实例标识的副本也能识别
    backup_sig = _file_identity(backup_path)

    replaced = (
        not state.ready
        or live_iid != state.live_iid
        or backup_iid != state.backup_iid
        or backup_sig != state.backup_sig
    )
    if replaced:
        _rebuild(state, live, backup, live_iid, backup_iid, backup_sig, live_seq)
        return

    if live_seq != state.seq:
        oldest = _oldest_change_seq(live)
        # 水位回退（日志表被重建）或日志缺口时无法保证增量完整 -> 全量重建
        if live_seq < state.seq or (oldest is not None and oldest > state.seq + 1):
            _rebuild(state, live, backup, live_iid, backup_iid, backup_sig, live_seq)
            return
        _apply_changes(state, live, backup)
        state.seq = live_seq


def _clone_item(base: Dict[str, Any]) -> Dict[str, Any]:
    item = dict(base)
    item["link_reasons"] = list(base.get("link_reasons", []))
    item["reasons"] = list(base.get("reasons", []))
    return item


# 变更日志保留条数：水位之下的旧条目可安全清理，避免日志无限增长。
_KEEP_CHANGES = 2000


def _prune_change_log(conn: sqlite3.Connection, done_seq: int) -> int:
    """水位以下旧条目积压过多时清理，返回清理到的最大序号（0 表示未清理）。

    始终保留最新的 ``_KEEP_CHANGES`` 条：落后于水位的读取方（其他 worker /
    进程）仍能凭“最早日志序号 > 自身水位 + 1”发现缺口并全量重建。
    """
    if done_seq <= 0:
        return 0
    try:
        row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS m, MIN(seq) AS lo FROM change_log"
        ).fetchone()
        cutoff = min(done_seq, int(row["m"]) - _KEEP_CHANGES)
        # 没有需要清理的旧条目时不做任何写操作（正常请求只读）
        if cutoff <= 0 or row["lo"] is None or int(row["lo"]) > cutoff:
            return 0
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM change_log WHERE seq <= ?", (cutoff,))
        conn.execute("COMMIT")
        return cutoff
    except sqlite3.Error:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        return 0


def _open_backup(path: str) -> sqlite3.Connection:
    """优先只读打开备份库；文件缺失或 WAL 附带文件受限时退回普通打开。"""
    conn: Optional[sqlite3.Connection] = None
    try:
        conn = connect(path, readonly=True)
        conn.execute("SELECT 1 FROM sqlite_master LIMIT 1")
        return conn
    except sqlite3.Error:
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass
        return connect(path)


def get_listing(live_path: str, backup_path: str) -> Dict[str, Any]:
    """返回与 ``evaluate_selection(全部备份 id)`` 等价的列表结果。"""
    state = _state_for(live_path, backup_path)
    with state.lock:
        live = connect(live_path)
        backup = _open_backup(backup_path)
        try:
            _ensure_schemas(state, live)
            with read_snapshot(backup):
                with read_snapshot(live):
                    _refresh(state, live, backup, live_path, backup_path)
            items = [_clone_item(state.items[bid]) for bid in state.order]
            order = list(state.order)
            # 积压过多时才真正写库清理；平时只是一次 COUNT 读。
            _prune_change_log(live, state.seq)
        finally:
            live.close()
            backup.close()

    # 勾选内部的端口重复检查纯内存完成，保持与预览 / 确认一致的口径。
    core.apply_batch_duplicate_check(items)
    all_restorable = bool(items) and all(it["restorable"] for it in items)
    return {"ids": order, "items": items, "all_restorable": all_restorable}
