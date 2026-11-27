"""恢复页 / API 列表的增量核对缓存测试。

覆盖：
- 首次加载完整核对，后续请求只按现库变更重算受影响的备份行（不扫整库）；
- 现库增删链路会更新相关端口占用与同号提示，端口备注改动反映到列表；
- 一次请求内的列表 / 提示 / 统计取自现库同一份已提交快照，并纳入请求前
  已提交的改动；生成列表期间现库照常提交改线；
- 重置演示数据 / 更换备份库后缓存按新库重新核对。
"""
import shutil
import threading

from app import core, listing
from app import create_app
from app.db import connect
from app.seed import seed_demo


def make_client(live, backup):
    app = create_app(
        {
            "TESTING": True,
            "AUTO_SEED": False,
            "LIVE_DB": live,
            "BACKUP_DB": backup,
            "SECRET_KEY": "unit-test-key",
        }
    )
    return app.test_client()


def reset_cache():
    with listing._states_lock:
        listing._states.clear()


def listing_by_id(client):
    data = client.get("/api/backup/links").get_json()
    return {it["backup_id"]: it for it in data["items"]}


def port_id(conn, asset, name):
    row = core.find_live_port(conn, asset, name)
    return row["port_id"] if row else None


def occupy(live_path, a, b, link_no="X"):
    conn = connect(live_path)
    try:
        p = core.find_live_port(conn, *a)
        q = core.find_live_port(conn, *b)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO links (link_no,a_port_id,b_port_id,source) "
            "VALUES (?,?,?,'manual')",
            (link_no, p["port_id"], q["port_id"]),
        )
        conn.execute("COMMIT")
    finally:
        conn.close()


def test_second_request_reuses_cache_without_full_rescan(tmp_path, monkeypatch):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    calls = []
    orig = core.evaluate_link

    def counting(*args, **kwargs):
        calls.append(args[1])
        return orig(*args, **kwargs)

    monkeypatch.setattr(core, "evaluate_link", counting)

    first = listing_by_id(client)
    assert len(calls) == len(first)  # 首次加载完整核对
    calls.clear()

    second = listing_by_id(client)
    assert calls == []  # 无变更时不再逐条核对
    assert {k: v["restorable"] for k, v in first.items()} == {
        k: v["restorable"] for k, v in second.items()
    }

    # 只改一个端口备注，只应重算用到该端口的备份行
    conn = connect(live)
    try:
        pid = port_id(conn, "ZC-PP-11", "P03")
    finally:
        conn.close()
    assert client.patch(f"/api/live/ports/{pid}", json={"remark": "新备注"}).status_code == 200
    third = listing_by_id(client)
    assert calls == [3]  # 仅 BK#3 的 A 端是 PP11/P03
    assert third[3]["a"]["port"]["remark"] == "新备注"


def test_port_occupancy_and_id_hint_update(tmp_path):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    items = listing_by_id(client)
    assert items[3]["restorable"] is True
    assert items[7]["id_hint"]["kind"] == "reused"

    # 现库占用 BK#3 的 A 端
    occupy(live, ("ZC-PP-11", "P03"), ("ZC-PP-11", "P07"))
    items = listing_by_id(client)
    assert items[3]["restorable"] is False
    assert "ZC-PP-11/P03" in " ".join(items[3]["reasons"])

    # 现库链路 #7 被移到别处（记录号不变），同号提示仍应更新
    conn = connect(live)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM links WHERE id=7")
        pa = port_id(conn, "ZC-HX-02", "GE1/0/1")
        pb = port_id(conn, "ZC-HX-02", "GE1/0/4")
        conn.execute(
            "INSERT INTO links (id,link_no,a_port_id,b_port_id,source) "
            "VALUES (7,'MOVED',?,?,'manual')",
            (pa, pb),
        )
        conn.execute("COMMIT")
    finally:
        conn.close()

    items = listing_by_id(client)
    hint = items[7]["id_hint"]["live_link"]
    assert items[7]["id_hint"]["kind"] == "reused"
    assert (hint["a_asset_no"], hint["a_port_name"]) == ("ZC-HX-02", "GE1/0/1")


def test_listing_includes_changes_committed_before_request(tmp_path):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    listing_by_id(client)  # 建立缓存
    occupy(live, ("ZC-PP-11", "P05"), ("ZC-PP-11", "P08"))  # BK#7 的 A 端

    data = client.get("/api/backup/links").get_json()
    item7 = next(it for it in data["items"] if it["backup_id"] == 7)
    assert item7["restorable"] is False
    assert "ZC-PP-11/P05" in " ".join(item7["reasons"])

    # 页面统计与同一列表一致
    html = client.get("/").get_data(as_text=True)
    assert "现库已无相同两端（疑似误删）" in html


def test_concurrent_write_during_listing_is_consistent(tmp_path, monkeypatch):
    """生成列表期间现库提交改线：本次请求用同一份快照，下次请求纳入改动。"""
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)
    listing_by_id(client)  # 建立缓存

    states = {"fired": False, "ok": False}

    orig_refresh = listing._refresh

    def refresh_with_concurrent_write(state, lv, bk, *args, **kwargs):
        if not states["fired"]:
            states["fired"] = True

            def write():
                try:
                    occupy(live, ("ZC-PP-11", "P03"), ("ZC-PP-11", "P07"), "CONCURRENT")
                    states["ok"] = True
                except Exception:
                    states["ok"] = False

            t = threading.Thread(target=write)
            t.start()
            t.join()  # 读取事务进行中，写入仍能提交（WAL + 读快照）
        return orig_refresh(state, lv, bk, *args, **kwargs)

    monkeypatch.setattr(listing, "_refresh", refresh_with_concurrent_write)

    data = client.get("/api/backup/links").get_json()
    assert states["fired"] and states["ok"]
    item3 = next(it for it in data["items"] if it["backup_id"] == 3)
    # 本次请求开始时该改动尚未提交 —— 仍是一致的前一快照
    assert item3["restorable"] is True

    # 下一次请求必须看到这次已提交的改动
    item3b = next(
        it
        for it in client.get("/api/backup/links").get_json()["items"]
        if it["backup_id"] == 3
    )
    assert item3b["restorable"] is False


def test_reseed_rechecks_all(tmp_path):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    assert client.get("/api/backup/links").get_json()["total"] == 9

    occupy(live, ("ZC-PP-11", "P03"), ("ZC-PP-11", "P07"))
    assert listing_by_id(client)[3]["restorable"] is False

    assert client.post("/api/demo/reseed").status_code == 200
    assert listing_by_id(client)[3]["restorable"] is True


def test_replaced_backup_db_rechecked(tmp_path):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    assert client.get("/api/backup/links").get_json()["total"] == 9

    # 用另一份“备份库”文件整体替换（模拟更换备份库）
    alt = str(tmp_path / "backup_alt.db")
    seed_demo(live, alt)
    conn = connect(alt)
    try:
        conn.execute("DELETE FROM links WHERE id=9")
    finally:
        conn.close()
    shutil.copyfile(alt, backup)

    data = client.get("/api/backup/links").get_json()
    assert data["total"] == 8
    assert [it["backup_id"] for it in data["items"]] == list(range(1, 9))


def test_cache_equals_direct_evaluation(tmp_path):
    """增量缓存的结果必须与直接完整核对逐字段一致。"""
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    listing_by_id(client)  # 建立缓存
    occupy(live, ("ZC-PP-11", "P03"), ("ZC-PP-11", "P07"))
    conn = connect(live)
    try:
        pid = port_id(conn, "ZC-PP-12", "P03")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE ports SET remark='缓存后的备注' WHERE id=?", (pid,))
        conn.execute("COMMIT")
    finally:
        conn.close()
    listing_by_id(client)  # 增量更新缓存

    api = client.get("/api/backup/links").get_json()
    bk = connect(backup)
    lv = connect(live)
    try:
        direct = core.evaluate_selection(
            bk, lv, [it["backup_id"] for it in api["items"]]
        )
    finally:
        bk.close()
        lv.close()
    assert api["items"] == direct["items"]


def test_port_insert_and_rename_reflected(tmp_path):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    assert listing_by_id(client)[6]["restorable"] is False  # ZC-OLD-99 不存在

    # 现库补建设备与端口 -> BK#6 变成可补回
    conn = connect(live)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO devices (asset_no,name) VALUES ('ZC-OLD-99','补建设备')"
        )
        did = conn.execute(
            "SELECT id FROM devices WHERE asset_no='ZC-OLD-99'"
        ).fetchone()["id"]
        conn.execute(
            "INSERT INTO ports (device_id,port_name) VALUES (?,'F0/1')", (did,)
        )
        conn.execute("COMMIT")
    finally:
        conn.close()
    item6 = listing_by_id(client)[6]
    assert item6["restorable"] is True
    pid = item6["a"]["port"]["port_id"]

    # 端口改名 -> 旧坐标匹配失效，BK#6 不再可补回
    conn = connect(live)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE ports SET port_name='F0/9' WHERE id=?", (pid,))
        conn.execute("COMMIT")
    finally:
        conn.close()
    item6 = listing_by_id(client)[6]
    assert item6["restorable"] is False
    assert item6["a"]["port"] is None


def test_port_deletion_reflected(tmp_path):
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    assert listing_by_id(client)[3]["restorable"] is True

    conn = connect(live)
    try:
        pid = port_id(conn, "ZC-PP-11", "P03")
        conn.execute("DELETE FROM ports WHERE id=?", (pid,))
    finally:
        conn.close()

    item3 = listing_by_id(client)[3]
    assert item3["restorable"] is False
    assert item3["a"]["port"] is None


def test_same_number_hint_updates_even_when_link_elsewhere(tmp_path):
    """同号链路接在别处（与备份坐标无关）时，同号提示也要更新。"""
    live = str(tmp_path / "live.db")
    backup = str(tmp_path / "backup.db")
    seed_demo(live, backup)
    reset_cache()
    client = make_client(live, backup)

    item8 = listing_by_id(client)[8]
    assert item8["id_hint"]["kind"] == "free"
    assert item8["restorable"] is True

    conn = connect(live)
    try:
        conn.execute("BEGIN IMMEDIATE")
        pa = port_id(conn, "ZC-HX-01", "GE1/0/24")
        pb = port_id(conn, "ZC-HX-02", "GE1/0/4")
        conn.execute(
            "INSERT INTO links (id,link_no,a_port_id,b_port_id,source) "
            "VALUES (8,'GHOST',?,?,'manual')",
            (pa, pb),
        )
        conn.execute("COMMIT")
    finally:
        conn.close()

    item8 = listing_by_id(client)[8]
    assert item8["id_hint"]["kind"] == "reused"
    assert item8["id_hint"]["live_link"]["link_no"] == "GHOST"
    # 同号链路接在别处，不影响 BK#8 自身的可补回判定
    assert item8["restorable"] is True
