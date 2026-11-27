"""摘要重建（digest rebuild）：摘要缺项/哈希有误时，以 **商品实价(products)**
和 **变更流水(change_log)** 为准，按“重建号”逐步重建新一代摘要。

硬规则：
- 每一步对“商品记录 / 变更流水”的实际读取合计最多
  ``config.REBUILD_STEP_READ_LIMIT``(=64) 条；按商品号点查而查空也计 1 条
  商品读数；
- 每成功推进一步就在同一事务提交进度（rebuild_jobs 行 + 新一代节点行），
  推进失败回滚本步，保留上一次已提交进度；所有状态落 SQLite，重启后可凭
  重建号继续；
- 重建期间旧摘要 ``digest_nodes`` 仍是“当前世代”，但 meta.digest_state =
  'rebuilding'，核对据此报 digest_unavailable；开工时旧摘要被冻结复制到
  ``digest_original_nodes`` 供排障；
- 新摘要先写 ``digest_rebuild_nodes``（按 rebuild_id 隔离），启用时在一个
  IMMEDIATE 事务内追平全部已提交流水、重算内部节点、原子换入 digest_nodes，
  并把 digest_epoch +1、旧世代置为 retired（发单栅栏）。
"""
from __future__ import annotations

import sqlite3
from typing import Any

from . import digests
from .config import PRODUCT_MAX, PRODUCT_MIN, REBUILD_STEP_READ_LIMIT, settings
from .db import Database, now_iso

SCAN_ID_START = PRODUCT_MIN
SCAN_ID_END = PRODUCT_MAX
SCAN_TOTAL_IDS = PRODUCT_MAX - PRODUCT_MIN + 1  # 4096


class RebuildError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        extra: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = extra or {}


class _StepDrillFail(Exception):
    """演练用：本步在提交前失败，事务回滚，进度停在上次提交点。"""


# --------------------------------------------------------------------------- meta helpers
def digest_meta(conn: sqlite3.Connection) -> dict[str, Any]:
    state = Database.get_meta(conn, "digest_state", "ready") or "ready"
    epoch = int(Database.get_meta(conn, "digest_epoch", "1") or "1")
    active_rid = Database.get_meta(conn, "digest_rebuild_active_id") or None
    return {
        "digest_state": state,
        "digest_available": state != "rebuilding",
        "available": state != "rebuilding",
        "digest_epoch": epoch,
        "epoch": epoch,
        "digest_generation": epoch,
        "generation": epoch,
        "active_rebuild_id": active_rid,
        "rebuild_id": active_rid,
    }


def current_status(db: Database) -> dict[str, Any]:
    with db.read_tx() as conn:
        meta = digest_meta(conn)
        root = digests.read_digest(conn, 0, "")
        active_job = None
        if meta["active_rebuild_id"]:
            row = _get_job_row(conn, meta["active_rebuild_id"])
            if row is not None:
                active_job = serialize_job(row)
        latest_row = conn.execute(
            "SELECT * FROM digest_rebuild_jobs ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        latest = serialize_job(latest_row) if latest_row is not None else None
        gen_rows = conn.execute(
            "SELECT * FROM digest_generations ORDER BY generation DESC LIMIT 5"
        ).fetchall()
    return {
        "ok": True,
        "role": settings.role,
        **meta,
        "state": meta["digest_state"],
        "status": meta["digest_state"],
        "step_read_limit": REBUILD_STEP_READ_LIMIT,
        "max_reads_per_step": REBUILD_STEP_READ_LIMIT,
        "product_id_range": [PRODUCT_MIN, PRODUCT_MAX],
        "root": root,
        "root_hash": root["hash"],
        "dcount": root["dcount"],
        "active_rebuild": active_job,
        "latest_rebuild": latest,
        "generations": [dict(r) for r in gen_rows],
        "message": (
            "摘要重建中：核对暂报摘要不可用，原单/名单与收银口径不变"
            if meta["digest_state"] == "rebuilding"
            else "摘要可用"
        ),
    }


def current_epoch(db: Database) -> int:
    with db.read_tx() as conn:
        return digest_meta(conn)["digest_epoch"]


def active_rebuild_id(db: Database) -> str | None:
    """当前未完工（running/ready）的重建号；完工/中止后为 None。"""
    with db.read_tx() as conn:
        rid = Database.get_meta(conn, "digest_rebuild_active_id") or None
        if not rid:
            return None
        row = _get_job_row(conn, rid)
        if row is not None and row["status"] in ("running", "ready"):
            return rid
        return None


# --------------------------------------------------------------------------- job rows / resolve
def _get_job_row(conn: sqlite3.Connection, rebuild_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM digest_rebuild_jobs WHERE rebuild_id=?", (rebuild_id,)
    ).fetchone()


def _resolve_row(conn: sqlite3.Connection, rebuild_id: str | None) -> sqlite3.Row | None:
    if rebuild_id in (None, "", "latest", "current", "active", "last"):
        rid = Database.get_meta(conn, "digest_rebuild_active_id")
        if rid:
            row = _get_job_row(conn, rid)
            if row is not None:
                return row
        return conn.execute(
            "SELECT * FROM digest_rebuild_jobs ORDER BY seq DESC LIMIT 1"
        ).fetchone()

    rid = str(rebuild_id)
    row = _get_job_row(conn, rid)
    if row is not None:
        return row
    # 容错：纯数字既可能是 seq，也可能是省略前缀/前导零的重建号
    if rid.isdigit():
        n = int(rid)
        row = conn.execute(
            "SELECT * FROM digest_rebuild_jobs WHERE seq=?", (n,)
        ).fetchone()
        if row is not None:
            return row
        for candidate in (f"RB-{n:06d}", f"RB-{n:04d}", f"RB-{n}"):
            row = _get_job_row(conn, candidate)
            if row is not None:
                return row
    return None


def load_job(db: Database, rebuild_id: str | None = None) -> dict[str, Any] | None:
    with db.read_tx() as conn:
        row = _resolve_row(conn, rebuild_id)
        return serialize_job(row) if row is not None else None


def list_jobs(db: Database, limit: int = 50) -> list[dict[str, Any]]:
    with db.read_tx() as conn:
        rows = conn.execute(
            "SELECT * FROM digest_rebuild_jobs ORDER BY seq DESC LIMIT ?", (limit,)
        ).fetchall()
        return [serialize_job(r) for r in rows]


def _clamp_batch(batch_size: Any, fallback: int = REBUILD_STEP_READ_LIMIT) -> int:
    try:
        n = int(batch_size) if batch_size is not None else int(fallback)
    except (TypeError, ValueError):
        n = int(fallback)
    return max(1, min(REBUILD_STEP_READ_LIMIT, n))


def serialize_job(row: sqlite3.Row) -> dict[str, Any]:
    j = dict(row)
    rid = j["rebuild_id"]
    scanned = int(j.get("scanned_ids") or 0)
    product_empty = int(j.get("product_empty") or 0)
    product_hits = int(j.get("product_hits") or 0)
    log_reads = int(j.get("log_reads") or 0)
    reads_total = int(j.get("reads_total") or 0)
    step_no = int(j.get("step_no") or 0)
    cursor = int(j.get("cursor_id") or SCAN_ID_START)
    status = j["status"]
    phase = j["phase"]

    scan_done = cursor > SCAN_ID_END
    if status == "completed":
        percent = 100.0
    elif scan_done:
        percent = 99.0
    else:
        percent = round(100.0 * scanned / SCAN_TOTAL_IDS, 4)

    completed = status == "completed"
    ready = status == "ready"
    running = status == "running"
    aborted = status == "aborted"
    failed = status == "failed"

    last_reads = int(j.get("last_step_reads") or 0)
    last_product = int(j.get("last_product_reads") or 0)
    last_log = int(j.get("last_log_reads") or 0)
    last_empty = int(j.get("last_empty_reads") or 0)

    status_aliases = {
        "running": ["running", "in_progress", "processing", "pending", "building"],
        "ready": ["ready", "built", "caught_up", "ready_to_activate", "pending_activation"],
        "completed": ["completed", "done", "finished", "success", "activated", "active"],
        "aborted": ["aborted", "cancelled", "canceled", "stopped"],
        "failed": ["failed", "error"],
    }.get(status, [status])

    phase_label = {
        "scan_products": "逐号点查商品实价并重建叶摘要",
        "catchup_log": "追读变更流水并补齐重建摘要",
        "ready": "已追平，等待启用新摘要",
        "activating": "启用事务中",
        "completed": "新摘要已启用",
    }.get(phase, phase)
    status_label = {
        "running": "重建推进中（核对报摘要不可用）",
        "ready": "重建内容已就绪，待启用",
        "completed": "重建完成，新摘要已启用，核对恢复",
        "aborted": "重建已中止，沿用原摘要",
        "failed": "重建步骤失败，进度保留在上次提交点",
    }.get(status, status)

    progress = {
        "status": status,
        "phase": phase,
        "phase_label_zh": phase_label,
        "step": step_no,
        "step_no": step_no,
        "step_count": step_no,
        "cursor_id": cursor,
        "next_product_id": cursor if not scan_done else None,
        "product_range": [PRODUCT_MIN, PRODUCT_MAX],
        "products_total": SCAN_TOTAL_IDS,
        "total_products": SCAN_TOTAL_IDS,
        "total": SCAN_TOTAL_IDS,
        "processed_count": scanned,
        "scanned_count": scanned,
        "scanned_ids": scanned,
        "scanned": scanned,
        "processed": scanned,
        "products_read_total": scanned,
        "product_reads_total": scanned,
        "product_hits": product_hits,
        "found": product_hits,
        "hit_reads": product_hits,
        "product_hits_total": product_hits,
        "product_empty_reads_total": product_empty,
        "empty_product_reads_total": product_empty,
        "empty_reads_total": product_empty,
        "empty_total": product_empty,
        "misses_total": product_empty,
        "scan_done": scan_done,
        "log_cursor_seq": int(j.get("log_cursor_seq") or 0),
        "log_reads_total": log_reads,
        "logs_read_total": log_reads,
        "reads_total": reads_total,
        "total_reads": reads_total,
        "cumulative_reads": reads_total,
        # 以下短名描述“刚完成的这一步”的实读数
        "product_reads": last_product,
        "log_reads": last_log,
        "empty_reads": last_empty,
        "empty": last_empty,
        "misses": last_empty,
        "last_step_reads": last_reads,
        "step_reads": last_reads,
        "reads": last_reads,
        "actual_reads": last_reads,
        "read_count": last_reads,
        "last_product_reads": last_product,
        "last_log_reads": last_log,
        "last_empty_reads": last_empty,
        "percent": percent,
        "progress_percent": percent,
        "pct": percent,
        "fraction": round(scanned / SCAN_TOTAL_IDS, 6),
        "ratio": round(scanned / SCAN_TOTAL_IDS, 6),
        "scan_steps_total": SCAN_TOTAL_IDS // REBUILD_STEP_READ_LIMIT,
        "scan_steps_done": (scanned + REBUILD_STEP_READ_LIMIT - 1) // REBUILD_STEP_READ_LIMIT,
        "done": completed,
        "completed": completed,
        "finished": completed,
        "has_more": not completed,
        "has_next": not completed,
        "activated": completed,
        "ready_to_activate": ready,
        "ready": ready,
        "running": running,
    }

    j.update(
        {
            "id": rid,
            "rebuild_no": rid,
            "rid": rid,
            "task_id": rid,
            "job_id": rid,
            "state": status,
            "status_aliases": status_aliases,
            "status_label_zh": status_label,
            "phase_label_zh": phase_label,
            "step_read_limit": int(j.get("batch_size") or REBUILD_STEP_READ_LIMIT),
            "max_reads_per_step": REBUILD_STEP_READ_LIMIT,
            "limit": REBUILD_STEP_READ_LIMIT,
            "progress": progress,
            # 顶层也铺平一份，方便直接断言
            "step_no": step_no,
            "cursor_id": cursor,
            "next_product_id": cursor if not scan_done else None,
            "scanned_ids": scanned,
            "scanned": scanned,
            "products_total": SCAN_TOTAL_IDS,
            "total_products": SCAN_TOTAL_IDS,
            "total": SCAN_TOTAL_IDS,
            "processed_count": scanned,
            "scanned_count": scanned,
            "has_more": not completed,
            "has_next": not completed,
            "product_reads_total": scanned,
            "product_empty": product_empty,
            "empty_reads_total": product_empty,
            "percent": percent,
            "progress_percent": percent,
            "reads_total": reads_total,
            "total_reads": reads_total,
            "cumulative_reads": reads_total,
            "last_step_reads": last_reads,
            "step_reads": last_reads,
            "reads": last_reads,
            "actual_reads": last_reads,
            "read_count": last_reads,
            "actual_read_count": last_reads,
            "records_read": last_reads,
            "read_this_step": last_reads,
            "empty_reads": last_empty,
            "step_empty_reads": last_empty,
            "product_reads": last_product,
            "step_product_reads": last_product,
            "log_reads": last_log,
            "step_log_reads": last_log,
            "last_empty_reads": last_empty,
            "last_product_reads": last_product,
            "last_log_reads": last_log,
            "completed": completed,
            "done": completed,
            "finished": completed,
            "activated": completed,
            "is_ready": ready,
            "ready_to_activate": ready,
            "running": running,
            "aborted": aborted,
            "failed_flag": failed,
        }
    )
    return j


# --------------------------------------------------------------------------- start
def start_rebuild(
    db: Database,
    *,
    rebuild_id: str | None = None,
    batch_size: Any = None,
    reason: str | None = None,
) -> dict[str, Any]:
    """创建重建号并冻结开工时原摘要。已有进行中的重建时幂等返回该重建。"""
    batch = _clamp_batch(batch_size)

    # 已存在进行中重建：未显式指定新号时幂等返回
    with db.read_tx() as conn:
        active_rid = Database.get_meta(conn, "digest_rebuild_active_id")
        active = _get_job_row(conn, active_rid) if active_rid else None
        if active is not None and active["status"] in ("running", "ready"):
            if rebuild_id in (None, "", "latest", "current", "active") or rebuild_id == active["rebuild_id"]:
                out = serialize_job(active)
                out["already_running"] = True
                out["started"] = False
                return out
            raise RebuildError(
                "digest_rebuild_already_running",
                f"本边已有进行中的重建 {active['rebuild_id']}，请凭该重建号逐步推进或先中止",
                status_code=409,
                extra={"rebuild_id": active["rebuild_id"]},
            )
        if rebuild_id not in (None, "", "latest", "current", "active"):
            existing = _resolve_row(conn, rebuild_id)
            if existing is not None and existing["status"] in ("running", "ready"):
                out = serialize_job(existing)
                out["already_running"] = True
                out["started"] = False
                return out

    with db.tx() as conn:
        if rebuild_id not in (None, "", "latest", "current", "active"):
            rid = str(rebuild_id)
            if _get_job_row(conn, rid) is not None:
                row = _get_job_row(conn, rid)
                return serialize_job(row)  # 同号重复启动：幂等
        else:
            seq_row = conn.execute(
                "SELECT COALESCE(MAX(seq),0)+1 AS s FROM digest_rebuild_jobs"
            ).fetchone()
            seq = int(seq_row["s"])
            rid = f"RB-{seq:06d}"

        seq_row = conn.execute(
            "SELECT COALESCE(MAX(seq),0)+1 AS s FROM digest_rebuild_jobs"
        ).fetchone()
        seq = int(seq_row["s"])
        ts = now_iso()
        gv = Database.global_version(conn)
        uv = Database.user_version(conn)
        epoch = int(Database.get_meta(conn, "digest_epoch", "1") or "1")

        conn.execute(
            "INSERT INTO digest_rebuild_jobs(rebuild_id, seq, role, status, phase, step_no, "
            "batch_size, cursor_id, log_cursor_seq, start_global_version, start_user_version, "
            "generation, note, created_at, updated_at) "
            "VALUES(?,?,?, 'running','scan_products', 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                rid, seq, settings.role, batch, SCAN_ID_START, gv,
                gv, uv, epoch + 1, reason or "digest_missing_or_corrupt", ts, ts,
            ),
        )

        # 冻结开工时原摘要（即使已经缺项/哈希错误也原样保留，供排障）
        conn.execute("DELETE FROM digest_original_nodes WHERE rebuild_id=?", (rid,))
        conn.execute(
            "INSERT INTO digest_original_nodes(rebuild_id, level, prefix, hash, dcount, updated_seq) "
            "SELECT ?, level, prefix, hash, dcount, updated_seq FROM digest_nodes",
            (rid,),
        )
        orig_root = conn.execute(
            "SELECT hash FROM digest_original_nodes WHERE rebuild_id=? AND level=0 AND prefix=''",
            (rid,),
        ).fetchone()

        Database.set_meta(conn, "digest_state", "rebuilding")
        Database.set_meta(conn, "digest_rebuild_active_id", rid)
        row = _get_job_row(conn, rid)
        result = serialize_job(row)  # type: ignore[arg-type]
        result["original_root_hash"] = orig_root["hash"] if orig_root else digests.EMPTY_HASH[0]

    result["started"] = True
    result["already_running"] = False
    result["message"] = (
        f"摘要重建 {rid} 已启动：每步最多读取 {REBUILD_STEP_READ_LIMIT} 条商品记录或流水，"
        "请凭 rebuild_id 调用 /digest/rebuild/{rebuild_id}/step 逐步推进"
    )
    result["next_action"] = {
        "method": "POST",
        "path": f"/digest/rebuild/{rid}/step",
        "alt_paths": ["/digest/rebuild/step", f"/digest/rebuild/{rid}/advance"],
    }
    return result


# --------------------------------------------------------------------------- gen-table digest math
def _gen_recompute_parent(
    conn: sqlite3.Connection, rebuild_id: str, parent_level: int, prefix: str
) -> int:
    """与 digests._recompute_parent 完全同构，只是落在重建世代表上。"""
    child_level = parent_level + 1
    if parent_level == 0:
        keys = [c for c in digests.HEX]
    else:
        keys = [prefix + c for c in digests.HEX]
    rows = conn.execute(
        "SELECT prefix, hash, dcount FROM digest_rebuild_nodes "
        "WHERE rebuild_id=? AND level=? AND prefix >= ? AND prefix <= ?",
        (rebuild_id, child_level, keys[0], keys[-1]),
    ).fetchall()
    found = {r["prefix"]: r for r in rows}
    hashes: list[str] = []
    total = 0
    for key in keys:
        r = found.get(key)
        if r is None:
            hashes.append(digests.EMPTY_HASH[child_level])
        else:
            hashes.append(r["hash"])
            total += int(r["dcount"])
    if total == 0:
        conn.execute(
            "DELETE FROM digest_rebuild_nodes WHERE rebuild_id=? AND level=? AND prefix=?",
            (rebuild_id, parent_level, prefix),
        )
        return 1
    h = digests.node_hash(parent_level, hashes)
    conn.execute(
        "INSERT INTO digest_rebuild_nodes(rebuild_id, level, prefix, hash, dcount, updated_seq) "
        "VALUES(?,?,?,?,?,?) ON CONFLICT(rebuild_id, level, prefix) DO UPDATE SET "
        "hash=excluded.hash, dcount=excluded.dcount, updated_seq=excluded.updated_seq",
        (rebuild_id, parent_level, prefix, h, total, 0),
    )
    return 1


def _upsert_leaf_from_product(
    conn: sqlite3.Connection, rebuild_id: str, product_id: int
) -> bool:
    """点查商品实价并写重建叶摘要。返回是否命中（查空返回 False，调用方仍计一次读数）。"""
    row = conn.execute("SELECT * FROM products WHERE id=?", (product_id,)).fetchone()
    key = digests.slot_hex(product_id)
    if row is None:
        conn.execute(
            "DELETE FROM digest_rebuild_nodes WHERE rebuild_id=? AND level=3 AND prefix=?",
            (rebuild_id, key),
        )
        return False
    h = digests.leaf_hash(product_id, True, row["status"], row["price_cents"])
    conn.execute(
        "INSERT INTO digest_rebuild_nodes(rebuild_id, level, prefix, hash, dcount, updated_seq) "
        "VALUES(?,3,?,?,1,?) ON CONFLICT(rebuild_id, level, prefix) DO UPDATE SET "
        "hash=excluded.hash, dcount=1, updated_seq=excluded.updated_seq",
        (rebuild_id, key, h, int(row["updated_seq"] or 0)),
    )
    return True


def _apply_log_entry_counted(
    conn: sqlite3.Connection, rebuild_id: str, log_row: sqlite3.Row
) -> bool:
    """以变更流水为索引，按商品当前实价重算该商品在重建世代中的整条摘要路径。"""
    pid = int(log_row["product_id"])
    if pid < PRODUCT_MIN or pid > PRODUCT_MAX:
        return False
    hit = _upsert_leaf_from_product(conn, rebuild_id, pid)
    key = digests.slot_hex(pid)
    _gen_recompute_parent(conn, rebuild_id, 2, key[:2])
    _gen_recompute_parent(conn, rebuild_id, 1, key[0])
    _gen_recompute_parent(conn, rebuild_id, 0, "")
    return hit


def _recompute_all_internal(conn: sqlite3.Connection, rebuild_id: str) -> None:
    p2_rows = conn.execute(
        "SELECT DISTINCT substr(prefix,1,2) AS p FROM digest_rebuild_nodes "
        "WHERE rebuild_id=? AND level=3",
        (rebuild_id,),
    ).fetchall()
    for r in p2_rows:
        _gen_recompute_parent(conn, rebuild_id, 2, r["p"])
    p1_rows = conn.execute(
        "SELECT DISTINCT substr(prefix,1,1) AS p FROM digest_rebuild_nodes "
        "WHERE rebuild_id=? AND level=2",
        (rebuild_id,),
    ).fetchall()
    for r in p1_rows:
        _gen_recompute_parent(conn, rebuild_id, 1, r["p"])
    _gen_recompute_parent(conn, rebuild_id, 0, "")


# --------------------------------------------------------------------------- failure drill
def arm_fail_next_step(db: Database, rebuild_id: str | None = None) -> dict[str, Any]:
    with db.tx() as conn:
        Database.set_meta(conn, "fail_rebuild_step", rebuild_id or "1")
    return {"ok": True, "armed": True, "rebuild_id": rebuild_id or "latest"}


def _consume_fail_flag(db: Database, rid: str) -> bool:
    with db.tx() as conn:
        flag = Database.get_meta(conn, "fail_rebuild_step")
        if not flag:
            return False
        Database.set_meta(conn, "fail_rebuild_step", "0")
    return flag in ("1", "true", "all", "latest", rid) or flag is not None and flag != "0"


# --------------------------------------------------------------------------- advance one step
def advance(
    db: Database,
    rebuild_id: str | None = None,
    batch_size: Any = None,
    *,
    _force_fail: bool = False,
) -> dict[str, Any]:
    """推进恰好一步：本步对商品/流水的实读合计 <=64。成功后进度已提交。"""
    # 先解析 rid（不存在直接 404，不动任何状态）
    with db.read_tx() as conn:
        row = _resolve_row(conn, rebuild_id)
        if row is None:
            raise RebuildError(
                "rebuild_not_found",
                f"找不到重建：{rebuild_id!r}，请先 POST /digest/rebuild/start 获取重建号",
                status_code=404,
                extra={"rebuild_id": rebuild_id},
            )
        rid = row["rebuild_id"]
        status0 = row["status"]

    if status0 == "completed":
        out = load_job(db, rid)
        assert out is not None
        out["advanced"] = False
        out["already_completed"] = True
        out["message"] = "该重建已完成并启用新摘要，无需继续推进"
        return out
    if status0 == "aborted":
        raise RebuildError(
            "rebuild_aborted", f"重建 {rid} 已中止，不能继续；请重新启动重建", status_code=409
        )

    fail_armed = _force_fail or _consume_fail_flag(db, rid)
    try:
        if status0 == "ready":
            return _activate_tx(db, rid, fail_armed=fail_armed)
        result = _advance_running_tx(db, rid, batch_size, fail_armed=fail_armed)
        if result.get("_route") == "activate":
            return _activate_tx(db, rid, fail_armed=fail_armed)
        return result
    except _StepDrillFail:
        durable = load_job(db, rid)
        assert durable is not None
        raise RebuildError(
            "rebuild_step_failed",
            "本步推进失败，本步改动已回滚，进度保留在上次提交点；可凭原重建号重试",
            status_code=500,
            extra={"rebuild_id": rid, "progress": durable["progress"], **durable},
        )


def _advance_running_tx(
    db: Database, rid: str, batch_size: Any, *, fail_armed: bool
) -> dict[str, Any]:
    with db.tx() as conn:
        row = _get_job_row(conn, rid)
        if row is None:
            raise RebuildError("rebuild_not_found", rid, status_code=404)
        if row["status"] == "completed":
            return serialize_job(row)
        if row["status"] == "ready":
            # 预读状态过期（并发）：提交空事务后交由外层走启用逻辑，避免嵌套事务
            return {"_route": "activate", "rebuild_id": rid}

        limit = _clamp_batch(batch_size, fallback=int(row["batch_size"] or 64))
        phase = row["phase"]
        ts = now_iso()

        if phase == "scan_products" and int(row["cursor_id"]) <= SCAN_ID_END:
            cursor = int(row["cursor_id"])
            end = min(SCAN_ID_END, cursor + limit - 1)
            product_reads = 0
            empty_reads = 0
            hits = 0
            for pid in range(cursor, end + 1):
                hit = _upsert_leaf_from_product(conn, rid, pid)
                product_reads += 1  # 点查一次计一条读数，查空也计
                if hit:
                    hits += 1
                else:
                    empty_reads += 1
            new_cursor = end + 1
            scanned = int(row["scanned_ids"]) + product_reads
            phase_next = "catchup_log" if new_cursor > SCAN_ID_END else "scan_products"

            if fail_armed:
                raise _StepDrillFail()

            conn.execute(
                "UPDATE digest_rebuild_jobs SET step_no=step_no+1, phase=?, cursor_id=?, "
                "scanned_ids=?, product_hits=product_hits+?, product_empty=product_empty+?, "
                "reads_total=reads_total+?, last_step_reads=?, last_product_reads=?, "
                "last_log_reads=0, last_empty_reads=?, status='running', error=NULL, updated_at=? "
                "WHERE rebuild_id=?",
                (
                    phase_next, new_cursor, scanned, hits, empty_reads,
                    product_reads, product_reads, product_reads, empty_reads, ts, rid,
                ),
            )

            # 最后一扫且开工后没有任何新流水：本事务内直接换世代完工，
            # 使“无并发改动”的常见情形恰好在 4096/64=64 步完成，且本步仍正好 64 读。
            if new_cursor > SCAN_ID_END:
                log_cursor = int(row["log_cursor_seq"])
                max_seq = int(
                    conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM change_log").fetchone()["m"]
                )
                if max_seq <= log_cursor and not fail_armed:
                    new_epoch, root_hash, _rdc, gv = _swap_generation_locked(conn, rid, ts)
                    conn.execute(
                        "UPDATE digest_rebuild_jobs SET status='completed', phase='completed', "
                        "generation=?, activated_global_version=?, root_hash=?, "
                        "activated_at=?, completed_at=?, updated_at=?, note=? WHERE rebuild_id=?",
                        (
                            new_epoch, gv, root_hash, ts, ts, ts,
                            f"新摘要已启用(generation={new_epoch})，反映启用时 global_version={gv} 的全部已提交变动",
                            rid,
                        ),
                    )
                    done = serialize_job(_get_job_row(conn, rid))  # type: ignore[arg-type]
                    done["activated"] = True
                    done["more"] = False
                    done["completed_inline"] = True
                    return done

        else:
            # catchup_log：每条流水计 1 次流水读数；本步还会按 distinct 商品点查实价，
            # 每次点查（含查空）计 1 次商品读数。为保证合计 <=64，最多取 limit//2 条流水。
            log_cursor = int(row["log_cursor_seq"])
            log_limit = max(1, limit // 2)
            logs = conn.execute(
                "SELECT * FROM change_log WHERE seq > ? ORDER BY seq LIMIT ?",
                (log_cursor, log_limit),
            ).fetchall()
            log_reads = len(logs)
            product_reads = 0
            empty_reads = 0
            seen_pids: set[int] = set()
            last_seq = log_cursor
            for lr in logs:
                last_seq = int(lr["seq"])
                pid = int(lr["product_id"])
                if pid in seen_pids:
                    continue
                seen_pids.add(pid)
                # 直接复用：内部会再点查一次 products（命中/查空都计数）
                before = product_reads
                hit = _apply_log_entry_counted(conn, rid, lr)
                product_reads += 1
                if not hit:
                    empty_reads += 1

            max_seq = int(conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM change_log").fetchone()["m"])
            total_step_reads = log_reads + product_reads
            if last_seq < max_seq:
                phase_next, status_next = "catchup_log", "running"
                ready_at = None
            else:
                phase_next, status_next = "ready", "ready"
                ready_at = ts

            if fail_armed:
                raise _StepDrillFail()

            conn.execute(
                "UPDATE digest_rebuild_jobs SET step_no=step_no+1, phase=?, status=?, "
                "log_cursor_seq=?, log_reads=log_reads+?, reads_total=reads_total+?, "
                "last_step_reads=?, last_product_reads=?, last_log_reads=?, last_empty_reads=?, "
                "ready_at=COALESCE(?, ready_at), error=NULL, updated_at=? WHERE rebuild_id=?",
                (
                    phase_next, status_next, last_seq, log_reads, total_step_reads,
                    total_step_reads, product_reads, log_reads, empty_reads,
                    ready_at, ts, rid,
                ),
            )

        updated = _get_job_row(conn, rid)
        return serialize_job(updated)  # type: ignore[arg-type]


def _apply_log_entry_counted(
    conn: sqlite3.Connection, rebuild_id: str, log_row: sqlite3.Row
) -> bool:
    pid = int(log_row["product_id"])
    if pid < PRODUCT_MIN or pid > PRODUCT_MAX:
        return False
    hit = _upsert_leaf_from_product(conn, rebuild_id, pid)
    key = digests.slot_hex(pid)
    _gen_recompute_parent(conn, rebuild_id, 2, key[:2])
    _gen_recompute_parent(conn, rebuild_id, 1, key[0])
    _gen_recompute_parent(conn, rebuild_id, 0, "")
    return hit


# --------------------------------------------------------------------------- activation
def activate(db: Database, rebuild_id: str | None = None) -> dict[str, Any]:
    """显式启用入口：若流水尚未追平，本次只推进一个 <=64 读数的追平块并返回 more=true；
    追平后在单事务内完成最终追读 + 全量内部节点重算 + 原子换代表。"""
    with db.read_tx() as conn:
        row = _resolve_row(conn, rebuild_id)
        if row is None:
            raise RebuildError("rebuild_not_found", f"找不到重建：{rebuild_id!r}", status_code=404)
        rid = row["rebuild_id"]
        status0 = row["status"]
    if status0 == "completed":
        out = load_job(db, rid)
        assert out is not None
        out["activated"] = True
        out["already_active"] = True
        return out
    if status0 == "aborted":
        raise RebuildError("rebuild_aborted", f"重建 {rid} 已中止", status_code=409)

    # 若还在扫描/追流水，先让普通推进逻辑走一步，保持“每次调用 <=64 实读”
    if status0 == "running":
        out = advance(db, rid)
        out.setdefault("activated", False)
        out["more"] = not out.get("completed", False)
        out["hint"] = "尚未追平/扫完，请继续调用 step 或再次 activate"
        return out

    return _activate_tx(db, rid, fail_armed=False)


def _swap_generation_locked(
    conn: sqlite3.Connection, rid: str, ts: str
) -> tuple[int, str, int, int]:
    """最终重算内部节点、世代 +1、原子把重建摘要换入 digest_nodes。调用方须持有写事务。"""
    _recompute_all_internal(conn, rid)
    root_row = conn.execute(
        "SELECT hash, dcount FROM digest_rebuild_nodes WHERE rebuild_id=? AND level=0 AND prefix=''",
        (rid,),
    ).fetchone()
    root_hash = root_row["hash"] if root_row is not None else digests.EMPTY_HASH[0]
    root_dcount = int(root_row["dcount"]) if root_row is not None else 0
    gv = Database.global_version(conn)

    old_epoch = int(Database.get_meta(conn, "digest_epoch", "1") or "1")
    new_epoch = old_epoch + 1
    conn.execute(
        "UPDATE digest_generations SET is_active=0, status='retired', retired_at=? WHERE is_active=1",
        (ts,),
    )
    conn.execute(
        "INSERT INTO digest_generations(generation, rebuild_id, status, is_active, root_hash, "
        "dcount, global_version, created_at, activated_at) VALUES(?,?, 'active',1,?,?,?,?,?)",
        (new_epoch, rid, root_hash, root_dcount, gv, ts, ts),
    )

    # 原子换入新摘要（旧世代行整体停用/替换）
    conn.execute("DELETE FROM digest_nodes")
    conn.execute(
        "INSERT INTO digest_nodes(level, prefix, hash, dcount, updated_seq) "
        "SELECT level, prefix, hash, dcount, updated_seq FROM digest_rebuild_nodes WHERE rebuild_id=?",
        (rid,),
    )

    Database.set_meta(conn, "digest_epoch", new_epoch)
    Database.set_meta(conn, "digest_state", "ready")
    Database.set_meta(conn, "digest_rebuild_active_id", "")
    return new_epoch, root_hash, root_dcount, gv


def _activate_tx(db: Database, rid: str, *, fail_armed: bool) -> dict[str, Any]:
    with db.tx() as conn:
        row = _get_job_row(conn, rid)
        if row is None:
            raise RebuildError("rebuild_not_found", rid, status_code=404)
        if row["status"] == "completed":
            return serialize_job(row)

        ts = now_iso()
        limit = REBUILD_STEP_READ_LIMIT
        # 最终追平块：流水读数 + 关联商品点查合计 <=64
        log_cursor = int(row["log_cursor_seq"])
        logs = conn.execute(
            "SELECT * FROM change_log WHERE seq > ? ORDER BY seq LIMIT ?",
            (log_cursor, max(1, limit // 2)),
        ).fetchall()
        log_reads = len(logs)
        product_reads = 0
        empty_reads = 0
        seen: set[int] = set()
        last_seq = log_cursor
        for lr in logs:
            last_seq = int(lr["seq"])
            pid = int(lr["product_id"])
            if pid in seen:
                continue
            seen.add(pid)
            hit = _apply_log_entry_counted(conn, rid, lr)
            product_reads += 1
            if not hit:
                empty_reads += 1

        max_seq = int(conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM change_log").fetchone()["m"])
        step_reads = log_reads + product_reads

        if last_seq < max_seq:
            if fail_armed:
                raise _StepDrillFail()
            conn.execute(
                "UPDATE digest_rebuild_jobs SET phase='catchup_log', status='running', "
                "log_cursor_seq=?, log_reads=log_reads+?, reads_total=reads_total+?, step_no=step_no+1, "
                "last_step_reads=?, last_product_reads=?, last_log_reads=?, last_empty_reads=?, updated_at=? "
                "WHERE rebuild_id=?",
                (last_seq, log_reads, step_reads, step_reads, product_reads, log_reads, empty_reads, ts, rid),
            )
            out = serialize_job(_get_job_row(conn, rid))  # type: ignore[arg-type]
            out["activated"] = False
            out["more"] = True
            return out

        if fail_armed:
            raise _StepDrillFail()

        new_epoch, root_hash, _root_dcount, gv = _swap_generation_locked(conn, rid, ts)

        conn.execute(
            "UPDATE digest_rebuild_jobs SET status='completed', phase='completed', generation=?, "
            "activated_global_version=?, root_hash=?, step_no=step_no+1, reads_total=reads_total+?, "
            "last_step_reads=?, last_product_reads=?, last_log_reads=?, last_empty_reads=?, "
            "activated_at=?, completed_at=?, updated_at=?, note=? WHERE rebuild_id=?",
            (
                new_epoch, gv, root_hash, step_reads, step_reads,
                product_reads, log_reads, empty_reads, ts, ts, ts,
                f"新摘要已启用(generation={new_epoch})，反映启用时 global_version={gv} 的全部已提交变动",
                rid,
            ),
        )
        out = serialize_job(_get_job_row(conn, rid))  # type: ignore[arg-type]

    out["activated"] = True
    out["more"] = False
    out["new_generation"] = out.get("generation")
    out["digest_epoch"] = out.get("generation")
    out["message"] = "新摘要已原子启用并反映启用时全部已提交商品变动；核对恢复，读数预算仍为 512"
    return out


def run_to_completion(db: Database, rebuild_id: str | None = None, *, max_steps: int = 100000) -> dict[str, Any]:
    """服务端连续推进直到 completed（每个内部 step 仍严格 <=64 实读）。"""
    with db.read_tx() as conn:
        row = _resolve_row(conn, rebuild_id)
        if row is None:
            raise RebuildError("rebuild_not_found", f"找不到重建：{rebuild_id!r}", status_code=404)
        rid = row["rebuild_id"]

    steps: list[dict[str, Any]] = []
    for _ in range(max_steps):
        job = load_job(db, rid)
        if job is None:
            raise RebuildError("rebuild_not_found", rid, status_code=404)
        if job["status"] == "completed":
            result = job
            break
        if job["status"] == "aborted":
            raise RebuildError("rebuild_aborted", f"重建 {rid} 已中止", status_code=409)
        if job["status"] == "ready":
            result = activate(db, rid)
        else:
            result = advance(db, rid)
        steps.append(
            {
                "step_no": result.get("step_no"),
                "reads": result.get("reads"),
                "actual_reads": result.get("actual_reads"),
                "last_step_reads": result.get("last_step_reads"),
                "phase": result.get("phase"),
                "status": result.get("status"),
            }
        )
        if result.get("status") == "completed" or result.get("activated") and not result.get("more"):
            result = load_job(db, rid) or result
            break
    else:
        result = load_job(db, rid)
        assert result is not None
        result["warning"] = f"达到 max_steps={max_steps} 上限仍未完成"

    result["run_steps"] = steps
    result["steps_executed"] = len(steps)
    result["max_step_reads_observed"] = max([int(s.get("reads") or 0) for s in steps] or [0])
    result["within_step_limit"] = result["max_step_reads_observed"] <= REBUILD_STEP_READ_LIMIT
    result["message"] = "重建已全部推进并启用" if result.get("completed") else "重建尚未完成"
    return result


def abort(db: Database, rebuild_id: str | None = None) -> dict[str, Any]:
    with db.tx() as conn:
        row = _resolve_row(conn, rebuild_id)
        if row is None:
            raise RebuildError("rebuild_not_found", f"找不到重建：{rebuild_id!r}", status_code=404)
        rid = row["rebuild_id"]
        if row["status"] == "completed":
            return serialize_job(row)
        ts = now_iso()
        conn.execute(
            "UPDATE digest_rebuild_jobs SET status='aborted', phase='aborted', updated_at=? WHERE rebuild_id=?",
            (ts, rid),
        )
        if Database.get_meta(conn, "digest_rebuild_active_id") == rid:
            Database.set_meta(conn, "digest_state", "ready")
            Database.set_meta(conn, "digest_rebuild_active_id", "")
        return serialize_job(_get_job_row(conn, rid))  # type: ignore[arg-type]


# --------------------------------------------------------------------------- original snapshot reads
def read_original_node(
    db: Database, rebuild_id: str | None, level: int, prefix: str
) -> dict[str, Any]:
    with db.read_tx() as conn:
        rid = rebuild_id
        if rid in (None, "", "latest", "current", "active"):
            row = conn.execute(
                "SELECT rebuild_id FROM digest_rebuild_jobs ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            if row is None:
                # 从未重建：退回当前摘要，并明确标注不是冻结副本
                node = digests.read_digest(conn, level, prefix)
                node["frozen"] = False
                node["original_snapshot"] = False
                return node
            rid = row["rebuild_id"]
        r = conn.execute(
            "SELECT hash, dcount, updated_seq FROM digest_original_nodes "
            "WHERE rebuild_id=? AND level=? AND prefix=?",
            (rid, level, prefix),
        ).fetchone()
        if r is None:
            # 冻结副本中没有该行：可能原本就是空节点（返回该层空树哈希），
            # 也可能指定了错误的重建号。用 job 是否存在区分。
            job = _resolve_row(conn, rid)
            if job is None:
                raise RebuildError(
                    "rebuild_not_found", f"找不到重建：{rid!r}", status_code=404
                )
            return {
                "level": level,
                "prefix": prefix,
                "found": False,
                "frozen": True,
                "original_snapshot": True,
                "rebuild_id": rid,
                "hash": digests.EMPTY_HASH[level],
                "dcount": 0,
                "updated_seq": 0,
            }
        return {
            "level": level,
            "prefix": prefix,
            "found": True,
            "frozen": True,
            "original_snapshot": True,
            "rebuild_id": rid,
            "hash": r["hash"],
            "dcount": int(r["dcount"]),
            "updated_seq": int(r["updated_seq"]),
        }


# --------------------------------------------------------------------------- corruption drill
def corrupt_active_digest(
    db: Database,
    *,
    product_ids: list[int] | None = None,
    count: int = 3,
    mode: str = "mixed",
    corrupt_root: bool = False,
) -> dict[str, Any]:
    """演练/自测辅助：人为让当前 digest_nodes 缺项或哈希有误。"""
    mutated: list[dict[str, Any]] = []
    with db.tx() as conn:
        targets: list[int] = []
        if product_ids:
            targets = [int(x) for x in product_ids][:64]
        else:
            rows = conn.execute(
                "SELECT prefix FROM digest_nodes WHERE level=3 ORDER BY prefix LIMIT ?",
                (max(1, min(64, int(count or 3))),),
            ).fetchall()
            for r in rows:
                try:
                    targets.append(int(r["prefix"], 16) + 1)
                except (TypeError, ValueError):
                    pass
            while len(targets) < min(3, int(count or 3)):
                pid = 1000 + len(targets)
                if pid not in targets:
                    targets.append(pid)

        for i, pid in enumerate(targets):
            key = digests.slot_hex(pid)
            use_mode = mode if mode in ("delete", "missing", "hash", "bad_hash", "mixed") else "mixed"
            if use_mode == "mixed":
                use_mode = "delete" if i % 2 == 0 else "hash"
            if use_mode in ("delete", "missing"):
                cur = conn.execute(
                    "DELETE FROM digest_nodes WHERE level=3 AND prefix=?", (key,)
                )
                # 同时删掉 root，制造可观察的缺项/不一致（不重算父节点，正是“摘要损坏”）
                mutated.append({"product_id": pid, "slot_hex": key, "fault": "missing_leaf", "rows": cur.rowcount})
            else:
                cur = conn.execute(
                    "UPDATE digest_nodes SET hash=? WHERE level=3 AND prefix=?",
                    (digests.sha(f"corrupt:{pid}:{now_iso()}"), key),
                )
                if cur.rowcount == 0:
                    conn.execute(
                        "INSERT INTO digest_nodes(level,prefix,hash,dcount,updated_seq) VALUES(3,?,?,1,?)",
                        (key, digests.sha(f"corrupt-ghost:{pid}"), 0),
                    )
                mutated.append({"product_id": pid, "slot_hex": key, "fault": "wrong_hash", "rows": cur.rowcount})

        if corrupt_root:
            conn.execute(
                "UPDATE digest_nodes SET hash=? WHERE level=0 AND prefix=''",
                (digests.sha(f"corrupt-root:{now_iso()}"),),
            )
            mutated.append({"level": 0, "prefix": "", "fault": "wrong_root_hash"})

    return {
        "ok": True,
        "role": settings.role,
        "mutated": mutated,
        "count": len(mutated),
        "message": "已人为损坏摘要（缺项/哈希错误）；商品实价与变更流水未改动，可启动 /digest/rebuild/start 重建",
    }
