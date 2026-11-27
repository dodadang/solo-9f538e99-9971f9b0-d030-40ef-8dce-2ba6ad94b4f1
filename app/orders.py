"""Order persistence + serialization (central document, but schema exists on both)."""
from __future__ import annotations

import sqlite3
from typing import Any

from .db import Database, now_iso

STATUS_ALIASES = {
    "pending": ["pending", "issued", "open", "awaiting_confirmation", "pending_confirmation", "unconfirmed"],
    "confirmed": ["confirmed", "synced", "repair_confirmed", "held_dirty"],
    "completed": ["completed", "done", "closed", "restored", "finished", "success"],
    "failed": ["failed", "error"],
}


def serialize_item(row: sqlite3.Row) -> dict[str, Any]:
    d = dict(row)
    d["id"] = d["product_id"]
    d["central"] = {
        "exists": bool(d["central_exists"]),
        "price_cents": d["central_price_cents"],
        "status": d["central_status"],
        "version": d["central_version"],
    }
    d["store"] = {
        "exists": bool(d["store_exists"]),
        "price_cents": d["store_price_cents"],
        "status": d["store_status"],
        "version": d["store_version"],
    }
    d["target"] = {
        "exists": bool(d["target_exists"]),
        "price_cents": d["target_price_cents"],
        "status": d["target_status"],
    }
    d["pending"] = d["item_status"] in ("pending", "stale")
    d["committed"] = bool(d["store_committed"])
    d["confirmed"] = bool(d["central_confirmed"])
    return d


def serialize_order(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    o = dict(row)
    o["order_id"] = o["id"]
    o["order_no"] = o["id"]
    o["order_status"] = o["status"]
    o["active"] = True
    o["clean"] = bool(o["clean"])
    o["dirty"] = bool(o["dirty"])
    o["cashier_source_side"] = o["cashier_source"]
    o["cashier_routing"] = o["cashier_source"]
    o["cashier_pending_to_central"] = o["cashier_source"] == "central"
    o["pending"] = o["status"] == "pending"
    o["confirmed"] = o["status"] in ("confirmed", "completed")
    o["restored"] = o["status"] == "completed" and o["cashier_source"] == "store"
    o["completed"] = o["status"] == "completed"
    o["status_aliases"] = STATUS_ALIASES.get(o["status"], [o["status"]])
    label = {
        "pending": "待确认（收银暂查中心）",
        "confirmed": "中心已确认补写，但发单后有其他改动，收银暂留中心",
        "completed": "补写已确认且无其他改动，收银已恢复查门店",
        "failed": "单据失败",
    }.get(o["status"], o["status"])
    o["status_label_zh"] = label

    items = conn.execute(
        "SELECT * FROM order_items WHERE order_id=? ORDER BY product_id", (o["id"],)
    ).fetchall()
    o["items"] = [serialize_item(r) for r in items]
    o["list"] = [
        {
            "product_id": r["product_id"],
            "id": r["product_id"],
            "diff_kind": r["diff_kind"],
            "item_status": r["item_status"],
        }
        for r in o["items"]
    ]
    o["product_ids"] = [r["product_id"] for r in o["items"]]
    o["name_list"] = o["product_ids"]  # 名单
    o["item_count"] = len(o["items"])
    return o


def get_order_row(conn: sqlite3.Connection, order_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()


def get_active_order_id(db: Database) -> str | None:
    with db.read_tx() as conn:
        return Database.get_meta(conn, "active_order_id")


def load_order(db: Database, order_id: str | None = None) -> dict[str, Any] | None:
    with db.read_tx() as conn:
        if order_id in (None, "", "latest", "current", "active", "last"):
            order_id = Database.get_meta(conn, "active_order_id")
            if not order_id:
                row = conn.execute("SELECT id FROM orders ORDER BY seq DESC LIMIT 1").fetchone()
                order_id = row["id"] if row else None
        if not order_id:
            return None
        row = get_order_row(conn, order_id)
        if row is None:
            return None
        return serialize_order(conn, row)


def list_orders(db: Database, limit: int = 50) -> list[dict[str, Any]]:
    with db.read_tx() as conn:
        rows = conn.execute("SELECT id FROM orders ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
        out = []
        active = Database.get_meta(conn, "active_order_id")
        for r in rows:
            row = get_order_row(conn, r["id"])
            if row:
                d = serialize_order(conn, row)
                d["is_active"] = d["id"] == active
                out.append(
                    {k: v for k, v in d.items() if k not in ("items", "list")}
                    | {"product_ids": d["product_ids"], "item_count": d["item_count"]}
                )
        return out


def arm_fail_next_order(db: Database) -> None:
    with db.tx() as conn:
        Database.set_meta(conn, "fail_next_order", "1")


def is_fail_armed_and_clear(db: Database) -> bool:
    # 独立事务先解除故障开关，保证“下一次发单”必定失败一次，且不被发单回滚恢复
    with db.tx() as conn:
        armed = Database.get_meta(conn, "fail_next_order", "0") == "1"
        if armed:
            Database.set_meta(conn, "fail_next_order", "0")
        return armed


class DigestFenceError(RuntimeError):
    """发单前的摘要世代栅栏失败：核对所读世代已停用，或摘要正在重建。"""

    def __init__(self, code: str, message: str, *, status_code: int = 409, extra: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.extra = extra or {}


def insert_order(
    db: Database,
    *,
    central_versions: dict[str, int],
    store_versions: dict[str, int],
    diffs: list[dict[str, Any]],
    read_stats: dict[str, Any],
    expected_central_epoch: int | None = None,
) -> dict[str, Any]:
    """新单与名单在同一事务内一并替换；active_order_id 原子指向新单。"""
    if is_fail_armed_and_clear(db):
        # 模拟发单失败：开关已在独立事务清掉，这里直接抛错，绝不写单
        raise RuntimeError("simulated order issuance failure (drill_fail_next_order)")

    with db.tx() as conn:
        # 摘要世代栅栏（中心侧，事务内复查，关闭 check-then-insert 竞态）：
        # 核对读到的那个世代若已被重建启用而停用（epoch 前进），或重建已开始
        # （digest_state=rebuilding），一律不得凭旧摘要发单，原单/名单不动。
        cur_epoch = int(Database.get_meta(conn, "digest_epoch", "1") or "1")
        cur_state = Database.get_meta(conn, "digest_state", "ready") or "ready"
        if cur_state == "rebuilding":
            rid = Database.get_meta(conn, "digest_rebuild_active_id")
            raise DigestFenceError(
                "digest_unavailable",
                "摘要重建已开始，核对须报摘要不可用，不能发单；原单及名单保留",
                status_code=503,
                extra={"digest_state": "rebuilding", "rebuild_id": rid},
            )
        if expected_central_epoch is not None and int(expected_central_epoch) != cur_epoch:
            raise DigestFenceError(
                "digest_generation_stale",
                "核对所读的摘要世代已停用（新摘要已启用），不能凭那份旧摘要发单；原单及名单保留",
                status_code=409,
                extra={
                    "expected_generation": int(expected_central_epoch),
                    "digest_generation_expected": int(expected_central_epoch),
                    "current_generation": cur_epoch,
                    "digest_generation_current": cur_epoch,
                    "stale": True,
                    "deactivated": True,
                },
            )

        seq_row = conn.execute("SELECT COALESCE(MAX(seq),0)+1 AS s FROM orders").fetchone()
        seq = int(seq_row["s"])
        order_id = f"ORD-{seq:06d}"
        ts = now_iso()
        cols = [
            "id", "seq", "status", "phase",
            "central_global_version", "central_user_seq",
            "store_global_version", "store_user_seq",
            "reads_total", "central_reads", "store_reads",
            "empty_reads", "digest_reads", "diff_count",
            "clean", "dirty", "cashier_source", "last_result",
            "note", "created_at", "issued_at",
        ]
        placeholders = ",".join(["?"] * len(cols))
        conn.execute(
            f"INSERT INTO orders ({','.join(cols)}) VALUES ({placeholders})",
            (
                order_id, seq, "pending", "issued_pending_confirmation",
                central_versions["global_version"], central_versions["user_version"],
                store_versions["global_version"], store_versions["user_version"],
                read_stats.get("reads_total", 0), read_stats.get("central_reads", 0),
                read_stats.get("store_reads", 0), read_stats.get("empty_reads", 0),
                read_stats.get("digest_reads", 0), len(diffs),
                0, 0, "central", "issued",
                f"差异 {len(diffs)} 处，已发单，待补写与确认", ts, ts,
            ),
        )
        for d in diffs:
            c = d.get("central") or {}
            s = d.get("store") or {}
            target = c if c.get("exists") else {"exists": False, "price_cents": None, "status": None}
            conn.execute(
                "INSERT INTO order_items(order_id, product_id, diff_kind, central_exists, central_price_cents, "
                "central_status, central_version, store_exists, store_price_cents, store_status, store_version, "
                "target_exists, target_price_cents, target_status, item_status) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'pending')",
                (
                    order_id,
                    d["product_id"],
                    d.get("diff_kind", "mismatch"),
                    1 if c.get("exists") else 0,
                    c.get("price_cents"),
                    c.get("status"),
                    int(c.get("version") or 0),
                    1 if s.get("exists") else 0,
                    s.get("price_cents"),
                    s.get("status"),
                    int(s.get("version") or 0),
                    1 if target.get("exists") else 0,
                    target.get("price_cents"),
                    target.get("status"),
                ),
            )
        Database.set_meta(conn, "active_order_id", order_id)
        row = get_order_row(conn, order_id)
        return serialize_order(conn, row)  # type: ignore[arg-type]
