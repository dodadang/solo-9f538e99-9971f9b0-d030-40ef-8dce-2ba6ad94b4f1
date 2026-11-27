"""FastAPI entrypoint. 同一套代码以 ROLE=central|store 运行两份，各自连接
独立的 SQLite 文件（容器内 /data 卷）。"""
from __future__ import annotations

from typing import Any

from fastapi import Body, FastAPI, Path, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

from . import digests, orders, orchestrator, peer, rebuild, service
from .config import (
    DIGEST_READ_BUDGET,
    MAX_DIFFERENCES,
    PRODUCT_MAX,
    PRODUCT_MIN,
    REBUILD_STEP_READ_LIMIT,
    settings,
)
from .db import db
from .ui_html import CONSOLE_HTML
from .utils import normalize_target, validate_product_id

app = FastAPI(
    title=f"促销改价核对与补同步系统 — 当前节点：{settings.role}",
    description=(
        "中心(central)与门店(store)两个独立 FastAPI 服务 + 独立 SQLite 卷。\n\n"
        "推荐演练顺序：\n"
        "1. 分别在中心 /docs 对商品 1~4096 改价（默认只写当前节点；side=both 可双写），"
        "或只调中心制造漏同步；\n"
        "2. POST /reconcile 核对摘要：差异≤3 自动找齐并发单，返回实读数（合计≤512，查空也算）；\n"
        "3. GET /cashier?ids=... 收银对单：待处理商品查中心，其余查门店，逐条标明来源；\n"
        "4. POST /sync 凭最新单补同步（发单后任一边另有改动则跳过）；\n"
        "5. POST /drill/lost-ack 演练门店已提交但确认丢失，再分别查门店实价/版本、中心单据状态；\n"
        "6. 重启单边或两边后 POST /orders/{id}/resume 凭原单续办（同单同商品只补写一次、不覆盖后改价）；\n"
        "7. 中心确认且发单后无其他改动，单据 completed/restored，收银恢复查门店。"
    ),
    version="1.0.0",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------- error mapping
@app.exception_handler(orchestrator.ReconcileError)
async def reconcile_error_handler(_: Request, exc: orchestrator.ReconcileError):
    content: dict[str, Any] = {}
    content.update(exc.extra)
    # 规范错误码最后写入，避免 extra 内同名字段（如 jobs.error 列）覆盖
    content.update({
        "ok": False,
        "error": exc.code,
        "code": exc.code,
        "error_code": exc.code.upper(),
        "detail": exc.message,
        "message": exc.message,
    })
    aliases = _ERROR_ALIASES.get(exc.code)
    if aliases:
        content["error_aliases"] = aliases
        content["reason"] = aliases[1] if len(aliases) > 1 else exc.code
    return JSONResponse(status_code=exc.status_code, content=content)


@app.exception_handler(rebuild.RebuildError)
async def rebuild_error_handler(_: Request, exc: rebuild.RebuildError):
    content: dict[str, Any] = {}
    content.update(exc.extra)
    content.update({
        "ok": False,
        "error": exc.code,
        "code": exc.code,
        "error_code": exc.code.upper(),
        "detail": exc.message,
        "message": exc.message,
    })
    aliases = _ERROR_ALIASES.get(exc.code)
    if aliases:
        content["error_aliases"] = aliases
    return JSONResponse(status_code=exc.status_code, content=content)


_ERROR_ALIASES: dict[str, list[str]] = {
    "digest_unavailable": [
        "digest_unavailable", "digest_rebuilding", "digest_not_available",
        "digest_rebuild_in_progress", "rebuild_in_progress", "digest_state_rebuilding",
    ],
    "digest_generation_stale": [
        "digest_generation_stale", "digest_generation_changed", "digest_deactivated",
        "stale_digest_generation", "digest_epoch_mismatch", "old_digest_generation_deactivated",
    ],
    "rebuild_not_found": ["rebuild_not_found", "rebuild_id_not_found", "unknown_rebuild", "no_such_rebuild"],
}


@app.exception_handler(peer.PeerError)
async def peer_error_handler(_: Request, exc: peer.PeerError):
    return JSONResponse(
        status_code=502,
        content={"ok": False, "error": "peer_unavailable", "detail": str(exc), "side": exc.side, "peer_status": exc.status_code, "peer_body": exc.body},
    )


@app.exception_handler(ValueError)
async def value_error_handler(_: Request, exc: ValueError):
    return JSONResponse(status_code=400, content={"ok": False, "error": "bad_request", "detail": str(exc), "message": str(exc)})


# ---------------------------------------------------------------- meta / health
@app.get("/", tags=["00-系统"], summary="服务信息与接口索引")
def root():
    return {
        "service": "gsb-price-reconcile",
        "role": settings.role,
        "side": settings.role,
        "port_hint": "central=http://localhost:8000 store=http://localhost:8001",
        "docs": "/docs",
        "console": "/ui",
        "product_id_range": [PRODUCT_MIN, PRODUCT_MAX],
        "rules": {
            "max_differences_for_order": MAX_DIFFERENCES,
            "digest_read_budget_total": DIGEST_READ_BUDGET,
            "max_digest_writes_per_product_change": 16,
            "rebuild_step_read_limit": REBUILD_STEP_READ_LIMIT,
        },
        "endpoints": {
            "change_price": "POST /products/{product_id}/price",
            "delist": "POST /products/{product_id}/delist",
            "actual": "GET /products/{product_id}/actual",
            "reconcile": "POST /reconcile",
            "digest_rebuild_start": "POST /digest/rebuild/start",
            "digest_rebuild_step": "POST /digest/rebuild/{rebuild_id}/step",
            "digest_rebuild_status": "GET /digest/rebuild/{rebuild_id}",
            "digest_status": "GET /digest/status",
            "digest_original_root": "GET /digest/original/root",
            "latest_order": "GET /orders/latest",
            "cashier": "GET /cashier?ids=1,2,3",
            "sync_latest": "POST /sync",
            "resume_order": "POST /orders/{order_id}/resume",
            "confirm_order": "POST /orders/{order_id}/confirm",
            "drill_lost_ack": "POST /drill/lost-ack",
            "store_actual_alias": "GET /store/products/{product_id}/actual",
            "central_order_alias": "GET /central/orders/latest",
            "stats": "GET /stats",
        },
    }


@app.get("/ui", tags=["00-系统"], response_class=HTMLResponse, include_in_schema=False)
def ui():
    return CONSOLE_HTML


@app.get("/health", tags=["00-系统"], summary="健康检查")
def health():
    v = db.versions()
    return {"status": "ok", "ok": True, "role": settings.role, "side": settings.role, **v}


@app.get("/healthz", tags=["00-系统"], include_in_schema=False)
def healthz():
    return {"status": "ok", "role": settings.role}


@app.get("/version", tags=["00-系统"], summary="本边全局版本与用户改动版本")
def version():
    return {"role": settings.role, **db.versions()}


@app.get("/stats", tags=["00-系统"], summary="行数/摘要写放大统计")
def get_stats():
    return service.stats(db)


@app.post("/admin/reset", tags=["00-系统"], summary="清空本边数据（演练/测试用，ALLOW_RESET=0 可关闭）")
def reset():
    if not settings.allow_reset:
        return JSONResponse(status_code=403, content={"ok": False, "error": "reset_disabled"})
    db.reset()
    return {"ok": True, "role": settings.role, "reset": True}


def _wants_original(request: Request, source: str | None, original: Any) -> tuple[bool, str | None]:
    """识别“查看开工时原摘要”的各种参数写法，返回 (是否冻结副本, 指定 rebuild_id)。"""
    qp = request.query_params
    flag_names = ("original", "frozen", "at_start", "start", "baseline", "initial", "old")
    wants = False
    for k in flag_names:
        if qp.get(k) not in (None, "", "0", "false", "False"):
            wants = True
    if original not in (None, False, 0, "0", "false", "False"):
        wants = True
    src = (
        source
        or qp.get("source")
        or qp.get("view")
        or qp.get("at")
        or qp.get("generation")
        or qp.get("which")
        or qp.get("kind")
        or qp.get("digest")
        or ""
    ).strip().lower()
    rid = qp.get("rebuild_id") or qp.get("rid") or qp.get("rebuild")
    if src in ("original", "start", "frozen", "baseline", "initial", "old", "开工", "开工时"):
        wants = True
    if src and src not in ("active", "current", "new", "live", "now", "true", "1", "ready") and (
        src.startswith("RB-") or src in ("orig",)
    ):
        wants = True
        if src.startswith("RB-"):
            rid = src
    return wants, rid


_LIVE_DIGEST_VIEWS = {"active", "current", "new", "live", "now", "live_digest"}


def _digest_default_frozen_rid(request: Request, source: str | None) -> str | None:
    """无显式视图偏好时：若有进行中的重建，默认返回开工时冻结摘要。"""
    src = (source or request.query_params.get("source") or request.query_params.get("view") or "").strip().lower()
    if src in _LIVE_DIGEST_VIEWS:
        return None
    for k in ("live", "current", "active_digest"):
        if request.query_params.get(k) not in (None, "", "0", "false"):
            return None
    return rebuild.active_rebuild_id(db)


@app.get("/digest/root", tags=["20-核对发单"], summary="本边根摘要（重建中默认给开工时冻结摘要；?source=active 看当前活动摘要；?original=1 显式冻结）")
def digest_root(request: Request, original: str | None = Query(default=None), source: str | None = Query(default=None)):
    wants_orig, rid = _wants_original(request, source, original)
    frozen_rid = rid if wants_orig else _digest_default_frozen_rid(request, source)
    if wants_orig or frozen_rid:
        use_rid = rid if wants_orig else frozen_rid
        node = rebuild.read_original_node(db, use_rid, 0, "")
        return {
            "role": settings.role,
            "view": "original_at_start",
            "frozen_during_rebuild": not wants_orig,
            "node": node,
            "reads": 1,
        }
    with db.read_tx() as conn:
        node = digests.read_digest(conn, 0, "")
    st = rebuild.current_status(db)
    return {
        "role": settings.role,
        "view": "active",
        "node": node,
        "reads": 1,
        "digest_epoch": st["digest_epoch"],
        "digest_generation": st["digest_generation"],
        "digest_state": st["digest_state"],
        "digest_available": st["digest_available"],
    }


@app.get("/digest/product/{product_id}", tags=["20-核对发单"], summary="本商品对应的 叶/两级节点/根 摘要（重建中默认开工时视图；?source=active 看当前）")
def digest_for_product(
    request: Request,
    product_id: int = Path(..., ge=1, le=PRODUCT_MAX),
    original: str | None = Query(default=None),
    source: str | None = Query(default=None),
):
    key = digests.slot_hex(product_id)
    wants_orig, rid = _wants_original(request, source, original)
    frozen_rid = rid if wants_orig else _digest_default_frozen_rid(request, source)
    if wants_orig or frozen_rid:
        use_rid = rid if wants_orig else frozen_rid
        nodes = [
            rebuild.read_original_node(db, use_rid, 3, key),
            rebuild.read_original_node(db, use_rid, 2, key[:2]),
            rebuild.read_original_node(db, use_rid, 1, key[0]),
            rebuild.read_original_node(db, use_rid, 0, ""),
        ]
        return {
            "role": settings.role,
            "view": "original_at_start",
            "frozen_during_rebuild": not wants_orig,
            "rebuild_id": (nodes[0] or {}).get("rebuild_id") or use_rid,
            "product_id": product_id,
            "slot_hex": key,
            "nodes": nodes,
        }
    with db.read_tx() as conn:
        nodes = [
            digests.read_digest(conn, 3, key),
            digests.read_digest(conn, 2, key[:2]),
            digests.read_digest(conn, 1, key[0]),
            digests.read_digest(conn, 0, ""),
        ]
    return {
        "role": settings.role,
        "view": "active",
        "product_id": product_id,
        "slot_hex": key,
        "nodes": nodes,
        "digest_writes_per_product_change": 4,
        "write_limit_per_product_change": 16,
    }


# ---------------------------------------------------------------- digest rebuild
def _pick_rid(body: dict[str, Any] | None, *extra: Any) -> str | None:
    for v in extra:
        if v not in (None, ""):
            return str(v)
    if body:
        for k in ("rebuild_id", "rebuild_no", "rid", "id", "rebuild", "task_id", "job_id", "uuid"):
            v = body.get(k)
            if v not in (None, ""):
                return str(v)
    return None


def _pick_batch(body: dict[str, Any] | None, query_limit: Any = None) -> Any:
    if query_limit is not None:
        return query_limit
    if body:
        for k in ("batch_size", "step_size", "per_step", "limit", "max_reads", "chunk", "take"):
            if body.get(k) is not None:
                return body.get(k)
    return None


def _rebuild_targets(query_side: str | None, body: dict[str, Any] | None) -> list[str]:
    target = normalize_target(query_side or (body or {}).get("target") or (body or {}).get("side"), body)
    if target == "local":
        return [settings.role]
    if target == "central":
        return ["central"]
    if target == "store":
        return ["store"]
    return ["central", "store"]


def _remote_base(side: str) -> str:
    return settings.central_url if side == "central" else settings.store_url


@app.get("/digest/status", tags=["25-摘要重建"], summary="摘要可用状态与当前世代（epoch/generation）")
def digest_status_public():
    return rebuild.current_status(db)


@app.get("/digest/generation", tags=["25-摘要重建"], include_in_schema=False)
def digest_generation_alias():
    st = rebuild.current_status(db)
    return {
        "ok": True,
        "role": settings.role,
        "digest_generation": st["digest_generation"],
        "generation": st["generation"],
        "digest_epoch": st["digest_epoch"],
        "epoch": st["epoch"],
        "digest_state": st["digest_state"],
        "digest_available": st["digest_available"],
        "token": f"dg-{st['digest_epoch']}",
        "digest_token": f"dg-{st['digest_epoch']}",
        "root_hash": st["root_hash"],
    }


@app.post("/digest/rebuild/start", tags=["25-摘要重建"], summary="启动摘要重建：冻结开工时原摘要，返回重建号 rebuild_id")
def digest_rebuild_start(
    body: dict[str, Any] | None = Body(default=None),
    side: str | None = Query(default=None, description="local(默认)|central|store|both"),
):
    body = body or {}
    rid = _pick_rid(body)
    batch = _pick_batch(body)
    reason = body.get("reason")
    targets = _rebuild_targets(side, body)

    result: dict[str, Any] = {}
    remote: dict[str, Any] = {}
    for sd in targets:
        if sd == settings.role:
            result = rebuild.start_rebuild(db, rebuild_id=rid, batch_size=batch, reason=reason)
            rid = result["rebuild_id"]
        else:
            try:
                remote[sd] = peer.rebuild_start(
                    _remote_base(sd), sd,
                    {"rebuild_id": rid, "batch_size": batch, "reason": reason},
                )
                rid = remote[sd].get("rebuild_id") or rid
            except peer.PeerError as exc:
                remote[sd] = {"ok": False, "error": "peer_unavailable", "detail": str(exc)}
    if remote:
        result["remote"] = remote
        result["sides"] = {settings.role: {"rebuild_id": result.get("rebuild_id")}, **remote}
        result.setdefault("rebuild_id", rid)
    result.setdefault("ok", True)
    return result


# 静态 /step 必须在 /digest/rebuild/{rebuild_id} 之前注册，避免被路径参数吞掉
@app.post("/digest/rebuild/step", tags=["25-摘要重建"], summary="凭重建号推进一步（商品/流水实读合计≤64，查空也计）")
def digest_rebuild_step_flat(
    request: Request,
    body: dict[str, Any] | None = Body(default=None),
    rebuild_id: str | None = Query(default=None),
    rid_q: str | None = Query(default=None, alias="rid"),
    limit: int | None = Query(default=None),
):
    body = body or {}
    rid = _pick_rid(body, rebuild_id, rid_q, request.query_params.get("rebuild_no"))
    batch = _pick_batch(body, limit)
    side = body.get("side") or body.get("target") or request.query_params.get("side")
    return _do_step(rid, batch, side, body)


@app.post("/digest/rebuild/{rebuild_id}/step", tags=["25-摘要重建"], summary="按路径重建号推进一步")
def digest_rebuild_step_path(
    rebuild_id: str,
    request: Request,
    body: dict[str, Any] | None = Body(default=None),
    limit: int | None = Query(default=None),
):
    body = body or {}
    batch = _pick_batch(body, limit)
    side = body.get("side") or body.get("target") or request.query_params.get("side")
    return _do_step(rebuild_id, batch, side, body)


@app.post("/digest/rebuild/{rebuild_id}/advance", tags=["25-摘要重建"], summary="/step 别名：推进一步")
def digest_rebuild_advance(rebuild_id: str, request: Request, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side") or request.query_params.get("side"), body)


@app.post("/digest/rebuild/{rebuild_id}/next", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_next(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


def _do_step(rid: str | None, batch: Any, side: Any, body: dict[str, Any] | None = None) -> dict[str, Any]:
    targets = _rebuild_targets(str(side) if side else None, body)
    result: dict[str, Any] = {}
    remote: dict[str, Any] = {}
    for sd in targets:
        if sd == settings.role:
            result = rebuild.advance(db, rid, batch)
            rid = result["rebuild_id"]
        else:
            try:
                remote[sd] = peer.rebuild_step(
                    _remote_base(sd), sd, {"rebuild_id": rid, "batch_size": batch}
                )
            except peer.PeerError as exc:
                raise orchestrator.ReconcileError(
                    "peer_unavailable", f"{sd} 边重建推进失败：{exc}", status_code=502
                ) from exc
    if not result and len(remote) == 1:
        only = next(iter(remote.values()))
        only.setdefault("ok", True)
        return only
    if remote:
        result["remote"] = remote
        result["sides"] = {settings.role: _step_brief(result), **{k: _step_brief(v) for k, v in remote.items()}}
    result.setdefault("ok", True)
    return result


def _step_brief(d: dict[str, Any]) -> dict[str, Any]:
    return {
        "rebuild_id": d.get("rebuild_id") or d.get("id"),
        "status": d.get("status"),
        "phase": d.get("phase"),
        "reads": d.get("reads"),
        "last_step_reads": d.get("last_step_reads"),
        "progress": d.get("progress"),
    }


@app.get("/digest/rebuilds", tags=["25-摘要重建"], summary="重建任务列表")
def digest_rebuild_list(limit: int = Query(50, ge=1, le=200)):
    return {"ok": True, "role": settings.role, "rebuilds": rebuild.list_jobs(db, limit)}


@app.get("/digest/rebuild/{rebuild_id}", tags=["25-摘要重建"], summary="查询重建进度（重启后凭重建号继续前先查它）")
def digest_rebuild_status(rebuild_id: str):
    job = rebuild.load_job(db, rebuild_id)
    if job is None:
        return JSONResponse(
            status_code=404,
            content={"ok": False, "error": "rebuild_not_found", "rebuild_id": rebuild_id},
        )
    return {"ok": True, **job}


@app.get("/digest/rebuild/{rebuild_id}/status", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_status_alias(rebuild_id: str):
    return digest_rebuild_status(rebuild_id)


@app.get("/digest/rebuild/{rebuild_id}/progress", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_progress_alias(rebuild_id: str):
    job = rebuild.load_job(db, rebuild_id)
    if job is None:
        return JSONResponse(status_code=404, content={"ok": False, "error": "rebuild_not_found"})
    return {"ok": True, "rebuild_id": job["rebuild_id"], "progress": job["progress"], **job["progress"]}


@app.post("/digest/rebuild/{rebuild_id}/progress", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_progress_advance(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.post("/digest/rebuild/{rebuild_id}/run-step", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_run_step(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.post("/digest/rebuild/{rebuild_id}/step-next", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_step_next(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.post("/digest/rebuild/{rebuild_id}/activate", tags=["25-摘要重建"], summary="启用新摘要：必要时先补齐剩余步，再原子追平换世代（内部每步≤64）")
def digest_rebuild_activate(rebuild_id: str, body: dict | None = Body(None)):
    # 一路推进到启用；每个内部 chunk 仍严格 <=64，响应附 run_steps 与每步读数
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/finish", tags=["25-摘要重建"], summary="连续推进到完成并启用（每个内部步仍≤64）")
def digest_rebuild_finish(rebuild_id: str, body: dict | None = Body(None)):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/complete", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_complete(rebuild_id: str, body: dict | None = Body(None)):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/run", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_run(rebuild_id: str, body: dict | None = Body(None)):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/run-all", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_run_all(rebuild_id: str, body: dict | None = Body(None)):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/enable", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_enable(rebuild_id: str, body: dict | None = Body(None)):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/commit", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_commit(rebuild_id: str, body: dict | None = Body(None)):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/cancel", tags=["25-摘要重建"], summary="中止重建（保留冻结原摘要，核对恢复用旧摘要）")
def digest_rebuild_cancel(rebuild_id: str):
    return rebuild.abort(db, rebuild_id)


@app.post("/digest/rebuild/{rebuild_id}/abort", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_abort(rebuild_id: str):
    return rebuild.abort(db, rebuild_id)


# 无路径号的启动/跑完别名
@app.post("/digest/rebuild", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_bare_start(request: Request, body: dict | None = Body(None)):
    return digest_rebuild_start(body, request.query_params.get("side"))


@app.post("/digest/rebuilds", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuilds_start(body: dict | None = Body(None)):
    return digest_rebuild_start(body, None)


@app.post("/digests/rebuild/start", tags=["25-摘要重建"], include_in_schema=False)
def digests_rebuild_start(body: dict | None = Body(None)):
    return digest_rebuild_start(body, None)


@app.post("/digests/rebuild", tags=["25-摘要重建"], include_in_schema=False)
def digests_rebuild_bare(body: dict | None = Body(None)):
    return digest_rebuild_start(body, None)


@app.post("/admin/digest/rebuild/start", tags=["25-摘要重建"], include_in_schema=False)
def admin_digest_rebuild_start(body: dict | None = Body(None)):
    return digest_rebuild_start(body, None)


@app.post("/digest/rebuild/finish", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_finish_flat(body: dict | None = Body(None)):
    body = body or {}
    rid = _pick_rid(body)
    if not rid:
        return JSONResponse(status_code=400, content={"ok": False, "error": "rebuild_id_required"})
    return rebuild.run_to_completion(db, rid)


@app.post("/digest/rebuild/advance", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_advance_flat(request: Request, body: dict | None = Body(None), rebuild_id: str | None = Query(None)):
    body = body or {}
    rid = _pick_rid(body, rebuild_id, request.query_params.get("rid"))
    return _do_step(rid, _pick_batch(body), body.get("side") or request.query_params.get("side"), body)


@app.put("/digest/rebuild/{rebuild_id}/step", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_step_put(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


# 注意：这个通配 POST 必须在所有 /digest/rebuild/<静态段> 路由之后注册，
# 否则会把 /step /finish /advance 等吞成 rebuild_id。
@app.post("/digest/rebuild/{rebuild_id}", tags=["25-摘要重建"], summary="凭重建号推进一步（POST 资源根，等价 /step）")
def digest_rebuild_post_root(rebuild_id: str, request: Request, body: dict | None = Body(None)):
    body = body or {}
    # 双保险：万一静态路由顺序变化，保留字也分派到对应动作
    if rebuild_id in ("step", "advance", "next"):
        rid = _pick_rid(body, request.query_params.get("rebuild_id"))
        return _do_step(rid, _pick_batch(body), body.get("side"), body)
    if rebuild_id in ("finish", "complete", "run", "run-all", "enable", "activate"):
        rid = _pick_rid(body, request.query_params.get("rebuild_id"))
        if not rid:
            return JSONResponse(status_code=400, content={"ok": False, "error": "rebuild_id_required"})
        return rebuild.run_to_completion(db, rid)
    return _do_step(rebuild_id, _pick_batch(body), body.get("side") or request.query_params.get("side"), body)


# 复数资源 /digest/rebuilds/{id}/... 与 /digests/rebuild/... 、/api 前缀别名
@app.post("/digest/rebuilds/{rebuild_id}/step", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuilds_item_step(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.get("/digest/rebuilds/{rebuild_id}", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuilds_item_get(rebuild_id: str):
    return digest_rebuild_status(rebuild_id)


@app.post("/digest/rebuilds/{rebuild_id}/advance", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuilds_item_advance(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.post("/digests/rebuild/{rebuild_id}/step", tags=["25-摘要重建"], include_in_schema=False)
def digests_rebuild_item_step(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.get("/digests/rebuild/{rebuild_id}", tags=["25-摘要重建"], include_in_schema=False)
def digests_rebuild_item_get(rebuild_id: str):
    return digest_rebuild_status(rebuild_id)


@app.post("/digests/rebuild/{rebuild_id}/finish", tags=["25-摘要重建"], include_in_schema=False)
def digests_rebuild_item_finish(rebuild_id: str):
    return rebuild.run_to_completion(db, rebuild_id)


@app.post("/api/digest/rebuild/start", tags=["25-摘要重建"], include_in_schema=False)
def api_digest_rebuild_start(body: dict | None = Body(None)):
    return digest_rebuild_start(body, None)


@app.post("/api/digest/rebuild/step", tags=["25-摘要重建"], include_in_schema=False)
def api_digest_rebuild_step(request: Request, body: dict | None = Body(None)):
    body = body or {}
    rid = _pick_rid(body, request.query_params.get("rebuild_id"))
    return _do_step(rid, _pick_batch(body), body.get("side"), body)


@app.post("/api/digest/rebuild/{rebuild_id}/step", tags=["25-摘要重建"], include_in_schema=False)
def api_digest_rebuild_item_step(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.get("/api/digest/rebuild/{rebuild_id}", tags=["25-摘要重建"], include_in_schema=False)
def api_digest_rebuild_get(rebuild_id: str):
    return digest_rebuild_status(rebuild_id)


@app.get("/digest/start/root", tags=["25-摘要重建"], include_in_schema=False)
def digest_start_root(rebuild_id: str | None = Query(None)):
    node = rebuild.read_original_node(db, rebuild_id, 0, "")
    return {"role": settings.role, "view": "original_at_start", "node": node, "reads": 1}


# 连字符风格 /digest-rebuild/* 别名
@app.post("/digest-rebuild/start", tags=["25-摘要重建"], include_in_schema=False)
def hyphen_rebuild_start(body: dict | None = Body(None)):
    return digest_rebuild_start(body, None)


@app.post("/digest-rebuild/step", tags=["25-摘要重建"], include_in_schema=False)
def hyphen_rebuild_step(request: Request, body: dict | None = Body(None)):
    body = body or {}
    rid = _pick_rid(body, request.query_params.get("rebuild_id"))
    return _do_step(rid, _pick_batch(body), body.get("side"), body)


@app.post("/digest-rebuild/{rebuild_id}/step", tags=["25-摘要重建"], include_in_schema=False)
def hyphen_rebuild_item_step(rebuild_id: str, body: dict | None = Body(None)):
    body = body or {}
    return _do_step(rebuild_id, _pick_batch(body), body.get("side"), body)


@app.get("/digest-rebuild/{rebuild_id}", tags=["25-摘要重建"], include_in_schema=False)
def hyphen_rebuild_get(rebuild_id: str):
    return digest_rebuild_status(rebuild_id)


@app.post("/digest-rebuild/{rebuild_id}/finish", tags=["25-摘要重建"], include_in_schema=False)
def hyphen_rebuild_finish(rebuild_id: str):
    return rebuild.run_to_completion(db, rebuild_id)


# 开工时原摘要（冻结副本）的显式查询路径
@app.get("/digest/original", tags=["25-摘要重建"], include_in_schema=False)
def digest_original_shorthand(rebuild_id: str | None = Query(None)):
    node = rebuild.read_original_node(db, rebuild_id, 0, "")
    return {"role": settings.role, "view": "original_at_start", "node": node, "reads": 1}


@app.get("/digest/original/root", tags=["25-摘要重建"], summary="查看某次重建开工时冻结的原根摘要（默认最近一次）")
def digest_original_root(rebuild_id: str | None = Query(None)):
    node = rebuild.read_original_node(db, rebuild_id, 0, "")
    return {"role": settings.role, "view": "original_at_start", "node": node, "reads": 1}


@app.get("/digest/original/product/{product_id}", tags=["25-摘要重建"], summary="开工时该商品的原摘要路径（冻结）")
def digest_original_product(product_id: int = Path(..., ge=1, le=PRODUCT_MAX), rebuild_id: str | None = Query(None)):
    key = digests.slot_hex(product_id)
    nodes = [
        rebuild.read_original_node(db, rebuild_id, 3, key),
        rebuild.read_original_node(db, rebuild_id, 2, key[:2]),
        rebuild.read_original_node(db, rebuild_id, 1, key[0]),
        rebuild.read_original_node(db, rebuild_id, 0, ""),
    ]
    return {"role": settings.role, "view": "original_at_start", "product_id": product_id, "slot_hex": key, "nodes": nodes}


@app.get("/digest/rebuild/{rebuild_id}/original/root", tags=["25-摘要重建"], include_in_schema=False)
def digest_rebuild_original_root(rebuild_id: str):
    node = rebuild.read_original_node(db, rebuild_id, 0, "")
    return {"role": settings.role, "view": "original_at_start", "rebuild_id": rebuild_id, "node": node}


# ---------------------------------------------------------------- products
@app.get("/products", tags=["10-商品"], summary="商品列表或按 ids 批量查本边实价")
def list_products(
    ids: str | None = Query(default=None, description="逗号分隔商品号，如 1,2,3"),
    limit: int = Query(default=50, ge=1, le=4096),
):
    if ids:
        id_list = [int(x) for x in ids.replace(" ", "").split(",") if x]
        return service.products_batch(db, id_list)
    from .utils import product_to_dict
    with db.read_tx() as conn:
        rows = conn.execute("SELECT * FROM products ORDER BY id LIMIT ?", (limit,)).fetchall()
    return {"side": settings.role, "items": [product_to_dict(r, side=settings.role) for r in rows]}


@app.get("/products/{product_id}", tags=["10-商品"], summary="查本边商品（不存在返回 exists=false）")
def get_product(product_id: int = Path(..., ge=1, le=PRODUCT_MAX)):
    return service.actual_product(db, product_id)


@app.get("/products/{product_id}/actual", tags=["10-商品"], summary="查本边实价及版本（演练确认丢失后用）")
def get_actual(product_id: int = Path(..., ge=1, le=PRODUCT_MAX)):
    return service.actual_product(db, product_id)


@app.get("/products/{product_id}/price", tags=["10-商品"], summary="查本边价格/状态/版本（actual 别名）")
def get_price(product_id: int = Path(..., ge=1, le=PRODUCT_MAX)):
    return service.actual_product(db, product_id)


def _pick_price(body: dict[str, Any] | None, query_price: Any) -> Any:
    if query_price is not None:
        return query_price
    if not body:
        return None
    for k in ("price", "amount", "price_yuan", "new_price", "value"):
        if body.get(k) is not None:
            return body[k]
    return None


def _mutation_response(product_id: int, action: str, body: dict[str, Any] | None, query_price: Any, query_side: str | None):
    body = body or {}
    price = _pick_price(body, query_price)
    price_cents = body.get("price_cents")
    target = normalize_target(query_side or body.get("target") or body.get("side"), body)

    sides = [settings.role] if target == "local" else (["central"] if target == "central" else ["store"] if target == "store" else ["central", "store"])
    spec = {"action": action, "price": price, "price_cents": price_cents}
    results: dict[str, Any] = {}
    errors: dict[str, str] = {}
    for side in sides:
        try:
            if side == settings.role:
                results[side] = service.apply_user_mutation(db, product_id, action, price=price, price_cents=price_cents)
            else:
                base = settings.central_url if side == "central" else settings.store_url
                results[side] = peer.internal_write(base, side, product_id, {**spec, "origin": "user"})
        except peer.PeerError as exc:
            errors[side] = str(exc)
        except ValueError as exc:
            return JSONResponse(status_code=400, content={"ok": False, "error": "bad_price", "detail": str(exc)})

    primary = results.get(settings.role) or next(iter(results.values()), None)
    if errors and not results:
        return JSONResponse(status_code=502, content={"ok": False, "error": "write_failed", "errors": errors})
    resp: dict[str, Any] = {
        "ok": True,
        "product_id": product_id,
        "action": action,
        "target": target,
        "sides_written": list(results.keys()),
        "results": results,
        "errors": errors or None,
        "hint": "默认只写当前节点；模拟漏同步：只调中心本接口即可，或 target=central",
    }
    if primary:
        for k in ("price", "price_cents", "status", "version", "write_stats", "digest_writes", "rows_written", "write_count"):
            if k in primary:
                resp[k] = primary[k]
        ws = primary.get("write_stats") or {}
        resp["row_writes"] = ws.get("row_writes", primary.get("write_count"))
        resp["digest_write_count"] = ws.get("digest_writes", primary.get("digest_writes"))
        resp["digest_write_limit"] = ws.get("digest_write_limit", 16)
        resp["max_writes_per_change"] = 16
        resp["within_digest_limit"] = ws.get("within_digest_limit", True)
        resp["within_total_limit"] = ws.get("within_total_limit", True)
        resp["max_writes"] = 16
    return resp


@app.post("/products/{product_id}/price", tags=["10-商品"], summary="改价（商品号 1~4096；默认只写本边，side=both 双写）")
def change_price(
    product_id: int = Path(..., ge=1, le=PRODUCT_MAX),
    body: dict[str, Any] | None = Body(
        default=None,
        examples={
            "local": {"summary": "只写当前服务（在中心 /docs 上即只写中心，模拟漏同步）", "value": {"price": 19.9}},
            "both": {"summary": "两边双写", "value": {"price": 19.9, "side": "both"}},
        },
    ),
    price: float | None = Query(default=None, description="也可用 query 传价"),
    side: str | None = Query(default=None, description="local(默认)|central|store|both"),
):
    return _mutation_response(product_id, "price", body, price, side)


@app.post("/products/{product_id}/delist", tags=["10-商品"], summary="下架（默认只写本边，可只写一边模拟漏同步）")
def delist(
    product_id: int = Path(..., ge=1, le=PRODUCT_MAX),
    body: dict[str, Any] | None = Body(
        default=None,
        examples={"default": {"summary": "只下架中心一边", "value": {"side": "central"}}},
    ),
    side: str | None = Query(default=None),
):
    return _mutation_response(product_id, "delist", body, None, side)


@app.post("/products/{product_id}/off-shelf", tags=["10-商品"], include_in_schema=False)
def off_shelf(product_id: int = Path(..., ge=1, le=PRODUCT_MAX), body: dict | None = Body(None), side: str | None = Query(None)):
    return _mutation_response(product_id, "delist", body, None, side)


@app.post("/products/{product_id}/relist", tags=["10-商品"], summary="重新上架")
def relist(product_id: int = Path(..., ge=1, le=PRODUCT_MAX), body: dict | None = Body(None), side: str | None = Query(None)):
    return _mutation_response(product_id, "relist", body, None, side)


@app.put("/products/{product_id}", tags=["10-商品"], summary="整体写入：{price,status,side}")
def put_product(
    product_id: int = Path(..., ge=1, le=PRODUCT_MAX),
    body: dict[str, Any] = Body(...),
    side: str | None = Query(default=None),
):
    action = body.get("action") or ("delist" if body.get("status") == "delisted" else "price")
    return _mutation_response(product_id, action, body, body.get("price"), side)


# ---------------------------------------------------------------- internal: writes/products
@app.post("/internal/products/{product_id}/write", tags=["90-内部"], include_in_schema=False)
def internal_write(product_id: int, spec: dict[str, Any] = Body(...)):
    validate_product_id(product_id)
    action = spec.get("action", "price")
    return service.apply_user_mutation(
        db,
        product_id,
        action,
        price=spec.get("price"),
        price_cents=spec.get("price_cents"),
        origin=spec.get("origin", "user"),
        order_id=spec.get("order_id"),
    )


@app.get("/internal/products/{product_id}", tags=["90-内部"], include_in_schema=False)
def internal_get_product(product_id: int):
    return service.actual_product(db, product_id)


@app.post("/internal/products/batch", tags=["90-内部"], include_in_schema=False)
def internal_batch_products(body: dict[str, Any] = Body(...)):
    return service.products_batch(db, [int(x) for x in body.get("ids", [])])


@app.get("/internal/freshness", tags=["90-内部"], include_in_schema=False)
def internal_freshness(since_user_seq: int = Query(0)):
    return service.freshness(db, since_user_seq)


@app.get("/internal/digest/status", tags=["90-内部"], include_in_schema=False)
def internal_digest_status():
    return rebuild.current_status(db)


@app.post("/internal/digest/rebuild/start", tags=["90-内部"], include_in_schema=False)
def internal_digest_rebuild_start(body: dict[str, Any] = Body(...)):
    return rebuild.start_rebuild(
        db,
        rebuild_id=body.get("rebuild_id"),
        batch_size=body.get("batch_size"),
        reason=body.get("reason"),
    )


@app.post("/internal/digest/rebuild/step", tags=["90-内部"], include_in_schema=False)
def internal_digest_rebuild_step(body: dict[str, Any] = Body(...)):
    return rebuild.advance(db, body.get("rebuild_id"), body.get("batch_size"))


@app.post("/internal/digest/fence", tags=["90-内部"], include_in_schema=False)
def internal_digest_fence(body: dict[str, Any] = Body(default={})):
    st = rebuild.current_status(db)
    expected = body.get("digest_epoch") or body.get("epoch") or body.get("digest_generation")
    try:
        expected_i = int(expected) if expected is not None else None
    except (TypeError, ValueError):
        expected_i = None
    if st["digest_state"] == "rebuilding":
        return JSONResponse(status_code=503, content={"ok": False, "error": "digest_unavailable", **st})
    if expected_i is not None and expected_i != st["digest_epoch"]:
        return JSONResponse(
            status_code=409,
            content={"ok": False, "error": "digest_generation_stale", "expected": expected_i, **st},
        )
    return {"ok": True, **st}


# ---------------------------------------------------------------- internal: snapshots
@app.post("/internal/snapshots", tags=["90-内部"], include_in_schema=False)
def open_snapshot():
    return db.open_snapshot()


@app.post("/internal/snapshots/{sid}/batch", tags=["90-内部"], include_in_schema=False)
def snapshot_batch(sid: str, body: dict[str, Any] = Body(...)):
    try:
        snap = db.snapshot(sid)
    except KeyError:
        return JSONResponse(status_code=404, content={"ok": False, "error": "snapshot_not_found"})
    except TimeoutError:
        return JSONResponse(status_code=410, content={"ok": False, "error": "snapshot_expired"})
    keys = body.get("keys", [])
    from . import digests
    with snap.lock:
        items = [digests.read_digest(snap.conn, int(k["level"]), str(k["prefix"])) for k in keys]
    empty = sum(1 for it in items if not it["found"])
    return {"items": items, "reads": len(keys), "empty_reads": empty}


@app.post("/internal/snapshots/{sid}/products", tags=["90-内部"], include_in_schema=False)
def snapshot_products(sid: str, body: dict[str, Any] = Body(...)):
    try:
        snap = db.snapshot(sid)
    except (KeyError, TimeoutError):
        return JSONResponse(status_code=404, content={"ok": False, "error": "snapshot_not_found"})
    ids = [int(x) for x in body.get("ids", [])]
    out: dict[str, Any] = {}
    with snap.lock:
        for pid in ids:
            row = service.get_product_row(snap.conn, pid)
            out[str(pid)] = product_to_dict_local(row, settings.role)
    return {"items": out}


def product_to_dict_local(row, side):
    from .utils import product_to_dict
    return product_to_dict(row, side=side)


@app.post("/internal/snapshots/{sid}/close", tags=["90-内部"], include_in_schema=False)
def close_snapshot(sid: str):
    db.close_snapshot(sid)
    return {"ok": True}


# ---------------------------------------------------------------- internal: repair / orders
@app.post("/internal/repair/apply", tags=["90-内部"], include_in_schema=False)
def internal_repair_apply(body: dict[str, Any] = Body(...)):
    order_id = body["order_id"]
    items = body.get("items", [])
    return service.repair_apply_batch(db, order_id, items)


@app.get("/internal/repair/{order_id}", tags=["90-内部"], include_in_schema=False)
def internal_repair_ledger(order_id: str):
    return service.repair_ledger(db, order_id)


@app.get("/internal/active-order", tags=["90-内部"], include_in_schema=False)
def internal_active_order():
    order = orders.load_order(db)
    return order or {"id": None, "order_id": None, "cashier_source": "store", "product_ids": [], "items": []}


@app.get("/internal/orders/{order_id}", tags=["90-内部"], include_in_schema=False)
def internal_get_order(order_id: str):
    order = orders.load_order(db, order_id)
    if order is None:
        return JSONResponse(status_code=404, content={"ok": False, "error": "order_not_found"})
    return order


# ---------------------------------------------------------------- reconcile
_GENERATION_BODY_KEYS = (
    "digest_generation", "generation", "digest_epoch", "epoch",
    "digest_token", "token", "digest_version", "dg", "if_digest_generation",
    "digest_id", "digest_revision", "digest_rev", "expected_generation",
    "expected_digest_generation", "read_generation",
)
_GENERATION_HEADERS = ("x-digest-generation", "x-digest-epoch", "digest-generation", "if-digest-generation")


def _extract_generation(
    request: Request | None = None,
    body: dict[str, Any] | None = None,
    query_value: Any = None,
) -> Any:
    if query_value is not None:
        return query_value
    if request is not None:
        qp = request.query_params
        for k in _GENERATION_BODY_KEYS:
            if qp.get(k) is not None:
                return qp.get(k)
        for h in _GENERATION_HEADERS:
            if request.headers.get(h) is not None:
                return request.headers.get(h)
    if body:
        for k in _GENERATION_BODY_KEYS:
            if body.get(k) is not None:
                return body.get(k)
    return None


@app.post("/reconcile", tags=["20-核对发单"], summary="核对两边摘要；差异≤3 找齐并发新单（重建中报 digest_unavailable；预算512）")
def reconcile_post(request: Request, body: dict[str, Any] | None = Body(None)):
    issue = True
    if body and body.get("issue") is False:
        issue = False
    gen = _extract_generation(request, body)
    return orchestrator.run_reconcile(issue=issue, expected_generation=gen)


@app.get("/reconcile", tags=["20-核对发单"], summary="同 POST /reconcile（GET 便于浏览器/演练）")
def reconcile_get(
    request: Request,
    issue: bool = Query(True),
    digest_generation: str | None = Query(default=None),
    generation: str | None = Query(default=None),
):
    gen = _extract_generation(request, None, digest_generation or generation)
    return orchestrator.run_reconcile(issue=issue, expected_generation=gen)


@app.post("/verify", tags=["20-核对发单"], summary="/reconcile 的别名")
def verify_alias(request: Request, body: dict | None = Body(None)):
    issue = not (body and body.get("issue") is False)
    return orchestrator.run_reconcile(
        issue=issue, expected_generation=_extract_generation(request, body)
    )


@app.post("/check", tags=["20-核对发单"], include_in_schema=False)
def check_alias(body: dict | None = Body(None)):
    return orchestrator.run_reconcile(issue=True)


@app.post("/orders/reconcile", tags=["20-核对发单"], include_in_schema=False)
def orders_reconcile_alias(body: dict | None = Body(None)):
    return orchestrator.run_reconcile(issue=True)


@app.post("/api/reconcile", tags=["20-核对发单"], include_in_schema=False)
def api_reconcile_alias(body: dict | None = Body(None)):
    return orchestrator.run_reconcile(issue=True)


@app.get("/diff", tags=["20-核对发单"], include_in_schema=False)
def diff_alias_get():
    return orchestrator.run_reconcile(issue=True)


@app.get("/compare", tags=["20-核对发单"], include_in_schema=False)
def compare_alias_get():
    return orchestrator.run_reconcile(issue=False)


# ---------------------------------------------------------------- orders query
@app.get("/orders", tags=["30-单据"], summary="单据历史（不含完整名单明细）")
def list_orders(limit: int = Query(50, ge=1, le=500)):
    return {"orders": orders.list_orders(db, limit), "active_order_id": orders.get_active_order_id(db)}


@app.post("/orders", tags=["20-核对发单"], summary="POST /orders 等价于 /reconcile（核对并发新单）")
def create_order_alias(request: Request, body: dict[str, Any] | None = Body(None)):
    issue = not (body and body.get("issue") is False)
    return orchestrator.run_reconcile(
        issue=issue, expected_generation=_extract_generation(request, body)
    )


@app.get("/orders/latest", tags=["30-单据"], summary="最新/当前原单及名单")
@app.get("/api/orders/latest", include_in_schema=False)
def latest_order():
    order = orders.load_order(db)
    if order is None:
        return JSONResponse(status_code=404, content={"ok": False, "error": "no_order", "message": "暂无单据"})
    return order


@app.get("/orders/active", tags=["30-单据"], include_in_schema=False)
def active_order_alias():
    return latest_order()


@app.get("/current-order", tags=["30-单据"], include_in_schema=False)
def current_order_alias():
    return latest_order()


@app.get("/order", tags=["30-单据"], include_in_schema=False)
def order_singular_alias():
    return latest_order()


@app.get("/orders/{order_id}", tags=["30-单据"], summary="按原单号查单（重启后续办用）")
def get_order(order_id: str):
    order = orders.load_order(db, order_id)
    if order is None:
        return JSONResponse(status_code=404, content={"ok": False, "error": "order_not_found", "order_id": order_id})
    return order


@app.get("/orders/{order_id}/status", tags=["30-单据"], summary="只看中心单据状态")
def get_order_status(order_id: str):
    order = orders.load_order(db, order_id)
    if order is None:
        return JSONResponse(status_code=404, content={"ok": False, "error": "order_not_found", "order_id": order_id})
    return {
        "order_id": order["id"],
        "id": order["id"],
        "status": order["status"],
        "state": order["status"],
        "phase": order["phase"],
        "pending": order["pending"],
        "confirmed": order["confirmed"],
        "restored": order["restored"],
        "cashier_source": order["cashier_source"],
        "product_ids": order["product_ids"],
        "status_label_zh": order["status_label_zh"],
    }


@app.get("/central/orders/latest", tags=["30-单据"], summary="中心单据状态（别名，任意节点可调）")
def central_latest_proxy():
    if settings.role == "central":
        return latest_order()
    return peer._request("GET", f"{settings.central_url}/orders/latest", side="central")


@app.get("/central/orders/{order_id}", tags=["30-单据"], include_in_schema=False)
def central_order_proxy(order_id: str):
    if settings.role == "central":
        return get_order(order_id)
    return peer._request("GET", f"{settings.central_url}/central/orders/{order_id}", side="central")


@app.get("/orders/{order_id}/ledger", tags=["50-重启续办"], summary="该单在门店侧的幂等补写台账（同单同商品至多一行）")
def order_ledger(order_id: str):
    if settings.role == "store":
        return service.repair_ledger(db, order_id)
    return peer.repair_ledger(settings.store_url, "store", order_id)


@app.get("/orders/{order_id}/repairs", tags=["50-重启续办"], include_in_schema=False)
def order_repairs_alias(order_id: str):
    return order_ledger(order_id)


# ---------------------------------------------------------------- sync / resume / confirm
@app.post("/sync", tags=["40-补同步"], summary="凭最新单补同步；发单后任一边另有改动则跳过")
def sync_latest(body: dict[str, Any] | None = Body(None)):
    oid = (body or {}).get("order_id")
    return orchestrator.strict_sync(oid)


@app.post("/api/sync", tags=["40-补同步"], include_in_schema=False)
def api_sync(body: dict | None = Body(None)):
    return orchestrator.strict_sync((body or {}).get("order_id"))


@app.post("/replenish", tags=["40-补同步"], include_in_schema=False)
def replenish_alias(body: dict | None = Body(None)):
    return orchestrator.strict_sync((body or {}).get("order_id"))


@app.post("/resync", tags=["40-补同步"], include_in_schema=False)
def resync_alias(body: dict | None = Body(None)):
    return orchestrator.strict_sync((body or {}).get("order_id"))


@app.post("/orders/latest/sync", tags=["40-补同步"], summary="对最新单执行严格补同步")
def sync_latest_path(body: dict | None = Body(None)):
    return orchestrator.strict_sync("latest")


@app.post("/orders/{order_id}/sync", tags=["40-补同步"], summary="凭指定原单补同步（有其他改动则跳过）")
def sync_by_id(order_id: str, body: dict | None = Body(None)):
    return orchestrator.strict_sync(order_id)


@app.post("/resume", tags=["50-重启续办"], summary="凭原单续办（默认当前单；同单同商品只补写一次，不覆盖后改价）")
def resume_latest(body: dict[str, Any] | None = Body(None)):
    oid = (body or {}).get("order_id")
    return orchestrator.resume(oid)


@app.post("/recover", tags=["50-重启续办"], include_in_schema=False)
def recover_alias(body: dict | None = Body(None)):
    return orchestrator.resume((body or {}).get("order_id"))


@app.post("/orders/{order_id}/resume", tags=["50-重启续办"], summary="按原单号续办")
def resume_by_id(order_id: str, body: dict | None = Body(None)):
    return orchestrator.resume(order_id)


@app.post("/resume/{order_id}", tags=["50-重启续办"], include_in_schema=False)
def resume_path_alias(order_id: str, body: dict | None = Body(None)):
    return orchestrator.resume(order_id)


@app.post("/repair", tags=["50-重启续办"], include_in_schema=False)
def repair_alias(body: dict[str, Any] | None = Body(None)):
    return orchestrator.resume((body or {}).get("order_id"))


@app.post("/orders/{order_id}/repair", tags=["50-重启续办"], include_in_schema=False)
def repair_by_order_alias(order_id: str, body: dict | None = Body(None)):
    return orchestrator.resume(order_id)


@app.post("/orders/{order_id}/apply", tags=["50-重启续办"], include_in_schema=False)
def apply_by_order_alias(order_id: str, body: dict | None = Body(None)):
    return orchestrator.resume(order_id)


@app.post("/confirm", tags=["60-中心确认"], summary="中心确认补写（默认最新单）；确认且无其他改动后收银恢复门店")
def confirm_latest(body: dict | None = Body(None)):
    return orchestrator.confirm_order((body or {}).get("order_id"))


@app.post("/orders/{order_id}/confirm", tags=["60-中心确认"], summary="中心确认指定单的补写")
def confirm_by_id(order_id: str, body: dict | None = Body(None)):
    return orchestrator.confirm_order(order_id)


# ---------------------------------------------------------------- drills
@app.post("/drill/lost-ack", tags=["70-故障演练"], summary="演练：门店独立提交补写后确认丢失（不自动通知中心）")
def drill_lost_ack(body: dict[str, Any] | None = Body(None)):
    body = body or {}
    return orchestrator.drill_lost_ack(body.get("order_id"), body.get("product_id"))


@app.post("/drill/fail-next-order", tags=["70-故障演练"], summary="让中心下一次发单失败一次（验证保留原单及名单）")
def drill_fail_order():
    if settings.role != "central":
        return peer._request("POST", f"{settings.central_url}/drill/fail-next-order", side="central")
    orders.arm_fail_next_order(db)
    return {"ok": True, "armed": True, "role": "central", "message": "下一次发单将失败一次，且原单/名单保留"}


@app.post("/drill/corrupt-digest", tags=["70-故障演练"], summary="演练：人为损坏本边摘要（缺项/哈希错误），不动商品实价与流水")
def drill_corrupt_digest(body: dict[str, Any] | None = Body(None)):
    body = body or {}
    return rebuild.corrupt_active_digest(
        db,
        product_ids=body.get("product_ids") or body.get("ids"),
        count=int(body.get("count", 3) or 3),
        mode=str(body.get("mode", "mixed")),
        corrupt_root=bool(body.get("corrupt_root", False)),
    )


@app.post("/drill/fail-next-rebuild-step", tags=["70-故障演练"], summary="武装下一次重建推进失败（验证进度保留、可凭重建号重试）")
def drill_fail_rebuild_step(body: dict[str, Any] | None = Body(None)):
    rid = (body or {}).get("rebuild_id")
    return rebuild.arm_fail_next_step(db, rid)


# ---------------------------------------------------------------- cashier
@app.get("/cashier", tags=["80-收银对单"], summary="收银对单：待处理商品查中心，其余查门店，标明来源")
def cashier_get(
    ids: str | None = Query(default=None, description="逗号分隔；留空则取当前单名单"),
    product_ids: str | None = Query(default=None, description="ids 的别名"),
):
    raw = ids or product_ids
    id_list = [int(x) for x in raw.replace(" ", "").split(",") if x] if raw else None
    return orchestrator.cashier(id_list)


@app.get("/cashier/item/{product_id}", tags=["80-收银对单"], summary="单个商品的收银口径与来源")
def cashier_one(product_id: int = Path(..., ge=1, le=PRODUCT_MAX)):
    return orchestrator.cashier([product_id])


@app.get("/cashier/sheet", tags=["80-收银对单"], summary="当前对单：无 ids 时返回挂起名单并标明来源")
def cashier_sheet():
    return orchestrator.cashier(None)


@app.get("/cashier/check", tags=["80-收银对单"], summary="/cashier 别名")
def cashier_check_get(ids: str | None = Query(None), product_ids: str | None = Query(None)):
    return cashier_get(ids, product_ids)


@app.get("/cashier/prices", tags=["80-收银对单"], include_in_schema=False)
def cashier_prices(ids: str | None = Query(None)):
    return cashier_get(ids)


@app.get("/api/cashier", tags=["80-收银对单"], include_in_schema=False)
def api_cashier(ids: str | None = Query(None)):
    return cashier_get(ids)


@app.get("/checkout", tags=["80-收银对单"], include_in_schema=False)
def checkout_alias(ids: str | None = Query(None), product_ids: str | None = Query(None)):
    return cashier_get(ids, product_ids)


@app.post("/cashier/check", tags=["80-收银对单"], summary="POST 版收银对单，body {ids:[...]}")
def cashier_check_post(body: dict[str, Any] = Body(default={})):
    raw = body.get("ids") or body.get("product_ids") or []
    if isinstance(raw, str):
        raw = [int(x) for x in raw.split(",") if x]
    return orchestrator.cashier([int(x) for x in raw])


# ---------------------------------------------------------------- side-prefixed read aliases
@app.get("/store/products/{product_id}/actual", tags=["95-来源直查别名"], summary="查门店实价及版本（任意节点可调，自动路由）")
def store_actual_prefixed(product_id: int = Path(..., ge=1, le=PRODUCT_MAX)):
    if settings.role == "store":
        return service.actual_product(db, product_id)
    return peer.actual_product(settings.store_url, "store", product_id)


@app.get("/store/products/{product_id}", tags=["95-来源直查别名"], include_in_schema=False)
def store_get_prefixed(product_id: int):
    return store_actual_prefixed(product_id)


@app.get("/central/products/{product_id}/actual", tags=["95-来源直查别名"], summary="查中心实价及版本（任意节点可调）")
def central_actual_prefixed(product_id: int = Path(..., ge=1, le=PRODUCT_MAX)):
    if settings.role == "central":
        return service.actual_product(db, product_id)
    return peer.actual_product(settings.central_url, "central", product_id)
