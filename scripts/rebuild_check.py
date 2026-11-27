#!/usr/bin/env python3
"""摘要重建特性的端到端自测（零测试框架依赖，使用 httpx，会真实 kill/重启进程）。

对应任务规则：
- /docs 可见的启动/逐步推进接口，凭 rebuild_id 续办；
- 每步商品记录/流水实读合计 <=64，商品查空也计，返回实读数与进度；
- 重建期间改价/上架/下架照常，单商品写 <=16 行（摘要写仍为 4）；
- 原摘要查询可看开工时冻结摘要；
- 重建中核对报 digest_unavailable，原单/名单不换，收银照现行单路由；
- 旧摘要世代停用后不得据其发单（世代栅栏）；
- 新摘要反映启用时全部已提交变动，恢复核对且读数预算仍 512；
- 推进失败保留上次提交进度，重启后凭 rebuild_id 继续。

用法：
    PYTHONPATH=/tmp/pylibs DATA_ROOT=/tmp/gsb_rb \
      bash scripts/dev_services.sh start all
    PYTHONPATH=/tmp/pylibs python3 scripts/rebuild_check.py
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

CENTRAL = os.getenv("CENTRAL_URL", "http://127.0.0.1:8000").rstrip("/")
STORE = os.getenv("STORE_URL", "http://127.0.0.1:8001").rstrip("/")
DATA_ROOT = os.getenv("DATA_ROOT", "/tmp/gsb_rb")
DO_RESTART = os.getenv("RESTART", "1") == "1"
ROOT = Path(__file__).resolve().parent.parent

failures: list[str] = []
passes = 0
max_step_reads = 0


def check(name: str, cond: bool, extra: object = "") -> None:
    global passes
    if cond:
        passes += 1
        print(f"  \033[32mPASS\033[0m {name}")
    else:
        failures.append(f"{name} :: {extra}")
        print(f"  \033[31mFAIL\033[0m {name} :: {extra}")


def wait_health(timeout_s: float = 40.0) -> None:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        try:
            a = httpx.get(f"{CENTRAL}/health", timeout=1.5)
            b = httpx.get(f"{STORE}/health", timeout=1.5)
            if a.status_code == 200 and b.status_code == 200:
                return
            last = (a.status_code, b.status_code)
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)
        time.sleep(0.4)
    raise RuntimeError(f"services not healthy: {last}")


def restart(target: str) -> None:
    print(f"\n=== restart {target} ===")
    env = {**os.environ, "DATA_ROOT": DATA_ROOT}
    out = subprocess.run(
        ["bash", str(ROOT / "scripts" / "dev_services.sh"), "restart", target],
        env=env, capture_output=True, text=True, timeout=60,
    )
    print(out.stdout.strip())
    if out.returncode != 0:
        print(out.stderr)
    wait_health()


def reset_all() -> None:
    httpx.post(f"{CENTRAL}/admin/reset", timeout=10)
    httpx.post(f"{STORE}/admin/reset", timeout=10)


def start_rebuild(base: str = CENTRAL, json: dict | None = None) -> dict:
    r = httpx.post(f"{base}/digest/rebuild/start", json=json or {}, timeout=20)
    assert r.status_code == 200, r.text
    return r.json()


def step(base: str, rid: str, **kwargs) -> httpx.Response:
    return httpx.post(f"{base}/digest/rebuild/{rid}/step", json=kwargs or {}, timeout=30)


def run_to_done(base: str, rid: str, max_calls: int = 200) -> tuple[dict, list[dict]]:
    global max_step_reads
    seen: list[dict] = []
    b: dict = {}
    for _ in range(max_calls):
        r = step(base, rid)
        assert r.status_code == 200, r.text
        b = r.json()
        n = int(b.get("reads", 0))
        max_step_reads = max(max_step_reads, n)
        seen.append({"step_no": b.get("step_no"), "reads": n, "status": b.get("status"), "phase": b.get("phase")})
        assert n <= 64, f"step read cap exceeded: {n}"
        if b.get("status") == "completed":
            return b, seen
    raise AssertionError(f"rebuild {rid} did not complete: {b}")


# ---------------------------------------------------------------- tests
def test_step_cap_and_empty_reads_and_failure_progress() -> tuple[str, int]:
    print("\n[1] 空库首步 64 读全空 + batch 钳制 + 推进失败保留进度")
    reset_all()
    s = start_rebuild()
    rid = s["rebuild_id"]
    check("返回重建号", bool(rid) and "rebuild_id" in s, s)

    b = step(CENTRAL, rid).json()
    check("首步实读=64", b.get("reads") == 64, b.get("reads"))
    check("首步查空=64 且计入", b.get("empty_reads") == 64, b.get("empty_reads"))
    check("product_reads=64", b.get("product_reads") == 64, b.get("product_reads"))
    check("进度 step_no=1", b.get("step_no") == 1, b.get("step_no"))
    check("进度 percent≈1.5625", abs(float(b.get("percent", 0)) - 1.5625) < 0.01, b.get("percent"))

    r = httpx.post(f"{CENTRAL}/digest/rebuild/{rid}/step", json={"batch_size": 10}, timeout=20)
    b = r.json()
    check("batch_size=10 -> reads=10", b.get("reads") == 10, b.get("reads"))
    check("batch 步 empty=10", b.get("empty_reads") == 10, b.get("empty_reads"))

    before = httpx.get(f"{CENTRAL}/digest/rebuild/{rid}", timeout=10).json()
    httpx.post(f"{CENTRAL}/drill/fail-next-rebuild-step", json={"rebuild_id": rid}, timeout=10)
    r = step(CENTRAL, rid)
    check("武装后推进返回 5xx", r.status_code >= 500, r.status_code)
    body = r.json()
    check("错误码 rebuild_step_failed", body.get("error") == "rebuild_step_failed", body.get("error"))
    after = httpx.get(f"{CENTRAL}/digest/rebuild/{rid}", timeout=10).json()
    check(
        "失败后进度保留(step_no/cursor 不变)",
        after.get("step_no") == before.get("step_no") and after.get("cursor_id") == before.get("cursor_id"),
        (before.get("step_no"), after.get("step_no")),
    )
    r = step(CENTRAL, rid)
    check("排除故障后重试成功", r.status_code == 200 and r.json().get("step_no") == before.get("step_no") + 1,
          (r.status_code, r.json().get("step_no")))

    httpx.post(f"{CENTRAL}/digest/rebuild/{rid}/abort", timeout=10)
    return rid, before.get("step_no")


def test_restart_continue() -> None:
    print("\n[2] 重启后凭重建号继续，进度不丢")
    reset_all()
    rid = start_rebuild()["rebuild_id"]
    step(CENTRAL, rid)
    step(CENTRAL, rid)
    b3 = step(CENTRAL, rid).json()
    check("重启前 step_no=3", b3.get("step_no") == 3, b3.get("step_no"))
    cursor = b3.get("cursor_id")

    if DO_RESTART:
        restart("all")
        g = httpx.get(f"{CENTRAL}/digest/rebuild/{rid}", timeout=10)
        check("重启后重建号可查", g.status_code == 200, g.status_code)
        gj = g.json()
        check("重启后 step_no=3 保留", gj.get("step_no") == 3, gj.get("step_no"))
        check("重启后 cursor 保留", gj.get("cursor_id") == cursor, (gj.get("cursor_id"), cursor))

    b = step(CENTRAL, rid).json()
    check("凭原号继续 -> step_no=4", b.get("step_no") == 4, b.get("step_no"))
    done, seen = run_to_done(CENTRAL, rid)
    check("重启后续建可完工", done.get("status") == "completed", done.get("status"))
    check("所有推进步 reads<=64", all(int(s["reads"]) <= 64 for s in seen), seen)


def test_gating_order_cashier_preserved() -> None:
    print("\n[3] 重建中核对 503 + 原单/名单不换 + 收银照旧 + 写<=16行")
    reset_all()
    # 造 1 处差异并发单 O1
    httpx.post(f"{STORE}/products/501/price", json={"price": "9.9"}, timeout=10)
    httpx.post(f"{CENTRAL}/products/501/price", json={"price": "19.9"}, timeout=10)
    o1 = httpx.post(f"{CENTRAL}/reconcile", json={}, timeout=30).json()
    oid = o1["order"]["id"]
    check("发出原单 O1 名单[501]", o1["order"]["product_ids"] == [501], o1["order"]["product_ids"])

    cap = httpx.get(f"{CENTRAL}/cashier", params={"ids": "501,502"}, timeout=10).json()
    by = {i["product_id"]: i for i in cap["items"]}
    check("重建前 501 收银查中心", by[501]["source"] == "central", by[501])
    check("重建前 502 收银查门店", by[502]["source"] == "store", by[502])

    # 损坏中心摘要并启动重建
    httpx.post(f"{CENTRAL}/drill/corrupt-digest",
               json={"product_ids": [7, 8], "mode": "mixed", "corrupt_root": True}, timeout=10)
    s = start_rebuild()
    rid = s["rebuild_id"]
    orig_root = s.get("original_root_hash")

    r = httpx.post(f"{CENTRAL}/reconcile", json={}, timeout=30)
    check("重建中核对 HTTP 503", r.status_code == 503, r.status_code)
    check("错误码 digest_unavailable", r.json().get("error") == "digest_unavailable", r.json())

    latest = httpx.get(f"{CENTRAL}/orders/latest", timeout=10).json()
    check("503 后原单仍是 O1", latest.get("id") == oid, latest.get("id"))
    check("原名单仍是[501]", latest.get("product_ids") == [501], latest.get("product_ids"))

    cap = httpx.get(f"{CENTRAL}/cashier", params={"ids": "501,502"}, timeout=10).json()
    by = {i["product_id"]: i for i in cap["items"]}
    check("重建中 501 仍查中心(现行单)", by[501]["source"] == "central", by[501])
    check("重建中 502 仍查门店", by[502]["source"] == "store", by[502])
    check("收银中文来源保留", by[501].get("source_label") == "中心", by[501])

    # 重建期间照常改价
    w = httpx.post(f"{CENTRAL}/products/7/price", json={"price": 25.0}, timeout=10).json()
    check("重建期间改价 digest_writes=4", w.get("digest_writes") == 4, w.get("write_stats"))
    check("重建期间改价总行数<=16", int(w.get("row_writes", 99)) <= 16, w.get("row_writes"))
    wd = httpx.post(f"{CENTRAL}/products/7/delist", json={}, timeout=10).json()
    check("下架也成功且<=16行", int(wd.get("row_writes", 99)) <= 16 and wd.get("ok", True), wd)
    wr = httpx.post(f"{CENTRAL}/products/7/relist", json={}, timeout=10).json()
    check("上架也成功且<=16行", int(wr.get("row_writes", 99)) <= 16, wr)

    # 原摘要冻结视图
    oo = httpx.get(f"{CENTRAL}/digest/original/root", timeout=10).json()
    check("原摘要视图 frozen=true", oo["node"].get("frozen") is True, oo)
    if orig_root:
        check("冻结根哈希=开工时快照", oo["node"]["hash"] == orig_root, (oo["node"]["hash"], orig_root))
    oq = httpx.get(f"{CENTRAL}/digest/root", params={"original": "1"}, timeout=10).json()
    check("/digest/root?original=1 可查开工摘要", oq.get("view") == "original_at_start", oq)

    done, _ = run_to_done(CENTRAL, rid)
    check("重建完工", done["status"] == "completed", done.get("status"))

    latest = httpx.get(f"{CENTRAL}/orders/latest", timeout=10).json()
    check("重建完工未换单：仍是 O1", latest.get("id") == oid, latest.get("id"))
    check("完工后名单仍[501]", latest.get("product_ids") == [501], latest.get("product_ids"))


def test_concurrent_writes_reflected_and_budget() -> None:
    print("\n[4] 新摘要反映启用时全部变动 + 核对恢复 + 预算仍512")
    reset_all()
    for pid, price in [(11, 3.5), (12, 4.5), (13, 5.5)]:
        httpx.post(f"{CENTRAL}/products/{pid}/price", json={"price": price}, timeout=10)
        httpx.post(f"{STORE}/products/{pid}/price", json={"price": price}, timeout=10)

    rid = start_rebuild(CENTRAL)["rebuild_id"]
    # 推进若干步后，在两边做完全相同的并发变动
    for _ in range(20):
        step(CENTRAL, rid)
    for pid, price in [(2001, 88.8), (2002, 77.7)]:
        httpx.post(f"{CENTRAL}/products/{pid}/price", json={"price": price}, timeout=10)
        httpx.post(f"{STORE}/products/{pid}/price", json={"price": price}, timeout=10)
    httpx.post(f"{CENTRAL}/products/11/delist", json={}, timeout=10)
    httpx.post(f"{STORE}/products/11/delist", json={}, timeout=10)

    done, _ = run_to_done(CENTRAL, rid)
    check("带并发变动重建完工", done["status"] == "completed", done.get("status"))

    cr = httpx.get(f"{CENTRAL}/digest/root", timeout=10).json()["node"]["hash"]
    sr = httpx.get(f"{STORE}/digest/root", timeout=10).json()["node"]["hash"]
    check("重建后中心根摘要=门店根摘要", cr == sr, (cr[:12], sr[:12]))

    r = httpx.post(f"{CENTRAL}/reconcile", json={}, timeout=30).json()
    check("恢复核对且一致", r.get("consistent") is True and r.get("diff_count") == 0, r.get("diff_count"))
    check("一致情形实读=2", r.get("reads_total") == 2, r.get("reads_total"))
    check("沿用预算512", r.get("budget_reads") == 512 and r.get("within_budget") is True,
          (r.get("budget_reads"), r.get("within_budget")))


def test_stale_generation_fence() -> None:
    print("\n[5] 旧摘要世代停用后不得据旧世代发单")
    reset_all()
    httpx.post(f"{STORE}/products/601/price", json={"price": "9.9"}, timeout=10)
    httpx.post(f"{CENTRAL}/products/601/price", json={"price": "19.9"}, timeout=10)
    oa = httpx.post(f"{CENTRAL}/reconcile", json={}, timeout=30).json()["order"]["id"]

    g1 = httpx.get(f"{CENTRAL}/digest/generation", timeout=10).json()["digest_generation"]
    rid = start_rebuild(CENTRAL)["rebuild_id"]
    run_to_done(CENTRAL, rid)
    g2 = httpx.get(f"{CENTRAL}/digest/generation", timeout=10).json()["digest_generation"]
    check("启用新摘要后世代 +1", int(g2) == int(g1) + 1, (g1, g2))

    r = httpx.post(f"{CENTRAL}/reconcile", json={"digest_generation": g1}, timeout=30)
    check("旧世代发单被拒 4xx", r.status_code == 409, r.status_code)
    check("错误码 digest_generation_stale", r.json().get("error") == "digest_generation_stale", r.json().get("error"))
    latest = httpx.get(f"{CENTRAL}/orders/latest", timeout=10).json()
    check("被栅栏后原单不变", latest.get("id") == oa, latest.get("id"))

    # 当前世代可以正常核对发单
    r = httpx.post(f"{CENTRAL}/reconcile", json={"digest_generation": g2}, timeout=30)
    check("当前世代核对发单成功", r.status_code == 200 and r.json().get("issued") is True,
          (r.status_code, r.text[:200]))


def test_store_side_gating() -> None:
    print("\n[6] 门店边重建同样让核对报 digest_unavailable(side=store)")
    reset_all()
    rid = start_rebuild(STORE)["rebuild_id"]
    r = httpx.post(f"{CENTRAL}/reconcile", json={}, timeout=30)
    check("中心编排探测到门店重建 -> 503", r.status_code == 503, r.status_code)
    j = r.json()
    check("指明 store 边", j.get("side") == "store" or "store" in (j.get("unavailable_sides") or []),
          (j.get("side"), j.get("unavailable_sides")))
    # 门店端口转发也保持 503（不被改写成 502）
    r2 = httpx.post(f"{STORE}/reconcile", json={}, timeout=30)
    check("门店 /reconcile 同样 503 digest_unavailable",
          r2.status_code == 503 and r2.json().get("error") == "digest_unavailable", r2.status_code)
    run_to_done(STORE, rid)
    r3 = httpx.post(f"{CENTRAL}/reconcile", json={}, timeout=30)
    check("门店重建完工后核对恢复 200", r3.status_code == 200, r3.status_code)


def main() -> int:
    wait_health()
    test_step_cap_and_empty_reads_and_failure_progress()
    test_restart_continue()
    test_gating_order_cashier_preserved()
    test_concurrent_writes_reflected_and_budget()
    test_stale_generation_fence()
    test_store_side_gating()

    print("\n" + "=" * 68)
    print(f"REBUILD CHECK: PASS={passes} FAIL={len(failures)} max_step_reads={max_step_reads} (limit 64)")
    if failures:
        print("失败项：")
        for f in failures:
            print(" -", f)
        return 1
    print("摘要重建特性全部断言通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
