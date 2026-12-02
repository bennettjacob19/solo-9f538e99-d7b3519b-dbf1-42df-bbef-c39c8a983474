#!/usr/bin/env python3
"""领单竞态与“立即领单”用法的进程内专项自测（标准库 + tests/shim 垫片）。

两部分：
  1. db 层多线程：40 轮“两个等候者挂 wait_for_claim ↔ 主线程 create_task”，
     随机在等候者启动后 0~3ms 派单，专门撞击“派单碰上进程开始等候”的交错，
     验证无丢唤醒、指定单亲和、任意单只有一个等候者领到；
  2. 进程内启动真实 app.web（垫片 WSGI 服务器 + 真实 app 代码），验证
     POST /api/tasks/claim 不带 wait 的立即用法（空→快速 404；有单→200，
     随后自行压缩并 finish 发布），以及 HTTP 长轮询唤醒 10 轮。

用法：
    python3 tests/test_claim_race.py
"""
from __future__ import annotations

import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SHIM_DIR = os.path.join(ROOT, "tests", "shim")
DATA = os.path.join(ROOT, "tests", "localdata", "race")
PORT = 8014
BASE = f"http://127.0.0.1:{PORT}"

# 必须在导入 app.config 之前设定数据目录
os.environ["ARCHIVER_DATA"] = DATA
os.environ["CHUNK_PAUSE"] = "0"
os.makedirs(DATA, exist_ok=True)

sys.path.insert(0, SHIM_DIR)  # 优先命中垫片 flask
sys.path.insert(0, ROOT)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> bool:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")
    return cond


def http_json(method: str, path: str, payload=None, timeout=10):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read()
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"error": body.decode(errors="replace")}


# ---------------------------------------------------------------- 1. db 竞态

def db_race() -> None:
    print("== 1. db 层 wait_for_claim vs create_task 竞态（40 轮） ==")
    from app import db

    db.reset_for_tests(os.path.join(DATA, "race.db"))
    rng = random.Random(20261202)
    affinity_violations = []
    lost_wakeups = []
    double_claims = []

    for rnd in range(40):
        box: dict[str, object] = {}

        def waiter(wid: str) -> None:
            try:
                box[wid] = db.wait_for_claim(wid, 0.3)
            except Exception as exc:  # noqa: BLE001
                box[wid] = exc

        t1 = threading.Thread(target=waiter, args=("archiver-1",), daemon=True)
        t2 = threading.Thread(target=waiter, args=("archiver-2",), daemon=True)
        t1.start()
        t2.start()
        time.sleep(rng.random() * 0.003)  # 0~3ms：制造“刚开始等候就派单”
        target = rng.choice(["archiver-1", "archiver-2", None])
        created = db.create_task("app.log.1", target)

        t1.join(3)
        t2.join(3)

        granted = {wid: t for wid, t in box.items() if isinstance(t, dict)}
        if len(granted) != 1:
            double_claims.append((rnd, target, {k: type(v).__name__ for k, v in box.items()}))
        else:
            wid, task = next(iter(granted.items()))
            if task["id"] != created["id"]:
                lost_wakeups.append((rnd, "granted other task", task["id"], created["id"]))
            if target is not None and wid != target:
                affinity_violations.append((rnd, target, wid))
            if target is None and wid not in ("archiver-1", "archiver-2"):
                affinity_violations.append((rnd, target, wid))
            # 发布，清空该 worker 的在途唯一索引，供下一轮使用
            ok = db.publish_task(task["id"], wid, f"{task['id']}_x.gz")
            if not ok:
                double_claims.append((rnd, "publish failed", task["id"]))

    check("40 轮每轮恰好一个等候者领到派单（无重领/无丢失）",
          not double_claims, str(double_claims[:3]))
    check("领到的就是本轮新派任务（唤醒不丢）", not lost_wakeups, str(lost_wakeups[:3]))
    check("指定单亲和、任意单落在两进程之一", not affinity_violations,
          str(affinity_violations[:3]))
    stats = db.claim_stats()
    check("竞态后无残留等候者", stats["claim_waiters"] == 0, str(stats))
    print(f"    db 领单统计：{json.dumps(stats, ensure_ascii=False)}")


# ------------------------------------------------- 2. 进程内 HTTP 即时/长轮询

def http_phase() -> None:
    print("== 2. 进程内 shim+app.web：立即领单与 HTTP 长轮询 ==")
    from app import worker as archive_worker
    from app.web import create_app

    server_thread = threading.Thread(
        target=lambda: create_app().run(host="127.0.0.1", port=PORT, threaded=True),
        daemon=True,
    )
    server_thread.start()
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            if http_json("GET", "/health")[0] == 200:
                break
        except Exception:  # noqa: BLE001
            time.sleep(0.1)
    else:
        raise RuntimeError("进程内 web 未就绪")

    # 2a. 立即领单：空队列必须快速 404（不等待长轮询上限）
    t0 = time.perf_counter()
    code, body = http_json("POST", "/api/tasks/claim", {"worker_id": "archiver-1"})
    elapsed = time.perf_counter() - t0
    check("立即领单空队列返回 404", code == 404 and body.get("error") == "no task",
          f"code={code} body={body}")
    check("立即领单不被长等拖住（<1s）", elapsed < 1.0, f"{elapsed:.3f}s")

    # 2b. 立即领单成功路径：派单 → 立即 claim → 自行压缩 → finish 发布
    code, created = http_json("POST", "/api/tasks", {"source_file": "app.log.1"})
    check("API 派单 200", code == 200, str(created))
    tid = created["id"]
    code, task = http_json("POST", "/api/tasks/claim", {"worker_id": "archiver-1"})
    check("立即领单在有单时返回 200 且拿到该任务",
          code == 200 and task.get("id") == tid, f"code={code} task={task.get('id')}")
    artifact = archive_worker.compress(task)
    code, fin = http_json("POST", f"/api/tasks/{tid}/finish",
                          {"worker_id": "archiver-1", "artifact": artifact})
    check("立即领单→压缩→发布链路 200", code == 200 and fin.get("ok") is True,
          f"code={code} fin={fin}")
    code, tasks = http_json("GET", "/api/tasks")
    row = next(t for t in tasks if t["id"] == tid)
    check("立即领单任务最终 DONE 且归属 archiver-1",
          row["status"] == "DONE" and row["worker_id"] == "archiver-1", str(row))

    # 2c. HTTP 长轮询唤醒 10 轮：客户端先挂起，确认服务端登记等候后再派单
    latencies = []
    for rnd in range(10):
        box: dict = {}

        def long_claim(wid: str = "archiver-2") -> None:
            t_start = time.perf_counter()
            code, body = http_json(
                "POST", "/api/tasks/claim",
                {"worker_id": wid, "wait": True}, timeout=15,
            )
            box["code"] = code
            box["task"] = body if code == 200 else None
            box["waited_ms"] = (time.perf_counter() - t_start) * 1000

        client = threading.Thread(target=long_claim, daemon=True)
        client.start()
        wait_deadline = time.time() + 5
        while time.time() < wait_deadline:
            code, st = http_json("GET", "/api/claim-stats")
            if st.get("claim_waiters", 0) >= 1:
                break
            time.sleep(0.01)

        target = "archiver-2" if rnd % 2 == 0 else None
        payload = {"source_file": "app.log.1"}
        if target:
            payload["worker_id"] = target
        t_dispatch = time.perf_counter()
        code, created = http_json("POST", "/api/tasks", payload)
        dispatch_ms = (time.perf_counter() - t_dispatch) * 1000
        client.join(15)
        check(f"长轮询第{rnd+1}轮客户端收到 200 任务",
              box.get("code") == 200 and box.get("task", {}).get("id") == created["id"],
              f"box={box.get('code')} created={created.get('id')}")
        latencies.append(box.get("waited_ms", -1))
        # 由本测试模拟 worker 完成发布
        task = box["task"]
        artifact = archive_worker.compress(task)
        code, fin = http_json("POST", f"/api/tasks/{task['id']}/finish",
                               {"worker_id": task["worker_id"], "artifact": artifact})
        check(f"长轮询第{rnd+1}轮发布成功", code == 200 and fin.get("ok") is True,
              f"code={code} fin={fin}")
        # 派单到客户端返回的等待时间应远小于任何等待上限
        check(f"长轮询第{rnd+1}轮唤醒及时（<2s，客户端等待 {box.get('waited_ms'):.0f}ms"
              f"，派单HTTP {dispatch_ms:.0f}ms）",
              box.get("waited_ms", 9999) < 2000, str(box))

    code, st = http_json("GET", "/api/claim-stats")
    check("所有长轮询客户端结束后无残留等候者", st.get("claim_waiters") == 0, str(st))
    print(f"    10 轮长轮询客户端等待(ms)：{[round(x) for x in latencies]}")
    print(f"    最终 claim-stats：{json.dumps(st, ensure_ascii=False)}")


def main() -> int:
    db_race()
    http_phase()
    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
