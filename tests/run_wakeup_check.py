#!/usr/bin/env python3
"""长轮询唤醒机制专项自测（本机无 Docker/Flask 时，借助 tests/shim 垫片
启动真实的 app.web 与两个 app.worker 子进程）。

覆盖三类实测：
  A. 空闲开销：两个 worker 挂在长轮询上静置 8s，统计这段窗口内的
     领单 HTTP 请求数、队列 SELECT 次数、心跳次数与 web/worker CPU 时间；
  B. 旧模式对照：在同一 web 上以 1s 间隔、立即领单方式模拟旧的每秒轮询 6 轮；
  C. 派单交错：API/值班页表单派指定单与任意单，测“派单→COMPRESSING”延迟、
     亲和性，以及 24 单突发交错下的不重领/不丢单/计数正确。

用法：
    python3 tests/run_wakeup_check.py
报告（JSON）写入 tests/localdata/wakeup/measurement.json（该目录已 gitignore）。
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "tests", "localdata", "wakeup")
LOG_DIR = os.path.join(DATA, "logs")
PORT = 8012
BASE = f"http://127.0.0.1:{PORT}"
CLK_TCK = os.sysconf(os.sysconf_names["SC_CLK_TCK"])

IDLE_SECONDS = 8.0
CONTROL_ROUNDS = 6
BURST_N = 24

ENV = dict(os.environ)
# 默认走 tests/shim 垫片（本机无 Flask 时的仓库既定路径）；
# 设置 FLASK_BACKEND=real 且已 pip 安装 Flask 时，子进程改用真实 Flask
# （与 Docker 镜像 requirements.txt 同一运行时栈）。
_shim_path = os.path.join(ROOT, "tests", "shim")
ENV["PYTHONPATH"] = ROOT if os.environ.get("FLASK_BACKEND") == "real" \
    else _shim_path + os.pathsep + ROOT
ENV.update(
    ARCHIVER_DATA=DATA,
    WEB_URL=BASE,
    PORT=str(PORT),
    HEARTBEAT_TIMEOUT="4",
    HEARTBEAT_INTERVAL="1",
    POLL_INTERVAL="0.2",          # 仅用于请求失败后的退避
    CLAIM_WAIT_TIMEOUT="60",       # 测试窗口内不让长轮询自然到点
    CLAIM_REQUEST_TIMEOUT="120",
    CHUNK_PAUSE="0",               # 小日志压缩近乎瞬时，便于高频交错
)

PASS = 0
FAIL = 0
REPORT: dict = {}


def check(name: str, cond: bool, detail: str = "") -> bool:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")
    return cond


def http(method: str, path: str, payload=None, raw=False, timeout=15):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            if raw:
                return resp.status, body, dict(resp.headers)
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read()
        if raw:
            return e.code, body, dict(e.headers)
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"error": body.decode(errors="replace")}


def http_form(path: str, fields: dict, timeout=15):
    data = urllib.parse.urlencode(fields).encode()
    req = urllib.request.Request(BASE + path, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def wait_until(desc, predicate, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return True
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.2)
    raise AssertionError(f"超时未满足：{desc}（最后状态={last}）")


def stats() -> dict:
    return http("GET", "/api/claim-stats")[1]


def snapshot() -> dict:
    return http("GET", "/api/snapshot")[1]


def newest_task_id() -> str:
    return http("GET", "/api/tasks")[1][0]["id"]


def cpu_ticks(pid: int) -> int:
    """返回 /proc/<pid>/stat 的 utime+stime（clock ticks）。"""
    with open(f"/proc/{pid}/stat", encoding="ascii") as f:
        text = f.read()
    rest = text[text.rfind(")") + 2:].split()
    return int(rest[11]) + int(rest[12])  # 字段 14 utime / 15 stime（rest 从字段 3 起）


def start_web(logf):
    return subprocess.Popen(
        [sys.executable, "-m", "app.web"],
        cwd=ROOT, env=ENV, stdout=logf, stderr=subprocess.STDOUT,
    )


def start_worker(wid: str, logf):
    return subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        cwd=ROOT, env=dict(ENV, WORKER_ID=wid),
        stdout=logf, stderr=subprocess.STDOUT,
    )


def wait_task_done(tid: str, timeout=60) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        rows = {t["id"]: t for t in http("GET", "/api/tasks")[1]}
        row = rows.get(tid)
        if row and row["status"] in ("DONE", "INTERRUPTED"):
            return row
        time.sleep(0.02)
    raise AssertionError(f"任务 {tid} 未在 {timeout}s 内结束")


def main() -> int:
    if os.path.exists(DATA):
        for dirpath, names, files in os.walk(DATA, topdown=False):
            for f in files:
                try:
                    os.remove(os.path.join(dirpath, f))
                except OSError:
                    pass
            for d in names:
                try:
                    os.rmdir(os.path.join(dirpath, d))
                except OSError:
                    pass
    os.makedirs(LOG_DIR, exist_ok=True)
    logs = {
        "web": open(os.path.join(LOG_DIR, "web.log"), "wb"),
        "archiver-1": open(os.path.join(LOG_DIR, "archiver-1.log"), "wb"),
        "archiver-2": open(os.path.join(LOG_DIR, "archiver-2.log"), "wb"),
    }

    web = start_web(logs["web"])
    w1 = w2 = None
    try:
        wait_until("web 就绪", lambda: http("GET", "/health")[0] == 200)
        w1 = start_worker("archiver-1", logs["archiver-1"])
        w2 = start_worker("archiver-2", logs["archiver-2"])
        wait_until(
            "两 worker 心跳上线",
            lambda: {w["worker_id"] for w in snapshot()["workers"] if w["alive"]}
            == {"archiver-1", "archiver-2"},
        )
        wait_until("两 worker 进入长轮询等候", lambda: stats()["claim_waiters"] == 2, timeout=20)
        print("== A. 空闲 8s：测量长轮询模式的领单开销 ==")

        s0 = stats()
        web_cpu0, w1_cpu0, w2_cpu0 = cpu_ticks(web.pid), cpu_ticks(w1.pid), cpu_ticks(w2.pid)
        t0 = time.monotonic()
        time.sleep(IDLE_SECONDS / 2)
        mstatus, mbody, _ = http("GET", "/metrics", raw=True)
        metrics_during_idle = mbody.decode()
        time.sleep(IDLE_SECONDS / 2)
        wall_a = time.monotonic() - t0
        s1 = stats()
        web_cpu1, w1_cpu1, w2_cpu1 = cpu_ticks(web.pid), cpu_ticks(w1.pid), cpu_ticks(w2.pid)

        d_req = s1["claim_requests"] - s0["claim_requests"]
        d_long = s1["claim_long_requests"] - s0["claim_long_requests"]
        d_checks = s1["claim_db_checks"] - s0["claim_db_checks"]
        d_hb = s1["heartbeat_requests"] - s0["heartbeat_requests"]
        web_cpu_ms = (web_cpu1 - web_cpu0) / CLK_TCK * 1000
        w1_cpu_ms = (w1_cpu1 - w1_cpu0) / CLK_TCK * 1000
        w2_cpu_ms = (w2_cpu1 - w2_cpu0) / CLK_TCK * 1000
        print(f"    窗口 {wall_a:.1f}s | 领单请求 Δ={d_req}（长轮询 Δ={d_long}）"
              f" | 队列 SELECT Δ={d_checks} | 心跳 Δ={d_hb}")
        print(f"    CPU 时间：web {web_cpu_ms:.1f}ms（{web_cpu_ms/1000/wall_a*100:.2f}% 单核）"
              f"，archiver-1 {w1_cpu_ms:.1f}ms，archiver-2 {w2_cpu_ms:.1f}ms")
        print(f"    窗口末 claim-stats：{json.dumps(s1, ensure_ascii=False)}")

        check("空闲窗口内无新领单 HTTP 请求（每条长轮询已挂起）", d_req == 0,
              f"delta={d_req}")
        check("空闲窗口内无队列 SELECT（等候不做定时查询）", d_checks == 0,
              f"delta={d_checks}")
        check("空闲窗口内长轮询请求数不增加", d_long == 0, f"delta={d_long}")
        check("等待期间心跳照常（两进程 1s 间隔，8s 约 14~16 次）",
              12 <= d_hb <= 22, f"delta={d_hb}")
        check("等待期间 /metrics 正常 200", mstatus == 200, f"status={mstatus}")
        check("/metrics 输出等候仪表=2 且两 worker up=1",
              "archiver_claim_waiting_workers 2" in metrics_during_idle
              and 'archiver_worker_up{worker_id="archiver-1"} 1' in metrics_during_idle
              and 'archiver_worker_up{worker_id="archiver-2"} 1' in metrics_during_idle,
              metrics_during_idle[:300])
        snap_idle = snapshot()
        check("快照中两 worker 均 alive 且 waiting=true",
              all(w["alive"] and w["waiting"] for w in snap_idle["workers"])
              and snap_idle["claim_waiters"] == 2, str(snap_idle["workers"]))

        REPORT["idle"] = {
            "window_seconds": round(wall_a, 2),
            "claim_requests_delta": d_req,
            "claim_long_requests_delta": d_long,
            "claim_db_checks_delta": d_checks,
            "heartbeat_requests_delta": d_hb,
            "web_cpu_ms": round(web_cpu_ms, 1),
            "web_cpu_pct_of_one_core": round(web_cpu_ms / 1000 / wall_a * 100, 3),
            "worker1_cpu_ms": round(w1_cpu_ms, 1),
            "worker2_cpu_ms": round(w2_cpu_ms, 1),
        }

        print(f"== B. 旧模式对照：{CONTROL_ROUNDS} 轮、1s 间隔的立即领单（模拟改造前每秒轮询） ==")
        cb0 = stats()
        tb0 = time.monotonic()
        control_404 = 0
        for _ in range(CONTROL_ROUNDS):
            for wid in ("archiver-1", "archiver-2"):
                code, body = http("POST", "/api/tasks/claim", {"worker_id": wid})
                if code == 404:
                    control_404 += 1
                else:
                    print(f"    对照领单异常：{wid} code={code} body={body}")
            time.sleep(1.0)
        wall_b = time.monotonic() - tb0
        cb1 = stats()
        d_imm = cb1["claim_immediate_requests"] - cb0["claim_immediate_requests"]
        d_checks_b = cb1["claim_db_checks"] - cb0["claim_db_checks"]
        d_hb_b = cb1["heartbeat_requests"] - cb0["heartbeat_requests"]
        print(f"    对照窗口 {wall_b:.1f}s | 立即领单请求 Δ={d_imm}（404×{control_404}）"
              f" | 队列 SELECT Δ={d_checks_b} | 心跳计数 Δ={d_hb_b}")
        check("旧模式对照发出 12 次立即领单（2 进程 × 6 轮）", d_imm == 12, f"delta={d_imm}")
        check("旧模式对照每次领单都查一次队列（12 次 SELECT）", d_checks_b == 12,
              f"delta={d_checks_b}")
        check("对照调用全部得到立即 404（立即领单用法保持可用）", control_404 == 12,
              f"404 count={control_404}")
        REPORT["legacy_control"] = {
            "rounds": CONTROL_ROUNDS,
            "interval_seconds": 1.0,
            "wall_seconds": round(wall_b, 2),
            "immediate_claim_requests": d_imm,
            "queue_selects": d_checks_b,
            "heartbeat_counter_delta": d_hb_b,
        }

        print("== C. 派单唤醒延迟与亲和：API/值班页表单 × 指定/任意 ==")
        wake_rounds = [
            ("api", "any", None),
            ("api", "spec", "archiver-1"),
            ("form", "any", ""),
            ("form", "spec", "archiver-2"),
            ("api", "spec", "archiver-2"),
        ]
        round_records = []
        for idx, (kind, mode, wid) in enumerate(wake_rounds, 1):
            wait_until(f"第{idx}轮前两 worker 挂起", lambda: stats()["claim_waiters"] == 2,
                       timeout=20)
            t_dispatch_start = time.perf_counter()
            if kind == "form":
                code, _ = http_form("/tasks", {"source_file": "app.log.1", "worker_id": wid})
                t_after_dispatch = time.perf_counter()
                tid = newest_task_id()
                dispatch_http_ms = (t_after_dispatch - t_dispatch_start) * 1000
                check(f"C{idx} 值班页表单派单 HTTP 200（{mode} {wid or '任意'}）",
                      code == 200, f"code={code}")
            else:
                payload = {"source_file": "app.log.1"}
                if wid:
                    payload["worker_id"] = wid
                code, created = http("POST", "/api/tasks", payload)
                t_after_dispatch = time.perf_counter()
                tid = created["id"]
                dispatch_http_ms = (t_after_dispatch - t_dispatch_start) * 1000
                check(f"C{idx} API 派单 200（{mode} {wid or '任意'}）", code == 200,
                      f"code={code} body={created}")

            # 高频轮询观察进入 COMPRESSING 的时刻
            t_claim_observed = None
            deadline = time.time() + 10
            while time.time() < deadline:
                row = next((t for t in http("GET", "/api/tasks")[1] if t["id"] == tid), None)
                if row is not None and row["status"] in ("COMPRESSING", "DONE"):
                    t_claim_observed = time.perf_counter()
                    claim_status = row["status"]
                    claim_worker = row["worker_id"]
                    break
                time.sleep(0.005)
            claim_ms = (t_claim_observed - t_after_dispatch) * 1000 if t_claim_observed else None
            row_done = wait_task_done(tid, timeout=40)
            affinity_ok = (
                row_done["worker_id"] == wid if wid
                else row_done["worker_id"] in ("archiver-1", "archiver-2")
            )
            check(f"C{idx} 任务快速被领（观察到 {claim_status if t_claim_observed else '超时'}，"
                  f"{claim_ms:.1f}ms）", t_claim_observed is not None and claim_ms < 2000,
                  f"claim_ms={claim_ms}")
            check(f"C{idx} 亲和正确（期望 {wid or '任一'}，实际 {row_done['worker_id']}）",
                  affinity_ok and row_done["status"] == "DONE", str(row_done))
            print(f"    C{idx} {kind}/{mode}/{wid or '任意'}: 派单HTTP {dispatch_http_ms:.1f}ms"
                  f"，派单响应→观察到领取 {claim_ms:.1f}ms，认领进程={row_done['worker_id']}")
            round_records.append({
                "kind": kind, "mode": mode, "expected_worker": wid or "any",
                "dispatch_http_ms": round(dispatch_http_ms, 1),
                "dispatch_response_to_claim_observed_ms": None if claim_ms is None else round(claim_ms, 1),
                "claimed_by": row_done["worker_id"], "final_status": row_done["status"],
            })
        REPORT["wake_rounds"] = round_records

        print(f"== D. {BURST_N} 单突发交错：混合指定/任意，验证不丢单/不重领/计数 ==")
        plan = [None if i % 4 in (0, 2) else ("archiver-1" if i % 4 == 1 else "archiver-2")
                for i in range(BURST_N)]
        archived_before = snapshot()["archived_total"]
        ids = []
        t_burst0 = time.perf_counter()
        for wid in plan:
            payload = {"source_file": "app.log.1"}
            if wid:
                payload["worker_id"] = wid
            code, created = http("POST", "/api/tasks", payload)
            if code != 200:
                check(f"突发派单失败 {wid}", False, f"code={code}")
            ids.append(created["id"])
        dispatch_burst_ms = (time.perf_counter() - t_burst0) * 1000

        def all_done():
            rows = {t["id"]: t for t in http("GET", "/api/tasks")[1]}
            return all(rows[i]["status"] == "DONE" for i in ids)

        wait_until(f"{BURST_N} 个突发任务全部 DONE", all_done, timeout=90)
        burst_wall = time.perf_counter() - t_burst0
        rows = {t["id"]: t for t in http("GET", "/api/tasks")[1]}
        dist = {"archiver-1": 0, "archiver-2": 0}
        affinity_bad = []
        for tid, wid in zip(ids, plan):
            row = rows[tid]
            dist[row["worker_id"]] = dist.get(row["worker_id"], 0) + 1
            if wid is not None and row["worker_id"] != wid:
                affinity_bad.append((tid, wid, row["worker_id"]))
            if row["status"] != "DONE":
                affinity_bad.append((tid, wid, row["status"]))
        archived_after = snapshot()["archived_total"]
        snap_end = snapshot()
        print(f"    突发派单 {dispatch_burst_ms:.0f}ms，全部完成耗时 {burst_wall:.1f}s"
              f"，认领分布 {dist}，累计归档 {archived_before}→{archived_after}")
        check(f"突发 {BURST_N} 单全部 DONE", all(rows[i]["status"] == "DONE" for i in ids))
        check("突发中指定单全部由指定进程领取", not affinity_bad, str(affinity_bad[:5]))
        check("突发任意单均被两进程之一领走且每单只有一个 worker_id",
              all(rows[i]["worker_id"] in ("archiver-1", "archiver-2") for i in ids))
        check(f"累计归档恰好 +{BURST_N}（每单只计一次）",
              archived_after - archived_before == BURST_N,
              f"{archived_before}->{archived_after}")
        check("突发结束后 pending=0/inflight=0",
              snap_end["pending"] == 0 and snap_end["inflight"] == 0, str(snap_end))
        wait_until("突发结束后两 worker 重新挂起", lambda: stats()["claim_waiters"] == 2, timeout=20)
        REPORT["burst"] = {
            "n": BURST_N,
            "dispatch_burst_ms": round(dispatch_burst_ms, 1),
            "all_done_wall_s": round(burst_wall, 2),
            "claim_distribution": dist,
            "archived_delta": archived_after - archived_before,
        }

        status, body, _ = http("GET", "/metrics", raw=True)
        mtext = body.decode()
        check("最终 /metrics 含全部领单指标",
              "archiver_claim_requests_total{mode=\"long\"}" in mtext
              and "archiver_claim_db_checks_total" in mtext
              and "archiver_claim_waiting_workers 2" in mtext, mtext[:400])

        # worker 日志里应能看到每个任务的启动/发布记录
        for wid, logf in (("archiver-1", logs["archiver-1"]), ("archiver-2", logs["archiver-2"])):
            logf.flush()
        for wid in ("archiver-1", "archiver-2"):
            path = os.path.join(LOG_DIR, f"{wid}.log")
            text = open(path, encoding="utf-8", errors="replace").read()
            starts = text.count("start task")
            published = text.count("published ")
            check(f"{wid} 日志记录了领取与发布（start={starts}, published={published}）",
                  starts > 0 and published == starts, text[-300:])

    finally:
        for p in (w1, w2):
            if p is not None and p.poll() is None:
                p.send_signal(signal.SIGTERM)
        deadline = time.time() + 3
        for p in (w1, w2):
            if p is None:
                continue
            while time.time() < deadline and p.poll() is None:
                time.sleep(0.1)
            if p.poll() is None:
                p.kill()
        if web.poll() is None:
            web.terminate()
        try:
            web.wait(timeout=10)
        except Exception:  # noqa: BLE001
            web.kill()
        for f in logs.values():
            try:
                f.close()
            except Exception:  # noqa: BLE001
                pass

    REPORT["checks"] = {"pass": PASS, "fail": FAIL}
    report_path = os.path.join(DATA, "measurement.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(REPORT, f, ensure_ascii=False, indent=2)
    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    print(f"实测报告已写入：{report_path}")
    print(f"进程日志目录：{LOG_DIR}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
