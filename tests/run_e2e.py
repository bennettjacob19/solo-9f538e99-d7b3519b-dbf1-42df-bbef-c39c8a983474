#!/usr/bin/env python3
"""端到端实测：在本机无 Docker 环境下，借助 tests/shim 垫片运行
真实的 app.web / app.worker 代码，验证强停、中断、重启等语义。

用法：
    python3 tests/run_e2e.py

说明：tests/localdata 中全部文件由本脚本/应用自身生成，非外部下载数据。
容器环境下换成真 Flask（requirements.txt），垫片不打入镜像。
"""
from __future__ import annotations

import gzip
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
sys.path.insert(0, os.path.join(ROOT, "tests", "shim"))  # 优先命中 shimflask
sys.path.insert(0, ROOT)

DATA = os.path.join(ROOT, "tests", "localdata")
PORT = 8011
BASE = f"http://127.0.0.1:{PORT}"
ENV = dict(os.environ)
# 默认用 tests/shim 垫片（无 Flask 环境亦可跑）；FLASK_BACKEND=real 时
# 子进程改用已安装的真实 Flask（与 Docker 镜像同一栈）。
_shim_path = os.path.join(ROOT, "tests", "shim")
ENV["PYTHONPATH"] = ROOT if os.environ.get("FLASK_BACKEND") == "real" \
    else _shim_path + os.pathsep + ROOT
ENV.update(
    ARCHIVER_DATA=DATA,
    WEB_URL=BASE,
    PORT=str(PORT),
    HEARTBEAT_TIMEOUT="4",
    HEARTBEAT_INTERVAL="1",
    POLL_INTERVAL="0.5",
    # 长轮询上限设短：既验证挂起/唤醒，又让 SIGTERM 后 worker 快速退出
    CLAIM_WAIT_TIMEOUT="2",
    CHUNK_PAUSE="0.02",
)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def http(method: str, path: str, payload=None, raw=False, timeout=10):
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
            return e.code, {"error": body.decode()}


def http_form(path: str, fields: dict, timeout=10):
    """以值班页表单方式 POST（application/x-www-form-urlencoded）。"""
    data = urllib.parse.urlencode(fields).encode()
    req = urllib.request.Request(BASE + path, data=data, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def newest_task():
    return http("GET", "/api/tasks")[1][0]


def wait_until(desc, predicate, timeout=30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return True
        except Exception as exc:
            last = exc
        time.sleep(0.5)
    raise AssertionError(f"超时未满足：{desc}（最后状态={last}）")


def start_web():
    return subprocess.Popen(
        [sys.executable, "-m", "app.web"],
        cwd=ROOT, env=ENV,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def start_worker(wid):
    env = dict(ENV, WORKER_ID=wid)
    return subprocess.Popen(
        [sys.executable, "-m", "app.worker"],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )


def snapshot():
    return http("GET", "/api/snapshot")[1]


def main():
    # 干净数据目录，保证可重复运行
    if os.path.exists(DATA):
        for dirpath, names, files in os.walk(DATA, topdown=False):
            for f in files:
                os.remove(os.path.join(dirpath, f))
            for d in names:
                os.rmdir(os.path.join(dirpath, d))
    os.makedirs(DATA, exist_ok=True)

    print("== 1. 启动 web + 两个独立归档进程 ==")
    web = start_web()
    try:
        wait_until("web 就绪", lambda: http("GET", "/api/snapshot")[0] == 200)
        w1 = start_worker("archiver-1")
        w2 = start_worker("archiver-2")
        try:
            wait_until("两 worker 上线",
                       lambda: {w["worker_id"] for w in snapshot()["workers"]
                                if w["alive"]} == {"archiver-1", "archiver-2"})
            check("样例日志已生成",
                  sorted(os.listdir(os.path.join(DATA, "samples"))) ==
                  ["app.log.1", "app.log.2", "app.log.3"])

            print("== 2. 正常压缩：小日志快速发布，验证累计计数与下载 ==")
            code, t1 = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            check("创建任务返回 200", code == 200)
            tid1 = t1["id"]
            wait_until("任务1 DONE",
                       lambda: http("GET", "/api/tasks")[1][0]["status"] == "DONE",
                       timeout=30)
            snap = snapshot()
            check("累计归档数=1", snap["archived_total"] == 1, str(snap))
            check("DONE 数=1", snap["done"] == 1)
            check("在途数=0", snap["inflight"] == 0)

            status, body, headers = http("GET", f"/download/{tid1}", raw=True)
            check("下载返回 gzip", status == 200 and
                  headers.get("Content-Type") == "application/gzip",
                  f"status={status} headers={headers}")
            check("下载文件名带 .gz",
                  'filename="app.log.1.gz"' in headers.get("Content-Disposition", ""))
            decompressed = gzip.decompress(body)
            src = open(os.path.join(DATA, "samples", "app.log.1"), "rb").read()
            check("gzip 内容与源日志一致", decompressed == src)

            print("== 3. 同一任务重复 finish 不得重复计数（幂等） ==")
            task = next(t for t in http("GET", "/api/tasks")[1] if t["id"] == tid1)
            code, _ = http("POST", f"/api/tasks/{tid1}/finish",
                           {"worker_id": "archiver-1", "artifact": task["artifact"]})
            check("重复发布被幂等接受", code == 200)
            check("累计归档数仍为 1", snapshot()["archived_total"] == 1)

            print("== 4. 强停 archiver-1 的在途任务：大日志压缩中 SIGKILL ==")
            code, t2 = http("POST", "/api/tasks",
                            {"source_file": "app.log.3", "worker_id": "archiver-1"})
            tid2 = t2["id"]
            wait_until("任务2 进入 COMPRESSING",
                       lambda: any(t["id"] == tid2 and t["status"] == "COMPRESSING"
                                   for t in http("GET", "/api/tasks")[1]))
            snap = snapshot()
            check("在途数=1（压缩中）", snap["inflight"] == 1, str(snap))
            check("累计归档数保持 1", snap["archived_total"] == 1)
            tmp = os.path.join(DATA, "tmp", f"{tid2}.gz.tmp")
            wait_until("tmp 半成品已出现", lambda: os.path.exists(tmp))

            w1.send_signal(signal.SIGKILL)  # 模拟 docker compose kill
            w1.wait()
            print("    archiver-1 已 SIGKILL")

            # 下次抓取触发回收（心跳超时 4s）
            wait_until("任务2 标记 INTERRUPTED",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid2)["status"] == "INTERRUPTED",
                       timeout=20)
            snap = snapshot()
            check("中断任务从在途数剔除（inflight=0）", snap["inflight"] == 0, str(snap))
            check("中断计数=1", snap["interrupted"] == 1)
            check("archiver-1 心跳判定停止",
                  not next(w for w in snap["workers"]
                           if w["worker_id"] == "archiver-1")["alive"])
            check("半成品 tmp 已被清理", not os.path.exists(tmp))
            check("中断任务不可下载",
                  http("GET", f"/download/{tid2}")[0] == 404)

            print("== 5. 另一进程照常压缩，互不影响 ==")
            code, t3 = http("POST", "/api/tasks",
                            {"source_file": "app.log.2", "worker_id": "archiver-2"})
            tid3 = t3["id"]
            wait_until("任务3 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid3)["status"] == "DONE",
                       timeout=40)
            snap = snapshot()
            check("archiver-2 仍存活",
                  next(w for w in snap["workers"]
                       if w["worker_id"] == "archiver-2")["alive"])
            check("累计归档数=2", snap["archived_total"] == 2, str(snap))
            check("在途数=0", snap["inflight"] == 0)
            status, body, _ = http("GET", f"/download/{tid3}", raw=True)
            check("任务3 成品可下载且 gzip 合法",
                  status == 200 and gzip.decompress(body) ==
                  open(os.path.join(DATA, "samples", "app.log.2"), "rb").read())

            print("== 6. 重启 archiver-1：累计数保留，可继续领新任务 ==")
            w1 = start_worker("archiver-1")
            wait_until("archiver-1 重新上线",
                       lambda: next(w for w in snapshot()["workers"]
                                    if w["worker_id"] == "archiver-1")["alive"])
            check("重启后累计归档数仍=2", snapshot()["archived_total"] == 2)
            code, t4 = http("POST", "/api/tasks",
                            {"source_file": "app.log.1", "worker_id": "archiver-1"})
            tid4 = t4["id"]
            wait_until("任务4 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == tid4)["status"] == "DONE",
                       timeout=30)
            check("重启后新任务累计=3", snapshot()["archived_total"] == 3)

            print("== 7. 重启 web 进程：SQLite 持久化，计数与任务全保留 ==")
            web.terminate()
            web.wait()
            web = start_web()
            wait_until("web 恢复", lambda: http("GET", "/api/snapshot")[0] == 200)
            snap = snapshot()
            check("web 重启后累计归档数仍=3", snap["archived_total"] == 3, str(snap))
            check("web 重启后 DONE=3 / 中断=1",
                  snap["done"] == 3 and snap["interrupted"] == 1)
            check("历史成品仍可下载",
                  http("GET", f"/download/{tid1}", raw=True)[0] == 200)

            print("== 8. /metrics：Prometheus 文本与快照同源 ==")
            status, body, _ = http("GET", "/metrics", raw=True)
            text = body.decode()
            check("metrics 返回 200 且含计数器",
                  status == 200 and "archiver_archived_total 3" in text, text[:200])
            check("metrics 含在途仪表", "archiver_inflight_tasks 0" in text)
            check("metrics 含中断仪表", "archiver_interrupted_tasks 1" in text)
            check("metrics 含 worker 存活位",
                  'archiver_worker_up{worker_id="archiver-1"} 1' in text and
                  'archiver_worker_up{worker_id="archiver-2"} 1' in text)
            check("metrics 含快照时间戳",
                  "archiver_snapshot_timestamp_seconds" in text)
            # 同源性：连续两次快照调用的 timestamp 字段存在且 metrics 用同一函数
            s1 = snapshot()
            s2 = snapshot()
            check("快照字段齐全且自洽",
                  s1["archived_total"] == s2["archived_total"] == 3 and
                  s1["inflight"] == s2["inflight"] == 0)

            print("== 9. 值班页面可渲染（含状态/下载链接/操作命令） ==")
            status, body, _ = http("GET", "/", raw=True)
            page = body.decode()
            check("页面 200", status == 200)
            check("页面显示累计归档数", "累计归档数" in page and ">3<" in page)
            check("页面标注中断任务", "INTERRUPTED" in page and "强停时未发布" in page)
            check("页面含下载链接", f"/download/{tid1}" in page)
            check("页面含强停/重启命令", "docker compose kill archiver-1" in page)

            print("== 10. 长轮询等待唤醒：空闲挂起、值班页派单、亲和与交错 ==")
            wait_until(
                "两个 worker 都挂在长轮询上",
                lambda: http("GET", "/api/claim-stats")[1].get("claim_waiters") == 2,
                timeout=15,
            )
            cstats = http("GET", "/api/claim-stats")[1]
            check("claim-stats 显示 2 个等候者",
                  cstats.get("claim_waiters") == 2 and
                  set(cstats.get("claim_waiter_ids", [])) == {"archiver-1", "archiver-2"},
                  str(cstats))
            snap = snapshot()
            check("snapshot 携带 waiting 标志且两 worker 均空闲等候",
                  all(w["waiting"] for w in snap["workers"]) and snap["claim_waiters"] == 2,
                  str(snap["workers"]))

            # 立即领单用法：无单时必须立刻 404，不得被长轮询上限拖住
            t0 = time.time()
            code, body = http("POST", "/api/tasks/claim", {"worker_id": "archiver-1"})
            immediate_elapsed = time.time() - t0
            check("不带 wait 的立即领单无单即 404", code == 404 and body.get("error") == "no task",
                  f"code={code} body={body}")
            check("立即领单不阻塞（<2s）", immediate_elapsed < 2.0,
                  f"elapsed={immediate_elapsed:.2f}s")

            # 值班页表单派“任意单”（不选进程）：POST /tasks 表单，302 回首页
            code, _ = http_form("/tasks", {"source_file": "app.log.1", "worker_id": ""})
            check("值班页任意单表单提交成功（跟随重定向后 200）", code == 200, f"code={code}")
            t_any = newest_task()["id"]
            wait_until("页面任意单 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == t_any)["status"] == "DONE",
                       timeout=20)
            t_any_row = next(t for t in http("GET", "/api/tasks")[1] if t["id"] == t_any)
            check("页面任意单被恰好一个进程领走",
                  t_any_row["worker_id"] in ("archiver-1", "archiver-2"), str(t_any_row))

            # 值班页表单派“指定单”给 archiver-2
            code, _ = http_form("/tasks",
                                {"source_file": "app.log.1", "worker_id": "archiver-2"})
            check("值班页指定单表单提交成功", code == 200, f"code={code}")
            t_spec = newest_task()["id"]
            wait_until("页面指定单 DONE",
                       lambda: next(t for t in http("GET", "/api/tasks")[1]
                                    if t["id"] == t_spec)["status"] == "DONE",
                       timeout=20)
            t_spec_row = next(t for t in http("GET", "/api/tasks")[1] if t["id"] == t_spec)
            check("指定单只由 archiver-2 领取",
                  t_spec_row["worker_id"] == "archiver-2", str(t_spec_row))

            # 交错批量：快速连续派 6 单（指定/任意混合），验证顺序、亲和与不重领
            burst = [
                ("app.log.1", None),
                ("app.log.1", "archiver-1"),
                ("app.log.1", None),
                ("app.log.1", "archiver-2"),
                ("app.log.1", "archiver-1"),
                ("app.log.1", None),
            ]
            burst_ids = []
            for src, wid in burst:
                payload = {"source_file": src}
                if wid:
                    payload["worker_id"] = wid
                code, created = http("POST", "/api/tasks", payload)
                check(f"交错派单创建 {src}->{wid or '任意'}", code == 200)
                burst_ids.append(created["id"])

            def burst_all_done():
                rows = {t["id"]: t for t in http("GET", "/api/tasks")[1]}
                return all(rows[i]["status"] == "DONE" for i in burst_ids)

            wait_until("6 个交错任务全部 DONE", burst_all_done, timeout=60)
            rows = {t["id"]: t for t in http("GET", "/api/tasks")[1]}
            affinity_ok = all(
                rows[i]["worker_id"] == wid
                for i, (_, wid) in zip(burst_ids, burst) if wid
            )
            arbitrary_claimed = all(
                rows[i]["worker_id"] in ("archiver-1", "archiver-2")
                for i, (_, wid) in zip(burst_ids, burst) if wid is None
            )
            check("交错指定单全部只被指定进程领取", affinity_ok,
                  str({i: rows[i]["worker_id"] for i in burst_ids}))
            check("交错任意单各被一个进程领取", arbitrary_claimed)
            snap = snapshot()
            # 第 2/5/6 组累计 3；本组页面 2 单 + 批量 6 单 = 8 单全部发布
            check("长轮询组后累计归档数=11", snap["archived_total"] == 11, str(snap))
            check("在途数回到 0", snap["inflight"] == 0)

            wait_until(
                "全部完成后两 worker 重新挂起",
                lambda: http("GET", "/api/claim-stats")[1].get("claim_waiters") == 2,
                timeout=15,
            )
            status, body, _ = http("GET", "/metrics", raw=True)
            mtext = body.decode()
            check("metrics 含长轮询等候仪表",
                  "archiver_claim_waiting_workers 2" in mtext, mtext[:300])
            check("metrics 含领单请求计数",
                  'archiver_claim_requests_total{mode="long"}' in mtext)

        finally:
            for p in (w1, w2):
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
            for p in (w1, w2):
                try:
                    p.wait(timeout=10)
                except Exception:
                    p.kill()
    finally:
        if web.poll() is None:
            web.terminate()
        try:
            web.wait(timeout=10)
        except Exception:
            web.kill()

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
