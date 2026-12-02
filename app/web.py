"""Flask web 服务：任务调度、成品下载、Prometheus 指标与值班页面。"""
from __future__ import annotations

import os
import time

from flask import Flask, Response, abort, jsonify, redirect, render_template, request, url_for

from . import config, db
from .samples import ensure_sample_logs, sample_path

app = Flask(__name__)
app.jinja_env.globals["time_str"] = lambda ts: time.strftime(
    "%Y-%m-%d %H:%M:%S", time.localtime(ts)
)


@app.before_request
def _reap_before_read() -> None:
    """任何抓取先回收僵尸任务：强停后下一次抓取即在途数即剔除。"""
    if request.method == "GET" or request.endpoint in (
        "create_task_view", "api_create_task",
    ):
        reaped = db.reaped_task_paths()
        if reaped:
            for tid in reaped:
                tmp = os.path.join(config.TMP_DIR, f"{tid}.gz.tmp")
                try:
                    os.remove(tmp)
                except FileNotFoundError:
                    pass


# ---------------------------------------------------------------- 页面

@app.route("/")
def index():
    snap = db.snapshot()
    tasks = db.list_tasks()
    return render_template(
        "index.html",
        snap=snap,
        tasks=tasks,
        samples=list(config.SAMPLE_LOGS),
        workers=config.WORKER_IDS,
    )


@app.route("/tasks", methods=["POST"])
def create_task_view():
    source = request.form.get("source_file", "")
    worker = request.form.get("worker_id") or None
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.create_task(source, worker)
    return redirect(url_for("index"))


@app.route("/download/<task_id>")
def download(task_id: str):
    task = db.get_task(task_id)
    if task is None or task["status"] != config.DONE or not task["artifact"]:
        abort(404, "artifact not published")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(task["artifact"]))
    if not os.path.isfile(path):
        abort(404, "artifact missing on disk")
    with open(path, "rb") as f:
        data = f.read()
    dl_name = os.path.basename(task["source_file"]) + ".gz"
    return Response(
        data,
        mimetype="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="{dl_name}"'},
    )


# ---------------------------------------------------------------- JSON API（worker 与脚本使用）

@app.post("/api/workers/<worker_id>/register")
def api_register(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.register_worker(worker_id)
    return jsonify({"ok": True})


@app.post("/api/workers/<worker_id>/heartbeat")
def api_heartbeat(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.heartbeat(worker_id)
    return jsonify({"ok": True})


@app.post("/api/tasks")
def api_create_task():
    payload = request.get_json(force=True)
    source = payload.get("source_file", "")
    worker = payload.get("worker_id")
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    return jsonify(db.create_task(source, worker))


@app.post("/api/tasks/claim")
def api_claim():
    # silent=True：兼容空体/非 JSON 调用；测试垫片也已支持该参数
    payload = request.get_json(force=True, silent=True) or {}
    worker_id = payload.get("worker_id", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.heartbeat(worker_id)  # 领单即心跳，保持原有语义
    long_wait = bool(payload.get("wait", False))
    db.record_claim_request(long_wait)
    if long_wait:
        # 空闲 worker 的长轮询：服务端在单次上限内挂起，派单即唤醒；
        # 到上限仍无任务则返回与立即模式相同的 404，worker 重新挂起。
        task = db.wait_for_claim(worker_id, config.CLAIM_WAIT_TIMEOUT)
    else:
        # 立即领单用法保持不变：只查一次队列，无单立刻 404（供脚本/手工调用）
        task = db.claim_task(worker_id)
    if task is None:
        db.record_claim_outcome(False)
        return jsonify({"error": "no task"}), 404
    db.record_claim_outcome(True)
    return jsonify(task)


@app.get("/api/claim-stats")
def claim_stats():
    """领单唤醒机制的进程内观测：请求/队列查询计数与当前等候者。"""
    return jsonify(db.claim_stats())


@app.post("/api/tasks/<task_id>/finish")
def api_finish(task_id: str):
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    artifact = payload.get("artifact", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    # 只接受约定命名且确实存在的成品，防止伪造路径
    expected = f"{task_id}_"
    if not os.path.basename(artifact).startswith(expected):
        abort(400, "bad artifact name")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(artifact))
    if not os.path.isfile(path):
        abort(400, "artifact missing on disk")
    ok = db.publish_task(task_id, worker_id, os.path.basename(artifact))
    if not ok:
        abort(409, "task not in compressible state")
    return jsonify({"ok": True})


@app.get("/api/tasks")
def list_tasks():
    return jsonify(db.list_tasks())


@app.get("/api/snapshot")
def snapshot():
    return jsonify(db.snapshot())


@app.get("/health")
def health():
    return jsonify({"ok": True})


# ---------------------------------------------------------------- Prometheus

@app.get("/metrics")
def metrics():
    snap = db.snapshot()  # 与页面同一函数、同一时点语义
    lines = [
        "# HELP archiver_archived_total Total tasks published for download (persisted).",
        "# TYPE archiver_archived_total counter",
        f"archiver_archived_total {snap['archived_total']}",
        "# HELP archiver_inflight_tasks Tasks currently being compressed.",
        "# TYPE archiver_inflight_tasks gauge",
        f"archiver_inflight_tasks {snap['inflight']}",
        "# HELP archiver_pending_tasks Tasks waiting to be claimed.",
        "# TYPE archiver_pending_tasks gauge",
        f"archiver_pending_tasks {snap['pending']}",
        "# HELP archiver_interrupted_tasks Tasks interrupted by a killed worker.",
        "# TYPE archiver_interrupted_tasks gauge",
        f"archiver_interrupted_tasks {snap['interrupted']}",
        "# HELP archiver_done_tasks Tasks in DONE state.",
        "# TYPE archiver_done_tasks gauge",
        f"archiver_done_tasks {snap['done']}",
        "# HELP archiver_worker_up 1 if worker heartbeat is fresh, 0 if killed/stale.",
        "# TYPE archiver_worker_up gauge",
    ]
    for w in snap["workers"]:
        lines.append(
            f'archiver_worker_up{{worker_id="{w["worker_id"]}"}} '
            f"{1 if w['alive'] else 0}"
        )
    cstats = db.claim_stats()
    lines.append(
        "# HELP archiver_claim_waiting_workers "
        "Idle workers currently parked in a long-poll claim."
    )
    lines.append("# TYPE archiver_claim_waiting_workers gauge")
    lines.append(f"archiver_claim_waiting_workers {cstats['claim_waiters']}")
    lines.append(
        "# HELP archiver_claim_requests_total "
        "Claim HTTP requests handled by this web process (in-memory)."
    )
    lines.append("# TYPE archiver_claim_requests_total counter")
    lines.append(
        'archiver_claim_requests_total{mode="long"} '
        f"{cstats['claim_long_requests']}"
    )
    lines.append(
        'archiver_claim_requests_total{mode="immediate"} '
        f"{cstats['claim_immediate_requests']}"
    )
    lines.append(
        "# HELP archiver_claim_granted_total Claims that returned a task."
    )
    lines.append("# TYPE archiver_claim_granted_total counter")
    lines.append(f"archiver_claim_granted_total {cstats['claim_granted']}")
    lines.append(
        "# HELP archiver_claim_empty_total Claims answered 404 with no task."
    )
    lines.append("# TYPE archiver_claim_empty_total counter")
    lines.append(f"archiver_claim_empty_total {cstats['claim_empty']}")
    lines.append(
        "# HELP archiver_claim_db_checks_total "
        "Queue SELECT attempts inside claim_task (in-memory)."
    )
    lines.append("# TYPE archiver_claim_db_checks_total counter")
    lines.append(f"archiver_claim_db_checks_total {cstats['claim_db_checks']}")
    lines.append(
        "# HELP archiver_heartbeat_requests_total Heartbeat POSTs handled."
    )
    lines.append("# TYPE archiver_heartbeat_requests_total counter")
    lines.append(f"archiver_heartbeat_requests_total {cstats['heartbeat_requests']}")
    lines.append(
        "# HELP archiver_snapshot_timestamp_seconds Unix timestamp of this snapshot."
    )
    lines.append("# TYPE archiver_snapshot_timestamp_seconds gauge")
    lines.append(f"archiver_snapshot_timestamp_seconds {snap['timestamp']:.3f}")
    return Response("\n".join(lines) + "\n", mimetype="text/plain; version=0.0.4")


def create_app() -> Flask:
    ensure_sample_logs()
    db.get_conn()
    return app


if __name__ == "__main__":
    # threaded=True 是长轮询的必要条件：挂起的 /api/tasks/claim 占用一个
    # 工作线程等待唤醒时，心跳、值班页、/metrics 与派单请求仍可并发处理。
    create_app().run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        threaded=True,
    )
