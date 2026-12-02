"""运行期配置：全部可通过环境变量覆盖，便于容器编排。"""
import os

DATA_DIR = os.environ.get("ARCHIVER_DATA", "/data")
DB_PATH = os.path.join(DATA_DIR, "state", "archiver.db")
ARTIFACT_DIR = os.path.join(DATA_DIR, "artifacts")
SAMPLE_DIR = os.path.join(DATA_DIR, "samples")
TMP_DIR = os.path.join(DATA_DIR, "tmp")

# worker 心跳超过该秒数即视为被强停，其在途任务转 INTERRUPTED
HEARTBEAT_TIMEOUT = float(os.environ.get("HEARTBEAT_TIMEOUT", "10"))

# 空闲 worker 长轮询 /api/tasks/claim 的单次等待上限（秒）。
# 等待期间 web 不做定时队列查询，worker 也不再每秒发领单请求；
# 到上限仍无符合条件的任务时返回 404，worker 立即重新挂起。
CLAIM_WAIT_TIMEOUT = float(os.environ.get("CLAIM_WAIT_TIMEOUT", "25"))

# 样例轮转日志：文件名 -> 行数（每行约 120 字节）
SAMPLE_LOGS = {
    "app.log.1": 2000,        # 约 0.2 MB，几秒内可压缩完
    "app.log.2": 20000,       # 约 2.4 MB
    "app.log.3": 60000,       # 约 7.2 MB，压缩期间强停可稳定复现中断
}

WORKER_IDS = ("archiver-1", "archiver-2")

# 状态枚举
PENDING = "PENDING"
COMPRESSING = "COMPRESSING"
DONE = "DONE"
INTERRUPTED = "INTERRUPTED"
