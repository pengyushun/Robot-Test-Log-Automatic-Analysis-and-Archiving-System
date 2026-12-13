from __future__ import annotations

import json
import mimetypes
import os
import re
import threading
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse


ROOT = Path(__file__).parent
ARCHIVE = ROOT / "archive"
MESSAGE_STORE = ROOT / "feishu_messages.json"
ARCHIVE.mkdir(exist_ok=True)
LOCK = threading.Lock()
TASKS: dict[str, dict] = {}
try:
    FEISHU_MESSAGES: list[dict] = json.loads(MESSAGE_STORE.read_text(encoding="utf-8")) if MESSAGE_STORE.exists() else []
except (OSError, json.JSONDecodeError):
    FEISHU_MESSAGES = []
APP_SETTINGS = {"monitoring_enabled": False, "account_id": "tester-lin", "device_mode": "standard", "selected_device": "POOLBOT-014", "schedule_time": "", "custom_area": "floor_walls", "custom_duration": 120}
APP_ACCOUNTS = {
    "tester-lin": "测试员小林",
    "tester-chen": "测试员小陈",
    "tester-wang": "测试员小王",
}
BUG_LIBRARY = [
    {"id": "BUG-NAV-001", "scenario": "navigation_warning", "title": "IMU 航向漂移导致导航停滞", "owner": "机器人导航组", "status": "处理中"},
    {"id": "BUG-CLOUD-003", "scenario": "connectivity_warning", "title": "弱信号环境下遥测补传超时", "owner": "云端通信组", "status": "已修复待验证"},
]
SLA_HOURS = {"灾难": 1, "紧急": 4, "重要": 24, "一般": 72}


def now() -> datetime:
    return datetime.now(timezone.utc)


def iso(value: datetime) -> str:
    return value.isoformat(timespec="seconds")


def make_log(task: dict) -> str:
    scenario = task["scenario"]
    mode = task.get("mode", "standard")
    records: list[tuple[int, str, str, str]] = []

    def add(seconds: int, level: str, subsystem: str, message: str):
        records.append((seconds, level, subsystem, message))

    add(0, "INFO", "runner", "run accepted; source=app_simulator")
    add(1, "INFO", "controller", "boot sequence started; fw=" + task["firmware"])
    add(2, "INFO", "battery", "soc=86%; pack_voltage=25.1V; temperature=24.8C")
    add(3, "INFO", "sensor.depth", "water_contact=1; depth=0.42m")
    add(4, "INFO", "sensor.imu", "calibration_status=passed; gyro_bias=0.18deg/s")
    add(5, "INFO", "sensor.motor", "left=ready; right=ready; brush=ready")
    add(6, "INFO", "storage", "free_space=1842MB; log_buffer=ready")
    add(7, "INFO", "wifi", "ssid=pool-lab; rssi=-54dBm; ip=192.168.10.24")
    add(8, "INFO", "cloud", "session established; heartbeat_interval=10s")
    add(10, "INFO", "controller", "self_check=passed; fault_code=0")
    add(12, "INFO", "runner", f"test started; mode={mode}; scenario={scenario}")
    add(15, "INFO", "navigation", "map loaded; pool_boundary=valid; planned_route=wall_follow")
    add(18, "INFO", "sensor.depth", "submerged=1; depth=0.58m; leak_detected=0")
    add(22, "INFO", "motor", "left_rpm=820; right_rpm=818; current=1.42A")
    add(25, "INFO", "navigation", "route segment=01; progress=3%; heading=91.2deg")

    progress = [6, 10, 14, 18, 22, 26, 30, 34, 38, 42, 46, 50]
    headings = [91.4, 92.1, 91.7, 90.8, 91.9, 92.4, 91.3, 90.9, 91.6, 92.0, 91.1, 91.8]
    currents = [1.48, 1.52, 1.46, 1.57, 1.51, 1.49, 1.55, 1.47, 1.53, 1.50, 1.46, 1.52]
    for index, second in enumerate(range(35, 245, 18)):
        progress_pct = progress[index]
        heading = headings[index]
        current = currents[index]
        add(second, "INFO", "navigation", f"route segment={index + 1:02d}; progress={progress_pct}%; heading={heading:.1f}deg; cross_track=0.12m")
        add(second + 2, "INFO", "sensor.imu", f"yaw_error=0.6deg; pitch=1.2deg; roll=-0.8deg; sample_hz=50")
        add(second + 4, "INFO", "motor", f"left_rpm=821; right_rpm=817; current={current:.2f}A; overload=0")
        add(second + 6, "INFO", "sensor.depth", f"depth=0.61m; water_contact=1; leak_detected=0")
        add(second + 8, "INFO", "battery", f"soc={85 - index}%; pack_voltage={25.0 - index * 0.08:.2f}V; temperature={25.0 + index * 0.2:.1f}C")
        add(second + 10, "INFO", "cloud", f"heartbeat=ok; rtt={42 + (index % 4) * 7}ms; queue_depth=0")
        if index % 3 == 0:
            add(second + 12, "INFO", "cleaning", f"brush_load=normal; debris_estimate={12 + index}%; suction=active")

    if scenario == "navigation_warning":
        add(107, "WARN", "navigation", "repeated heading correction; count=5; window=30s")
        add(110, "WARN", "sensor.imu", "yaw_error=8.4deg; threshold=3.0deg; calibration_status=passed")
        add(116, "WARN", "navigation", "cross_track=1.42m; threshold=0.80m; route segment=05")
        add(121, "ERROR", "navigation", "route progress stalled; no_progress=38s; segment=05")
        add(124, "WARN", "motor", "left_rpm=704; right_rpm=842; differential=138rpm")
        add(129, "ERROR", "runner", "guard triggered: navigation_progress_timeout")
    elif scenario == "connectivity_warning":
        add(47, "WARN", "wifi", "rssi=-78dBm; threshold=-72dBm; packet_loss=8%")
        add(58, "WARN", "cloud", "heartbeat delayed; delay=12s; consecutive_miss=1")
        add(72, "WARN", "wifi", "reconnect attempt=2; backoff=4s")
        add(84, "WARN", "cloud", "heartbeat delayed; delay=18s; consecutive_miss=2")
        add(91, "ERROR", "cloud", "telemetry upload timeout; batch_id=sim-004; retryable=1")
        add(96, "WARN", "cloud", "offline queue depth=24; oldest_event_age=31s")
        add(108, "ERROR", "runner", "guard triggered: telemetry_delivery_degraded")

    add(250, "INFO", "navigation", "route stopped; safe_stop=1")
    add(253, "INFO", "motor", "drive=stopped; brush=stopped; current=0.08A")
    add(256, "INFO", "sensor.depth", "water_contact=1; shutdown_requested=1")
    add(260, "INFO", "runner", "simulated run finished; trace_time=04:20; wall_time=12s")
    add(261, "INFO", "log", f"records={len(records)}; dropped=0; checksum=simulated")

    header = [
        "POOLBOT DEVICE TEST TRACE | schema=1.0 | source=simulator",
        f"task_id={task['id']} | device_id={task['device_id']} | firmware={task['firmware']}",
        f"account_id={task['account_id']} | tester={task['tester']} | mode={mode} | scenario={scenario}",
        f"phone_model={task.get('phone_model', 'iPhone 15')} | app_version={task.get('app_version', 'App-5.2.0')} | machine_note={task.get('machine_note', '未填写')}",
        f"started_at={task['started_at']} | simulated_duration=260s | wall_duration=12s",
        "columns: elapsed | level | subsystem | message",
        "-" * 92,
    ]
    body = [f"00:{seconds // 60:02d}:{seconds % 60:02d} {level:<5} {subsystem:<16} {message}"
            for seconds, level, subsystem, message in sorted(records)]
    return "\n".join(header + body + ["END OF TRACE"]) + "\n"


def analyze(task: dict, log: str) -> dict:
    lines = log.splitlines()
    warning_lines = [(number, line) for number, line in enumerate(lines, 1) if " WARN " in line]
    error_lines = [(number, line) for number, line in enumerate(lines, 1) if " ERROR " in line]

    def evidence_for(terms: tuple[str, ...]) -> str:
        matches = [(number, line.strip()) for number, line in enumerate(lines, 1)
                   if any(term in line for term in terms)]
        return "；".join(f"L{number} {line.split(maxsplit=3)[-1]}" for number, line in matches[:4])

    if "navigation_warning" == task["scenario"]:
        level, severity = "灾难", "P0"
        matched_bug = next((bug for bug in BUG_LIBRARY if bug["scenario"] == task["scenario"]), None)
        return {
            "title": "导航进度停滞 / IMU 航向偏差",
            "priority": "P1",
            "severity": severity, "alert_level": level,
            "bug_match": matched_bug,
            "confidence": "高（模拟规则命中）",
            "evidence": evidence_for(("yaw_error=8.4", "cross_track=1.42", "route progress stalled", "navigation_progress_timeout")),
            "next": "优先复核 IMU 原始数据与安装方向、导航轨迹和左右轮转速差；对照同水域基线复测。模拟日志不能替代现场确认。",
            "warning_count": len(warning_lines), "error_count": len(error_lines), "record_count": len(lines),
        }
    if task["scenario"] == "connectivity_warning":
        matched_bug = next((bug for bug in BUG_LIBRARY if bug["scenario"] == task["scenario"]), None)
        return {
            "title": "遥测链路退化 / 上传超时",
            "priority": "P2",
            "severity": "P1", "alert_level": "紧急", "bug_match": matched_bug,
            "confidence": "高（模拟规则命中）",
            "evidence": evidence_for(("rssi=-78", "heartbeat delayed", "telemetry upload timeout", "offline queue depth", "telemetry_delivery_degraded")),
            "next": "检查水下 RSSI、重连过程和网关链路；核对云端是否收到补传批次，并统计恢复时间与丢包率。模拟日志不能替代现场确认。",
            "warning_count": len(warning_lines), "error_count": len(error_lines), "record_count": len(lines),
        }
    if warning_lines or error_lines:
        return {
            "title": "检测到待复核告警",
            "priority": "P3", "severity": "重要", "alert_level": "重要", "bug_match": None,
            "confidence": "中（需要人工确认）",
            "evidence": f"WARN {len(warning_lines)} 条；ERROR {len(error_lines)} 条。请核对对应日志行及设备现场状态。",
            "next": "先确认告警是否可复现，再决定是否新建 Bug；不要仅凭单条模拟告警派单。",
            "warning_count": len(warning_lines), "error_count": len(error_lines), "record_count": len(lines),
        }
    return {
        "title": "本次规则未发现明显异常",
        "priority": "P4",
        "severity": "P3", "alert_level": "一般", "bug_match": None,
        "confidence": "中（仅覆盖已配置规则）",
        "evidence": f"解析 {len(lines)} 行；WARN {len(warning_lines)} 条；ERROR {len(error_lines)} 条；导航、IMU、电机、电量及心跳均有采样。",
        "next": "这不代表机器无故障。结合现场视频、清洁效果和原始设备日志复核；需要时扩展规则并与已知正常基线比较。",
        "warning_count": len(warning_lines), "error_count": len(error_lines), "record_count": len(lines),
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def send_json(self, value, status=200):
        body = json.dumps(value, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        size = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(size) or b"{}")

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/settings":
            with LOCK:
                return self.send_json(APP_SETTINGS)
        if path == "/api/tasks":
            with LOCK:
                return self.send_json(sorted(TASKS.values(), key=lambda t: t["started_at"], reverse=True))
        if path == "/api/feishu/messages":
            with LOCK:
                return self.send_json(FEISHU_MESSAGES)
        if path == "/":
            html = (ROOT / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            return self.wfile.write(html)
        if path.startswith("/archive/"):
            name = Path(path).name
            if not re.fullmatch(r"[a-f0-9-]+\.log", name):
                return self.send_json({"error": "invalid filename"}, 400)
            file = ARCHIVE / name
            if not file.exists():
                return self.send_json({"error": "not found"}, 404)
            content = file.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            return self.wfile.write(content)
        self.send_json({"error": "not found"}, 404)

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/settings":
            data = self.read_json()
            account_id = str(data.get("account_id", APP_SETTINGS["account_id"]))
            device_mode = str(data.get("device_mode", APP_SETTINGS["device_mode"]))
            selected_device = str(data.get("selected_device", APP_SETTINGS["selected_device"]))
            if account_id not in APP_ACCOUNTS:
                return self.send_json({"error": "请选择有效的模拟 App 账号"}, 400)
            if device_mode not in {"quick", "standard", "pro", "eco", "custom"} or not re.fullmatch(r"[A-Za-z0-9_-]{2,32}", selected_device):
                return self.send_json({"error": "机器或模式设置无效"}, 400)
            with LOCK:
                APP_SETTINGS["account_id"] = account_id
                APP_SETTINGS["monitoring_enabled"] = bool(data.get("monitoring_enabled", False))
                APP_SETTINGS["device_mode"] = device_mode
                APP_SETTINGS["selected_device"] = selected_device
                APP_SETTINGS["schedule_time"] = str(data.get("schedule_time", APP_SETTINGS["schedule_time"]))
                APP_SETTINGS["custom_area"] = str(data.get("custom_area", APP_SETTINGS["custom_area"]))
                APP_SETTINGS["custom_duration"] = max(30, min(360, int(data.get("custom_duration", APP_SETTINGS["custom_duration"]))))
                return self.send_json(APP_SETTINGS)
        if path == "/api/simulate-submerge":
            data = self.read_json()
            with LOCK:
                device = APP_SETTINGS["selected_device"]
            device = str(device).strip()
            with LOCK:
                account_id = APP_SETTINGS["account_id"]
                monitoring_enabled = APP_SETTINGS["monitoring_enabled"]
            if not monitoring_enabled:
                return self.send_json({"error": "请先在 App「设置 > 开发者设置」开启中台跑机监控"}, 409)
            if not re.fullmatch(r"[A-Za-z0-9_-]{2,32}", device):
                return self.send_json({"error": "设备编号需为 2-32 位字母、数字、下划线或短横线"}, 400)
            if account_id not in APP_ACCOUNTS:
                return self.send_json({"error": "请选择有效的模拟 App 账号"}, 400)
            scenario = data.get("scenario", "normal")
            if scenario not in {"normal", "navigation_warning", "connectivity_warning"}:
                return self.send_json({"error": "无效的模拟场景"}, 400)
            task_id = str(uuid.uuid4())
            started = now()
            task = {"id": task_id, "device_id": device, "firmware": str(data.get("firmware", "sim-1.0.0")), "phone_model": str(data.get("phone_model", "iPhone 15")), "app_version": str(data.get("app_version", "App-5.2.0")), "machine_note": str(data.get("machine_note", "未填写")), "account_id": account_id, "tester": APP_ACCOUNTS[account_id], "mode": APP_SETTINGS["device_mode"], "scenario": scenario, "status": "running", "started_at": iso(started), "reminder_at": iso(started + timedelta(seconds=30)), "reminder_sent": False, "log_url": None, "analysis": None, "events": ["检测到下水事件", f"已关联 App 账号：{APP_ACCOUNTS[account_id]}", f"跑机模式：{APP_SETTINGS['device_mode']}", "已通知测试人员"], "log": None}
            with LOCK:
                TASKS[task_id] = task
            threading.Thread(target=self.send_reminder, args=(task_id,), daemon=True).start()
            threading.Thread(target=self.finish_task, args=(task_id,), daemon=True).start()
            return self.send_json(task, 201)
        if path.endswith("/finish") and path.startswith("/api/tasks/"):
            task_id = path.split("/")[3]
            return self.finish_task(task_id, immediate=True)
        self.send_json({"error": "not found"}, 404)

    def send_reminder(self, task_id):
        threading.Event().wait(30)
        with LOCK:
            task = TASKS.get(task_id)
            if task and task["status"] == "running" and not task["reminder_sent"]:
                task["reminder_sent"] = True
                task["events"].append("测试仍在进行，已发送超时提醒")

    def finish_task(self, task_id, immediate=False):
        if not immediate:
            threading.Event().wait(12)
        with LOCK:
            task = TASKS.get(task_id)
            if not task or task["status"] != "running":
                if immediate:
                    return self.send_json({"error": "任务不存在或已结束"}, 404)
                return
            log = make_log(task)
            filename = f"{task_id}.log"
            (ARCHIVE / filename).write_text(log, encoding="utf-8")
            task["log"] = log
            task["log_url"] = f"/archive/{filename}"
            task["download_name"] = f"{task['device_id']}_{task_id[:8]}_test.log"
            task["analysis"] = analyze(task, log)
            task["retry_count"] = 0
            if task["analysis"]["confidence"].startswith("低"):
                task["retry_count"] = 1
                task["events"].append("分析置信度偏低，已自动重试一次规则匹配")
                task["analysis"] = analyze(task, log)
            task["rollback_status"] = "保留待人工复核" if task["analysis"]["confidence"].startswith("低") else "无需回滚"
            task["dispatch_status"] = "关联历史 Bug，避免重复派单" if task["analysis"].get("bug_match") else "新问题，等待首次派单"
            task["assignee"] = task["analysis"].get("bug_match", {}).get("owner", task["tester"])
            sla_hours = SLA_HOURS.get(task["analysis"].get("alert_level", "一般"), 72)
            task["due_at"] = iso(now() + timedelta(hours=sla_hours))
            task["status"] = "completed"
            task["events"].extend(["测试结束，机器日志已上传中台", "中台已下载并归档日志", "初步分析已生成（需人工复核）"])
            task["feishu_message_id"] = str(uuid.uuid4())
            task["events"].append(f"模拟飞书消息已推送给 {task['tester']}")
            FEISHU_MESSAGES.insert(0, {"id": task["feishu_message_id"], "task_id": task_id, "recipient": task["tester"], "account_id": task["account_id"], "created_at": iso(now()), "device_id": task["device_id"], "firmware": task["firmware"], "phone_model": task["phone_model"], "app_version": task["app_version"], "mode": task["mode"], "started_at": task["started_at"], "machine_note": task["machine_note"], "analysis": task["analysis"], "log_url": task["log_url"], "download_name": task["download_name"], "assignee": task["assignee"], "due_at": task["due_at"], "dispatch_status": task["dispatch_status"]})
            MESSAGE_STORE.write_text(json.dumps(FEISHU_MESSAGES, ensure_ascii=False, indent=2), encoding="utf-8")
        if immediate:
            return self.send_json(task)

    def do_DELETE(self):
        task_id = urlparse(self.path).path.split("/")[-1]
        with LOCK:
            task = TASKS.pop(task_id, None)
        if not task:
            return self.send_json({"error": "任务不存在"}, 404)
        (ARCHIVE / f"{task_id}.log").unlink(missing_ok=True)
        self.send_json({"ok": True})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"Pool Test Assistant: http://127.0.0.1:{port}")
    server.serve_forever()

