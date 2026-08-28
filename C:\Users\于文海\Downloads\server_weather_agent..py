
#!/usr/bin/env python3
"""
ASI + MQTT 智能家居中枢
天气模块已拆分到 weather.py
支持自然语言时间范围（今天/明天/后天/未来几天/一周等）
"""

import json
import os
import queue
import ssl
import time
import threading
import traceback
from collections import defaultdict, deque
from datetime import datetime, timedelta
from threading import Timer
from uuid import uuid4

import paho.mqtt.client as mqtt
from flask import Flask, request, jsonify, Response
from flask_cors import CORS
from openai import OpenAI

from uagents import Agent, Context, Protocol
from uagents_core.contrib.protocols.chat import (
    ChatAcknowledgement,
    ChatMessage,
    TextContent,
    chat_protocol_spec,
)

# ==================== 基础配置 ====================
ASI_KEY = os.environ.get("ASI_ONE_API_KEY", "")
MQTT_HOST = os.environ.get(
    "MQTT_HOST",
    "b7fea2bf.ala.asia-southeast1.emqxsl.com",
)
MQTT_PORT = int(os.environ.get("MQTT_PORT", "8883"))
MQTT_USER = os.environ.get("MQTT_USER", "")
MQTT_PASS = os.environ.get("MQTT_PASS", "")
MQTT_TLS_INSECURE = (
    os.environ.get("MQTT_TLS_INSECURE", "false").lower() == "true"
)

# ==================== 静态设备 ====================
DEVICES = {
    "屋里": {
        "id": "ESP_1C3BB0",
        "type": "controller",
        "aliases": ["屋里的灯", "屋里的灯一", "屋里的灯二", "屋里的水泵", "室内"],
    },
    "大门楼": {
        "id": "ESP_772EF9",
        "type": "controller",
        "aliases": ["大门楼的灯", "大门楼的灯一", "大门楼的水泵", "大门", "楼门", "门楼"],
    },
    "屋里温度": {
        "id": "door_76b144",
        "type": "sensor",
        "sensors": ["temperature"],
        "aliases": ["屋里的温度", "室内温度", "家里温度", "温度"],
    },
}

DEVICE_MAP = {}
ALLOWED_TARGETS = []
ALL_COMMANDS = {"ON1", "OFF1", "ON2", "OFF2", "PUMP_ON", "PUMP_OFF", "STATUS", "WHO_IS_ONLINE", "OPEN2"}
DYNAMIC_DEVICES = {}
DYNAMIC_LOCK = threading.Lock()

def rebuild_maps():
    global DEVICE_MAP, ALLOWED_TARGETS
    DEVICE_MAP = {}
    ALLOWED_TARGETS = []
    for name, info in DEVICES.items():
        DEVICE_MAP[name] = info["id"]
        ALLOWED_TARGETS.append(name)
        for a in info.get("aliases", []):
            DEVICE_MAP[a] = info["id"]
            ALLOWED_TARGETS.append(a)
        DEVICE_MAP[info["id"]] = info["id"]
        ALLOWED_TARGETS.append(info["id"])
    with DYNAMIC_LOCK:
        for dev_id, info in DYNAMIC_DEVICES.items():
            name = info.get("name") or dev_id
            DEVICE_MAP[name] = dev_id
            DEVICE_MAP[dev_id] = dev_id
            ALLOWED_TARGETS.extend([name, dev_id])
            for a in info.get("aliases", []):
                DEVICE_MAP[a] = dev_id
                ALLOWED_TARGETS.append(a)
    ALLOWED_TARGETS = list(dict.fromkeys(ALLOWED_TARGETS))

rebuild_maps()
DEFAULT_TARGET = "屋里"

# ==================== 状态与历史 ====================
device_state = {}
state_lock = threading.Lock()
history = defaultdict(lambda: deque(maxlen=288))
history_lock = threading.Lock()

def update_state(device_id: str, key: str, value):
    with state_lock:
        if device_id not in device_state:
            device_state[device_id] = {"last_seen": time.time()}
        device_state[device_id][key] = value
        device_state[device_id]["last_seen"] = time.time()

def get_state(device_id: str, key: str = None):
    with state_lock:
        st = device_state.get(device_id, {})
        if key is None:
            return st.copy()
        return st.get(key)

def add_history(device_id: str, data: dict):
    with history_lock:
        history[device_id].append({
            "ts": time.time(),
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            **{k: v for k, v in data.items() if isinstance(v, (int, float))}
        })

# ==================== 安全限制 ====================
LIMITS_FILE = "iot_limits.json"
DEFAULT_LIMITS = {
    "PUMP_ON": 30,
    "ON1": 120,
    "ON2": 120,
    "default": 180
}
MAX_RUNTIME = DEFAULT_LIMITS.copy()
limits_lock = threading.Lock()

def load_limits():
    global MAX_RUNTIME
    if os.path.exists(LIMITS_FILE):
        try:
            with open(LIMITS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            with limits_lock:
                MAX_RUNTIME = {**DEFAULT_LIMITS, **data}
            print(f"[安全限制] 已加载配置: {MAX_RUNTIME}")
        except Exception as e:
            print(f"[安全限制] 加载失败，使用默认值: {e}")
            MAX_RUNTIME = DEFAULT_LIMITS.copy()
    else:
        save_limits()
        print(f"[安全限制] 已创建默认配置文件 {LIMITS_FILE}")

def save_limits():
    try:
        with limits_lock:
            with open(LIMITS_FILE, "w", encoding="utf-8") as f:
                json.dump(MAX_RUNTIME, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[安全限制] 保存失败: {e}")

def get_max_runtime(cmd: str) -> int:
    with limits_lock:
        return MAX_RUNTIME.get(cmd.upper(), MAX_RUNTIME.get("default", 180))

def set_max_runtime(cmd: str, minutes: int):
    with limits_lock:
        MAX_RUNTIME[cmd.upper()] = int(minutes)
        save_limits()
    print(f"[安全限制] 已更新 {cmd.upper()} → {minutes} 分钟")

def reset_limits():
    with limits_lock:
        MAX_RUNTIME.clear()
        MAX_RUNTIME.update(DEFAULT_LIMITS)
        save_limits()
    print("[安全限制] 已重置为默认值")

def list_limits():
    with limits_lock:
        return MAX_RUNTIME.copy()

# ==================== 临时定时 ====================
active_timers = {}
timers_lock = threading.Lock()

def schedule_timed_action(target_name, on_cmd, off_cmd, minutes, description=""):
    try:
        target = resolve_target(target_name)
    except ValueError as e:
        return {"ok": False, "error": str(e)}

    max_min = get_max_runtime(on_cmd)
    if minutes > max_min:
        minutes = max_min
        description += f"（已限制最大 {max_min} 分钟）"

    result_on = mqtt_publish(build_topic(target), on_cmd)
    if not result_on.get("ok"):
        return {"ok": False, "error": f"开启失败: {result_on.get('error')}"}

    update_state(target, on_cmd, True)

    timer_id = f"timer_{int(time.time())}_{target}"
    seconds = max(0.1, float(minutes) * 60)

    def _do_off():
        print(f"[定时] 时间到 → {target_name} {off_cmd}")
        mqtt_publish(build_topic(target), off_cmd)
        update_state(target, on_cmd, False)
        with timers_lock:
            active_timers.pop(timer_id, None)

    t = Timer(seconds, _do_off)
    t.daemon = True
    t.start()

    info = {
        "id": timer_id,
        "target": target_name,
        "on_cmd": on_cmd,
        "off_cmd": off_cmd,
        "minutes": minutes,
        "description": description or f"{target_name} {on_cmd} {minutes}分钟后自动{off_cmd}",
        "start_time": datetime.now().strftime("%H:%M:%S"),
        "end_time": (datetime.now() + timedelta(seconds=seconds)).strftime("%H:%M:%S")
    }
    with timers_lock:
        active_timers[timer_id] = {"timer": t, "info": info}
    print(f"[定时] 已安排: {info['description']}")
    return {"ok": True, "message": info["description"], "timer": info}

def cancel_timer(key=None):
    with timers_lock:
        if not active_timers:
            return {"ok": True, "message": "当前没有定时任务"}
        cancelled = []
        to_remove = []
        for tid, item in active_timers.items():
            info = item["info"]
            if key is None or tid == key or key in info["target"] or info["target"] in str(key):
                item["timer"].cancel()
                cancelled.append(info["description"])
                to_remove.append(tid)
        for tid in to_remove:
            active_timers.pop(tid, None)
        return {"ok": True, "message": f"已取消 {len(cancelled)} 个任务", "cancelled": cancelled}

def list_timers():
    with timers_lock:
        return [item["info"] for item in active_timers.values()]

# ==================== 时钟定时 / 周期任务 ====================
SCHEDULES = []
SCHEDULES_FILE = "iot_schedules.json"
schedules_lock = threading.Lock()

def load_schedules():
    global SCHEDULES
    if os.path.exists(SCHEDULES_FILE):
        try:
            with open(SCHEDULES_FILE, "r", encoding="utf-8") as f:
                SCHEDULES = json.load(f)
            print(f"[定时] 已加载 {len(SCHEDULES)} 条计划")
        except:
            SCHEDULES = []
    else:
        SCHEDULES = []

def save_schedules():
    try:
        with open(SCHEDULES_FILE, "w", encoding="utf-8") as f:
            json.dump(SCHEDULES, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[定时] 保存失败: {e}")

def add_schedule(name, hour, minute, target, cmd, duration_minutes=0, days=None):
    with schedules_lock:
        item = {
            "id": f"sch_{int(time.time()) % 100000}",
            "name": name,
            "hour": int(hour),
            "minute": int(minute),
            "target": target,
            "cmd": cmd.upper(),
            "duration_minutes": float(duration_minutes or 0),
            "days": days,
            "enabled": True,
            "last_run": None
        }
        SCHEDULES.append(item)
        save_schedules()
        return item

def remove_schedule(key):
    with schedules_lock:
        global SCHEDULES
        before = len(SCHEDULES)
        SCHEDULES = [s for s in SCHEDULES if s["id"] != key and s["name"] != key]
        save_schedules()
        return before - len(SCHEDULES)

def list_schedules():
    with schedules_lock:
        return SCHEDULES.copy()

def schedule_checker_loop():
    print("[时钟定时] 后台已启动")
    last_check_minute = -1
    while True:
        try:
            now = datetime.now()
            if now.minute == last_check_minute:
                time.sleep(20)
                continue
            last_check_minute = now.minute

            with schedules_lock:
                current = [s for s in SCHEDULES if s.get("enabled", True)]

            for s in current:
                if s["hour"] == now.hour and s["minute"] == now.minute:
                    if s.get("days") is not None and now.weekday() not in s["days"]:
                        continue
                    last = s.get("last_run")
                    if last and (now - datetime.strptime(last, "%Y-%m-%d %H:%M")).total_seconds() < 60:
                        continue

                    print(f"[时钟定时] 触发: {s['name']}")
                    target = s["target"]
                    cmd = s["cmd"]
                    duration = s.get("duration_minutes", 0)

                    if duration > 0:
                        off_cmd = cmd.replace("ON", "OFF").replace("PUMP_ON", "PUMP_OFF")
                        schedule_timed_action(target, cmd, off_cmd, duration, s["name"])
                    else:
                        try:
                            tid = resolve_target(target)
                            mqtt_publish(build_topic(tid), cmd)
                            update_state(tid, cmd, True)
                        except Exception as e:
                            print(f"[时钟定时] 执行失败: {e}")

                    s["last_run"] = now.strftime("%Y-%m-%d %H:%M")
                    save_schedules()
        except Exception as e:
            print(f"[时钟定时] 异常: {e}")
        time.sleep(20)

# ==================== 持久规则 ====================
RULES = []
RULES_FILE = "iot_rules.json"
rules_lock = threading.Lock()

def load_rules():
    global RULES
    if os.path.exists(RULES_FILE):
        try:
            with open(RULES_FILE, "r", encoding="utf-8") as f:
                RULES = json.load(f)
            print(f"[规则] 已加载 {len(RULES)} 条")
        except:
            RULES = []
    else:
        RULES = []

def save_rules():
    try:
        with open(RULES_FILE, "w", encoding="utf-8") as f:
            json.dump(RULES, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[规则] 保存失败: {e}")

def add_rule(name, sensor, condition, action_target, action_cmd):
    with rules_lock:
        rule = {
            "id": f"rule_{int(time.time()) % 100000}",
            "name": name,
            "sensor": sensor,
            "condition": condition.strip(),
            "action_target": action_target,
            "action_cmd": action_cmd.upper(),
            "enabled": True,
            "created": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        RULES.append(rule)
        save_rules()
        return rule

def remove_rule(key):
    with rules_lock:
        global RULES
        before = len(RULES)
        RULES = [r for r in RULES if r["id"] != key and r["name"] != key]
        save_rules()
        return before - len(RULES)

def list_rules_data():
    with rules_lock:
        return RULES.copy()

def evaluate_condition(condition: str, data: dict) -> bool:
    try:
        local_vars = {k: float(v) for k, v in data.items() if isinstance(v, (int, float))}
        cond = condition.replace("＞", ">").replace("＜", "<").replace("＝", "==")
        cond = cond.replace("大于", ">").replace("小于", "<").replace("等于", "==")
        cond = cond.replace("高于", ">").replace("低于", "<")
        cond = cond.replace("并且", " and ").replace("而且", " and ").replace("且", " and ")
        cond = cond.replace("或者", " or ").replace("或", " or ")
        return bool(eval(cond, {"__builtins__": {}}, local_vars))
    except Exception as e:
        print(f"[规则] 条件评估失败 [{condition}]: {e}")
        return False

def rule_checker_loop():
    print("[规则引擎] 后台已启动")
    while True:
        try:
            time.sleep(40)
            if not RULES:
                continue
            with rules_lock:
                current = [r for r in RULES if r.get("enabled", True)]
            for rule in current:
                sensor = rule["sensor"]
                if sensor not in DEVICE_MAP:
                    continue
                dev_id = DEVICE_MAP[sensor]
                mqtt_publish(build_topic(dev_id), "STATUS")
                status = wait_for_status(dev_id, timeout=6)
                if not status:
                    continue
                if evaluate_condition(rule["condition"], status):
                    print(f"[规则触发] {rule['name']}")
                    try:
                        aid = resolve_target(rule["action_target"])
                        mqtt_publish(build_topic(aid), rule["action_cmd"])
                        update_state(aid, rule["action_cmd"], True)
                    except Exception as e:
                        print(f"[规则] 执行失败: {e}")
        except Exception as e:
            print(f"[规则引擎] 异常: {e}")

# ==================== 离线检测 ====================
def offline_checker_loop():
    print("[离线检测] 后台已启动")
    while True:
        try:
            time.sleep(120)
            now = time.time()
            with state_lock:
                for dev_id, st in list(device_state.items()):
                    last = st.get("last_seen", 0)
                    if now - last > 300:
                        print(f"[离线警告] 设备 {dev_id} 已超过5分钟无状态更新")
        except Exception as e:
            print(f"[离线检测] 异常: {e}")

# ==================== MQTT ====================
mqtt_client = None
mqtt_lock = threading.Lock()
mqtt_connected = False
status_events = defaultdict(threading.Event)
status_data = {}

def register_device(info: dict):
    dev_id = info.get("id")
    if not dev_id:
        return
    with DYNAMIC_LOCK:
        DYNAMIC_DEVICES[dev_id] = info
    rebuild_maps()
    update_state(dev_id, "online", True)
    print(f"[发现] 新设备 → {info.get('name', dev_id)} ({dev_id})")

def on_connect(client, userdata, flags, reason_code, properties=None):
    global mqtt_connected
    if reason_code == 0 or str(reason_code) == "Success":
        mqtt_connected = True
        print("[MQTT] 连接成功")
        client.subscribe("door/+/status")
        client.subscribe("door/+/hello")
        client.subscribe("home/esp8266/status/#")
        client.subscribe("home/esp8266/hello/#")
        client.subscribe("home/discovery")
        client.subscribe("device/+/hello")
    else:
        mqtt_connected = False
        print(f"[MQTT] 连接失败: {reason_code}")

def on_disconnect(client, userdata, flags, reason_code, properties=None):
    global mqtt_connected
    mqtt_connected = False
    print(f"[MQTT] 断开: {reason_code}")

def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode("utf-8")
        topic = msg.topic
        try:
            data = json.loads(payload)
        except:
            data = {"raw_text": payload}
            if "ON1" in payload: data["ON1"] = True
            if "OFF1" in payload: data["ON1"] = False
            if "PUMP_ON" in payload: data["PUMP_ON"] = True
            if "PUMP_OFF" in payload: data["PUMP_ON"] = False

        if (topic.endswith("/hello") or topic == "home/discovery" or
            data.get("type") in ("sensor", "controller")):
            if "id" in data:
                register_device(data)
                return

        device_id = data.get("id") or topic.split("/")[-1] or topic.split("/")[-2]
        result = {"online": True, "raw": data}

        for k, v in data.items():
            if isinstance(v, (int, float)) and k not in ("ts", "raw_adc", "dry_cal", "wet_cal"):
                result[k] = v

        update_state(device_id, "last_seen", time.time())
        if "temperature" in result or "moisture" in result:
            add_history(device_id, result)

        status_data[device_id] = result
        status_events[device_id].set()
        print(f"[MQTT] ← {device_id} : { {k:v for k,v in result.items() if k != 'raw'} }")
    except Exception as e:
        print(f"[MQTT] 解析失败: {e}")

def create_mqtt_client():
    try:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"asi_hub_{int(time.time())%100000}")
    except:
        client = mqtt.Client(client_id=f"asi_hub_{int(time.time())%100000}")
    client.username_pw_set(MQTT_USER, MQTT_PASS)
    if MQTT_TLS_INSECURE:
        client.tls_set(cert_reqs=ssl.CERT_NONE)
        client.tls_insecure_set(True)
    else:
        client.tls_set()
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    client.keepalive = 60
    return client

def ensure_mqtt_connected(timeout=10):
    global mqtt_client, mqtt_connected
    with mqtt_lock:
        if mqtt_client is None:
            mqtt_client = create_mqtt_client()
        if mqtt_connected and mqtt_client.is_connected():
            return True
        try:
            mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            mqtt_client.loop_start()
            start = time.time()
            while not mqtt_connected and time.time() - start < timeout:
                time.sleep(0.1)
            return mqtt_connected
        except Exception as e:
            print(f"[MQTT] 连接异常: {e}")
            mqtt_connected = False
            return False

def mqtt_publish(topic: str, payload: str) -> dict:
    if not ensure_mqtt_connected():
        return {"ok": False, "error": "MQTT连接失败"}
    try:
        with mqtt_lock:
            info = mqtt_client.publish(topic, payload, qos=1)
            info.wait_for_publish(timeout=5)
        return {"ok": True, "topic": topic, "cmd": payload} if info.is_published() else {"ok": False, "error": "发布超时"}
    except Exception as e:
        return {"ok": False, "error": str(e)}

def wait_for_status(device_id: str, timeout=8):
    event = status_events[device_id]
    event.clear()
    if event.wait(timeout=timeout):
        return status_data.get(device_id)
    return status_data.get(device_id)

# ==================== Flask & AI ====================
app = Flask(__name__)
CORS(app)
client_ai = OpenAI(api_key=ASI_KEY, base_url="https://api.asi1.ai/v1")

# ==================== 云端天气 Agent 客户端 ====================
# 天气 Agent 在 Agentverse 托管；这里运行一个本地 Mailbox 客户端。
# WEATHER_CLIENT_SEED 只放在环境变量中，不要写入源代码。
WEATHER_AGENT_ADDRESS = os.environ.get(
    "WEATHER_AGENT_ADDRESS",
    "agent1qdus96pdgexnjwud9s5fxrajzv20ghkcjh8h7sf9mvmmptsdygmk50wsd5k",
).strip()
WEATHER_CLIENT_SEED = os.environ.get("WEATHER_CLIENT_SEED", "").strip()
weather_client = None
weather_protocol = Protocol(spec=chat_protocol_spec)
weather_request_queue = queue.Queue()
weather_call_lock = threading.Lock()
weather_reply_lock = threading.Lock()
weather_reply_event = threading.Event()
weather_reply_text = ""


def _get_text_from_chat_message(msg: ChatMessage) -> str:
    texts = []
    for content in msg.content:
        if isinstance(content, TextContent):
            texts.append(content.text)
    return "\n".join(x for x in texts if x).strip()


@weather_protocol.on_message(ChatMessage)
async def handle_weather_reply(
    ctx: Context, sender: str, msg: ChatMessage
):
    global weather_reply_text
    if sender != WEATHER_AGENT_ADDRESS:
        return
    text = _get_text_from_chat_message(msg)
    if text:
        with weather_reply_lock:
            weather_reply_text = text
        weather_reply_event.set()


@weather_protocol.on_message(ChatAcknowledgement)
async def handle_weather_ack(
    ctx: Context, sender: str, msg: ChatAcknowledgement
):
    # 天气 Agent 的确认消息不代表天气结果，真正结果由 ChatMessage 返回。
    pass


if WEATHER_CLIENT_SEED:
    weather_client = Agent(
        name="smart_home_weather_client",
        seed=WEATHER_CLIENT_SEED,
        port=8001,
        mailbox=True,
    )
    weather_client.include(weather_protocol)

    @weather_client.on_interval(period=0.2)
    async def send_weather_requests(ctx: Context):
        try:
            query = weather_request_queue.get_nowait()
        except queue.Empty:
            return

        message = ChatMessage(
            timestamp=datetime.utcnow(),
            msg_id=uuid4(),
            content=[TextContent(type="text", text=query)],
        )
        await ctx.send(WEATHER_AGENT_ADDRESS, message)


def ask_weather_agent(query: str, timeout: float = 45.0) -> dict:
    """向 Agentverse 天气 Agent 发送一条聊天消息并等待回复。"""
    if weather_client is None:
        return {
            "ok": False,
            "error": "未配置 WEATHER_CLIENT_SEED，天气 Agent 客户端未启动",
        }

    # 天气 Agent 的 ChatMessage 回复没有在当前代码中暴露请求 ID，
    # 因此先串行处理请求，避免并发时把回复对应错请求。
    global weather_reply_text
    with weather_call_lock:
        with weather_reply_lock:
            weather_reply_text = ""
        weather_reply_event.clear()
        weather_request_queue.put(query)

        if not weather_reply_event.wait(timeout=timeout):
            return {
                "ok": False,
                "error": "天气 Agent 回复超时，请确认 Agentverse Agent 在线",
            }

        with weather_reply_lock:
            reply = weather_reply_text
        return {"ok": True, "reply": reply or "天气 Agent 返回了空回复"}

def resolve_target(target: str) -> str:
    target = target.strip()
    if target.upper().startswith("ESP_") or target.lower().startswith("door_"):
        return target
    if target in DEVICE_MAP:
        return DEVICE_MAP[target]
    for name, dev_id in DEVICE_MAP.items():
        if name in target or target in name:
            return dev_id
    raise ValueError(f"未知设备：{target}")

def build_topic(target: str) -> str:
    t = target.strip()
    if t.upper().startswith("ESP_"):
        return "home/esp8266/cmd/" + t.upper()
    if t.lower().startswith("door_"):
        return "door/" + t.lower() + "/cmd"
    return "home/esp8266/cmd/" + t

def get_tools():
    return [
        {
            "type": "function",
            "function": {
                "name": "device_command",
                "description": "立即控制设备或查询状态/传感器",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "target": {"type": "string"},
                        "cmd": {"type": "string", "enum": sorted(ALL_COMMANDS)},
                    },
                    "required": ["target", "cmd"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "timed_command",
                "description": "限时控制：开启后X分钟自动关闭",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "target": {"type": "string"},
                        "on_cmd": {"type": "string"},
                        "off_cmd": {"type": "string"},
                        "minutes": {"type": "number"},
                        "description": {"type": "string"},
                    },
                    "required": ["target", "on_cmd", "off_cmd", "minutes"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "manage_timer",
                "description": "查看或取消临时定时任务",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["list", "cancel"]},
                        "timer_id_or_target": {"type": "string"},
                    },
                    "required": ["action"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "manage_schedule",
                "description": "管理时钟定时/周期任务",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["add", "remove", "list"]},
                        "name": {"type": "string"},
                        "hour": {"type": "integer"},
                        "minute": {"type": "integer"},
                        "target": {"type": "string"},
                        "cmd": {"type": "string"},
                        "duration_minutes": {"type": "number"},
                        "days": {"type": "string"},
                        "schedule_id_or_name": {"type": "string"},
                    },
                    "required": ["action"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "manage_rule",
                "description": "管理传感器条件规则",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["add", "remove", "list"]},
                        "name": {"type": "string"},
                        "sensor": {"type": "string"},
                        "condition": {"type": "string"},
                        "action_target": {"type": "string"},
                        "action_cmd": {"type": "string"},
                        "rule_id_or_name": {"type": "string"},
                    },
                    "required": ["action"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "query_status",
                "description": "查询设备当前状态或历史数据",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "target": {"type": "string"},
                        "type": {"type": "string", "enum": ["state", "history"]},
                    },
                    "required": ["target"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "manage_limits",
                "description": "管理设备安全运行时间限制",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "action": {"type": "string", "enum": ["list", "set", "reset"]},
                        "cmd": {"type": "string"},
                        "minutes": {"type": "number"},
                    },
                    "required": ["action"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "get_weather",
                "description": "查询指定城市的天气。把用户说的时间范围原样传给 time_range 参数即可（例如：今天、明天、后天、未来3天、未来一周）。",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "location": {
                            "type": "string",
                            "description": "城市名称，例如：北京、葫芦岛、建昌"
                        },
                        "time_range": {
                            "type": "string",
                            "description": "用户说的时间范围，例如：今天、明天、后天、未来3天、未来一周。默认今天",
                            "default": "今天"
                        }
                    },
                    "required": ["location"]
                }
            }
        },
    ]

def build_system_prompt():
    lines = ["你是一个功能完整的智能家居助手，同时支持天气查询。\n", "【已知设备】"]
    for name in list(DEVICES.keys())[:8]:
        lines.append(f"- {name}")
    with DYNAMIC_LOCK:
        for info in list(DYNAMIC_DEVICES.values())[:5]:
            lines.append(f"- {info.get('name', info.get('id'))}（自动发现）")

    lines.append("""
【核心能力】
1. 立即控制：device_command
2. 限时控制：timed_command
3. 时钟定时/周期：manage_schedule
4. 条件规则：manage_rule
5. 状态查询：query_status
6. 临时定时管理：manage_timer
7. 安全限制管理：manage_limits
8. 天气查询：get_weather

【天气规则】
- 调用 get_weather 时，把用户说的时间范围原样传给 time_range（例如用户说“明天”就传“明天”，说“未来一周”就传“未来一周”）
- 不要自己猜测天数，交给工具处理
- 禁止自己编造天气信息

回复请简短，使用用户语言。
""")
    return "\n".join(lines)

def run_tool(name: str, args: dict) -> str:
    try:
        if name == "device_command":
            target_name = (args.get("target") or DEFAULT_TARGET).strip()
            cmd = (args.get("cmd") or "").strip().upper()
            target = resolve_target(target_name)
            result = mqtt_publish(build_topic(target), cmd)
            update_state(target, cmd, "ON" in cmd or "PUMP_ON" in cmd)
            if cmd == "STATUS":
                status = wait_for_status(target, timeout=7) or status_data.get(target)
                if status:
                    for k, v in status.items():
                        if isinstance(v, (int, float)):
                            result[k] = v
                    result["message"] = "已获取状态"
                else:
                    result["message"] = "查询超时"
            return json.dumps(result, ensure_ascii=False)

        elif name == "timed_command":
            res = schedule_timed_action(
                args.get("target"),
                args.get("on_cmd", "").upper(),
                args.get("off_cmd", "").upper(),
                float(args.get("minutes", 0)),
                args.get("description", "")
            )
            return json.dumps(res, ensure_ascii=False)

        elif name == "manage_timer":
            if args.get("action") == "list":
                return json.dumps({"timers": list_timers()}, ensure_ascii=False)
            else:
                return json.dumps(cancel_timer(args.get("timer_id_or_target")), ensure_ascii=False)

        elif name == "manage_schedule":
            action = args.get("action")
            if action == "list":
                return json.dumps({"schedules": list_schedules()}, ensure_ascii=False)
            elif action == "add":
                days = None
                if args.get("days"):
                    try:
                        days = [int(x) for x in str(args["days"]).replace("，", ",").split(",") if x.strip().isdigit()]
                    except:
                        days = None
                item = add_schedule(
                    args.get("name") or "未命名计划",
                    args.get("hour", 0),
                    args.get("minute", 0),
                    args.get("target"),
                    args.get("cmd"),
                    args.get("duration_minutes", 0),
                    days
                )
                return json.dumps({"message": "计划已添加", "schedule": item}, ensure_ascii=False)
            elif action == "remove":
                cnt = remove_schedule(args.get("schedule_id_or_name") or args.get("name"))
                return json.dumps({"message": f"已删除 {cnt} 条计划"}, ensure_ascii=False)

        elif name == "manage_rule":
            action = args.get("action")
            if action == "list":
                return json.dumps({"rules": list_rules_data()}, ensure_ascii=False)
            elif action == "add":
                rule = add_rule(
                    args.get("name") or "未命名规则",
                    args.get("sensor"),
                    args.get("condition"),
                    args.get("action_target"),
                    args.get("action_cmd")
                )
                return json.dumps({"message": "规则已添加", "rule": rule}, ensure_ascii=False)
            elif action == "remove":
                cnt = remove_rule(args.get("rule_id_or_name") or args.get("name"))
                return json.dumps({"message": f"已删除 {cnt} 条规则"}, ensure_ascii=False)

        elif name == "query_status":
            target_name = args.get("target", "")
            qtype = args.get("type", "state")
            try:
                tid = resolve_target(target_name)
            except:
                return json.dumps({"error": "未知设备"}, ensure_ascii=False)

            if qtype == "history":
                with history_lock:
                    records = list(history.get(tid, []))[-20:]
                return json.dumps({"history": records, "count": len(records)}, ensure_ascii=False)
            else:
                st = get_state(tid)
                live = status_data.get(tid, {})
                return json.dumps({"state": st, "live": {k:v for k,v in live.items() if k != "raw"}}, ensure_ascii=False)

        elif name == "manage_limits":
            action = args.get("action")
            if action == "list":
                return json.dumps({"message": "当前安全限制（分钟）", "limits": list_limits()}, ensure_ascii=False)
            elif action == "set":
                cmd = (args.get("cmd") or "").strip().upper()
                minutes = args.get("minutes")
                if not cmd or minutes is None:
                    return json.dumps({"error": "请提供 cmd 和 minutes"}, ensure_ascii=False)
                set_max_runtime(cmd, minutes)
                return json.dumps({"message": f"已将 {cmd} 的最大运行时间设置为 {minutes} 分钟", "limits": list_limits()}, ensure_ascii=False)
            elif action == "reset":
                reset_limits()
                return json.dumps({"message": "已重置所有安全限制为默认值", "limits": list_limits()}, ensure_ascii=False)
            else:
                return json.dumps({"error": "未知 action"}, ensure_ascii=False)

        elif name == "get_weather":
            location = (args.get("location") or "北京").strip()
            time_range = (args.get("time_range") or "今天").strip()
            query = f"{location}{time_range}天气"
            print(f"[天气 Agent] 开始查询: {query}", flush=True)
            result = ask_weather_agent(query)
            print(f"[天气 Agent] 结果: {result}", flush=True)
            return json.dumps(result, ensure_ascii=False)

        return json.dumps({"error": "unknown tool"})
    except Exception as e:
        traceback.print_exc()
        return json.dumps({"error": str(e)}, ensure_ascii=False)

def chat_once(user_text: str) -> str:
    messages = [
        {"role": "system", "content": build_system_prompt()},
        {"role": "user", "content": user_text},
    ]
    for _ in range(6):
        resp = client_ai.chat.completions.create(
            model="asi1",
            messages=messages,
            tools=get_tools(),
            tool_choice="auto",
        )
        msg = resp.choices[0].message
        messages.append(msg)
        if not msg.tool_calls:
            return msg.content or "(无回复)"
        for tc in msg.tool_calls:
            args = json.loads(tc.function.arguments or "{}")
            print(f"[AI] {tc.function.name} → {args}", flush=True)
            out = run_tool(tc.function.name, args)
            messages.append({"role": "tool", "tool_call_id": tc.id, "content": out})
    return "已执行"

# ==================== 网页 ====================
PAGE = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>智能家居中枢</title>
<style>
body{font-family:sans-serif;background:#f4f6f9;margin:0;padding:16px;display:flex;justify-content:center}
.box{width:100%;max-width:540px;background:#fff;border-radius:16px;padding:16px;box-shadow:0 4px 20px rgba(0,0,0,.08)}
h1{font-size:20px;margin:0 0 12px;text-align:center}
#log{height:400px;overflow-y:auto;border:1px solid #eee;border-radius:12px;padding:12px;background:#fafafa;margin-bottom:12px}
.msg{margin:8px 0;padding:8px 12px;border-radius:10px;max-width:90%;word-break:break-word;white-space:pre-wrap}
.user{background:#007aff;color:#fff;margin-left:auto}
.ai{background:#e9e9eb;color:#111}
.row{display:flex;gap:8px}
input{flex:1;padding:12px;border:1px solid #ddd;border-radius:10px;font-size:16px}
button{padding:12px 18px;border:none;border-radius:10px;background:#007aff;color:#fff;font-weight:600}
.hint{font-size:12px;color:#888;text-align:center;margin-top:8px}
</style>
</head>
<body>
<div class="box">
  <h1>智能家居中枢</h1>
  <div id="log"></div>
  <div class="row">
    <input id="inp" placeholder="例如：北京天气 / 明天天气 / 未来7天 / 开灯5分钟后关" autocomplete="off">
    <button onclick="send()">发送</button>
  </div>
  <div class="hint">支持天气（今天/明天/后天/未来几天）、定时、规则、自动发现</div>
</div>
<script>
const log=document.getElementById('log'),inp=document.getElementById('inp');
function add(t,c){const d=document.createElement('div');d.className='msg '+c;d.textContent=t;log.appendChild(d);log.scrollTop=log.scrollHeight}
async function send(){
  const t=inp.value.trim();if(!t)return;inp.value='';add(t,'user');add('思考中…','ai');
  try{
    const r=await fetch('/api/chat',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({message:t})});
    const j=await r.json();log.lastChild.textContent=j.reply||j.error||'无回复';
  }catch(e){log.lastChild.textContent='网络错误: '+e.message}
}
inp.addEventListener('keydown',e=>{if(e.key==='Enter')send()});
</script>
</body>
</html>
"""

@app.get("/")
def index():
    return Response(PAGE, mimetype="text/html; charset=utf-8")

@app.post("/api/chat")
def api_chat():
    if not ASI_KEY:
        return jsonify({"error": "未配置 ASI_ONE_API_KEY"}), 500
    data = request.get_json(silent=True) or {}
    text = (data.get("message") or "").strip()
    if not text:
        return jsonify({"error": "空消息"}), 400
    try:
        reply = chat_once(text)
        return jsonify({"reply": reply})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

if __name__ == "__main__":
    if not ASI_KEY:
        print("请先: export ASI_ONE_API_KEY='你的密钥'")

    load_rules()
    load_schedules()
    load_limits()
    print("正在初始化 MQTT...")
    ensure_mqtt_connected()

    if weather_client is not None:
        print(f"正在启动天气 Agent 客户端 → {WEATHER_AGENT_ADDRESS}")
        threading.Thread(target=weather_client.run, daemon=True).start()
    else:
        print("天气 Agent 客户端未启动：请配置 WEATHER_CLIENT_SEED")

    threading.Thread(target=rule_checker_loop, daemon=True).start()
    threading.Thread(target=schedule_checker_loop, daemon=True).start()
    threading.Thread(target=offline_checker_loop, daemon=True).start()

    print("\n===== 智能家居中枢已启动 =====")
    print("天气模块：支持 今天 / 明天 / 后天 / 未来几天 / 一周")
    print("打开浏览器访问: http://127.0.0.1:5000")
    app.run(host="0.0.0.0", port=5000, debug=False)
