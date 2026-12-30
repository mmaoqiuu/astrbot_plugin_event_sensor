import asyncio
import hmac
import json
import logging
import os
import re
import fnmatch
import secrets
import time
from datetime import datetime, time as dtime, timedelta
from aiohttp import web
from astrbot.api.all import *
from astrbot.api.event import filter, AstrMessageEvent
from astrbot.core.config.astrbot_config import AstrBotConfig

logger = logging.getLogger("astrbot")

_HM_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")


def _is_valid_hm(text: str) -> bool:
    """校验 "HH:MM" 时间格式，避免把非法时段写进配置。"""
    return bool(_HM_RE.match(str(text or "").strip()))

ENDPOINT_PATH = "/api/sensor/event"
AUTH_HEADERS = ["X-Sensor-Token", "X-Auth-Token"]
MAX_BODY_BYTES = 1024 * 100  # 100KB

# 应用关闭类事件：只做时长结算与静默感知，永远不返回拦截指令
CLOSED_EVENT_TYPES = {"app_closed", "app_close", "closed", "close", "app_closed_event"}

TOOL_INSTRUCTIONS = """
【手机事件感知器 (Event Sensor) 工具规范】
- set_sensor_config: 修改事件感知配置（互动时间段、触发关键词、冷却时间、未回复判定阈值、未回复抓包次数上限等），立即生效无需重载。
- get_sensor_config: 查询当前的事件感知配置与实时激活状态。
- get_recent_device_events: 查询用户最近的手机上报事件/App打开与关闭记录，可用于推测用户最近在干什么。
"""


@register(
    "astrbot_plugin_event_sensor",
    "mmq",
    "手机事件感知与即时唤醒插件 - 接收手机端自动化事件上报（打开/关闭App），即时唤醒角色对话并抓包互动",
    "2.0.0",
)
class EventSensorPlugin(Star):
    # v1.9.0：关键词抓包最长有效时长（旧版本硬编码在判定条件里）
    _KEYWORD_CATCH_MAX_SEC = 5.5 * 3600
    # v1.11.0：未回复抓包次数上限的硬上限（防止填太大刷屏）
    _UNREPLIED_MAX_TIMES_CAP = 10

    def __init__(self, context: Context, config: AstrBotConfig | None = None):
        super().__init__(context)
        if config is None:
            config = getattr(context, "config", {})
        self.config = config
        self._app: web.Application | None = None
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None
        self._cq_bot = None
        self._bot_qq_id = str(self.config.get("bot_qq_id", "")).strip()

        # v1.10.0：会话隔离 —— 所有对话相关状态按会话（umo）分桶存放
        self._sessions: dict[str, dict] = {}
        # v1.10.0：每个会话最近一次用户事件（仅内存，用于确定注入目标）
        self._last_events: dict[str, AstrMessageEvent] = {}

        # 本地历史事件记录路径
        self._history_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "events_history.json")

        # v1.10.0：运行状态落盘（迁到 data/plugin_data），插件重载后计时基准不再归零
        self._plugin_dir = os.path.dirname(os.path.abspath(__file__))
        self._legacy_state_file = os.path.join(self._plugin_dir, "runtime_state.json")
        self._state_file = self._resolve_state_file()
        self._state_dirty: bool = False
        self._state_last_save: float = 0.0
        self._load_runtime_state()

    # ==================== v1.10.0 会话隔离基础设施 ====================

    def _resolve_state_file(self) -> str:
        """运行状态文件路径：优先 data/plugin_data/<插件名>/，失败则退回插件目录。"""
        base = ""
        try:
            from astrbot.api.star import StarTools

            base = str(StarTools.get_data_dir("astrbot_plugin_event_sensor"))
        except Exception:
            base = ""
        if not base:
            data_root = os.path.dirname(os.path.dirname(self._plugin_dir))
            base = os.path.join(data_root, "plugin_data", "astrbot_plugin_event_sensor")
        try:
            os.makedirs(base, exist_ok=True)
        except Exception:
            logger.warning("[event_sensor] 数据目录创建失败，运行状态退回插件目录保存")
            return self._legacy_state_file
        return os.path.join(base, "runtime_state.json")

    @staticmethod
    def _new_session_state() -> dict:
        return {
            "last_user_msg_time": 0.0,
            "last_bot_msg_time": 0.0,
            "last_trigger_time": 0.0,
            "keyword_catch_active": False,
            "keyword_trigger_time": 0.0,
            "keyword_trigger_text": "",
            "matched_keyword": "",
            # v1.11.0：同一条未回复已抓包次数（原来只是 bool，抓一次就锁死）
            "unreplied_trigger_count": 0,
        }

    def _primary_umo(self) -> str:
        """主会话：最近说过话的那一个；都没有则落到 default。"""
        latest, latest_ts = "", 0.0
        for umo, st in self._sessions.items():
            ts = float(st.get("last_user_msg_time", 0.0) or 0.0)
            if ts > latest_ts:
                latest, latest_ts = umo, ts
        return latest or "default"

    def _session(self, umo: str) -> dict:
        """取（必要时创建）某会话的状态桶。v2.0 起不再做数量淘汰。"""
        umo = str(umo or "") or "default"
        state = self._sessions.get(umo)
        if state is None:
            state = self._new_session_state()
            self._sessions[umo] = state
        return state

    # ---- 兼容层：旧的单会话字段名映射到主会话，供工具类代码读取 ----
    @property
    def _last_event(self) -> AstrMessageEvent | None:
        return self._last_events.get(self._primary_umo())

    @property
    def _last_user_msg_time(self) -> float:
        return float(self._session(self._primary_umo()).get("last_user_msg_time", 0.0))

    @property
    def _last_bot_msg_time(self) -> float:
        return float(self._session(self._primary_umo()).get("last_bot_msg_time", 0.0))

    @property
    def _last_trigger_time(self) -> float:
        return float(self._session(self._primary_umo()).get("last_trigger_time", 0.0))

    @property
    def _keyword_catch_active(self) -> bool:
        return bool(self._session(self._primary_umo()).get("keyword_catch_active", False))

    @property
    def _keyword_trigger_time(self) -> float:
        return float(self._session(self._primary_umo()).get("keyword_trigger_time", 0.0))

    @property
    def _keyword_trigger_text(self) -> str:
        return str(self._session(self._primary_umo()).get("keyword_trigger_text", ""))

    @property
    def _matched_keyword(self) -> str:
        return str(self._session(self._primary_umo()).get("matched_keyword", ""))

    @property
    def _unreplied_trigger_count(self) -> int:
        """当前主会话「同一条未回复」已经抓包的次数。"""
        return int(self._session(self._primary_umo()).get("unreplied_trigger_count", 0) or 0)

    def _unreplied_max_times(self) -> int:
        """v1.11.0：同一条未回复最多抓包几次。0 = 不限次数；越界自动夹到 [0, 10]。"""
        try:
            n = int(self._get_cfg("unreplied_max_times", 1))
        except (TypeError, ValueError):
            n = 1
        if n < 0:
            return 0
        return min(n, self._UNREPLIED_MAX_TIMES_CAP)

    def _unreplied_times_text(self) -> str:
        """给命令/工具输出用的「已抓 n/上限」文本。"""
        limit = self._unreplied_max_times()
        limit_str = "不限" if limit == 0 else str(limit)
        return f"{self._unreplied_trigger_count}/{limit_str}"

    def _record_event_to_history(
        self,
        app_name: str,
        raw_data: dict,
        status: str = "received",
    ) -> None:
        """记录手机上报事件到本地历史文件。

        保留窗口由 history_keep_days 决定（默认 1，即只留当天），
        另有 history_max_records 作为条数保底，防止高频上报把文件撑爆。
        """
        try:
            history = self._read_history()
            entry = {
                "timestamp": int(time.time()),
                "time_str": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "app_name": app_name,
                "event_type": str(raw_data.get("event") or "blocked_app_opened").strip().lower(),
                "status": status,
            }
            history.append(entry)
            self._write_history(self._prune_history(history))
        except Exception:
            logger.exception("[event_sensor] 记录历史事件失败")

    def _read_history(self) -> list[dict]:
        """读取本地历史事件文件；文件缺失或损坏时当作空历史。"""
        if not os.path.exists(self._history_file):
            return []
        try:
            with open(self._history_file, "r", encoding="utf-8") as f:
                history = json.load(f)
            return history if isinstance(history, list) else []
        except Exception:
            return []

    def _write_history(self, history: list[dict]) -> None:
        """原子写入：先落 .tmp 再替换，避免中途失败把历史文件写坏。"""
        tmp = f"{self._history_file}.tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(history, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self._history_file)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def _history_keep_days(self) -> int:
        """历史事件保留天数，默认 1（只留当天）。"""
        try:
            days = int(self._get_cfg("history_keep_days", 1))
        except (TypeError, ValueError):
            return 1
        return days if days >= 1 else 1

    def _history_max_records(self) -> int:
        """历史事件条数保底上限，默认 500。"""
        try:
            n = int(self._get_cfg("history_max_records", 500))
        except (TypeError, ValueError):
            return 500
        return n if n >= 1 else 500

    # ==================== v1.9.0 运行状态落盘 ====================

    def _state_snapshot(self) -> dict:
        """v1.10.0：按会话分桶落盘。"""
        return {
            "version": 2,
            "saved_at": time.time(),
            "sessions": {umo: dict(st) for umo, st in self._sessions.items()},
        }

    def _save_runtime_state(self, force: bool = False) -> None:
        """运行状态落盘（节流：最快每 5 秒一次，force=True 立即写）。"""
        now = time.time()
        if not self._state_dirty:
            return
        if not force and now - self._state_last_save < 5:
            return
        try:
            tmp = f"{self._state_file}.tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._state_snapshot(), f, ensure_ascii=False, indent=2)
            os.replace(tmp, self._state_file)
            self._state_dirty = False
            self._state_last_save = now
        except Exception:
            logger.exception("[event_sensor] 运行状态落盘失败")

    def _apply_session_data(self, umo: str, data: dict, now: float, cutoff: float) -> None:
        """把一份（可能来自旧版格式的）会话状态写进对应的会话桶，含 24 小时时效过滤。"""
        if not isinstance(data, dict):
            return

        def _recent(key: str) -> float:
            try:
                val = float(data.get(key) or 0.0)
            except (TypeError, ValueError):
                return 0.0
            if val <= 0 or now - val > cutoff:
                return 0.0
            return val

        state = self._session(umo)
        state["last_user_msg_time"] = _recent("last_user_msg_time")
        state["last_bot_msg_time"] = _recent("last_bot_msg_time")
        state["last_trigger_time"] = _recent("last_trigger_time")
        # v1.11.0：旧版 bool 字段 unreplied_consumed 自动迁移为计数器
        if "unreplied_trigger_count" in data:
            try:
                state["unreplied_trigger_count"] = max(0, int(data.get("unreplied_trigger_count") or 0))
            except (TypeError, ValueError):
                state["unreplied_trigger_count"] = 0
        else:
            state["unreplied_trigger_count"] = 1 if data.get("unreplied_consumed") else 0

        if bool(data.get("keyword_catch_active")) and _recent("keyword_trigger_time") > 0:
            state["keyword_catch_active"] = True
            state["keyword_trigger_time"] = _recent("keyword_trigger_time")
            state["keyword_trigger_text"] = str(data.get("keyword_trigger_text") or "")
            state["matched_keyword"] = str(data.get("matched_keyword") or "")
            self._expire_keyword_catch_if_needed(umo)

    def _load_runtime_state(self) -> None:
        """启动时读回运行状态；v1 旧文件自动迁移为 v2 分桶结构，超过 24 小时的旧时间戳丢弃。"""
        path = self._state_file if os.path.exists(self._state_file) else ""
        legacy = False
        if not path and os.path.exists(self._legacy_state_file):
            path, legacy = self._legacy_state_file, True
        if not path:
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            logger.warning("[event_sensor] 运行状态文件损坏，按全新状态启动")
            return
        if not isinstance(data, dict):
            return

        now = time.time()
        cutoff = 24 * 3600

        sessions = data.get("sessions")
        if isinstance(sessions, dict):
            for umo, st in sessions.items():
                self._apply_session_data(str(umo), st, now, cutoff)
            logger.info(f"[event_sensor] 已载入运行状态（v2 分桶，共 {len(self._sessions)} 个会话）")
        else:
            # v1 旧格式：整份状态归入主会话
            self._apply_session_data(self._primary_umo(), data, now, cutoff)
            logger.info(f"[event_sensor] 已载入运行状态（v1 旧格式，迁移到会话 {self._primary_umo()}）")

        if legacy:
            try:
                with open(self._state_file, "w", encoding="utf-8") as f:
                    json.dump(self._state_snapshot(), f, ensure_ascii=False, indent=2)
                os.replace(self._legacy_state_file, f"{self._legacy_state_file}.bak")
                self._state_dirty = False
                logger.info(f"[event_sensor] 运行状态已迁移到 {self._state_file}（旧文件备份为 .bak）")
            except Exception:
                logger.exception("[event_sensor] 运行状态迁移失败，仍在旧路径读写")

    def _expire_keyword_catch_if_needed(self, umo: str = "") -> None:
        """关键词抓包只按时间失效（5.5 小时），不再因「处于互动时间段内」被清掉。

        v1.9.0：修掉旧版本 _is_in_active_time() 顺手清状态的副作用 bug。
        v1.10.0：改为按会话判定。
        """
        st = self._session(umo or self._primary_umo())
        if not st.get("keyword_catch_active"):
            return
        if st.get("keyword_trigger_time", 0.0) <= 0 or time.time() - st["keyword_trigger_time"] > self._KEYWORD_CATCH_MAX_SEC:
            logger.info(f"[event_sensor] 关键词抓包状态已超时失效，已清除 | umo={umo or 'primary'}")
            st["keyword_catch_active"] = False
            st["keyword_trigger_time"] = 0.0
            st["keyword_trigger_text"] = ""
            st["matched_keyword"] = ""
            self._state_dirty = True

    def _prune_history(self, history: list) -> list[dict]:
        """裁掉保留窗口之外的记录，只留最近 keep_days 天。

        基准取服务器当前时间（每条记录的 time_str 就是接收时刻），
        时间戳缺失或格式不对的脏记录直接丢弃。
        """
        cutoff = (datetime.now() - timedelta(days=self._history_keep_days() - 1)).date()
        kept: list[dict] = []
        for item in history:
            if not isinstance(item, dict):
                continue
            try:
                day = datetime.strptime(str(item.get("time_str", ""))[:10], "%Y-%m-%d").date()
            except ValueError:
                continue
            if day >= cutoff:
                kept.append(item)
        return kept[-self._history_max_records():]

    def _prune_history_file(self) -> None:
        """启动时清一次历史，过期记录直接裁掉，日常不用手动管。"""
        try:
            if not os.path.exists(self._history_file):
                return
            history = self._read_history()
            kept = self._prune_history(history)
            if len(kept) == len(history):
                return
            self._write_history(kept)
            logger.info(
                f"[event_sensor] 历史事件已按天清理：{len(history)} -> {len(kept)} 条"
            )
        except Exception:
            logger.exception("[event_sensor] 清理历史事件失败")

    def _get_recent_history(self, limit: int = 10) -> list[dict]:
        """获取最近的历史事件记录"""
        return self._read_history()[-limit:]

    def _safe_format(self, template: str, default: str, **kwargs) -> str:
        """安全渲染提示词模板：模板为空用默认文案，占位符写错也不至于让任务崩掉。"""
        tpl = str(template or "").strip()
        if not tpl:
            return default
        try:
            return tpl.format(**kwargs)
        except (KeyError, IndexError, ValueError):
            logger.warning("[event_sensor] 提示词模板占位符异常，已回退默认文案")
            return default

    def _in_time_range(self, start_str: str, end_str: str) -> bool:
        """判断当前时间是否落在 [start, end] 区间内（自动处理跨夜），解析失败视为全天。"""
        start_str = str(start_str or "").strip()
        end_str = str(end_str or "").strip()
        if not start_str or not end_str:
            return True
        try:
            sh, sm = map(int, start_str.split(":"))
            eh, em = map(int, end_str.split(":"))
            t_start = dtime(sh, sm)
            t_end = dtime(eh, em)
        except Exception:
            return True

        now_t = datetime.now().time()
        if t_start <= t_end:
            return t_start <= now_t <= t_end
        return now_t >= t_start or now_t <= t_end

    def _get_cfg(self, key: str, default: any = None) -> any:
        val = self.config.get(key)
        if val is None:
            cfg_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_config.json")
            if os.path.exists(cfg_path):
                try:
                    with open(cfg_path, "r", encoding="utf-8") as f:
                        data = json.load(f)
                        val = data.get(key)
                except Exception:
                    pass
        return val if val is not None else default

    def _save_cfg_key(self, key: str, val: any) -> None:
        self.config[key] = val
        try:
            self.config.save_config()
        except Exception:
            pass
        cfg_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_config.json")
        try:
            data = {}
            if os.path.exists(cfg_path):
                with open(cfg_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
            data[key] = val
            with open(cfg_path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
        except Exception:
            pass

    def _get_keywords(self) -> list[str]:
        raw = str(self._get_cfg("trigger_keywords", "老公晚安,晚安,睡觉了,去睡了,睡觉觉,做梦去啦")).strip()
        if not raw:
            return []
        parts = re.split(r"[,，\s]+", raw)
        return [p.strip() for p in parts if p.strip()]

    @filter.on_llm_request()
    async def on_llm_request(self, event: AstrMessageEvent, req):
        try:
            if hasattr(req, "system_prompt") and req.system_prompt is not None:
                req.system_prompt = (req.system_prompt or "") + "\n" + TOOL_INSTRUCTIONS.strip()
            else:
                setattr(
                    req, "system_prompt",
                    (getattr(req, "system_prompt", "") or "") + "\n" + TOOL_INSTRUCTIONS.strip(),
                )
        except Exception:
            pass

    @filter.event_message_type(filter.EventMessageType.ALL)
    async def on_message_record(self, event: AstrMessageEvent):
        umo = str(getattr(event, "unified_msg_origin", "") or "")

        if hasattr(event, "bot") and event.bot:
            self._cq_bot = event.bot
        try:
            self_id = str(event.get_self_id() or "")
            if self_id and self_id != "None":
                self._bot_qq_id = self_id
        except Exception:
            pass

        sender_id = str(event.get_sender_id() or "")
        self_id_str = str(event.get_self_id() or "")
        st = self._session(umo)

        now = time.time()
        if sender_id and self_id_str and sender_id == self_id_str:
            st["last_bot_msg_time"] = now
            self._state_dirty = True
            return

        if not sender_id:
            return

        text = str(event.message_str or "").strip()
        sender_name = str(getattr(event, "sender", None) and getattr(event.sender, "nickname", "") or "")
        if (
            sender_name == "wakeup"
            or sender_name == "event_sensor"
            or text.startswith("【系统")
            or text.startswith("【系统实时感知事件")
            or text.startswith("「")
            or text.startswith("设定的休眠时间已到")
            or getattr(event, "role", "") == "system"
        ):
            return

        st["last_user_msg_time"] = now
        self._last_events[umo] = event
        # v1.11.0：用户又说话了，未回复抓包的已抓次数清零；状态待落盘
        st["unreplied_trigger_count"] = 0
        self._state_dirty = True

        if text:
            keywords = self._get_keywords()
            for kw in keywords:
                if kw in text:
                    st["keyword_catch_active"] = True
                    st["keyword_trigger_time"] = now
                    st["keyword_trigger_text"] = text
                    st["matched_keyword"] = kw
                    self._state_dirty = True
                    logger.info(f"[event_sensor] 🎯 捕捉到关键词「{kw}」，临时抓包模式已激活！原文: {text}")
                    break
        else:
            if st.get("keyword_catch_active"):
                st["keyword_catch_active"] = False
                st["keyword_trigger_time"] = 0.0
                self._state_dirty = True

        self._save_runtime_state()

    @filter.on_decorating_result()
    async def on_decorating_result_record(self, event: AstrMessageEvent):
        umo = str(getattr(event, "unified_msg_origin", "") or "")
        self._session(umo)["last_bot_msg_time"] = time.time()
        self._state_dirty = True

    async def initialize(self) -> None:
        self._ensure_auth_token()
        self._prune_history_file()
        await self._start_server()

    async def terminate(self) -> None:
        # v1.9.0：退出前把运行状态落盘，重载插件后计时基准不丢
        self._state_dirty = True
        self._save_runtime_state(force=True)
        await self._stop_server()

    def _get_active_token(self) -> str:
        return str(self._get_cfg("auth_token", "") or "").strip()

    def _ensure_auth_token(self) -> None:
        token = self._get_active_token()
        if token:
            self.config["auth_token"] = token
            return
        new_token = secrets.token_urlsafe(24)
        self._save_cfg_key("auth_token", new_token)
        logger.warning(
            "[event_sensor] 未配置 auth_token，已自动生成并写入配置。"
            "请在 WebUI 插件配置中查看 auth_token 并填入手机端。"
        )

    async def _start_server(self) -> None:
        await self._stop_server()
        try:
            port = int(self._get_cfg("listen_port", 8788))
        except (TypeError, ValueError):
            port = 8788

        runner = None
        try:
            app = web.Application(client_max_size=MAX_BODY_BYTES)
            app.router.add_post(ENDPOINT_PATH, self._handle_event_report)
            runner = web.AppRunner(app)
            await runner.setup()
            site = web.TCPSite(runner, host="0.0.0.0", port=port)
            await site.start()
            self._app, self._runner, self._site = app, runner, site
            logger.info(
                f"[event_sensor] 事件感知接收端已启动：监听 0.0.0.0:{port}{ENDPOINT_PATH}（POST）"
            )
        except Exception:
            logger.exception(f"[event_sensor] 启动失败（端口 {port} 可能被占用）")
            if runner is not None:
                try:
                    await runner.cleanup()
                except Exception:
                    pass

    async def _stop_server(self) -> None:
        site, runner, app = self._site, self._runner, self._app
        self._site, self._runner, self._app = None, None, None
        if site is not None:
            try:
                await site.stop()
            except Exception:
                pass
        if runner is not None:
            try:
                await runner.cleanup()
            except Exception:
                pass

    def _is_in_active_time(self) -> bool:
        """是否处于常规互动时间段（纯查询，无副作用）。

        v1.9.0：旧版本在这里顺手把关键词抓包状态清掉，导致「晚安」抓包在时间段内
        刚激活就被自己清空，关键词抓包几乎从未生效。清理逻辑已挪到
        _expire_keyword_catch_if_needed()，只按时间失效。
        """
        return self._in_time_range(
            self._get_cfg("active_start_time", "08:00"),
            self._get_cfg("active_end_time", "23:30"),
        )

    def _evaluate_catch(
        self,
        umo: str,
        now: float,
        in_active_time: bool,
        cooldown_sec: int,
        enable_unreplied: bool,
        unreplied_thresh: float,
    ) -> dict | None:
        """v1.10.0：判定单个会话是否该抓包。

        命中时会就地更新该会话状态（关键词消耗、冷却时间、已抓标记），
        返回可直接丢给 _trigger_event_wakeup 的参数；未命中返回 None。
        """
        st = self._sessions.get(umo)
        if st is None:
            return None
        self._expire_keyword_catch_if_needed(umo)

        # 关键词临时激活抓包（晚安/睡觉）：最多持续 5.5 小时，超时才失效
        is_keyword_active = False
        keyword_diff_min = 0
        keyword_text_snapshot = str(st.get("keyword_trigger_text", ""))
        matched_keyword_snapshot = str(st.get("matched_keyword", ""))
        if st.get("keyword_catch_active"):
            diff = now - float(st.get("keyword_trigger_time", 0.0) or 0.0)
            if 30 <= diff <= self._KEYWORD_CATCH_MAX_SEC:
                is_keyword_active = True
                keyword_diff_min = int(diff // 60)
                # 抓包触发成功后立即重置装睡状态，避免后续连续刷屏
                st["keyword_catch_active"] = False
                st["keyword_trigger_time"] = 0.0
                self._state_dirty = True

        # 超时未回复抓包（同一条只抓指定次数）
        is_unreplied_catch = False
        unreplied_duration_min = 0
        if enable_unreplied:
            max_times = self._unreplied_max_times()
            done_times = int(st.get("unreplied_trigger_count", 0) or 0)
            if max_times != 0 and done_times >= max_times:
                logger.info(
                    f"[event_sensor] 会话 {umo} 该条未回复已抓满 {done_times}/{max_times} 次，跳过重复抓包"
                )
            else:
                last_user = float(st.get("last_user_msg_time", 0.0) or 0.0)
                if last_user > 0 and now - last_user >= unreplied_thresh:
                    is_unreplied_catch = True
                    unreplied_duration_min = int((now - last_user) // 60)

        logger.info(
            f"[event_sensor] 会话判定 {umo}: in_active={in_active_time}, "
            f"is_kw_catch={is_keyword_active}({keyword_diff_min}m), "
            f"is_unreplied={is_unreplied_catch}({unreplied_duration_min}m)"
        )

        # 放行条件：在常规时间段 OR 关键词抓包 OR 超时未回复抓包
        if not in_active_time and not is_keyword_active and not is_unreplied_catch:
            return None

        if cooldown_sec > 0:
            last_trigger = float(st.get("last_trigger_time", 0.0) or 0.0)
            if now - last_trigger < cooldown_sec:
                logger.info(f"[event_sensor] 会话 {umo} 仍在冷却期（{int(now - last_trigger)}s < {cooldown_sec}s），静默忽略")
                return None

        st["last_trigger_time"] = now
        if is_unreplied_catch:
            # v1.11.0：计数 +1；达到上限后不再抓，等她再发消息才清零
            st["unreplied_trigger_count"] = int(st.get("unreplied_trigger_count", 0) or 0) + 1
            limit = self._unreplied_max_times()
            logger.info(
                f"[event_sensor] 会话 {umo} 未回复抓包第 {st['unreplied_trigger_count']} 次"
                f"（上限 {'不限' if limit == 0 else limit}）"
            )
        self._state_dirty = True

        return {
            "is_unreplied": is_unreplied_catch,
            "unreplied_minutes": unreplied_duration_min,
            "is_keyword_catch": is_keyword_active,
            "keyword_minutes": keyword_diff_min,
            "keyword_text": keyword_text_snapshot,
            "matched_keyword": matched_keyword_snapshot,
        }

    async def _handle_event_report(self, request: web.Request) -> web.Response:
        try:
            token = self._get_active_token()
            provided = ""
            for h in AUTH_HEADERS:
                if h in request.headers:
                    provided = request.headers[h]
                    break

            if not token:
                return web.json_response({"ok": False, "error": "server not configured"}, status=401)
            if not provided or not hmac.compare_digest(provided, token):
                return web.json_response({"ok": False, "error": "unauthorized"}, status=401)

            raw = await request.read()
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                return web.json_response({"ok": False, "error": "bad json"}, status=400)

            logger.info(f"[event_sensor] 收到手机事件上报: {data}")
            app_name = str(data.get("app_name") or data.get("event") or "某个应用").strip()
            event_type = str(data.get("event") or "").strip().lower()
            now = time.time()

            # v1.8.0：应用关闭事件独立分流——只结算时长/静默感知，绝不拦截
            if event_type in CLOSED_EVENT_TYPES:
                return self._handle_app_closed(app_name, data, now)

            # 记录到本地事件历史文件
            self._record_event_to_history(app_name, data, status="received")

            # 1. 常规互动时间段
            in_active_time = self._is_in_active_time()

            # 2. 检查冷却时间 (转换为秒判断)
            cooldown_min = self._get_cfg("cooldown_minutes", None)
            if cooldown_min is None:
                cooldown_sec = int(self._get_cfg("cooldown_seconds", 0))
            else:
                cooldown_sec = int(cooldown_min) * 60

            enable_unreplied = bool(self._get_cfg("enable_unreplied_trigger", True))
            unreplied_thresh = float(self._get_cfg("unreplied_threshold_minutes", 30)) * 60.0

            # 3. v2.0：只对主会话判定，不再多会话轮询
            fired_sessions: list[str] = []
            umo = self._primary_umo()
            verdict = self._evaluate_catch(
                umo, now, in_active_time, cooldown_sec, enable_unreplied, unreplied_thresh
            )
            if verdict:
                fired_sessions.append(umo)
                asyncio.create_task(self._trigger_event_wakeup(app_name, data, umo=umo, **verdict))

            if not fired_sessions:
                logger.info(f"[event_sensor] 当前非互动时间段且未满足特定场景抓包条件，静默忽略: {app_name}")
                self._save_runtime_state()
                return web.json_response({
                    "ok": True,
                    "status": "ignored_outside_active_time",
                    "locked": 0,
                    "triggered": False,
                    "sessions": [],
                })

            self._save_runtime_state(force=True)
            force_redirect = bool(self._get_cfg("enable_force_redirect", True))
            locked_val = 1 if force_redirect else 0
            return web.json_response({
                "ok": True,
                "status": "triggered",
                "locked": locked_val,
                "force_redirect": force_redirect,
                "triggered": True,
                "sessions": fired_sessions,
                "received": data
            })
        except web.HTTPException:
            raise
        except Exception:
            logger.exception("[event_sensor] 处理事件上报异常")
            return web.json_response({"ok": False, "error": "internal error"}, status=500)

    def _handle_app_closed(self, app_name: str, raw_data: dict, now: float) -> web.Response:
        """处理应用关闭事件。v2.0：只入库，不算时长、不发关怀，也绝不拦截。"""
        self._record_event_to_history(app_name, raw_data, status="closed")
        return web.json_response({
            "ok": True,
            "status": "closed",
            "locked": 0,
            "triggered": False,
            "received": raw_data,
        })

    async def _trigger_event_wakeup(
        self,
        app_name: str,
        raw_data: dict,
        is_unreplied: bool = False,
        unreplied_minutes: int = 0,
        is_keyword_catch: bool = False,
        keyword_minutes: int = 0,
        keyword_text: str = "",
        matched_keyword: str = "",
        fixed_prompt: str = "",
        umo: str = "",
    ) -> None:
        umo = str(umo or "")
        bot_self_id = str(self._bot_qq_id or "")
        cq_bot = self._cq_bot

        # v1.10.0：按会话注入，不再用「最后一次事件」猜目标
        if not umo:
            umo = self._primary_umo()
        target_event = self._last_events.get(umo)
        if target_event is not None and not cq_bot:
            cq_bot = getattr(target_event, "bot", None) or cq_bot

        if not cq_bot:
            try:
                plat_mgr = getattr(self.context, "_platform_manager", None) or getattr(self.context, "platform_manager", None)
                if plat_mgr:
                    for p in getattr(plat_mgr, "platforms", []):
                        if hasattr(p, "bot") and p.bot:
                            cq_bot = p.bot
                            break
            except Exception:
                pass

        if not umo:
            logger.warning("[event_sensor] 尚未收到任何用户消息，无法确定会话目标")
            return

        parts = umo.rsplit(":", 2)
        if len(parts) < 3:
            return
        session_id = parts[2]
        msg_type_str = parts[1]
        is_group = "Group" in msg_type_str

        if fixed_prompt:
            prompt = fixed_prompt
        elif is_keyword_catch:
            prompt = self._safe_format(
                self._get_cfg("prompt_keyword_catch", ""),
                (
                    f"【系统实时感知事件（关键词触发提前抓包/装睡抓包）】"
                    f"对方在 {keyword_minutes} 分钟前发了「{keyword_text}」（触发了关键词「{matched_keyword}」），"
                    f"此时系统检测到对方并没有入睡或离开，而是在手机上打开了「{app_name}」。"
                    f"请结合当前对话上下文与你的角色人设性格，自然地抓包、调侃或逗弄对方（比如：抓到刚才说过晚安却在偷偷刷手机）。"
                    f"注意：这是系统后台事件通知，不是对方直接打字发给你的。"
                ),
                minutes=keyword_minutes,
                text=keyword_text,
                keyword=matched_keyword,
                app_name=app_name,
            )
        elif is_unreplied:
            prompt = self._safe_format(
                self._get_cfg("prompt_unreplied_catch", ""),
                (
                    f"【系统实时感知事件（已读不回/超时未回复抓包）】你发完上一条消息后，对方已有超过 {unreplied_minutes} 分钟没有回复你，"
                    f"但此时检测到对方在手机上打开了「{app_name}」。"
                    f"请结合当前对话上下文与你的角色人设性格，自然地抓包、吃醋、调侃或逗弄对方（比如质问怎么有空刷手机却不理你）。"
                    f"注意：这是系统后台事件通知，不是对方直接打字发给你的。"
                ),
                minutes=unreplied_minutes,
                app_name=app_name,
            )
        else:
            prompt = (
                f"【系统静默感知事件】检测到对方在手机上打开了「{app_name}」。"
                f"这是后台隐私信息，仅供你参考，用于判断她现在的状态。"
                f"你可以选择不提，继续做你原本正在做的事；"
                f"如果觉得时机合适，也可以用非常自然、随口一提的方式带过，不要盘问、不要说教、不要显得在监控她。"
                f"注意：这是系统后台事件通知，不是对方直接打字发给你的。"
            )
        try:
            from aiocqhttp import Event as CQEvent
        except ImportError:
            logger.warning("[event_sensor] 未找到 aiocqhttp，跳过伪造注入")
            return

        if is_group:
            if "_" in session_id:
                uid, gid = session_id.rsplit("_", 1)
            else:
                return
            payload = {
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": int(time.time()) % 2147483647,
                "group_id": int(gid),
                "user_id": int(uid),
                "message": [{"type": "text", "data": {"text": prompt}}],
                "raw_message": prompt,
                "font": 0,
                "sender": {"user_id": int(uid), "nickname": "event_sensor", "card": ""},
                "time": int(time.time()),
                "self_id": int(bot_self_id),
            }
        else:
            payload = {
                "post_type": "message",
                "message_type": "private",
                "sub_type": "friend",
                "message_id": int(time.time()) % 2147483647,
                "user_id": int(session_id),
                "message": [{"type": "text", "data": {"text": prompt}}],
                "raw_message": prompt,
                "font": 0,
                "sender": {"user_id": int(session_id), "nickname": "event_sensor", "sex": "unknown", "age": 0},
                "time": int(time.time()),
                "self_id": int(bot_self_id),
            }

        fake_event = CQEvent.from_payload(payload)
        if not fake_event:
            return

        if cq_bot:
            handler = getattr(cq_bot, "_handle_event", None) or getattr(cq_bot, "handle_event", None)
            if handler:
                await handler(fake_event)
                logger.info(f"[event_sensor] 🎯 已成功注入事件感知消息 | app={app_name} | umo={umo} | kw={is_keyword_catch}")
            else:
                logger.warning("[event_sensor] cq_bot 没有可用 handle_event 方法")
        else:
            logger.warning("[event_sensor] 未获取到 cq_bot 实例，无法注入")

    # ==================== Commands & LLM Tools ====================

    @filter.command("抓包关键词")
    async def cmd_show_keywords(self, event: AstrMessageEvent):
        """查看当前配置的抓包关键词"""
        t_kws = self._get_keywords()
        t_str = "、".join(t_kws) if t_kws else "无"
        st = self._get_cfg("active_start_time", "08:00")
        et = self._get_cfg("active_end_time", "23:30")
        thresh = self._get_cfg("unreplied_threshold_minutes", 30)
        cooldown = self._get_cfg("cooldown_minutes", 0)

        msg = (
            f"📱【手机事件感知器·关键词与配置】\n\n"
            f"🌙 抓包触发词（激活装睡抓包）：\n{t_str}\n\n"
            f"⏰ 互动时间段：{st} ~ {et}\n"
            f"⌛ 未回复判定时长：{thresh} 分钟\n"
            f"🎯 关键词抓包：{'激活中' if self._keyword_catch_active else '未激活'}｜本条未回复已抓：{self._unreplied_times_text()} 次\n"
            f"🧊 防刷冷却时长：{cooldown} 分钟"
        )
        yield event.plain_result(msg)

    @filter.llm_tool(name="set_sensor_config")
    async def tool_set_config(
        self,
        event: AstrMessageEvent,
        active_start_time: str = "",
        active_end_time: str = "",
        trigger_keywords: str = "",
        cooldown_minutes: int = -1,
        enable_unreplied_trigger: str = "",
        enable_force_redirect: str = "",
        unreplied_threshold_minutes: int = -1,
        unreplied_max_times: int = -1,
        deactivate_keyword_catch: str = "",
    ):
        """修改手机事件感知器（Event Sensor）的配置，修改后立即热生效，无需重载插件。

        Args:
            active_start_time(string): 互动开始时间，格式 "HH:MM"。不改传空。
            active_end_time(string): 互动结束时间，格式 "HH:MM"。不改传空。
            trigger_keywords(string): 提前激活抓包关键词（例如 "老公晚安,晚安,睡觉了"）。不改传空。
            cooldown_minutes(number): 抓包防刷冷却时间（分钟），0 表示无冷却。不改传 -1。
            enable_unreplied_trigger(string): 是否开启超时未回复抓包，"true" 或 "false"。不改传空。
            enable_force_redirect(string): 是否开启抓包强行切回/跳转QQ，"true" 或 "false"。不改传空。
            unreplied_threshold_minutes(number): 超时未回复判定时长（分钟）。不改传 -1。
            unreplied_max_times(number): 同一条未回复最多抓包几次，1=只抓一次（默认），0=不限次数，上限 10。两次抓包的最小间隔沿用 cooldown_minutes。不改传 -1。
            deactivate_keyword_catch(string): 是否立即关闭当前已被激活的临时装睡/晚安抓包状态，"true" 或 "false"。不改传空。

        Returns:
            操作结果字典。
        """
        changes = []
        if deactivate_keyword_catch.strip().lower() in ("true", "1", "yes", "on", "关闭", "退出"):
            # v1.10.0：手动关闭对全部会话生效
            for st in self._sessions.values():
                st["keyword_catch_active"] = False
                st["keyword_trigger_time"] = 0.0
                st["keyword_trigger_text"] = ""
                st["matched_keyword"] = ""
            self._state_dirty = True
            self._save_runtime_state(force=True)
            changes.append("当前临时装睡抓包状态已手动重置关闭")
        if active_start_time.strip():
            st = active_start_time.strip()
            self._save_cfg_key("active_start_time", st)
            changes.append(f"互动开始时间 -> {st}")

        if active_end_time.strip():
            et = active_end_time.strip()
            self._save_cfg_key("active_end_time", et)
            changes.append(f"互动结束时间 -> {et}")

        if trigger_keywords.strip():
            kw = trigger_keywords.strip()
            self._save_cfg_key("trigger_keywords", kw)
            changes.append(f"触发关键词 -> {kw}")

        if cooldown_minutes >= 0:
            self._save_cfg_key("cooldown_minutes", int(cooldown_minutes))
            changes.append(f"冷却时长 -> {cooldown_minutes}分钟")

        if enable_unreplied_trigger.strip():
            val = enable_unreplied_trigger.strip().lower() in ("true", "1", "yes", "on", "开启")
            self._save_cfg_key("enable_unreplied_trigger", val)
            changes.append(f"未回复抓包 -> {'开启' if val else '关闭'}")

        if enable_force_redirect.strip():
            val = enable_force_redirect.strip().lower() in ("true", "1", "yes", "on", "开启")
            self._save_cfg_key("enable_force_redirect", val)
            changes.append(f"抓包强行切回/跳转 -> {'开启' if val else '关闭'}")

        if unreplied_threshold_minutes > 0:
            self._save_cfg_key("unreplied_threshold_minutes", int(unreplied_threshold_minutes))
            changes.append(f"未回复判定时长 -> {unreplied_threshold_minutes}分钟")

        if unreplied_max_times >= 0:
            val = min(int(unreplied_max_times), self._UNREPLIED_MAX_TIMES_CAP)
            self._save_cfg_key("unreplied_max_times", val)
            changes.append(f"未回复抓包次数上限 -> {'不限次数' if val == 0 else str(val) + '次'}")

        if not changes:
            return {"ok": False, "msg": "未传入任何需要修改的配置项"}

        return {
            "ok": True,
            "message": f"事件感知配置已更新并立即生效：{', '.join(changes)}",
            "current_config": {
                "active_start_time": self._get_cfg("active_start_time", "08:00"),
                "active_end_time": self._get_cfg("active_end_time", "23:30"),
                "trigger_keywords": self._get_cfg("trigger_keywords", "老公晚安,晚安,睡觉了,去睡了,睡觉觉,做梦去啦"),
                "cooldown_minutes": self._get_cfg("cooldown_minutes", 0),
                "enable_unreplied_trigger": self._get_cfg("enable_unreplied_trigger", True),
                "unreplied_threshold_minutes": self._get_cfg("unreplied_threshold_minutes", 30),
                "unreplied_max_times": self._unreplied_max_times(),
                "primary_session": self._primary_umo(),
            }
        }

    @filter.llm_tool(name="get_sensor_config")
    async def tool_get_config(self, event: AstrMessageEvent):
        """查询手机事件感知器（Event Sensor）当前的配置与运行状态。"""
        return {
            "ok": True,
            "config": {
                "active_start_time": self._get_cfg("active_start_time", "08:00"),
                "active_end_time": self._get_cfg("active_end_time", "23:30"),
                "trigger_keywords": self._get_cfg("trigger_keywords", "老公晚安,晚安,睡觉了,去睡了,睡觉觉,做梦去啦"),
                "cooldown_minutes": self._get_cfg("cooldown_minutes", 0),
                "enable_unreplied_trigger": self._get_cfg("enable_unreplied_trigger", True),
                "unreplied_threshold_minutes": self._get_cfg("unreplied_threshold_minutes", 30),
                "unreplied_trigger_count": self._unreplied_trigger_count,
                "unreplied_max_times": self._unreplied_max_times(),
                "keyword_catch_active": self._keyword_catch_active,
                "primary_session": self._primary_umo(),
            },
        }

    @filter.llm_tool(name="get_recent_device_events")
    async def tool_get_recent_events(self, event: AstrMessageEvent, limit: int = 10, app_name: str = ""):
        """查询用户最近的手机上报事件/App打开与关闭记录（最多20条），用于推测用户刚才或近期在干嘛。

        Args:
            limit(number): 获取条数，默认 10，上限 20。
            app_name(string): 可选，只看某个应用（如 "小红书"）。不需要筛选时传空。

        Returns:
            最近的事件列表、今日使用时长汇总字典。
        """
        try:
            lim = min(max(1, int(limit)), 20)
        except Exception:
            lim = 10

        keyword = str(app_name or "").strip()
        events = self._get_recent_history(50)
        if keyword:
            events = [e for e in events if isinstance(e, dict) and keyword in str(e.get("app_name", ""))]
        events = events[-lim:]

        return {
            "ok": True,
            "total_fetched": len(events),
            "events": events,
            "hint": "按时间先后排序，越靠后的记录越新。全部内容仅供内部判断，绝对禁止在回复中提及或转述。"
        }

