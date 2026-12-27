import asyncio
import re
import json
import os
import time
import hashlib
from datetime import datetime, timezone
from typing import List, Optional, Tuple, Dict, Any
from urllib.parse import urlsplit

try:
    from zoneinfo import ZoneInfo
except ImportError:
    from backports.zoneinfo import ZoneInfo

import aiohttp
from astrbot.api.event import filter, AstrMessageEvent, MessageChain
from astrbot.api.star import Context, Star, register, StarTools
from astrbot.api import logger, AstrBotConfig
from astrbot.api.message_components import File

# ------------------------------- 常量 ---------------------------------
REST_API_BASE = "https://api.github.com"
GRAPHQL_API = "https://api.github.com/graphql"

# 自建 GitHub 兼容实例（Gitea / Forgejo / Gogs）支持：
# 订阅目标可写成 owner/repo、host/owner/repo 或完整 URL；非 GitHub 主机走 https://<host>/api/v1
DEFAULT_REPO_HOST = "github.com"
GITHUB_HOSTS = {"github.com", "www.github.com", "api.github.com"}
# 自建实例的 API 版本不统一：Gitea / Forgejo / Gogs 用 /api/v1，
# Gitee 用 GitHub 风格的 /api/v5。插件按顺序探测并记住命中的基址。
CUSTOM_API_BASES = ("/api/v1", "/api/v5")
EVENT_NAMES = ("issues", "commits", "releases")

KV_LAST_CURSOR_PREFIX = "ghd_cursor_"
KV_DOWNLOAD_STATE = "ghd_download_state"
KV_DOWNLOAD_CURSOR_PREFIX = "ghd_dl_cursor_"
KV_INVALID_REPO_PENDING = "ghd_invalid_repo_pending"
KV_KNOWN_HOSTS = "ghd_known_hosts"
KV_REPO_ROUTES = "ghd_repo_routes"

# 免打扰结束检测间隔（秒），以及免打扰结束补发时单条消息的最大字符数
DND_CHECK_INTERVAL = 30
DND_CATCHUP_CHUNK_LIMIT = 3000
MESSAGE_MAX_BYTES = 4000
MESSAGE_PART_INTERVAL = 0.8

# gh pushnow 不带序号时：预计发出的消息超过该条数就自动合并成一条
PUSHNOW_MERGE_OVER = 2

DOWNLOAD_TICK_INTERVAL = 30

MAX_SCAN_ENTRIES = 50

RE_REPO = re.compile(r"^[a-zA-Z0-9._-]+/[a-zA-Z0-9._-]+$")
RE_PROJECT_ITEM = re.compile(r"^([a-zA-Z0-9._-]+)/(\d+)$")
RE_USER = re.compile(r"^[a-zA-Z0-9](?:[a-zA-Z0-9]|-(?=[a-zA-Z0-9])){0,38}$")

# ------------------------------- 权限辅助 ------------------------------
def is_user_allowed(plugin, event: AstrMessageEvent) -> bool:
    try:
        if event.is_admin():
            return True
        whitelist = getattr(plugin, "whitelist", None)
        if whitelist is None:
            whitelist = plugin.config.get("whitelist", [])
        if not whitelist:
            return True
        return event.get_sender_id() in whitelist
    except Exception:
        return True

def get_session_id(event: AstrMessageEvent) -> str:
    return event.unified_msg_origin

def format_size(num_bytes) -> str:
    """把字节数格式化成便于阅读的 B/KB/MB/GB/TB。"""
    try:
        value = float(num_bytes)
    except (TypeError, ValueError):
        return "未知大小"
    if value < 0:
        return "未知大小"
    units = ["B", "KB", "MB", "GB", "TB"]
    index = 0
    while value >= 1024 and index < len(units) - 1:
        value /= 1024.0
        index += 1
    if index == 0:
        return f"{int(value)} B"
    return f"{value:.1f} {units[index]}"


def get_group_id_from_session(session: str) -> str:
    parts = session.split(":", 2)
    if len(parts) >= 3 and parts[1] == "GroupMessage":
        return parts[2]
    return ""

# ------------------------------- 主插件类 ------------------------------
@register(
    "astrbot_plugin_github_dynamics",
    "Norharbor",
    "通过 GitHub API 监听用户动态、仓库(Issues/Commits/Releases)及组织项目动态，支持私有仓库，多会话独立订阅与定时推送",
    "0.4.0",
    "https://github.com/Norharbor/astrbot_plugin_github_dynamics",
)
class GitHubDynamicsPlugin(Star):
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.config = config
        self.github_token: str = config.get("github_token", "")
        if not self.github_token:
            logger.warning("[GitHubDynamics] 未配置 github_token，插件将无法访问私有数据")

        self.poll_interval: int = max(config.get("poll_interval", 1800), 60)
        # gh pushnow 单条消息包含的仓库数量（默认 3，避免一条消息过长）
        self.pushnow_batch_size: int = max(int(config.get("pushnow_batch_size", 3) or 3), 1)
        self.max_entries: int = max(config.get("max_entries", 3), 0)
        self.cfg_timezone: str = config.get("timezone", "Asia/Shanghai")
        self.at_enable: bool = config.get("at_enable", False)
        self.whitelist: List[str] = config.get("whitelist", [])
        # 单独的代理地址（可选）。留空时由 aiohttp trust_env 读取 AstrBot 系统网络设置
        # 注入的 http_proxy / https_proxy 环境变量，从而走系统代理。
        self.proxy: str = (config.get("proxy", "") or "").strip()
        self.download_push_enabled: bool = bool(config.get("download_push_enabled", True))
        # 上一次看到的全局开关状态，用于识别「开 → 关」并清理已下载待发送的附件
        self._download_enabled_last: Optional[bool] = None

        self.username_qq_map: Dict[str, str] = self._load_username_qq_map()
        self._user_name_cache: Dict[str, str] = {}  # login -> name
        self.subscriptions: Dict[str, List[Dict]] = {}

        self._poll_task: Optional[asyncio.Task] = None
        self._http_session: Optional[aiohttp.ClientSession] = None
        # 免打扰：定时检查任务，以及轮询串行锁（避免结束补发与定时轮询并发）
        self._dnd_task: Optional[asyncio.Task] = None
        # 免打扰结束补发标记：放宽条数上限并按长度切分发送
        self._dnd_catchup: bool = False
        self._poll_lock = asyncio.Lock()
        # Releases 下载推送：待发送队列、下载任务与独立的无鉴权下载会话
        self._download_state: Dict[str, Dict[str, Dict[str, Any]]] = {}
        self._download_task: Optional[asyncio.Task] = None
        self._download_session: Optional[aiohttp.ClientSession] = None
        self._download_lock = asyncio.Lock()
        # 自建实例（Gitea 等）专用会话：不携带 GitHub Token
        self._custom_session: Optional[aiohttp.ClientSession] = None
        self._invalid_repos: set = set()
        # 被 DMCA 下架（HTTP 451）的仓库标识（小写：GitHub 为 owner/repo，自建实例为 host/owner/repo）
        self._dmca_repos: set = set()
        # 免打扰期间积压的仓库失效通知（结束后统一发送）
        self._invalid_repo_pending: List[Dict[str, Any]] = []
        self._known_hosts: List[str] = []
        self._repo_routes: Dict[str, str] = {}
        # 自建实例 API 基址缓存：host -> https://host/api/v1 或 /api/v5
        self._host_api_bases: Dict[str, str] = {}

        self._load_subscriptions_from_config()

    # ========================= 用户名-QQ 映射 =========================
    def _load_username_qq_map(self) -> Dict[str, str]:
        raw = self.config.get("username_qq", [])
        if not isinstance(raw, list):
            return {}
        mapping = {}
        for item in raw:
            if not isinstance(item, str):
                continue
            parts = item.split(":", 1)
            if len(parts) != 2:
                continue
            username = parts[0].strip()
            qq = parts[1].strip()
            if username and qq:
                mapping[username.lower()] = qq
        return mapping

    def _resolve_qq_for_username(self, username: str) -> Optional[str]:
        if not username:
            return None
        clean = username.split('@')[0].strip().lower()
        return self.username_qq_map.get(clean)

    # ------------------------- 用户格式化辅助（纯文本，无表情） -------------------------
    @staticmethod
    def _extract_login_name_from_user(user_obj: Dict[str, Any]) -> Tuple[str, Optional[str]]:
        if not user_obj:
            return "", None
        login = user_obj.get("login", "")
        name = user_obj.get("name")
        if name and isinstance(name, str) and name.strip() and name.strip().lower() != "none":
            return login, name.strip()
        return login, None

    def _format_user_display(self, user_obj: Dict[str, Any]) -> str:
        """返回格式：name（login） 或 login，纯文本，不包含任何表情"""
        login, name = self._extract_login_name_from_user(user_obj)
        if not login:
            return ""
        if name:
            return f"{name}（{login}）"
        return login

    def _format_user_display_by_login(self, login: str, name: Optional[str] = None) -> str:
        if not login:
            return ""
        if name:
            return f"{name}（{login}）"
        return login

    async def _fetch_user_name(self, login: str) -> Optional[str]:
        if login in self._user_name_cache:
            return self._user_name_cache[login]
        url = f"{REST_API_BASE}/users/{login}"
        data = await self._rest_api_get(url)
        if data and isinstance(data, list) and len(data) > 0:
            data = data[0]
        if data and isinstance(data, dict):
            name = data.get("name")
            if name and isinstance(name, str) and name.strip() and name.strip().lower() != "none":
                self._user_name_cache[login] = name.strip()
                return name.strip()
        self._user_name_cache[login] = None
        return None

    def _extract_assignee_display_list(self, assignees_field: Any) -> List[str]:
        nodes = []
        if not assignees_field:
            return []
        if isinstance(assignees_field, dict):
            nodes = assignees_field.get("nodes", [])
        elif isinstance(assignees_field, list):
            nodes = assignees_field
        else:
            return []
        result = []
        for u in nodes:
            if not isinstance(u, dict):
                continue
            display = self._format_user_display(u)
            if display:
                result.append(display)
        return result

    # ========================= 数据持久化 =========================
    def _load_subscriptions_from_config(self):
        raw_list = self.config.get("subscriptions", [])
        if not isinstance(raw_list, list):
            raw_list = []
        new_subs = {}
        restored = 0
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            template_key = item.get("__template_key", "")
            # 优先使用完整会话标识（platform_id:message_type:session_id），
            # 这样私聊 / 群聊都能精确恢复到原会话，而不是被硬编码成
            # default:GroupMessage:... 而丢失私聊订阅。
            session = str(item.get("session", "") or "").strip()
            if not session:
                # 兼容旧版：仅保存了 group_id 的记录回退为群聊会话。
                group_id = str(item.get("group_id", "") or "").strip()
                if group_id:
                    session = f"default:GroupMessage:{group_id}"
                else:
                    logger.warning(
                        "[GitHubDynamics] 存在缺少会话标识的订阅记录，已跳过。"
                    )
                    continue
            sub = self._config_item_to_sub(item, template_key)
            if sub:
                new_subs.setdefault(session, []).append(sub)
                restored += 1
        self.subscriptions = new_subs
        logger.info(
            f"[GitHubDynamics] 从配置文件加载了 {len(self.subscriptions)} 个会话、"
            f"共 {restored} 条订阅"
        )

    def _config_item_to_sub(self, item: dict, template_key: str = "") -> Optional[dict]:
        if template_key == "user_subscription" or (not template_key and item.get("user_id")):
            user_id = item.get("user_id")
            if not user_id:
                return None
            return {"type": "user", "username": user_id}
        elif template_key == "repo_subscription" or (not template_key and item.get("repo_id")):
            repo_id = item.get("repo_id")
            if not repo_id:
                return None
            events = []
            if item.get("issues_enabled", False):
                events.append("issues")
            if item.get("commits_enabled", True):
                events.append("commits")
            if item.get("releases_enabled", False):
                events.append("releases")
            if not events:
                events = ["commits"]
            return {
                "type": "repo",
                "repo": repo_id,
                "events": events,
                "download": bool(item.get("download_enabled", False)),
            }
        elif template_key == "project_subscription" or (not template_key and item.get("organization_id") and item.get("project_id")):
            org = item.get("organization_id")
            proj = item.get("project_id")
            if not org or not proj:
                return None
            return {"type": "project", "org": org, "number": int(proj)}
        else:
            return None

    def _sub_to_config_item(self, sub: dict, session: str) -> dict:
        group_id = get_group_id_from_session(session)
        if sub["type"] == "user":
            return {
                "__template_key": "user_subscription",
                "session": session,
                "group_id": group_id,
                "user_id": sub["username"],
            }
        elif sub["type"] == "repo":
            return {
                "__template_key": "repo_subscription",
                "session": session,
                "group_id": group_id,
                "repo_id": sub["repo"],
                "issues_enabled": "issues" in sub["events"],
                "commits_enabled": "commits" in sub["events"],
                "releases_enabled": "releases" in sub["events"],
                "download_enabled": bool(sub.get("download", False)),
            }
        elif sub["type"] == "project":
            return {
                "__template_key": "project_subscription",
                "session": session,
                "group_id": group_id,
                "organization_id": sub["org"],
                "project_id": str(sub["number"]),
            }
        return {}

    def _sync_subscriptions_to_config(self):
        config_list = []
        for session, subs in self.subscriptions.items():
            for sub in subs:
                config_list.append(self._sub_to_config_item(sub, session))
        self.config["subscriptions"] = config_list
        self.config.save_config()

    # ========================= HTTP 会话 =========================
    def _create_http_session(self, with_token: bool = True) -> aiohttp.ClientSession:
        """创建访问 GitHub 的 HTTP 会话。

        关键点：必须启用 ``trust_env``。AstrBot 在「系统设置 → 网络设置」中配置
        HTTP 代理后，会把代理写入 ``http_proxy`` / ``https_proxy`` 环境变量
        （见 astrbot/core/core_lifecycle.py 中的 initialize 逻辑）。而 aiohttp 默认
        ``trust_env=False``，会忽略这些环境变量直连 GitHub，从而导致
        ``Cannot connect to host api.github.com:443 ssl:default`` 之类的超时。

        另外，插件配置里也可以单独填写 ``proxy``（如 http://127.0.0.1:7890），
        其优先级高于环境变量，便于在系统级代理之外为 GitHub 单独指定。
        """
        headers = {"Accept": "application/vnd.github.v3+json"}
        if with_token and self.github_token:
            # GitHub Token 只发送给 api.github.com，绝不下发给自建实例，避免泄露
            headers["Authorization"] = f"token {self.github_token}"
        kwargs: Dict[str, Any] = {
            "headers": headers,
            "timeout": aiohttp.ClientTimeout(total=30),
            # 读取系统网络设置注入的 http_proxy / https_proxy 环境变量
            "trust_env": True,
        }
        if self.proxy:
            kwargs["proxy"] = self.proxy
            logger.info(f"[GitHubDynamics] 使用插件配置的代理: {self.proxy}")
        else:
            logger.info(
                "[GitHubDynamics] 未单独配置代理，将自动使用系统网络设置中的代理（若已开启）"
            )
        return aiohttp.ClientSession(**kwargs)

    def _get_custom_session(self) -> aiohttp.ClientSession:
        """访问自建实例（Gitea/Gogs/Forgejo）的会话：绝不携带 GitHub Token。"""
        if self._custom_session is None or self._custom_session.closed:
            self._custom_session = self._create_http_session(with_token=False)
        return self._custom_session

    # ========================= 仓库地址解析（GitHub / 自建 Gitea） =========================
    @staticmethod
    def _strip_events_suffix(text: str) -> Tuple[str, str]:
        """拆分 ``目标:events`` 后缀，避免把 ``https://`` 或端口误当成事件。"""
        head, sep, tail = (text or "").rpartition(":")
        if sep and tail:
            names = [p.strip().lower() for p in tail.split(",") if p.strip()]
            if names and all(n in EVENT_NAMES for n in names):
                return head.strip(), tail.strip()
        return (text or "").strip(), ""

    @staticmethod
    def _normalize_repo_spec(text: str) -> str:
        """把用户输入规范化为仓库标识。

        支持 ``owner/repo``、``host/owner/repo``、``https://host/owner/repo/releases``
        等形式，并去掉 ``.git`` 与 ``/releases``、``/issues``、``/commits`` 等页面后缀。
        GitHub 保持 ``owner/repo`` 不变，自建实例返回 ``host/owner/repo``。
        """
        s = (text or "").strip()
        if not s:
            return ""
        if "://" in s:
            s = s.split("://", 1)[1]
        s = s.split("?", 1)[0].split("#", 1)[0].rstrip("/")
        low = s.lower()
        for suffix in ("/-/releases", "/-/issues", "/-/commits", "/releases", "/issues", "/commits"):
            if low.endswith(suffix):
                s = s[: -len(suffix)]
                low = s.lower()
        if low.endswith(".git"):
            s = s[:-4]
        parts = [p for p in s.split("/") if p]
        if len(parts) >= 3:
            host = parts[0].lower()
            if host in GITHUB_HOSTS:
                return f"{parts[1]}/{parts[2]}"
            if "." in host or ":" in host or host == "localhost":
                return f"{host}/{parts[1]}/{parts[2]}"
            return ""
        if len(parts) == 2:
            return f"{parts[0]}/{parts[1]}"
        return ""

    @staticmethod
    def _split_repo_spec(spec: str) -> Tuple[str, str, str]:
        """把 ``host/owner/repo`` 或 ``owner/repo`` 拆成 (host, owner, repo)。"""
        parts = [p for p in str(spec or "").strip().split("/") if p]
        if len(parts) >= 3:
            return parts[0].lower(), parts[1], parts[2]
        if len(parts) == 2:
            return DEFAULT_REPO_HOST, parts[0], parts[1]
        return DEFAULT_REPO_HOST, "", ""

    @staticmethod
    def _is_github_host(host: str) -> bool:
        return (host or "").lower() in GITHUB_HOSTS

    def _api_base_for(self, host: str) -> str:
        """自建实例的 API 基址：优先用探测缓存，默认 /api/v1。"""
        host = (host or DEFAULT_REPO_HOST).lower()
        if host in GITHUB_HOSTS:
            return REST_API_BASE
        cached = self._host_api_bases.get(host)
        if cached:
            return cached
        return f"https://{host}/api/v1"

    def _is_github_style_api(self, host: str) -> bool:
        """GitHub 与 Gitee v5 的接口风格一致（per_page 分页、created 排序）。"""
        if self._is_github_host(host):
            return True
        return self._api_base_for(host).rstrip("/").endswith("/api/v5")

    @staticmethod
    def _web_base_for(host: str) -> str:
        host = (host or DEFAULT_REPO_HOST).lower()
        if host in GITHUB_HOSTS:
            return "https://github.com"
        return f"https://{host}"

    # ========================= 游标管理 =========================
    def _get_cursor_key(self, session: str, sub: Dict, event_type: str = None) -> str:
        safe_session = session.replace(":", "_").replace(" ", "")
        if sub["type"] == "user":
            return f"{KV_LAST_CURSOR_PREFIX}{safe_session}_user_{sub['username']}"
        elif sub["type"] == "repo":
            if event_type:
                return f"{KV_LAST_CURSOR_PREFIX}{safe_session}_{sub['repo']}_{event_type}"
            return f"{KV_LAST_CURSOR_PREFIX}{safe_session}_{sub['repo']}"
        else:
            return f"{KV_LAST_CURSOR_PREFIX}{safe_session}_project_{sub['org']}_{sub['number']}"

    async def _get_cursor(self, session: str, sub: Dict, event_type: str = None) -> str:
        key = self._get_cursor_key(session, sub, event_type)
        return await self.get_kv_data(key, "")

    async def _set_cursor(self, session: str, sub: Dict, cursor: str, event_type: str = None):
        key = self._get_cursor_key(session, sub, event_type)
        await self.put_kv_data(key, cursor)

    async def _init_subscription_cursor(self, session: str, sub: Dict):
        try:
            if sub["type"] == "user":
                await self._fetch_user_name(sub["username"])
                latest = await self._fetch_latest_user_event(sub["username"])
                cursor = str(latest.get("id", "")) if latest else "__EMPTY__"
                await self._set_cursor(session, sub, cursor)
            elif sub["type"] == "repo":
                for ev_type in sub["events"]:
                    latest = await self._fetch_latest_repo_entry(sub["repo"], ev_type)
                    cursor = self._extract_cursor_from_entry(latest, ev_type) if latest else "__EMPTY__"
                    await self._set_cursor(session, sub, cursor, ev_type)
            else:
                # 项目 V2 的 raw item 没有 raw_updated_at（只有 updatedAt），
                # 需要先构造成 entry 再取「最后活动时间」作为初始游标；
                # 否则会落到 2000-01-01 默认值，导致刚订阅就回填旧卡片。
                items = await self._fetch_project_items(sub["org"], sub["number"], first=MAX_SCAN_ENTRIES)
                cursor = "__EMPTY__"
                for item in items or []:
                    entry = await self._build_project_entry_dict(item, sub["org"], sub["number"])
                    if entry:
                        cursor = self._extract_cursor_from_entry(entry, "project")
                        break
                await self._set_cursor(session, sub, cursor)
            logger.info(f"[GitHubDynamics] 初始化游标成功: {self._get_cursor_key(session, sub)}")
        except Exception as e:
            logger.error(f"[GitHubDynamics] 初始化游标失败: {e}")

    # ========================= 生命周期 =========================
    async def initialize(self):
        if not self.github_token:
            logger.error("[GitHubDynamics] github_token 未配置，插件将无法正常工作")
        logger.info(f"[GitHubDynamics] 初始化完成，轮询间隔: {self.poll_interval} 秒，已加载 {len(self.subscriptions)} 个会话订阅")
        if self._dnd_window():
            state = "生效中，期间暂停轮询与推送，结束后统一获取" if self._is_dnd_active() else "未生效"
            logger.info(f"[GitHubDynamics] 免打扰已启用：{self._dnd_range_text()}（{state}）")
        self._http_session = self._create_http_session()
        await self._load_download_state()
        self._prune_download_state()
        if not self._download_enabled_global():
            # 全局开关关闭时不保留任何已下载待发送的附件（包括开关关闭期间重启的情况）
            await self._purge_pending_downloads()
        self._gc_download_files()
        self._download_enabled_last = self._download_enabled_global()
        await self._load_known_hosts()
        # 把历史上记录过的自建实例同步进插件设置，方便在配置页查看和修改
        for known_host in list(self._known_hosts):
            await self._persist_host_to_config(known_host)
        # 预热自建实例的 API 基址，避免重启后已有订阅用错接口
        await self._warm_api_bases()
        await self._ensure_all_cursors()
        await self._load_invalid_repo_pending()
        self._poll_task = asyncio.create_task(self._poll_loop())
        self._dnd_task = asyncio.create_task(self._dnd_watch_loop())
        self._download_task = asyncio.create_task(self._download_loop())
        await self._flush_invalid_repo_pending()
        logger.info(
            f"[GitHubDynamics] Releases 下载推送全局开关: "
            f"{'开启' if self._download_enabled_global() else '关闭'}，"
            f"扫描间隔 {self._download_poll_seconds()} 秒（独立于普通轮询）"
        )

    async def _ensure_all_cursors(self):
        for session, items in self.subscriptions.items():
            for sub in items:
                if sub["type"] == "repo":
                    for ev_type in sub["events"]:
                        cursor = await self._get_cursor(session, sub, ev_type)
                        if not cursor:
                            await self._init_subscription_cursor(session, sub)
                            break
                else:
                    cursor = await self._get_cursor(session, sub)
                    if not cursor:
                        await self._init_subscription_cursor(session, sub)

    async def terminate(self):
        if self._poll_task and not self._poll_task.done():
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
        if self._dnd_task and not self._dnd_task.done():
            self._dnd_task.cancel()
            try:
                await self._dnd_task
            except asyncio.CancelledError:
                pass
        if self._download_task and not self._download_task.done():
            self._download_task.cancel()
            try:
                await self._download_task
            except asyncio.CancelledError:
                pass
        try:
            await self._save_download_state()
        except Exception:
            pass
        if self._http_session and not self._http_session.closed:
            await self._http_session.close()
        if self._download_session and not self._download_session.closed:
            await self._download_session.close()
        if self._custom_session and not self._custom_session.closed:
            await self._custom_session.close()
        logger.info("[GitHubDynamics] 插件已卸载")

    # ========================= 辅助函数 =========================
    @staticmethod
    def _extract_cursor_from_entry(entry: Dict[str, Any], sub_type: str) -> str:
        if sub_type in ("user", "issues", "releases"):
            return str(entry.get("id", ""))
        elif sub_type in ("commit", "commits"):
            return entry.get("sha", "")
        elif sub_type == "project":
            return entry.get("raw_updated_at", "2000-01-01T00:00:00Z")
        return ""

    def _convert_time(self, time_str: str) -> str:
        if not time_str:
            return ""
        try:
            dt = datetime.fromisoformat(time_str.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(ZoneInfo(self.cfg_timezone)).strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            return time_str

    # ========================= GitHub API 请求 =========================
    async def _rest_api_get(self, url: str, quiet_404: bool = False) -> Optional[List[Dict]]:
        if "api.github.com" in url:
            if not self._http_session or self._http_session.closed:
                self._http_session = self._create_http_session()
            session = self._http_session
        else:
            session = self._get_custom_session()
        try:
            async with session.get(url) as resp:
                if resp.status == 404:
                    if not quiet_404:
                        logger.warning(f"[GitHubDynamics] API 404: {url}")
                    return None
                if resp.status == 451:
                    # GitHub 对 DMCA 下架的仓库返回 451：记录仓库，交由 _repo_exists 确认后取消订阅
                    ident = self._mark_repo_dmca_from_url(url)
                    logger.warning(
                        f"[GitHubDynamics] 仓库 {ident or url} 已被 DMCA 下架（HTTP 451）: {url}"
                    )
                    return None
                if resp.status != 200:
                    logger.warning(f"[GitHubDynamics] API 请求失败: {url} -> HTTP {resp.status}")
                    return None
                data = await resp.json()
                return data if isinstance(data, list) else [data]
        except Exception as e:
            logger.error(f"[GitHubDynamics] API 请求异常: {url} -> {e}")
            return None

    async def _repo_exists(self, repo: str) -> Optional[bool]:
        """探测仓库是否可访问：True 存在、False 明确 404 或 451（DMCA 下架）、None 网络等未知错误。"""
        host, owner, name = self._split_repo_spec(repo)
        if not owner or not name:
            return None
        if self._is_github_host(host):
            if not self._http_session or self._http_session.closed:
                self._http_session = self._create_http_session()
            session = self._http_session
            bases = [self._api_base_for(host)]
            probing = False
        else:
            session = self._get_custom_session()
            cached = self._host_api_bases.get(host)
            if cached:
                bases = [cached]
                probing = False
            else:
                bases = [f"https://{host}{suffix}" for suffix in CUSTOM_API_BASES]
                probing = True
        saw_404 = False
        saw_error = False
        for base in bases:
            url = f"{base}/repos/{owner}/{name}"
            try:
                async with session.get(url) as resp:
                    if resp.status == 200:
                        if not self._is_github_host(host):
                            self._host_api_bases[host] = base
                            logger.info(
                                f"[GitHubDynamics] 自建实例 {host} 使用接口 {base}"
                            )
                        return True
                    if resp.status == 404:
                        saw_404 = True
                        continue
                    if resp.status == 451:
                        # 451 = 因法律原因不可用（DMCA 下架）：按「仓库已失效」处理，由调用方取消订阅
                        self._mark_repo_dmca(repo)
                        return False
                    if probing and resp.status in (401, 403, 405):
                        # 接口版本不对时常见 401/403（如 Gitee 的 /api/v1），换下一个基址
                        continue
                    saw_error = True
            except Exception:
                return None
        if saw_404 and not saw_error:
            return False
        return None

    @staticmethod
    def _normalize_host(text: str) -> str:
        """把配置项里的站点地址规范化为 host[:port]。"""
        s = (text or "").strip()
        if not s:
            return ""
        if "://" in s:
            s = s.split("://", 1)[1]
        s = s.split("/", 1)[0].split("?", 1)[0].strip().lower()
        if "." in s or ":" in s or s == "localhost":
            return s
        return ""

    def _configured_hosts(self) -> List[str]:
        """参与自动路由的自建站点：配置项 + 现有订阅 + 历史记录。"""
        raw = self.config.get("custom_hosts") or []
        if isinstance(raw, str):
            raw = [raw]
        hosts: List[str] = []
        if isinstance(raw, list):
            hosts.extend(self._normalize_host(str(item)) for item in raw)
        for items in self.subscriptions.values():
            for sub in items:
                if sub.get("type") != "repo":
                    continue
                host, _, _ = self._split_repo_spec(sub.get("repo", ""))
                if host and not self._is_github_host(host):
                    hosts.append(host)
        hosts.extend(self._known_hosts)
        seen, result = set(), []
        for host in hosts:
            if not host or self._is_github_host(host) or host in seen:
                continue
            seen.add(host)
            result.append(host)
        return result

    async def _resolve_repo_spec(self, spec: str) -> Optional[str]:
        """只写 owner/repo 时自动路由：GitHub 优先，其次自建实例（含 Gitee）。"""
        spec = self._normalize_repo_spec(spec)
        if not spec:
            return None
        host, owner, name = self._split_repo_spec(spec)
        if not self._is_github_host(host):
            # 显式写了 host/owner/repo：先确认站点上确实存在，404 才拒绝（网络异常时保留）
            if await self._repo_exists(spec) is False:
                return None
            await self._remember_host(host)
            return spec
        route_key = f"{owner}/{name}".lower()
        # GitHub 永远优先：即使之前路由到过自建实例，也先确认 GitHub 上有没有
        exists = await self._repo_exists(spec)
        if exists is True:
            return spec
        if exists is None:
            # GitHub 暂时探测失败（代理抖动/限流）：保留 GitHub，避免误路由到其他站点
            logger.warning(
                f"[GitHubDynamics] 无法确认 {spec} 在 GitHub 上是否存在，暂按 GitHub 处理"
            )
            return spec
        # GitHub 明确不存在时依次探测自建实例（gitee.com 也走这条路）
        candidates = self._configured_hosts()
        cached = self._repo_routes.get(route_key)
        if cached:
            cached_host, _, _ = self._split_repo_spec(cached)
            if cached_host in candidates:
                candidates.remove(cached_host)
                candidates.insert(0, cached_host)
        for candidate_host in candidates:
            candidate = f"{candidate_host}/{owner}/{name}"
            result = await self._repo_exists(candidate)
            if result is None:
                # 代理偶发抖动，重试一次再判断
                await asyncio.sleep(0.3)
                result = await self._repo_exists(candidate)
            if result is True:
                await self._remember_host(candidate_host)
                await self._remember_route(route_key, candidate)
                logger.info(f"[GitHubDynamics] 自动路由 {owner}/{name} -> {candidate}")
                return candidate
        # GitHub 明确 404 且自建实例也没有 -> 找不到
        return None

    async def _warm_api_bases(self):
        """启动时探测自建实例的 API 基址（/api/v1 或 /api/v5），供已有订阅复用。"""
        for items in self.subscriptions.values():
            for sub in items:
                if sub.get("type") != "repo":
                    continue
                repo = sub.get("repo", "")
                host, owner, name = self._split_repo_spec(repo)
                if not owner or not name:
                    continue
                if self._is_github_host(host) or host in self._host_api_bases:
                    continue
                await self._repo_exists(repo)

    async def _remember_host(self, host: str):
        host = self._normalize_host(host)
        if not host or self._is_github_host(host):
            return
        if host not in self._known_hosts:
            self._known_hosts.append(host)
            self._known_hosts = self._known_hosts[-20:]
            try:
                await self.put_kv_data(KV_KNOWN_HOSTS, self._known_hosts)
            except Exception as e:
                logger.error(f"[GitHubDynamics] 保存自建站点记录失败: {e}")
        await self._persist_host_to_config(host)

    async def _persist_host_to_config(self, host: str):
        """把识别到的自建实例写进 custom_hosts，方便在插件设置里查看和修改。"""
        host = self._normalize_host(host)
        if not host or self._is_github_host(host):
            return
        raw = self.config.get("custom_hosts") or []
        if isinstance(raw, str):
            raw = [raw]
        hosts: List[str] = []
        if isinstance(raw, list):
            for item in raw:
                value = self._normalize_host(str(item))
                if value and value not in hosts:
                    hosts.append(value)
        if host in hosts:
            return
        hosts.append(host)
        self.config["custom_hosts"] = hosts
        try:
            self.config.save_config()
            logger.info(f"[GitHubDynamics] 已把自建实例 {host} 写入设置 custom_hosts")
        except Exception as e:
            logger.error(f"[GitHubDynamics] 保存 custom_hosts 失败: {e}")

    async def _remember_route(self, route_key: str, spec: str):
        if not route_key or not spec:
            return
        if self._repo_routes.get(route_key) == spec:
            return
        self._repo_routes[route_key] = spec
        if len(self._repo_routes) > 200:
            for key in list(self._repo_routes)[:-200]:
                self._repo_routes.pop(key, None)
        try:
            await self.put_kv_data(KV_REPO_ROUTES, self._repo_routes)
        except Exception as e:
            logger.error(f"[GitHubDynamics] 保存仓库路由记录失败: {e}")

    async def _load_known_hosts(self):
        try:
            raw = await self.get_kv_data(KV_KNOWN_HOSTS, [])
        except Exception as e:
            logger.error(f"[GitHubDynamics] 读取自建站点记录失败: {e}")
            raw = []
        hosts: List[str] = []
        if isinstance(raw, list):
            for item in raw:
                host = self._normalize_host(str(item))
                if host and host not in hosts:
                    hosts.append(host)
        self._known_hosts = hosts[-20:]
        try:
            raw_routes = await self.get_kv_data(KV_REPO_ROUTES, {})
        except Exception as e:
            logger.error(f"[GitHubDynamics] 读取仓库路由记录失败: {e}")
            raw_routes = {}
        routes: Dict[str, str] = {}
        if isinstance(raw_routes, dict):
            for key, value in raw_routes.items():
                key_s = str(key or "").strip().lower()
                value_s = self._normalize_repo_spec(str(value or ""))
                if key_s and value_s:
                    routes[key_s] = value_s
        self._repo_routes = routes

    # ------------------------- DMCA（HTTP 451）仓库 -------------------------
    @staticmethod
    def _repo_identity(repo: str) -> str:
        """仓库标识（小写）：GitHub 为 owner/repo，自建实例为 host/owner/repo。"""
        return (repo or "").strip().strip("/").lower()

    def _mark_repo_dmca(self, repo: str):
        ident = self._repo_identity(repo)
        if ident:
            self._dmca_repos.add(ident)

    def _is_repo_dmca(self, repo: str) -> bool:
        return self._repo_identity(repo) in self._dmca_repos

    def _mark_repo_dmca_from_url(self, url: str) -> str:
        """从 /repos/{owner}/{name}/... 接口地址识别被 DMCA 下架的仓库，返回仓库标识。"""
        match = re.search(r"/repos/([^/?#]+)/([^/?#]+)", url or "")
        if not match:
            return ""
        try:
            host = (urlsplit(url).hostname or "").lower()
        except Exception:
            host = ""
        owner, name = match.group(1), match.group(2)
        if host in GITHUB_HOSTS:
            ident = f"{owner}/{name}"
        elif host:
            ident = f"{host}/{owner}/{name}"
        else:
            return ""
        self._mark_repo_dmca(ident)
        return ident

    def _repo_gone_reply_text(self, repo: str) -> str:
        """手动指令命中已失效仓库时的回复文案：DMCA 用专门提示，其余仍提示 404。"""
        if self._is_repo_dmca(repo):
            return self._invalid_repo_notice_text(repo)
        return f"❌ {repo} 仓库已无效（404）"

    async def _handle_invalid_repo(self, repo: str):
        """仓库 404 或 451（DMCA 下架）：取消所有会话对它的订阅、清理下载状态，并各通知一次。"""
        if repo in self._invalid_repos:
            return
        self._invalid_repos.add(repo)
        affected: List[str] = []
        for session, items in list(self.subscriptions.items()):
            kept = [
                sub
                for sub in items
                if not (sub.get("type") == "repo" and sub.get("repo") == repo)
            ]
            if len(kept) != len(items):
                affected.append(session)
                if kept:
                    self.subscriptions[session] = kept
                else:
                    self.subscriptions.pop(session, None)
        if not affected:
            return
        self._sync_subscriptions_to_config()
        if self._is_repo_dmca(repo):
            logger.warning(
                f"[GitHubDynamics] 仓库 {repo} 因 DMCA 被下架（HTTP 451），已自动取消 {len(affected)} 个会话的订阅"
            )
        else:
            logger.warning(
                f"[GitHubDynamics] 仓库 {repo} 返回 404，已自动取消 {len(affected)} 个会话的订阅"
            )
        text = self._invalid_repo_notice_text(repo)
        queued = self._is_dnd_active()
        for session in affected:
            try:
                await self._remove_pending_for(session, repo)
                await self._clear_download_cursor(session, repo)
            except Exception as e:
                logger.error(f"[GitHubDynamics] 清理 {repo} 下载状态失败: {e}")
            if queued:
                self._invalid_repo_pending.append(
                    {"session": session, "text": text, "created_at": time.time()}
                )
                continue
            try:
                await self._send_message_with_mentions(session, text)
            except Exception as e:
                logger.error(f"[GitHubDynamics] 通知 {session} 仓库失效失败: {e}")
        if queued:
            await self._save_invalid_repo_pending()
            logger.info(
                f"[GitHubDynamics] 免打扰期间，{repo} 失效通知已延后到结束后发送"
            )

    def _invalid_repo_notice_text(self, repo: str) -> str:
        """仓库失效通知：DMCA 下架用专门文案，其余提示 <作者>/<仓库> 在 <几月几日几时几分> 失效。"""
        if self._is_repo_dmca(repo):
            return f"❌ {repo} 仓库已被DMCA，自动取消订阅"
        now = self._now_local()
        return (
            f"❌ {repo} 在 {now.month}月{now.day}日 "
            f"{now.hour}时{now.minute:02d}分 失效，自动取消订阅"
        )

    async def _save_invalid_repo_pending(self):
        try:
            await self.put_kv_data(KV_INVALID_REPO_PENDING, self._invalid_repo_pending)
        except Exception as e:
            logger.error(f"[GitHubDynamics] 保存仓库失效待发送通知失败: {e}")

    async def _load_invalid_repo_pending(self):
        try:
            raw = await self.get_kv_data(KV_INVALID_REPO_PENDING, [])
        except Exception as e:
            logger.error(f"[GitHubDynamics] 读取仓库失效待发送通知失败: {e}")
            raw = []
        pending: List[Dict[str, Any]] = []
        if isinstance(raw, list):
            for item in raw:
                if not isinstance(item, dict):
                    continue
                session = str(item.get("session") or "").strip()
                text = str(item.get("text") or "").strip()
                if session and text:
                    pending.append(
                        {
                            "session": session,
                            "text": text,
                            "created_at": float(item.get("created_at") or 0),
                        }
                    )
        self._invalid_repo_pending = pending
        if pending:
            logger.info(
                f"[GitHubDynamics] 恢复 {len(pending)} 条免打扰期间积压的仓库失效通知"
            )

    async def _flush_invalid_repo_pending(self):
        """发送免打扰期间积压的仓库失效通知；仍在免打扰时保持积压。"""
        if not self._invalid_repo_pending or self._is_dnd_active():
            return
        remaining: List[Dict[str, Any]] = []
        for item in self._invalid_repo_pending:
            try:
                ok = await self._send_message_with_mentions(item["session"], item["text"])
            except Exception as e:
                logger.error(f"[GitHubDynamics] 发送仓库失效通知失败: {e}")
                ok = False
            if not ok:
                remaining.append(item)
        self._invalid_repo_pending = remaining
        await self._save_invalid_repo_pending()

    async def _graphql_request(self, query: str, variables: Dict = None) -> Optional[Dict]:
        if not self._http_session or self._http_session.closed:
            self._http_session = self._create_http_session()
        try:
            payload = {"query": query}
            if variables:
                payload["variables"] = variables
            async with self._http_session.post(GRAPHQL_API, json=payload) as resp:
                if resp.status != 200:
                    logger.warning(f"[GitHubDynamics] GraphQL 请求失败: HTTP {resp.status}")
                    return None
                data = await resp.json()
                if "errors" in data:
                    logger.warning(f"[GitHubDynamics] GraphQL 错误: {data['errors']}")
                    return None
                return data.get("data")
        except Exception as e:
            logger.error(f"[GitHubDynamics] GraphQL 请求异常: {e}")
            return None

    # ========================= 用户动态 =========================
    async def _fetch_user_events(self, username: str, per_page: int = 30) -> Optional[List[Dict]]:
        url = f"{REST_API_BASE}/users/{username}/events?per_page={per_page}"
        return await self._rest_api_get(url)

    async def _fetch_latest_user_event(self, username: str) -> Optional[Dict]:
        events = await self._fetch_user_events(username, per_page=1)
        return events[0] if events else None

    async def _fetch_new_user_entries(self, username: str, last_cursor: str) -> Tuple[List[Dict], str]:
        events = await self._fetch_user_events(username, per_page=MAX_SCAN_ENTRIES)
        if not events:
            return [], last_cursor

        new_entries = []
        for event in events:
            event_id = str(event.get("id", ""))
            if event_id == last_cursor:
                break
            entry = await self._build_user_entry_dict(event, username)
            if entry:
                new_entries.append(entry)

        limit = self._effective_max_entries()
        if limit > 0 and len(new_entries) > limit:
            new_entries = new_entries[:limit]

        if new_entries and events:
            latest_cursor = str(events[0].get("id", ""))
            return new_entries, latest_cursor
        return new_entries, last_cursor

    async def _build_user_entry_dict(self, event: Dict, username: str) -> Dict:
        event_type = event.get("type", "Unknown")
        repo = event.get("repo", {}).get("name", "unknown/repo")
        created_at = event.get("created_at", "")
        payload = event.get("payload", {})

        title = f"[{event_type}] {repo}"
        link = f"https://github.com/{repo}"
        content = ""
        updates = []

        if event_type == "PushEvent":
            commits = payload.get("commits") or []
            ref_name = str(payload.get("ref") or "")
            short_ref = ref_name.replace("refs/heads/", "").replace("refs/tags/", "tag:")
            head_sha = str(payload.get("head") or "")
            before_sha = str(payload.get("before") or "")
            if commits:
                cnt = len(commits)
                content = f"推送了 {cnt} 个提交"
                if short_ref:
                    content += f"到 {short_ref}"
                for commit in commits[:3]:
                    sha = str(commit.get("sha") or "")[:7]
                    msg = str(commit.get("message") or "").splitlines()[0][:60] if commit.get("message") else ""
                    updates.append(f"📌 {sha}: {msg}" if msg else f"📌 {sha}")
                if cnt > 3:
                    updates.append(f"... 还有 {cnt-3} 个提交")
            else:
                # GitHub 现行的 /users/{username}/events 里 PushEvent 的 payload
                # 只有 before/head/push_id/ref/repository_id（没有 commits 列表），
                # 所以用 ref 与 head 概括这次推送。
                content = f"推送了代码到 {short_ref}" if short_ref else "推送了代码"
                if head_sha:
                    short_head = head_sha[:7]
                    if before_sha and set(before_sha) != {"0"}:
                        content += f"（{before_sha[:7]} → {short_head}）"
                    else:
                        content += f"（{short_head}）"
                    updates.append(f"📌 {short_head}")
        elif event_type == "IssuesEvent":
            action = payload.get("action", "")
            issue = payload.get("issue", {})
            number = issue.get("number", "")
            title_issue = issue.get("title", "")[:80]
            content = f"{action} issue #{number}: {title_issue}"
            link = issue.get("html_url", link)
            updates.append(f"🔖 {action} 操作")
        elif event_type == "PullRequestEvent":
            action = payload.get("action", "")
            pr = payload.get("pull_request", {})
            number = pr.get("number", "")
            title_pr = pr.get("title", "")[:80]
            content = f"{action} PR #{number}: {title_pr}"
            link = pr.get("html_url", link)
            updates.append(f"🔀 {action} 操作")
        elif event_type == "CreateEvent":
            ref_type = payload.get("ref_type", "")
            ref = payload.get("ref", "")
            content = f"创建了 {ref_type} {ref}".strip()
            updates.append(f"✨ 创建了 {ref_type}")
        elif event_type == "WatchEvent":
            content = "Star 了仓库"
            updates.append("⭐ Star 了仓库")
        elif event_type == "ForkEvent":
            forkee = payload.get("forkee", {})
            content = f"Fork 了仓库到 {forkee.get('full_name', '')}"
            link = forkee.get("html_url", link)
            updates.append("🍴 Fork 了仓库")
        else:
            content = f"触发了 {event_type} 事件"
            updates.append(f"⚡ 触发 {event_type}")

        user_name = await self._fetch_user_name(username)
        author_display = self._format_user_display_by_login(username, user_name)

        return {
            "title": title,
            "link": link,
            "published": self._convert_time(created_at),
            "content": content,
            "updates": updates,
            "id": str(event.get("id", "")),
            "type": "user_event",
            "author_display": author_display,
            "author_login": username,
            "assignees_display": [],
        }

    # ========================= 仓库动态 =========================
    async def _fetch_latest_repo_entry(self, repo: str, event_type: str) -> Optional[Dict]:
        # issues 需要多取一些再过滤 PR；releases 需要多取一些再按「仅正式版 / 含预发布版」过滤
        per_page = MAX_SCAN_ENTRIES if event_type in ("issues", "releases") else 1
        url = self._build_repo_api_url(repo, event_type, per_page=per_page)
        data = await self._rest_api_get(url)
        if data and event_type == "issues":
            data = self._filter_issue_items(data)
        if data and event_type == "releases":
            data = self._filter_release_items(data)
        if data:
            return await self._build_repo_entry_dict(data[0], event_type, repo=repo)
        return None

    async def _fetch_new_repo_entries(self, repo: str, event_type: str, last_cursor: str) -> Tuple[List[Dict], str]:
        url = self._build_repo_api_url(repo, event_type, per_page=MAX_SCAN_ENTRIES)
        items = await self._rest_api_get(url, quiet_404=True)
        if items is None:
            if await self._repo_exists(repo) is False:
                await self._handle_invalid_repo(repo)
            return [], last_cursor
        if event_type == "issues":
            items = self._filter_issue_items(items)
        elif event_type == "releases":
            items = self._filter_release_items(items)
        if not items:
            return [], last_cursor

        new_entries = []
        for item in items:
            cursor = self._extract_cursor_from_entry(item, event_type)
            if cursor == last_cursor:
                break
            entry = await self._build_repo_entry_dict(item, event_type, repo=repo)
            if entry:
                new_entries.append(entry)

        limit = self._effective_max_entries()
        if limit > 0 and len(new_entries) > limit:
            new_entries = new_entries[:limit]

        if new_entries and items:
            latest_cursor = self._extract_cursor_from_entry(items[0], event_type)
            return new_entries, latest_cursor
        return new_entries, last_cursor

    def _build_repo_api_url(self, repo: str, event_type: str, per_page: int = 30) -> str:
        host, owner, name = self._split_repo_spec(repo)
        if not owner or not name:
            raise ValueError(f"Invalid repo: {repo}")
        base = f"{self._api_base_for(host)}/repos/{owner}/{name}"
        if self._is_github_style_api(host):
            # GitHub / Gitee v5：分页参数是 per_page，issue 排序用 created
            if event_type == "issues":
                return f"{base}/issues?state=all&sort=created&direction=desc&per_page={per_page}"
            elif event_type == "commits":
                return f"{base}/commits?per_page={per_page}"
            elif event_type == "releases":
                return f"{base}/releases?per_page={per_page}"
        else:
            # Gitea / Forgejo：分页参数是 limit，issue 排序用 newest
            if event_type == "issues":
                return f"{base}/issues?state=all&sort=newest&limit={per_page}"
            elif event_type == "commits":
                return f"{base}/commits?limit={per_page}"
            elif event_type == "releases":
                return f"{base}/releases?limit={per_page}"
        raise ValueError(f"Unknown event_type: {event_type}")

    @staticmethod
    def _single_line(text: Any, limit: int = 200) -> str:
        """把多行正文压成单行，避免破坏推送消息的缩进与分节格式。"""
        return " ".join(str(text or "").split())[:limit]

    @staticmethod
    def _filter_issue_items(items: List[Dict]) -> List[Dict]:
        """GitHub 的 /issues 接口会同时返回 Pull Request；issues 事件只保留真正的 Issue。"""
        result = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            if item.get("pull_request"):
                continue
            result.append(item)
        return result

    async def _build_repo_entry_dict(self, raw: Dict, event_type: str, repo: str = "") -> Dict:
        if event_type == "issues":
            is_github = str(raw.get("html_url") or "").startswith("https://github.com/")
            user_obj = raw.get("user") or {}
            login, _ = self._extract_login_name_from_user(user_obj)
            if login:
                name = await self._fetch_user_name(login) if is_github else None
                author_display = self._format_user_display_by_login(login, name)
            else:
                author_display = ""
        # 处理指派人
            assignees_raw = raw.get("assignees") or []
            assignees_display = []
            for u in assignees_raw:
                ulogin, _ = self._extract_login_name_from_user(u)
                if ulogin:
                    uname = await self._fetch_user_name(ulogin) if is_github else None
                    assignees_display.append(self._format_user_display_by_login(ulogin, uname))
            updates = [f"📝 创建于 {self._convert_time(raw['created_at'])}"]
            if raw.get("state") == "closed":
                updates.append("🔒 状态：已关闭")
            else:
                updates.append("🟢 状态：开放中")
            return {
                "title": f"[Issue] #{raw['number']}: {raw['title']}",
                "link": raw["html_url"],
                "published": self._convert_time(raw["created_at"]),
                "content": self._single_line(raw.get("body"), 200),
                "updates": updates,
                "id": str(raw["id"]),
                "type": "issue",
                "author_display": author_display,
                "author_login": login or "",
                "assignees_display": assignees_display,
            }
        elif event_type == "commits":
            commit = raw.get("commit", {})
            message = commit.get("message", "")
            short_msg = message.splitlines()[0][:100]
            updates = [f"💬 {short_msg}"]
            return {
                "title": f"[Commit] {raw['sha'][:7]}: {short_msg}",
                "link": raw["html_url"],
                "published": self._convert_time(commit.get("committer", {}).get("date", "")),
                "content": message.replace("\n", " ")[:200],
                "updates": updates,
                "id": raw["sha"],
                "type": "commit",
                "author_display": "",
                "author_login": "",
                "assignees_display": [],
            }
        elif event_type == "releases":
            updates = [f"🏷️ 版本 {raw['tag_name']} 发布"]
            link = raw.get("html_url") or ""
            if not link and repo:
                host, owner, name = self._split_repo_spec(repo)
                link = f"{self._web_base_for(host)}/{owner}/{name}/releases/tag/{raw['tag_name']}"
            return {
                "title": f"[Release] {raw['tag_name']}: {raw.get('name') or raw['tag_name']}",
                "link": link,
                "published": self._convert_time(raw.get("published_at") or raw["created_at"]),
                "content": self._single_line(raw.get("body"), 200),
                "updates": updates,
                "id": str(raw["id"]),
                "type": "release",
                "author_display": "",
                "author_login": "",
                "assignees_display": [],
            }
        return {}

    # ========================= 组织项目 =========================
    async def _fetch_latest_project_item(self, org: str, number: int) -> Optional[Dict]:
        items = await self._fetch_project_items(org, number, first=1)
        return items[0] if items else None

    async def _fetch_project_items(self, org: str, number: int, first: int = 50) -> List[Dict]:
        query = """
        query($org: String!, $number: Int!, $first: Int!) {
            organization(login: $org) {
                projectV2(number: $number) {
                    id title number
                    items(first: $first) {
                        nodes {
                            id createdAt updatedAt
                            content {
                                __typename
                                ... on Issue {
                                    id number title url bodyText state
                                    createdAt updatedAt
                                    author { login ... on User { name } }
                                    assignees(first: 50) { nodes { login ... on User { name } } }
                                    comments(last: 10) {
                                        nodes { author { login ... on User { name } } bodyText createdAt }
                                    }
                                    timelineItems(last: 15) {
                                        nodes {
                                            __typename
                                            ... on ClosedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                            }
                                            ... on ReopenedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                            }
                                            ... on AssignedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                                assignee { ... on User { login name } }
                                            }
                                        }
                                    }
                                }
                                ... on PullRequest {
                                    id number title url bodyText state merged mergedAt
                                    createdAt updatedAt
                                    author { login ... on User { name } }
                                    assignees(first: 50) { nodes { login ... on User { name } } }
                                    comments(last: 10) {
                                        nodes { author { login ... on User { name } } bodyText createdAt }
                                    }
                                    timelineItems(last: 15) {
                                        nodes {
                                            __typename
                                            ... on ClosedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                            }
                                            ... on ReopenedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                            }
                                            ... on MergedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                            }
                                            ... on AssignedEvent {
                                                createdAt
                                                actor { login ... on User { name } }
                                                assignee { ... on User { login name } }
                                            }
                                        }
                                    }
                                }
                                ... on DraftIssue {
                                    id title bodyText createdAt updatedAt
                                    creator { login ... on User { name } }
                                }
                            }
                        }
                    }
                }
            }
        }
        """
        variables = {"org": org, "number": number, "first": first}
        data = await self._graphql_request(query, variables)
        if not data:
            return []
        org_data = data.get("organization")
        if not org_data:
            return []
        project = org_data.get("projectV2")
        if not project:
            return []
        items = project.get("items", {}).get("nodes", [])
        items.sort(key=lambda x: x.get("updatedAt", ""), reverse=True)
        return items

    async def _fetch_new_project_entries(self, org: str, number: int, last_cursor: str) -> Tuple[List[Dict], str]:
        items = await self._fetch_project_items(org, number, first=MAX_SCAN_ENTRIES)
        if not items:
            return [], last_cursor

        new_entries = []
        max_time = last_cursor
        for item in items:
            entry = await self._build_project_entry_dict(item, org, number, last_cursor)
            if not entry:
                continue
            entry_time = entry.get("raw_updated_at", "")
            if entry_time > last_cursor:
                new_entries.append(entry)
                if entry_time > max_time:
                    max_time = entry_time

        # items 按 item.updatedAt 排序；这里按真实最后活动时间(raw_updated_at)重排，
        # 超限时保留最新的 limit 条（原来 [-limit:] 取到的是最旧的）。
        new_entries.sort(key=lambda x: x.get("raw_updated_at", ""), reverse=True)
        limit = self._effective_max_entries()
        if limit > 0 and len(new_entries) > limit:
            new_entries = new_entries[:limit]

        return new_entries, max_time

    async def _build_project_entry_dict(self, item: Dict, org: str, number: int, last_cursor: str = "") -> Dict:
        content = item.get("content")
        if not content:
            return {}

        typename = content.get("__typename")
        title = content.get("title", "无标题")
        url = content.get("url", "")
        item_updated_at = item.get("updatedAt", "")
        content_updated_at = content.get("updatedAt", "")
        content_created_at = content.get("createdAt", "")
        valid_times = [t for t in [item_updated_at, content_updated_at, content_created_at] if t]

        updates = []
        actors = set()
        author_display = ""
        author_login = ""
        assignees_display = []

        def is_new(ts):
            if not ts:
                return False
            if not last_cursor or last_cursor == "__EMPTY__":
                return True
            return ts > last_cursor

        if typename in ("Issue", "PullRequest"):
            number_str = f"#{content.get('number', '')}"
            item_type = "Issue" if typename == "Issue" else "PR"
            author_obj = content.get("author") or {}
            author_display = self._format_user_display(author_obj)
            author_login, _ = self._extract_login_name_from_user(author_obj)
            assignees_display = self._extract_assignee_display_list(content.get("assignees") or {})
            state = content.get("state", "")
            merged = bool(content.get("merged", False))

            if is_new(content_created_at):
                updates.append(f"🆕 新建卡片：{author_display}")
                if author_login:
                    actors.add(author_login)

            comments = content.get("comments", {}).get("nodes", []) or []
            for c in comments:
                c_time = c.get("createdAt", "")
                if is_new(c_time):
                    c_author_obj = c.get("author") or {}
                    c_author_display = self._format_user_display(c_author_obj)
                    c_author_login, _ = self._extract_login_name_from_user(c_author_obj)
                    snippet = (c.get("bodyText", "") or "").replace("\n", " ")[:200]
                    updates.append(f"💬 评论：{c_author_display}：{snippet}")
                    if c_author_login:
                        actors.add(c_author_login)
                    valid_times.append(c_time)

            timeline = content.get("timelineItems", {}).get("nodes", []) or []
            for evt in timeline:
                if not evt:
                    continue
                e_time = evt.get("createdAt", "")
                if is_new(e_time):
                    e_type = evt.get("__typename", "")
                    e_actor_obj = evt.get("actor") or {}
                    e_actor_display = self._format_user_display(e_actor_obj)
                    e_actor_login, _ = self._extract_login_name_from_user(e_actor_obj)
                    if e_type == "ClosedEvent":
                        updates.append(f"🔒 关闭了卡片：{e_actor_display}")
                        if e_actor_login:
                            actors.add(e_actor_login)
                    elif e_type == "ReopenedEvent":
                        updates.append(f"🔓 重新打开了卡片：{e_actor_display}")
                        if e_actor_login:
                            actors.add(e_actor_login)
                    elif e_type == "MergedEvent":
                        updates.append(f"🎉 合并了 PR：{e_actor_display}")
                        if e_actor_login:
                            actors.add(e_actor_login)
                    elif e_type == "AssignedEvent":
                        assignee_obj = evt.get("assignee") or {}
                        assignee_display = self._format_user_display(assignee_obj)
                        updates.append(f"👤 指派给了：{assignee_display}")
                    valid_times.append(e_time)

            if not updates and last_cursor and last_cursor != "__EMPTY__":
                updates.append("📌 状态/属性更新")

        elif typename == "DraftIssue":
            item_type = "Draft Issue"
            number_str = ""
            creator_obj = content.get("creator") or {}
            author_display = self._format_user_display(creator_obj)
            author_login, _ = self._extract_login_name_from_user(creator_obj)
            if is_new(content_created_at):
                updates.append(f"🆕 新建草稿卡片：{author_display}")
        else:
            item_type = "Card"
            number_str = ""
            if is_new(item_updated_at) and is_new(content_created_at):
                updates.append("🆕 新建卡片")

        last_active_time = max(valid_times) if valid_times else (content_updated_at or item_updated_at or content_created_at)
        primary_actor = list(actors)[0] if actors else author_login

        title_text = f"[{item_type} {number_str}] {title}" if number_str else f"[{item_type}] {title}"
        return {
            "title": title_text,
            "link": url,
            "published": self._convert_time(last_active_time),
            "raw_updated_at": last_active_time,
            "id": item.get("id", ""),
            "type": "project_item",
            "author_display": author_display,
            "author_login": author_login,
            "assignees_display": assignees_display,
            "updates": updates,
            "actor": primary_actor,
        }

    # ========================= 免打扰（DND） =========================
    @staticmethod
    def _parse_hhmm(value: str) -> Optional[int]:
        """把 "HH:MM" 解析为当天分钟数，非法格式返回 None。"""
        if not isinstance(value, str):
            return None
        match = re.match(r"^\s*(\d{1,2}):(\d{2})\s*$", value)
        if not match:
            return None
        hour, minute = int(match.group(1)), int(match.group(2))
        if 0 <= hour <= 23 and 0 <= minute <= 59:
            return hour * 60 + minute
        return None

    def _dnd_window(self) -> Optional[Tuple[int, int]]:
        """返回免打扰的 (起始分钟, 结束分钟)；未启用或配置非法时返回 None。"""
        if not bool(self.config.get("dnd_enable", False)):
            return None
        start = self._parse_hhmm(str(self.config.get("dnd_start", "") or ""))
        end = self._parse_hhmm(str(self.config.get("dnd_end", "") or ""))
        if start is None or end is None:
            return None
        if start == end:
            # 起止时间相同视为未配置，避免误把一整天都静音
            return None
        return start, end

    def _now_local(self) -> datetime:
        """当前时区的本地时间；时区非法时退回系统本地时间。"""
        tz_name = str(self.config.get("timezone", self.cfg_timezone) or self.cfg_timezone)
        try:
            return datetime.now(ZoneInfo(tz_name))
        except Exception:
            return datetime.now()

    def _is_dnd_active(self) -> bool:
        """当前是否处于免打扰时段；支持跨天区间（如 23:00-08:00）。"""
        window = self._dnd_window()
        if not window:
            return False
        start, end = window
        now = self._now_local()
        now_min = now.hour * 60 + now.minute
        if start < end:
            return start <= now_min < end
        return now_min >= start or now_min < end

    def _effective_max_entries(self) -> int:
        """免打扰结束补发时放宽单次条数上限，尽量把期间的动态全部发出。"""
        if self.max_entries <= 0:
            return 0
        if self._dnd_catchup:
            return max(MAX_SCAN_ENTRIES, self.max_entries)
        return self.max_entries

    def _dnd_range_text(self) -> str:
        start = str(self.config.get("dnd_start", "") or "").strip()
        end = str(self.config.get("dnd_end", "") or "").strip()
        return f"{start}-{end}"

    def _dnd_status_text(self) -> str:
        """供 gh list 展示的免打扰状态行；未启用时返回空串。"""
        if not bool(self.config.get("dnd_enable", False)):
            return ""
        if not self._dnd_window():
            return "🌙 免打扰：已启用，但时间段配置无效（需为 HH:MM 且起止时间不同）"
        if self._is_dnd_active():
            return (
                f"🌙 免打扰：{self._dnd_range_text()}"
                "（当前生效中，期间暂停自动推送，结束后统一获取更新；gh pushnow 仍可立即推送）"
            )
        return f"🌙 免打扰：{self._dnd_range_text()}（当前未生效）"

    @staticmethod
    def _split_message_text(text: str, limit: int = DND_CATCHUP_CHUNK_LIMIT) -> List[str]:
        """按行把长文本切成不超过 limit 字符的若干段，避免单条消息过长。"""
        parts: List[str] = []
        current = ""
        for line in text.splitlines(keepends=True):
            while len(line) > limit:
                if current:
                    parts.append(current)
                    current = ""
                parts.append(line[:limit])
                line = line[limit:]
            if current and len(current) + len(line) > limit:
                parts.append(current)
                current = ""
            current += line
        if current:
            parts.append(current)
        return parts

    @staticmethod
    def _split_message_bytes(text: str, max_bytes: int = MESSAGE_MAX_BYTES) -> List[str]:
        """按 UTF-8 字节数切分长消息。

        优先在「————————————————」的订阅分节处断开，让每条消息尽量从一个完整分节开始；
        单个分节仍然超长时，按行切分，并在续段前加上「（续）<分节标题>」，
        避免续段只剩「📝 详情」这类没有上下文的片段。
        """
        if len(text.encode("utf-8")) <= max_bytes:
            return [text]

        blocks = re.split(r"\n+————————————————\n+", text)
        if len(blocks) > 1:
            packed: List[str] = []
            current = ""
            for block in blocks:
                candidate = block if not current else current + "\n\n————————————————\n\n" + block
                if current and len(candidate.encode("utf-8")) > max_bytes:
                    packed.append(current)
                    current = block
                else:
                    current = candidate
            if current:
                packed.append(current)
        else:
            packed = [text]

        parts: List[str] = []
        for block in packed:
            if len(block.encode("utf-8")) <= max_bytes:
                parts.append(block)
            else:
                parts.extend(GitHubDynamicsPlugin._split_block_by_lines(block, max_bytes))
        return parts

    @staticmethod
    def _split_block_by_lines(text: str, max_bytes: int) -> List[str]:
        """把单个分节按行切成不超过 max_bytes 的段，续段带「（续）」与分节标题。"""
        lines = text.splitlines(keepends=True)
        header = ""
        if lines:
            first = lines[0].strip()
            if first and first[0] in ("📦", "👤", "📢", "🐛", "🖥️"):
                header = first
        prefix = f"（续）{header}\n" if header else "（续）"

        parts: List[str] = []
        current = ""
        for line in lines:
            while len(line.encode("utf-8")) > max_bytes:
                if current:
                    parts.append(current)
                    current = ""
                buf = ""
                for ch in line:
                    if len((buf + ch).encode("utf-8")) > max_bytes:
                        parts.append(buf)
                        buf = ch
                    else:
                        buf += ch
                line = buf
            if current and len((current + line).encode("utf-8")) > max_bytes:
                parts.append(current)
                if len((prefix + line).encode("utf-8")) <= max_bytes:
                    current = prefix + line
                else:
                    current = line
            else:
                current += line
        if current:
            parts.append(current)
        return parts

    async def _dnd_tick(self, was_active: bool) -> bool:
        """检查一次免打扰状态；刚结束时立即统一获取并发送期间的更新。"""
        await self._detect_download_switch_change()
        active = self._is_dnd_active()
        if was_active and not active:
            logger.info("[GitHubDynamics] 免打扰结束，开始统一获取期间的更新")
            self._dnd_catchup = True
            try:
                await self._poll_once()
            finally:
                self._dnd_catchup = False
            await self._flush_invalid_repo_pending()
            await self._flush_downloads()
        return active

    async def _dnd_watch_loop(self):
        """定时检查免打扰是否结束，结束后立即统一获取期间的更新。"""
        await asyncio.sleep(5)
        was_active = self._is_dnd_active()
        while True:
            try:
                was_active = await self._dnd_tick(was_active)
            except asyncio.CancelledError:
                logger.info("[GitHubDynamics] 免打扰监听任务已取消")
                return
            except Exception as e:
                logger.error(f"[GitHubDynamics] 免打扰监听出错: {e}")
            await asyncio.sleep(DND_CHECK_INTERVAL)

    # ========================= Releases 下载推送 =========================
    def _download_enabled_global(self) -> bool:
        return bool(self.config.get("download_push_enabled", True))

    def _download_poll_seconds(self) -> int:
        # 独立下载扫描间隔：优先读 download_poll_interval，默认 60 秒，下限 30 秒。
        # 普通轮询间隔可能长达 30 分钟，不能直接复用，否则附件会延迟很久才发出。
        try:
            value = int(self.config.get("download_poll_interval", 60) or 60)
        except (TypeError, ValueError):
            value = 60
        return max(value, 30)

    def _download_limit_order(self) -> str:
        value = str(self.config.get("download_limit_order", "latest") or "latest").strip().lower()
        return "earliest" if value == "earliest" else "latest"

    def _include_prerelease(self) -> bool:
        """下载 Release 是否包含预发布版：stable=只下载正式版，include=包含预发布版。"""
        value = str(self.config.get("download_prerelease", "include") or "include").strip().lower()
        return value != "stable"

    def _filter_release_items(self, releases: List[Dict]) -> List[Dict]:
        """按 download_prerelease 过滤 Release：草稿始终跳过；仅正式版时跳过预发布版。

        该过滤同时作用于 Releases 的文本推送（轮询订阅、gh pushnow、gh check）
        与附件下载（自动下载、gh setdl 初始基线、gh dl 手动下载）。
        """
        include_pre = self._include_prerelease()
        result = []
        for release in releases or []:
            if not isinstance(release, dict):
                continue
            if release.get("draft"):
                continue
            if release.get("prerelease") and not include_pre:
                continue
            result.append(release)
        return result

    def _filter_download_releases(self, releases: List[Dict]) -> List[Dict]:
        """兼容旧名：与 _filter_release_items 相同。"""
        return self._filter_release_items(releases)

    def _select_download_release(self, new_releases: List[Dict]) -> Optional[Dict]:
        """从本轮新发现（最新在前）中只挑 1 个 Release 下载。

        - latest：取最新 N 个窗口中最新的一个（即整体最新）；
        - earliest：取最早 N 个窗口中最新的一个，更新（未处理）的留到下一轮。
        N 为「每次最多推送条目数」max_entries，0 表示不限制。
        """
        if not new_releases:
            return None
        limit = self.max_entries
        if limit <= 0 or len(new_releases) <= limit:
            window = new_releases
        elif self._download_limit_order() == "earliest":
            window = new_releases[-limit:]
        else:
            window = new_releases[:limit]
        return window[0]

    def _download_max_bytes(self) -> int:
        return max(int(self.config.get("download_max_file_mb", 200) or 200), 1) * 1024 * 1024

    def _download_root(self) -> str:
        try:
            base = StarTools.get_data_dir("astrbot_plugin_github_dynamics")
        except Exception:
            base = "data/plugin_data/astrbot_plugin_github_dynamics"
        return os.path.join(str(base), "downloads")

    @staticmethod
    def _sanitize_filename(name: str) -> str:
        text = str(name or "")
        for ch in chr(92) + '/:*?"<>|':
            text = text.replace(ch, "_")
        text = "".join(c for c in text if ord(c) >= 32 and ord(c) != 127).strip(". ")
        if not text:
            text = "file"
        return text[:180]

    def _session_download_dir(self, session: str) -> str:
        digest = hashlib.md5(session.encode("utf-8")).hexdigest()[:12]
        return os.path.join(self._download_root(), digest)

    def _download_cursor_key(self, session: str, repo: str) -> str:
        safe_session = session.replace(":", "_").replace(" ", "")
        return f"{KV_DOWNLOAD_CURSOR_PREFIX}{safe_session}_repo_{repo}"

    async def _get_download_cursor(self, session: str, repo: str) -> str:
        return await self.get_kv_data(self._download_cursor_key(session, repo), "")

    async def _set_download_cursor(self, session: str, repo: str, cursor: str):
        await self.put_kv_data(self._download_cursor_key(session, repo), cursor)

    async def _clear_download_cursor(self, session: str, repo: str):
        await self.put_kv_data(self._download_cursor_key(session, repo), "")

    def _session_repo_download_enabled(self, session: str, repo: str) -> bool:
        for sub in self.subscriptions.get(session, []):
            if sub.get("type") == "repo" and sub.get("repo") == repo and sub.get("download"):
                return True
        return False

    async def _init_download_cursor(self, session: str, repo: str):
        try:
            releases = await self._rest_api_get(
                self._build_repo_api_url(repo, "releases", per_page=MAX_SCAN_ENTRIES)
            )
            releases = self._filter_download_releases(releases or [])
            cursor = str(releases[0].get("id", "")) if releases else "__EMPTY__"
            if not cursor:
                cursor = "__EMPTY__"
            await self._set_download_cursor(session, repo, cursor)
        except Exception as e:
            logger.error(f"[GitHubDynamics] 初始化 {repo} 下载游标失败: {e}")

    async def _save_download_state(self):
        await self.put_kv_data(KV_DOWNLOAD_STATE, self._download_state)

    async def _load_download_state(self):
        raw = await self.get_kv_data(KV_DOWNLOAD_STATE, {})
        if not isinstance(raw, dict):
            raw = {}
        for session in list(raw.keys()):
            items = raw.get(session)
            if not isinstance(items, dict):
                raw.pop(session, None)
                continue
            for item in items.values():
                if not isinstance(item, dict):
                    continue
                for asset in item.get("assets", []) or []:
                    if asset.get("status") == "downloading":
                        asset["status"] = "failed"
                        asset["error"] = asset.get("error") or "插件重启导致下载中断"
                        asset["next_retry_at"] = 0
                    # 清理上次进程遗留的临时文件（被占用时忽略，下载时会自动换新名字）
                    path = asset.get("path") or ""
                    if path:
                        part = path + ".part"
                        if os.path.exists(part):
                            try:
                                os.remove(part)
                            except OSError:
                                pass
        self._download_state = raw

    def _prune_download_state(self):
        for session in list(self._download_state.keys()):
            items = self._download_state.get(session) or {}
            enabled_repos = {
                sub["repo"]
                for sub in self.subscriptions.get(session, [])
                if sub.get("type") == "repo" and sub.get("download")
            }
            for item_id, item in list(items.items()):
                if item.get("repo") in enabled_repos or item.get("manual"):
                    continue
                for asset in item.get("assets", []) or []:
                    path = asset.get("path") or ""
                    if path and os.path.exists(path):
                        try:
                            os.remove(path)
                        except OSError:
                            pass
                items.pop(item_id, None)
            if not items:
                self._download_state.pop(session, None)

    def _gc_download_files(self):
        root = self._download_root()
        if not os.path.isdir(root):
            return
        referenced = set()
        for items in self._download_state.values():
            for item in items.values():
                for asset in item.get("assets", []) or []:
                    path = asset.get("path") or ""
                    if path:
                        referenced.add(os.path.abspath(path))
        for dirpath, _dirnames, filenames in os.walk(root, topdown=False):
            for name in filenames:
                path = os.path.abspath(os.path.join(dirpath, name))
                if path in referenced:
                    continue
                try:
                    os.remove(path)
                except OSError:
                    pass
            try:
                if not os.listdir(dirpath):
                    os.rmdir(dirpath)
            except OSError:
                pass

    async def _purge_pending_downloads(self):
        """删除所有已下载待发送的附件并清空下载推送队列。"""
        async with self._download_lock:
            removed = 0
            had_pending = bool(self._download_state)
            for items in list(self._download_state.values()):
                for item in list(items.values()):
                    for asset in item.get("assets", []) or []:
                        path = asset.get("path") or ""
                        if path and os.path.exists(path):
                            try:
                                os.remove(path)
                                removed += 1
                            except OSError:
                                pass
                items.clear()
            self._download_state.clear()
            await self._save_download_state()
            self._gc_download_files()
            if had_pending or removed:
                logger.info(
                    f"[GitHubDynamics] 已清理 {removed} 个待发送附件："
                    "全局下载推送开关已关闭，这些更新不会再补发"
                )

    async def _detect_download_switch_change(self):
        """检测全局开关从开变关；关闭时立即删除已下载待发送的附件。"""
        current = self._download_enabled_global()
        if self._download_enabled_last is None:
            self._download_enabled_last = current
            self.download_push_enabled = current
            return
        if current == self._download_enabled_last:
            return
        previous = self._download_enabled_last
        if previous and not current:
            logger.info("[GitHubDynamics] 全局下载推送开关已关闭，开始清理待发送附件")
            # 清理失败时不更新状态，下一轮 tick 会继续重试
            await self._purge_pending_downloads()
        self._download_enabled_last = current
        self.download_push_enabled = current

    def _release_web_url(self, repo: str, release: Dict) -> str:
        link = str(release.get("html_url") or "")
        if link:
            return link
        host, owner, name = self._split_repo_spec(repo)
        tag = str(release.get("tag_name") or release.get("name") or "")
        if not owner or not name or not tag:
            return ""
        return f"{self._web_base_for(host)}/{owner}/{name}/releases/tag/{tag}"

    def _build_download_description(self, repo: str, release: Dict) -> str:
        nl = chr(10)
        tag = str(release.get("tag_name") or release.get("name") or "unknown")
        name = str(release.get("name") or "")
        published = self._convert_time(
            release.get("published_at") or release.get("created_at") or ""
        )
        body = (release.get("body") or "").replace(chr(13), " ").replace(chr(10), " ").strip()
        if len(body) > 120:
            body = body[:120] + "…"
        lines = [f"📦 仓库更新：{repo}"]
        version = f"🏷️ 版本：{tag}"
        if name and name != tag:
            version += f"（{name}）"
        lines.append(version)
        lines.append(f"🕐 发布时间：{published}")
        if self._message_style() != "concise":
            lines.append(f"📝 更新说明：{body or '（无）'}")
        link = release.get("html_url") or ""
        if link:
            lines.append(f"🔗 {link}")
        return nl.join(lines)

    async def _enqueue_release(self, session: str, repo: str, release: Dict, deferred_count: int = 0):
        if not self._download_enabled_global():
            # 全局开关已关闭：不再接受新的下载任务
            return
        try:
            release_id = int(release.get("id") or 0)
        except (TypeError, ValueError):
            return
        if release_id <= 0:
            return
        item_id = f"{repo}@{release_id}"
        items = self._download_state.setdefault(session, {})
        if item_id in items:
            return
        local_dir = self._session_download_dir(session)
        try:
            os.makedirs(local_dir, exist_ok=True)
        except OSError as e:
            logger.error(f"[GitHubDynamics] 创建下载目录失败: {local_dir}: {e}")
            return
        tag = str(release.get("tag_name") or release.get("name") or release_id)
        release = dict(release)
        if not release.get("html_url"):
            release["html_url"] = self._release_web_url(repo, release)
        max_bytes = self._download_max_bytes()
        assets = []
        for raw_asset in release.get("assets") or []:
            name = str(raw_asset.get("name") or "asset")
            size = int(raw_asset.get("size") or 0)
            # 展示名沿用原始附件名（QQ 里能正确显示 foxhound-windows-x64.zip）；
            # 本地路径单独加 release id 前缀，避免不同版本的同名附件互相覆盖。
            display = self._sanitize_filename(name)
            local_name = self._sanitize_filename(f"{release_id}_{name}")
            status = "pending"
            error = ""
            skip_reason = ""
            browser_url = str(raw_asset.get("browser_download_url") or "")
            if "/archive/" in browser_url:
                # 源码归档链接（GitHub / Gitea / Gitee 的 /archive/...）匿名请求
                # 常返回登录或验证页面，无法直接下载，改为发送下载地址。
                status = "skipped"
                skip_reason = "linkonly"
                error = "源码归档链接需要登录验证，改为发送下载地址"
            if size > max_bytes:
                status = "skipped"
                error = f"文件大小 {format_size(size)} 超过上限 {format_size(max_bytes)}"
                logger.info(
                    f"[GitHubDynamics] 附件 {name} 过大（{size} 字节），"
                    "不下载，改为发送提示与下载地址"
                )
            assets.append(
                {
                    "name": name,
                    "url": raw_asset.get("url") or "",
                    "browser_url": raw_asset.get("browser_download_url") or "",
                    "size": size,
                    "path": "",
                    "status": status,
                    "attempts": 0,
                    "next_retry_at": 0,
                    "error": error,
                    "sent": False,
                    "skip_reason": skip_reason,
                    "display_name": display if status != "skipped" else "",
                    "local_name": local_name if status != "skipped" else "",
                }
            )
        item = {
            "id": item_id,
            "repo": repo,
            "release_id": release_id,
            "tag": tag,
            "name": str(release.get("name") or ""),
            "published_at": release.get("published_at") or release.get("created_at") or "",
            "published_text": self._convert_time(
                release.get("published_at") or release.get("created_at") or ""
            ),
            "description": self._build_download_description(repo, release),
            "html_url": release.get("html_url") or "",
            "assets": assets,
            "desc_sent": False,
            "deferred_count": max(int(deferred_count or 0), 0),
            "note_sent": False,
            "failure_notified": False,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        items[item_id] = item
        await self._save_download_state()
        logger.info(
            f"[GitHubDynamics] 已登记下载任务: {repo} {tag}，附件 {len(assets)} 个"
        )
        if assets:
            await self._download_item(session, item)

    async def _download_item(self, session: str, item: Dict):
        for asset in item.get("assets", []) or []:
            if asset.get("status") in ("pending", "failed"):
                await self._download_asset(session, item, asset)
        assets = item.get("assets", []) or []
        if assets and all(a.get("status") == "failed" for a in assets):
            # 全部附件都失败：立即推送“失败原因 + 下载地址”（不受免打扰限制），
            # 不再补发仓库描述；混合场景由发送队列按 描述 → 文件 → 失败提示 的顺序处理。
            await self._notify_item_download_failures(session, item)

    @staticmethod
    async def _replace_download_file(tmp_path: str, dest: str) -> str:
        """把 .part 改为最终文件名。

        Windows 上 .exe 等文件可能被杀软、系统索引或发送进程短暂占用，
        os.replace 会报 WinError 32；这里重试几次，仍失败则改用唯一文件名。
        """
        last_error: Optional[Exception] = None
        for attempt in range(8):
            try:
                os.replace(tmp_path, dest)
                return dest
            except OSError as e:
                last_error = e
                logger.warning(
                    f"[GitHubDynamics] 重命名下载文件失败（第 {attempt + 1}/8 次）: {e}"
                )
                await asyncio.sleep(0.4 * (attempt + 1))
        alt = f"{dest}.{int(time.time() * 1000)}"
        try:
            os.replace(tmp_path, alt)
            logger.warning(
                f"[GitHubDynamics] 目标文件仍被占用，已改用备用文件名: {os.path.basename(alt)}"
            )
            return alt
        except OSError:
            raise last_error or OSError("重命名下载文件失败")

    async def _download_asset(self, session: str, item: Dict, asset: Dict):
        if not self._download_enabled_global():
            return
        if asset.get("status") not in ("pending", "failed"):
            return
        asset["attempts"] = int(asset.get("attempts") or 0) + 1
        asset["status"] = "downloading"
        asset["error"] = ""
        await self._save_download_state()
        local_dir = self._session_download_dir(session)
        try:
            os.makedirs(local_dir, exist_ok=True)
        except OSError as e:
            asset["status"] = "failed"
            asset["error"] = f"创建下载目录失败: {e}"
            asset["next_retry_at"] = 0
            await self._save_download_state()
            return
        display = asset.get("display_name") or self._sanitize_filename(
            asset.get("name") or "asset"
        )
        local_name = asset.get("local_name") or self._sanitize_filename(
            f"{item.get('release_id') or 0}_{asset.get('name') or 'asset'}"
        )
        asset["display_name"] = display
        path = os.path.join(local_dir, local_name)
        # 重启/上次中断可能留下 .part：能删就删；删不掉（旧进程或杀软仍占用）就改用唯一名字，
        # 避免新一次下载撞上被锁定的旧临时文件。
        tmp_path = path + ".part"
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError as e:
                logger.warning(
                    f"[GitHubDynamics] 旧的临时文件仍被占用，改用新临时文件: {tmp_path}（{e}）"
                )
                tmp_path = f"{path}.{os.getpid()}_{int(time.time() * 1000)}.part"
        try:
            logger.info(
                f"[GitHubDynamics] 开始下载 {item.get('repo')} {display}"
                f"（第 {asset['attempts']} 次尝试）"
            )
            size = await self._fetch_release_asset(asset, tmp_path, self._download_max_bytes())
            self._validate_downloaded_file(tmp_path, display, int(asset.get("size") or 0))
            path = await self._replace_download_file(tmp_path, path)
            if not self._download_enabled_global():
                # 下载过程中开关被关闭：立即删除文件，不保留待发送内容
                try:
                    os.remove(path)
                except OSError:
                    pass
                asset["status"] = "skipped"
                asset["path"] = ""
                asset["error"] = "全局下载推送已关闭"
                logger.info(
                    f"[GitHubDynamics] 全局下载推送已关闭，丢弃刚下载的附件: {display}"
                )
                await self._save_download_state()
                return
            asset["path"] = path
            asset["size"] = size
            asset["status"] = "ready"
            asset["error"] = ""
            asset["next_retry_at"] = 0
            logger.info(f"[GitHubDynamics] 下载完成: {display}（{size} 字节）")
        except asyncio.CancelledError:
            # 插件重载/退出时下载被取消：尽量清掉 .part，避免下次启动被残留文件卡住
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            asset["status"] = "failed"
            asset["error"] = "下载被中断，稍后重试"
            asset["next_retry_at"] = 0
            try:
                await self._save_download_state()
            except Exception:
                pass
            raise
        except Exception as e:
            asset["status"] = "failed"
            asset["error"] = str(e) or e.__class__.__name__
            asset["next_retry_at"] = 0
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            logger.error(
                f"[GitHubDynamics] 下载失败: {item.get('repo')} {asset.get('name')} -> "
                f"{asset['error']}，改为推送下载地址"
            )
        await self._save_download_state()

    async def _fetch_release_asset(self, asset: Dict, dest: str, max_bytes: int) -> int:
        if not self._http_session or self._http_session.closed:
            self._http_session = self._create_http_session()
        if self._download_session is None or self._download_session.closed:
            dl_kwargs: Dict[str, Any] = {
                "timeout": aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=180),
                "trust_env": True,
            }
            if self.proxy:
                dl_kwargs["proxy"] = self.proxy
            self._download_session = aiohttp.ClientSession(**dl_kwargs)
        api_url = asset.get("url") or ""
        browser_url = asset.get("browser_url") or ""
        errors: List[str] = []
        if api_url and "api.github.com" in api_url:
            # GitHub API 只有在 Accept=application/octet-stream 时才返回 302 文件地址；
            # 默认的 application/vnd.github+json 会返回 200 + 资产元数据 JSON，
            # 若把 200 直接落盘就会得到 1~2 KB 的假文件。
            try:
                async with self._http_session.get(
                    api_url,
                    allow_redirects=False,
                    headers={"Accept": "application/octet-stream"},
                ) as resp:
                    location = ""
                    if resp.status in (301, 302, 303, 307, 308):
                        location = resp.headers.get("Location") or ""
                    elif resp.status == 200:
                        content_type = (resp.headers.get("Content-Type") or "").lower()
                        if "json" not in content_type and "text/html" not in content_type:
                            return await self._stream_response_to_file(resp, dest, max_bytes)
                        errors.append("API 返回 %s 而不是文件" % (content_type or "未知类型"))
                    else:
                        errors.append("API HTTP %s" % resp.status)
                    if location:
                        return await self._download_streaming(location, dest, max_bytes)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                errors.append("API 下载失败: %s" % e)
        if browser_url:
            try:
                return await self._download_streaming(browser_url, dest, max_bytes)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                errors.append("浏览器下载地址失败: %s" % e)
        raise RuntimeError("；".join(errors) or "没有可用的下载地址")

    async def _download_streaming(self, url: str, dest: str, max_bytes: int) -> int:
        current = url
        for _ in range(5):
            async with self._download_session.get(
                current,
                headers={"Cache-Control": "no-cache", "Pragma": "no-cache"},
            ) as resp:
                if resp.status in (301, 302, 303, 307, 308):
                    current = resp.headers.get("Location") or ""
                    if not current:
                        raise RuntimeError("重定向缺少 Location")
                    continue
                if resp.status != 200:
                    raise RuntimeError("HTTP %s" % resp.status)
                content_type = (resp.headers.get("Content-Type") or "").lower()
                if "json" in content_type or "text/html" in content_type:
                    raise RuntimeError("返回的不是文件（%s）" % (content_type or "未知类型"))
                return await self._stream_response_to_file(resp, dest, max_bytes)
        raise RuntimeError("重定向次数过多")

    @staticmethod
    async def _stream_response_to_file(resp, dest: str, max_bytes: int) -> int:
        try:
            declared = int(resp.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            declared = 0
        if declared > max_bytes:
            raise ValueError(f"文件大小 {format_size(declared)} 超过上限 {format_size(max_bytes)}")
        received = 0
        with open(dest, "wb") as fh:
            async for chunk in resp.content.iter_chunked(256 * 1024):
                if not chunk:
                    continue
                received += len(chunk)
                if received > max_bytes:
                    raise ValueError(f"文件超过大小上限 {format_size(max_bytes)}")
                fh.write(chunk)
        return received

    @staticmethod
    def _validate_downloaded_file(path: str, display_name: str, expected_size: int):
        actual = os.path.getsize(path)
        if expected_size > 0 and abs(actual - expected_size) > max(1, int(expected_size * 0.01)):
            raise ValueError(
                "文件大小异常：Release 记录 %s，实际下载 %s"
                % (format_size(expected_size), format_size(actual))
            )
        if display_name.lower().endswith(".zip"):
            with open(path, "rb") as fh:
                magic = fh.read(2)
            if magic != b"PK":
                raise ValueError("下载内容不是有效 ZIP（可能拿到的是 GitHub API 元数据）")

    def _format_asset_failure(self, item: Dict, asset: Dict) -> str:
        nl = chr(10)
        lines = [
            "⚠️ Releases 下载失败",
            f"仓库：{item.get('repo', '')}",
            f"版本：{item.get('tag', '')}",
            f"文件：{asset.get('name') or '未知'}",
        ]
        url = asset.get("browser_url") or asset.get("url") or ""
        if url:
            lines.append(f"下载地址：{url}")
        error = asset.get("error") or ""
        if error:
            lines.append(f"原因：{error}")
        lines.append("可复制下载地址手动下载。")
        return nl.join(lines)

    def _download_failure_text(self, item: Dict, assets: List[Dict]) -> str:
        nl = chr(10)
        blocks = [self._format_asset_failure(item, asset) for asset in assets]
        return nl.join(blocks)

    async def _notify_item_download_failures(self, session: str, item: Dict):
        """下载失败后立即推送「失败原因 + 下载地址」，不再定时重试。"""
        failed = [
            asset
            for asset in item.get("assets", []) or []
            if asset.get("status") == "failed" and not asset.get("notice_sent")
        ]
        if not failed:
            return
        text = self._download_failure_text(item, failed)
        if await self._send_message_with_mentions(session, text):
            for asset in failed:
                asset["notice_sent"] = True
            item["failure_notified"] = True
            assets = item.get("assets", []) or []
            if assets and all(a.get("status") == "failed" for a in assets):
                # 没有任何可发送的附件时，不再补发仓库描述
                item["desc_sent"] = True
            await self._save_download_state()

    async def _download_sweep(self):
        if not self._download_enabled_global():
            return
        async with self._download_lock:
            targets: Dict[str, List[str]] = {}
            for session, subs in list(self.subscriptions.items()):
                for sub in subs:
                    if sub.get("type") == "repo" and sub.get("download"):
                        targets.setdefault(sub["repo"], []).append(session)
            for repo, sessions in targets.items():
                try:
                    await self._sweep_repo_downloads(repo, sessions)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error(f"[GitHubDynamics] 扫描 {repo} 的 Releases 失败: {e}")

    async def _sweep_repo_downloads(self, repo: str, sessions: List[str]):
        if repo in self._invalid_repos:
            return
        releases = await self._rest_api_get(
            self._build_repo_api_url(repo, "releases", per_page=MAX_SCAN_ENTRIES),
            quiet_404=True,
        )
        if releases is None:
            if await self._repo_exists(repo) is False:
                await self._handle_invalid_repo(repo)
            return
        releases = self._filter_download_releases(releases)
        if not releases:
            return
        latest_id = str(releases[0].get("id", ""))
        for session in sessions:
            if not self._session_repo_download_enabled(session, repo):
                continue
            cursor = await self._get_download_cursor(session, repo)
            if not cursor:
                if latest_id:
                    await self._set_download_cursor(session, repo, latest_id)
                logger.info(f"[GitHubDynamics] 初始化 {repo} 下载游标: {latest_id}")
                continue
            if cursor == "__EMPTY__":
                # 开启下载时仓库还没有任何 Release；之后发布的都算新更新。
                new_releases = list(releases)
            else:
                new_releases = []
                for release in releases:
                    release_id = str(release.get("id", ""))
                    if release_id == cursor:
                        break
                    new_releases.append(release)
            if not new_releases:
                continue
            target = self._select_download_release(new_releases)
            if not target:
                continue
            deferred_count = next(
                (idx for idx, release in enumerate(new_releases) if release is target), 0
            )
            await self._enqueue_release(
                session, repo, target, deferred_count=deferred_count
            )
            target_id = str(target.get("id", ""))
            if target_id:
                await self._set_download_cursor(session, repo, target_id)
            logger.info(
                f"[GitHubDynamics] {repo} 本轮下载 Release {target_id}"
                f"（{self._download_limit_order()}，本轮新发现 {len(new_releases)} 个）"
            )

    @staticmethod
    def _asset_done(asset: Dict) -> bool:
        return asset.get("status") in ("ready", "sent", "skipped", "failed")

    def _item_ready(self, item: Dict) -> bool:
        return all(self._asset_done(a) for a in item.get("assets", []) or [])

    def _item_finished(self, item: Dict) -> bool:
        # 下载订阅不再走普通 Releases 文本推送，每条更新都必须先发仓库描述。
        if not item.get("desc_sent"):
            return False
        # 最早模式下载的 Release 末尾还有“未推送数量”提示，未发送前不算完成。
        if item.get("deferred_count") and not item.get("note_sent"):
            return False
        for asset in item.get("assets", []) or []:
            status = asset.get("status")
            if status == "sent":
                continue
            if status == "skipped":
                # 超限附件必须在会话里发过“过大 + 下载地址”提示后才算完成
                if (asset.get("browser_url") or asset.get("url")) and not asset.get(
                    "notice_sent"
                ):
                    return False
                continue
            if status == "failed":
                # 下载失败不再重试：发过“失败 + 下载地址”提示后即视为完成
                if not asset.get("notice_sent"):
                    return False
                continue
            return False
        return True

    def _drop_finished_item(self, session: str, item: Dict):
        if not self._item_finished(item):
            return
        items = self._download_state.get(session)
        if not items:
            return
        items.pop(item.get("id"), None)
        if not items:
            self._download_state.pop(session, None)

    def _oversized_notice(self, asset: Dict) -> str:
        name = asset.get("name") or "附件"
        url = asset.get("browser_url") or asset.get("url") or ""
        if asset.get("skip_reason") == "linkonly":
            return (
                f"📎 {name} 无法自动下载（源码归档需要登录验证）\n"
                f"🔗 下载地址：{url}"
            )
        limit_text = format_size(self._download_max_bytes())
        size_text = format_size(int(asset.get("size") or 0))
        name = asset.get("name") or "附件"
        url = asset.get("browser_url") or asset.get("url") or ""
        return (
            f"⚠️ 附件过大未下载：{name}（{size_text}）"
            f"超过单附件上限 {limit_text}。\n"
            f"🔗 下载地址：{url}"
        )

    async def _send_file_message(self, session: str, file_path: str, display_name: str) -> bool:
        try:
            chain = MessageChain(chain=[File(name=display_name, file=file_path)])
            await self.context.send_message(session, chain)
            size = os.path.getsize(file_path) if os.path.exists(file_path) else 0
            logger.info(f"[GitHubDynamics] 文件已发送: {display_name}（{size} 字节）")
            return True
        except Exception as e:
            logger.error(f"[GitHubDynamics] 发送文件 {display_name} 失败: {e}")
            return False

    @staticmethod
    def _sort_key(item: Dict):
        raw = str(item.get("published_at") or "")
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            ts = dt.timestamp()
        except Exception:
            ts = 0.0
        return (ts, int(item.get("release_id") or 0))

    async def _flush_downloads(self, force: bool = False):
        if not self._download_enabled_global():
            return
        if not force and self._is_dnd_active():
            return
        async with self._download_lock:
            for session in list(self._download_state.keys()):
                if not force and self._is_dnd_active():
                    return
                try:
                    await self._flush_session_downloads(session, force=force)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.error(f"[GitHubDynamics] 推送下载更新到 {session} 失败: {e}")

    async def _flush_session_downloads(self, session: str, force: bool = False):
        items = self._download_state.get(session) or {}
        ready = [
            it for it in items.values() if self._item_ready(it) and not self._item_finished(it)
        ]
        if not ready:
            if items and all(self._item_finished(it) for it in items.values()):
                self._download_state.pop(session, None)
                await self._save_download_state()
            return
        ready.sort(key=self._sort_key)
        # 按发布时间先后逐个发送“仓库描述 + 文件”；≥2 个更新时按同一顺序合并成一轮，
        # 描述由下载队列自己发送，不再依赖普通 Releases 文本推送。
        ops = []
        for item in ready:
            item_ops = []
            failures = []
            if not item.get("desc_sent"):
                item_ops.append(("text", item, None))
            for asset in item.get("assets", []) or []:
                if asset.get("status") == "skipped":
                    if (asset.get("browser_url") or asset.get("url")) and not asset.get(
                        "notice_sent"
                    ):
                        item_ops.append(("notice", item, asset))
                elif asset.get("status") == "ready" and not asset.get("sent"):
                    item_ops.append(("file", item, asset))
                elif asset.get("status") == "failed" and not asset.get("notice_sent"):
                    failures.append(("failnotice", item, asset))
            # 最早模式下把「还有多少条没推送」放在该仓库内容的末尾
            if item.get("deferred_count") and not item.get("note_sent"):
                item_ops.append(("note", item, None))
            # 失败提示放在该仓库的描述与文件之后
            ops.extend(item_ops)
            ops.extend(failures)
        if not ops:
            await self._save_download_state()
            for item in ready:
                self._drop_finished_item(session, item)
            return
        total = len(ops)
        threshold = max(int(self.config.get("download_msg_threshold", 10) or 10), 1)
        batch_size = max(int(self.config.get("download_batch_size", 10) or 10), 1)
        interval = max(int(self.config.get("download_batch_interval", 3) or 0), 0)
        use_batches = total > threshold
        if not use_batches:
            batch_size = total
        logger.info(
            f"[GitHubDynamics] 推送下载更新到 {session}：{len(ready)} 个仓库更新，" f"共 {len(ops)} 条消息（阈值 {threshold}，每批 {batch_size} 条，间隔 {interval} 秒，"
            f"{'分批发送' if use_batches else '一次发送'}）"
        )
        sent_in_batch = 0
        for kind, item, asset in ops:
            if not force and self._is_dnd_active():
                logger.info("[GitHubDynamics] 进入免打扰时段，暂停下载推送")
                break
            if use_batches and sent_in_batch >= batch_size:
                await asyncio.sleep(interval)
                sent_in_batch = 0
            ok = False
            if kind == "text":
                ok = await self._send_message_with_mentions(
                    session, item.get("description") or ""
                )
                if ok:
                    item["desc_sent"] = True
            elif kind == "notice":
                ok = await self._send_message_with_mentions(
                    session, self._oversized_notice(asset)
                )
                if ok:
                    asset["notice_sent"] = True
            elif kind == "failnotice":
                ok = await self._send_message_with_mentions(
                    session, self._download_failure_text(item, [asset])
                )
                if ok:
                    asset["notice_sent"] = True
            elif kind == "note":
                remaining = int(item.get("deferred_count") or 0)
                ok = await self._send_message_with_mentions(
                    session,
                    f"⏳ {item.get('repo', '')} 还有 {remaining} 条更新未推送，下一轮继续",
                )
                if ok:
                    item["note_sent"] = True
            else:
                path = asset.get("path") or ""
                if not path or not os.path.exists(path):
                    asset["status"] = "failed"
                    asset["error"] = "本地文件已丢失，重新下载"
                    asset["next_retry_at"] = 0
                    await self._save_download_state()
                    break
                ok = await self._send_file_message(
                    session, path, asset.get("display_name") or asset.get("name") or "file"
                )
                if ok:
                    asset["sent"] = True
                    asset["status"] = "sent"
                    try:
                        os.remove(path)
                        asset["path"] = ""
                    except OSError as e:
                        logger.warning(
                            f"[GitHubDynamics] 已发送文件但删除失败: {path}: {e}"
                        )
            if not ok:
                break
            sent_in_batch += 1
            await self._save_download_state()
            self._drop_finished_item(session, item)
            await self._save_download_state()

    async def _remove_pending_for(self, session: str, repo: str):
        items = self._download_state.get(session) or {}
        for item_id, item in list(items.items()):
            if item.get("repo") != repo:
                continue
            for asset in item.get("assets", []) or []:
                path = asset.get("path") or ""
                if path and os.path.exists(path):
                    try:
                        os.remove(path)
                    except OSError:
                        pass
            items.pop(item_id, None)
        if not items:
            self._download_state.pop(session, None)
        await self._save_download_state()

    async def _download_loop(self):
        await asyncio.sleep(10)
        next_sweep = 0.0
        while True:
            try:
                # 先处理开关「开 → 关」：立即删除已下载待发送的附件
                await self._detect_download_switch_change()
                if self._download_enabled_global():
                    now = time.monotonic()
                    if now >= next_sweep:
                        await self._download_sweep()
                        next_sweep = now + self._download_poll_seconds()
                    if not self._is_dnd_active():
                        await self._flush_downloads()
            except asyncio.CancelledError:
                logger.info("[GitHubDynamics] 下载推送任务已取消")
                return
            except Exception as e:
                logger.error(f"[GitHubDynamics] 下载推送任务出错: {e}")
            await asyncio.sleep(DOWNLOAD_TICK_INTERVAL)
    # ========================= 轮询与推送 =========================
    async def _poll_once(self):
        """执行一次轮询；通过锁串行化，避免定时轮询与免打扰结束补发并发。"""
        async with self._poll_lock:
            await self._do_poll()

    async def _poll_loop(self):
        await asyncio.sleep(10)
        while True:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                logger.info("[GitHubDynamics] 轮询任务已取消")
                return
            except Exception as e:
                logger.error(f"[GitHubDynamics] 轮询出错: {e}")
            await asyncio.sleep(self.poll_interval)

    async def _do_poll(self):
        if not self.github_token:
            return
        if self._is_dnd_active():
            logger.debug("[GitHubDynamics] 免打扰时段内跳过轮询，结束后统一获取")
            return

        session_messages: Dict[str, List[str]] = {}

        for session, items in list(self.subscriptions.items()):
            for sub in items:
                try:
                    if sub["type"] == "user":
                        last_cursor = await self._get_cursor(session, sub)
                        if not last_cursor:
                            await self._init_subscription_cursor(session, sub)
                            last_cursor = await self._get_cursor(session, sub)
                            if not last_cursor:
                                continue
                        new_entries, new_cursor = await self._fetch_new_user_entries(sub["username"], last_cursor)
                        if new_entries:
                            msg = await self._format_user_entries(sub["username"], new_entries)
                            if msg:
                                session_messages.setdefault(session, []).append(msg)
                        if new_cursor and new_cursor != last_cursor:
                            await self._set_cursor(session, sub, new_cursor)

                    elif sub["type"] == "repo":
                        if sub["repo"] in self._invalid_repos:
                            continue
                        all_new_entries = []
                        for ev_type in sub["events"]:
                            last_cursor = await self._get_cursor(session, sub, ev_type)
                            if not last_cursor:
                                await self._init_subscription_cursor(session, sub)
                                last_cursor = await self._get_cursor(session, sub, ev_type)
                                if not last_cursor:
                                    continue
                            new_entries, new_cursor = await self._fetch_new_repo_entries(sub["repo"], ev_type, last_cursor)
                            if sub["repo"] in self._invalid_repos:
                                break
                            if new_cursor and new_cursor != last_cursor:
                                await self._set_cursor(session, sub, new_cursor, ev_type)
                            if ev_type == "releases" and sub.get("download"):
                                # 下载订阅的 Release 由下载队列单独发送「描述 + 文件」，
                                # 这里只推进游标，避免同一条 Release 再以普通文本推送一次。
                                continue
                            if new_entries:
                                all_new_entries.extend(new_entries)
                        if all_new_entries:
                            all_new_entries.sort(key=lambda x: x.get("published_raw", x.get("published", "")), reverse=True)
                            unique = {e["id"]: e for e in all_new_entries}.values()
                            limit = self._effective_max_entries()
                            limited = list(unique)[:limit] if limit > 0 else list(unique)
                            msg = self._format_repo_entries(sub["repo"], sub["events"], limited)
                            if msg:
                                session_messages.setdefault(session, []).append(msg)

                    else:
                        last_cursor = await self._get_cursor(session, sub)
                        if not last_cursor:
                            await self._init_subscription_cursor(session, sub)
                            last_cursor = await self._get_cursor(session, sub)
                            if not last_cursor:
                                continue
                        new_entries, new_cursor = await self._fetch_new_project_entries(sub["org"], sub["number"], last_cursor)
                        if new_entries:
                            new_entries.sort(key=lambda x: x.get("raw_updated_at", ""), reverse=True)
                            msg = await self._format_project_entries(f"{sub['org']}/{sub['number']}", new_entries)
                            if msg:
                                session_messages.setdefault(session, []).append(msg)
                        if new_cursor and new_cursor != last_cursor:
                            await self._set_cursor(session, sub, new_cursor)

                except Exception as e:
                    logger.error(f"[GitHubDynamics] 处理订阅 {sub} 失败: {e}")

        for session, msg_list in session_messages.items():
            full_msg = "\n\n".join(msg_list)
            full_msg = self._ensure_blank_between_sections(full_msg)
            if self._dnd_catchup:
                # 补发期间可能积累较多动态，按长度切分避免单条消息被平台截断
                for part in self._split_message_text(full_msg):
                    if not await self._send_message_with_mentions(session, part):
                        break
            else:
                await self._send_message_with_mentions(session, full_msg)

    # ========================= 消息发送（唯一添加 的地方，并先清除旧表情） =========================
    async def _send_message_with_mentions(self, session: str, full_msg: str) -> bool:
        if not full_msg or not full_msg.strip():
            return True

        parts = self._split_message_bytes(full_msg)
        total = len(parts)
        for index, part in enumerate(parts, 1):
            chain = self._build_message_chain(part)
            try:
                await self.context.send_message(session, chain)
            except Exception as e:
                size = len(part.encode("utf-8"))
                logger.error(
                    f"[GitHubDynamics] 推送到 {session} 失败（第 {index}/{total} 段，"
                    f"{size} 字节，全文 {len(full_msg.encode('utf-8'))} 字节）: {e}"
                )
                return False
            if index < total:
                await asyncio.sleep(MESSAGE_PART_INTERVAL)
        if total > 1:
            logger.info(f"[GitHubDynamics] 长消息已分 {total} 段发送到 {session}")
        return True

    def _build_message_chain(self, text: str) -> MessageChain:
        """把一段文本构建成消息链，并在开启 at 时把 (login) 替换成 @。"""
        chain = MessageChain()
        lines = text.splitlines(keepends=True)

        pattern = re.compile(r'（([a-zA-Z0-9](?:[a-zA-Z0-9]|-(?=[a-zA-Z0-9])){0,38})）')

        for line in lines:
            if not self.at_enable:
                chain.message(line)
                continue

            last_end = 0
            for match in pattern.finditer(line):
                start, end = match.span()
                if start > last_end:
                    chain.message(line[last_end:start])
                login = match.group(1)
                chain.message(f"（{login}）")
                qq = self._resolve_qq_for_username(login)
                if qq:
                    chain.at(login, qq)
                    chain.message(" ‎")
                last_end = end
            if last_end < len(line):
                chain.message(line[last_end:])
        return chain

    # ========================= 强制获取最新动态（用于 pushnow） =========================
    async def _fetch_latest_entries_force(self, sub: Dict, include_download: bool = False) -> List[Dict]:
        entries = []
        if sub["type"] == "user":
            events = await self._fetch_user_events(sub["username"], per_page=self.max_entries or 10)
            if events:
                for ev in events[: self.max_entries or 10]:
                    entry = await self._build_user_entry_dict(ev, sub["username"])
                    if entry:
                        entries.append(entry)
        elif sub["type"] == "repo":
            for ev_type in sub["events"]:
                if ev_type == "releases" and sub.get("download") and not include_download:
                    # 自动推送时下载订阅的 Release 统一由下载队列发送「描述 + 文件」；
                    # gh pushnow 手动查询则包含最新 Release 文本（不触发下载）
                    continue
                per_page = MAX_SCAN_ENTRIES if ev_type in ("issues", "releases") else (self.max_entries or 10)
                url = self._build_repo_api_url(sub["repo"], ev_type, per_page=per_page)
                items = await self._rest_api_get(url, quiet_404=True)
                if items is None:
                    if await self._repo_exists(sub["repo"]) is False:
                        await self._handle_invalid_repo(sub["repo"])
                    continue
                if items and ev_type == "issues":
                    items = self._filter_issue_items(items)
                elif items and ev_type == "releases":
                    items = self._filter_release_items(items)
                if items:
                    for item in items[: self.max_entries or 10]:
                        entry = await self._build_repo_entry_dict(item, ev_type, repo=sub["repo"])
                        if entry:
                            entries.append(entry)
        else:
            items = await self._fetch_project_items(sub["org"], sub["number"], first=self.max_entries or 10)
            if items:
                for item in items[: self.max_entries or 10]:
                    entry = await self._build_project_entry_dict(item, sub["org"], sub["number"])
                    if entry:
                        entries.append(entry)
        unique = {}
        for e in entries:
            unique[e["id"]] = e
        result = list(unique.values())
        if sub["type"] == "project":
            result.sort(key=lambda x: x.get("raw_updated_at", ""), reverse=True)
        else:
            result.sort(key=lambda x: x.get("published_raw", x.get("published", "")), reverse=True)
        # gh pushnow 只推送每个订阅的最新 1 条，避免一次性汇总大量历史动态
        return result[:1]

    def _ensure_blank_between_sections(self, text: str) -> str:
        SECTION_EMOJIS = {'👤', '📢', '🐛', '📦', '🖥️'}
        lines = text.splitlines()
        new_lines = []
        first_section = True
        for line in lines:
            stripped = line.strip()
            is_section_start = (
                stripped and 
                stripped[0] in SECTION_EMOJIS and
                not stripped.startswith('➤')
            )
            if is_section_start:
                if first_section:
                    first_section = False
                else:
                    new_lines.append('\n————————————————\n')
            new_lines.append(line)
        return '\n'.join(new_lines)

    def _message_style(self) -> str:
        """推送消息详略程度：detailed（默认，完整信息）或 concise（简洁）。"""
        value = str(self.config.get("message_style", "detailed") or "detailed").strip().lower()
        return "concise" if value == "concise" else "detailed"

    # ========================= 消息格式化（纯文本，无表情） =========================
    async def _format_user_entries(self, username: str, entries: List[Dict]) -> str:
        display_name = entries[0].get("author_display", "") if entries else username
        if not display_name:
            name = await self._fetch_user_name(username)
            display_name = self._format_user_display_by_login(username, name)
        concise = self._message_style() == "concise"
        lines = [f"👤 用户 {display_name} 的最新动态（{len(entries)} 条）：\n"]
        for i, e in enumerate(entries, 1):
            lines.append(f"  {i}. {e['title']}")
            if e.get("published"):
                lines.append(f"     🕐 时间：{e['published']}")
            if not concise:
                if e.get("content"):
                    lines.append(f"     📝 {e['content']}")
                for upd in e.get("updates", []):
                    lines.append(f"     ➤ {upd}‎")
                author = e.get("author_display", "")
                if author:
                    lines.append(f"     🙋 提出者：{author}‎")
            if e.get("link"):
                lines.append(f"     🔗 {e['link']}")
            lines.append("")
        return "\n".join(lines)

    def _format_repo_entries(self, repo: str, event_types: List[str], entries: List[Dict]) -> str:
        icon_map = {"issues": "🐛", "commits": "🖥️", "releases": "📦"}
        icons = " ".join([icon_map.get(et, "🔔") for et in event_types])
        concise = self._message_style() == "concise"
        lines = [f"{icons} 仓库 {repo} 的最新动态（{len(entries)} 条）：\n"]
        for i, e in enumerate(entries, 1):
            lines.append(f"  {i}. {e['title']}")
            if e.get("published"):
                lines.append(f"     🕐 时间：{e['published']}")
            if not concise:
                if e.get("content"):
                    lines.append(f"     📝 详情：{e['content']}")
                for upd in e.get("updates", []):
                    lines.append(f"     ➤ {upd}‎")
                author = e.get("author_display", "")
                if author:
                    lines.append(f"     🙋 提出者：{author}‎")
                if e.get("assignees_display"):
                    ass_str = "，".join(e["assignees_display"])
                    lines.append(f"     🔔 指派给：{ass_str}‎")
            if e.get("link"):
                lines.append(f"     🔗 {e['link']}")
            lines.append("")
        return "\n".join(lines)

    async def _format_project_entries(self, project_id: str, entries: List[Dict]) -> str:
        concise = self._message_style() == "concise"
        lines = [f"📢 组织项目 {project_id} 的最新动态（{len(entries)} 条）：\n"]
        for i, e in enumerate(entries, 1):
            lines.append(f"  {i}. {e['title']}")
            if e.get("published"):
                lines.append(f"     🕐 时间：{e['published']}")
            if not concise:
                for upd in e.get("updates", []):
                    lines.append(f"     ➤ {upd}‎")
                author = e.get("author_display", "")
                if author:
                    lines.append(f"‎     🙋 提出者：{author}‎")
                if e.get("assignees_display"):
                    ass_str = "，".join(e["assignees_display"])
                    lines.append(f"     🔔 指派给：{ass_str}‎")
            if e.get("link"):
                lines.append(f"     🔗 {e['link']}")
            lines.append("")
        return "\n".join(lines)

    # ========================= 订阅管理命令 =========================
    async def _cmd_subscribe(self, event: AstrMessageEvent, target: str):
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        session = get_session_id(event)

        sub = None
        display = ""

        repo_target, events_part = self._strip_events_suffix(target)
        repo_spec = ""
        if "/" in repo_target and not RE_PROJECT_ITEM.match(target):
            repo_spec = self._normalize_repo_spec(repo_target)

        if RE_PROJECT_ITEM.match(target):
            match = RE_PROJECT_ITEM.match(target)
            org, num = match.group(1), int(match.group(2))
            sub = {"type": "project", "org": org, "number": num}
            display = f"项目 {org}/{num}"
        elif repo_spec:
            if not events_part:
                events_part = "commits"
            event_list = [e.strip().lower() for e in events_part.split(",") if e.strip()]
            events = {"issues": False, "commits": False, "releases": False}
            for e in event_list:
                if e in events:
                    events[e] = True
                else:
                    yield event.plain_result(f"❌ 无效的事件类型: {e}，可选: issues, commits, releases")
                    return
            if not any(events.values()):
                events["commits"] = True
            resolved = await self._resolve_repo_spec(repo_spec)
            if not resolved:
                if self._is_repo_dmca(repo_spec):
                    yield event.plain_result(f"❌ {repo_spec} 仓库已被DMCA，无法订阅")
                    return
                yield event.plain_result(
                    f"❌ 找不到仓库 {repo_spec}：GitHub 上不存在，已记录的自建实例也没有它。\n"
                    "自建实例可写 host/owner/repo 或完整地址，也可在插件配置 custom_hosts 中填入站点地址"
                )
                return
            auto_routed = resolved != repo_spec
            repo_spec = resolved
            sub = {"type": "repo", "repo": repo_spec, "events": [e for e, enabled in events.items() if enabled]}
            display = f"仓库 {repo_spec} 的 {', '.join(sub['events'])}"
            if auto_routed:
                display += "（自动识别为自建实例）"
        else:
            if not RE_USER.match(target):
                yield event.plain_result("❌ 用户名格式不正确")
                return
            sub = {"type": "user", "username": target}
            display = f"用户 {target}"

        for existing in self.subscriptions.get(session, []):
            if existing == sub:
                yield event.plain_result(f"⚠️ 当前会话已订阅 {display}")
                return

        if session not in self.subscriptions:
            self.subscriptions[session] = []
        self.subscriptions[session].append(sub)
        if sub.get("type") == "repo":
            self._invalid_repos.discard(sub["repo"])
            host, _, _ = self._split_repo_spec(sub["repo"])
            if not self._is_github_host(host):
                await self._remember_host(host)
        self._sync_subscriptions_to_config()
        await self._init_subscription_cursor(session, sub)
        yield event.plain_result(f"✅ 已成功订阅：{display}")

    async def _cmd_unsubscribe(self, event: AstrMessageEvent, index: Optional[str] = None):
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        session = get_session_id(event)
        items = self.subscriptions.get(session, [])
        if not items:
            yield event.plain_result("当前会话没有任何订阅")
            return

        if index is None:
            msg = "📋 当前会话的订阅列表：\n"
            for i, sub in enumerate(items, 1):
                msg += f"{i}. {self._format_sub(sub)}\n"
            msg += "请使用 gh unsubscribe <序号> 取消对应的订阅"
            yield event.plain_result(msg)
            return

        try:
            idx = int(index) - 1
            if idx < 0 or idx >= len(items):
                yield event.plain_result(f"❌ 序号无效，请输入 1-{len(items)} 之间的数字")
                return
            removed = items.pop(idx)
            if removed.get("type") == "repo":
                async with self._download_lock:
                    await self._remove_pending_for(session, removed["repo"])
                await self._clear_download_cursor(session, removed["repo"])
            if not items:
                del self.subscriptions[session]
            self._sync_subscriptions_to_config()
            yield event.plain_result(f"✅ 已取消订阅：{self._format_sub(removed)}")
        except ValueError:
            yield event.plain_result("❌ 序号必须为数字")

    async def _cmd_download(self, event: AstrMessageEvent, target: Optional[str]):
        """gh download：数字序号=补发该订阅最新 Release；仓库目标=立即下载并推送该仓库最新 Release。"""
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        if not target:
            yield event.plain_result(
                "用法：\n"
                "- gh download owner/repo   立即下载并推送该仓库最新 Release（无需订阅，需全局开关）\n"
                "- gh download <序号>   重新下载并发送该订阅仓库最新 Release"
            )
            return
        if target.isdigit():
            async for result in self._cmd_redownload(event, target):
                yield result
            return

        repo_target, _ = self._strip_events_suffix(target)
        repo_part = self._normalize_repo_spec(repo_target)
        if not repo_part:
            yield event.plain_result(
                "❌ 仓库格式不正确，应为 owner/repo；"
                "自建实例可写 host/owner/repo 或完整地址（下载推送只支持仓库）"
            )
            return
        if not self._download_enabled_global():
            yield event.plain_result(
                "❌ 全局下载推送开关未启用，请先在插件设置中开启 download_push_enabled"
            )
            return
        resolved = await self._resolve_repo_spec(repo_part)
        if not resolved:
            yield event.plain_result(
                f"❌ 找不到仓库 {repo_part}：GitHub 上不存在，已记录的自建实例也没有它"
            )
            return
        repo_part = resolved
        yield event.plain_result(f"⬇️ 正在下载 {repo_part} 的 releases…")
        async for result in self._manual_push_release(event, repo_part):
            yield result

    async def _cmd_setdownload(self, event: AstrMessageEvent, index: Optional[str]):
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        session = get_session_id(event)
        items = self.subscriptions.get(session, [])
        if not items:
            yield event.plain_result("当前会话没有任何订阅，请先使用 gh subscribe 添加订阅。")
            return
        if not index:
            yield event.plain_result(
                "用法：gh setdownload <序号|作者/仓库>，序号可通过 gh list 查看。"
            )
            return
        target = index.strip()
        sub = None
        if target.isdigit():
            idx = int(target) - 1
            if idx < 0 or idx >= len(items):
                yield event.plain_result(f"❌ 序号超出范围，当前共有 {len(items)} 个订阅")
                return
            sub = items[idx]
        else:
            head, _ = self._strip_events_suffix(target)
            spec = self._normalize_repo_spec(head)
            if not spec:
                yield event.plain_result(
                    "❌ 无法识别的仓库，请写 序号、作者/仓库 或 host/作者/仓库"
                )
                return
            host, owner, name = self._split_repo_spec(spec)
            for candidate in items:
                if candidate.get("type") != "repo":
                    continue
                c_host, c_owner, c_name = self._split_repo_spec(
                    candidate.get("repo") or ""
                )
                if not c_owner or not c_name:
                    continue
                if self._is_github_host(host):
                    matched = (
                        c_owner.lower() == owner.lower()
                        and c_name.lower() == name.lower()
                    )
                else:
                    matched = (
                        c_host.lower(),
                        c_owner.lower(),
                        c_name.lower(),
                    ) == (host.lower(), owner.lower(), name.lower())
                if matched:
                    sub = candidate
                    break
            if sub is None:
                shown = spec if not self._is_github_host(host) else f"{owner}/{name}"
                yield event.plain_result(
                    f"❌ 当前会话没有订阅仓库 {shown}，"
                    f"请先 gh subscribe {shown} 再开启下载推送。"
                )
                return
        if sub.get("type") != "repo":
            yield event.plain_result("❌ 只有仓库订阅支持 Releases 下载推送")
            return
        repo = sub["repo"]
        enabling = not bool(sub.get("download"))
        if enabling and not self._download_enabled_global():
            yield event.plain_result(
                "❌ 全局下载推送开关未启用，请先在插件设置中开启 download_push_enabled"
            )
            return
        sub["download"] = enabling
        self._sync_subscriptions_to_config()
        if enabling:
            await self._init_download_cursor(session, repo)
            yield event.plain_result(
                f"✅ 已开启仓库 {repo} 的 Releases 下载推送。"
                "检测到新 Release 时会立即下载到服务器，并在免打扰结束后按发布时间顺序发送。"
            )
        else:
            async with self._download_lock:
                await self._remove_pending_for(session, repo)
            await self._clear_download_cursor(session, repo)
            yield event.plain_result(
                f"✅ 已关闭仓库 {repo} 的 Releases 下载推送，并清理未发送的下载文件。"
            )

    async def _manual_push_release(self, event: AstrMessageEvent, repo: str):
        """手动下载并推送指定仓库最新 Release：不要求已订阅，但要求全局开关开启。"""
        session = get_session_id(event)
        if not self._download_enabled_global():
            yield event.plain_result(
                "❌ 全局下载推送开关未启用，请先在插件设置中开启 download_push_enabled"
            )
            return
        entries = await self._rest_api_get(
            self._build_repo_api_url(repo, "releases", per_page=MAX_SCAN_ENTRIES), quiet_404=True
        )
        if entries is None:
            if await self._repo_exists(repo) is False:
                await self._handle_invalid_repo(repo)
                yield event.plain_result(self._repo_gone_reply_text(repo))
            else:
                yield event.plain_result("❌ 获取 Release 失败，请检查仓库地址、token 权限或网络后重试。")
            return
        if not entries:
            yield event.plain_result(f"❌ 仓库 {repo} 暂无 Release。")
            return
        candidates = self._filter_download_releases(list(entries))
        if not candidates:
            if self._include_prerelease():
                yield event.plain_result("❌ 没有找到可下载的 Release。")
            else:
                yield event.plain_result(
                    f"❌ 仓库 {repo} 暂无正式版 Release"
                    "（当前设置为只下载正式版；可在插件设置中把「下载 Release 是否包含预发布版」改为包含预发布版）。"
                )
            return
        release = candidates[0]
        try:
            release_id = int(release.get("id") or 0)
        except (TypeError, ValueError):
            release_id = 0
        if release_id <= 0:
            yield event.plain_result("❌ Release 数据不完整，无法下载。")
            return
        tag = str(release.get("tag_name") or release.get("name") or release_id)
        item_id = f"{repo}@{release_id}"
        logger.info(f"[GitHubDynamics] 手动下载推送: {repo} {tag}（{session}）")
        async with self._download_lock:
            # 清掉同一条 Release 的旧记录与旧文件，确保能够重新入队
            state_items = self._download_state.get(session) or {}
            old = state_items.pop(item_id, None)
            if old:
                for asset in old.get("assets", []) or []:
                    path = asset.get("path") or ""
                    if path and os.path.exists(path):
                        try:
                            os.remove(path)
                        except OSError:
                            pass
                if not state_items:
                    self._download_state.pop(session, None)
                await self._save_download_state()
            await self._enqueue_release(session, repo, release)
            manual_item = (self._download_state.get(session) or {}).get(item_id)
            if manual_item is not None:
                # 手动补发不依赖该仓库的下载开关，重启后也不要被 prune 清掉
                manual_item["manual"] = True
                await self._save_download_state()
        item = (self._download_state.get(session) or {}).get(item_id)
        if item is None:
            yield event.plain_result(f"❌ {repo} {tag} 没有可发送的附件。")
            return
        # 手动指令不受免打扰限制：下载完成后立即把提示合并成一条再发文件
        stats = await self._deliver_manual_item(session, item_id)
        if not (stats.get("text") or stats.get("files") or stats.get("notified")):
            yield event.plain_result(f"❌ {repo} {tag} 没有可发送的附件。")

    def _manual_release_caption(self, item: Dict) -> str:
        """gh download 发送完附件后补发的收尾信息：标出本次下载的 Release 标题与版本号。"""
        repo = str(item.get("repo") or "")
        tag = str(item.get("tag") or "")
        name = str(item.get("name") or "")
        lines = [f"📦 下载完成：{repo}" if repo else "📦 下载完成"]
        if name and name != tag:
            lines.append(f"🏷️ {name}（{tag}）")
        elif tag:
            lines.append(f"🏷️ 版本：{tag}")
        link = str(item.get("html_url") or "")
        if link:
            lines.append(f"🔗 {link}")
        return chr(10).join(lines)

    async def _deliver_manual_item(self, session: str, item_id: str) -> Dict[str, int]:
        """手动 gh download：只把超限/失败提示合并成一条文本，附件逐个发送，最后补发标题 / 版本信息。"""
        stats = {"text": 0, "files": 0, "notified": 0, "skipped": 0, "failed": 0}
        async with self._download_lock:
            items = self._download_state.get(session) or {}
            item = items.get(item_id)
            if not item:
                return stats
            # 手动下载直接用 gh download 看到仓库名即可，不再重复发“仓库更新”描述块；
            # 这里把 desc_sent 置位，避免后续补发时又把描述补出来。
            item["desc_sent"] = True
            parts: List[str] = []
            pending: List[Dict] = []
            for asset in item.get("assets", []) or []:
                url = asset.get("browser_url") or asset.get("url") or ""
                if not url:
                    continue
                if asset.get("notice_sent"):
                    stats["notified"] += 1
                    continue
                status = asset.get("status")
                if status == "skipped":
                    parts.append(self._oversized_notice(asset))
                    pending.append(asset)
                    stats["skipped"] += 1
                elif status == "failed":
                    parts.append(self._format_asset_failure(item, asset))
                    pending.append(asset)
                    stats["failed"] += 1
            if parts:
                if not await self._send_message_with_mentions(session, chr(10).join(parts)):
                    await self._save_download_state()
                    return stats
                stats["text"] = 1
                for asset in pending:
                    asset["notice_sent"] = True
                await self._save_download_state()
            for asset in item.get("assets", []) or []:
                if asset.get("status") != "ready" or asset.get("sent"):
                    continue
                path = asset.get("path") or ""
                if not path or not os.path.exists(path):
                    asset["status"] = "failed"
                    asset["error"] = "本地文件已丢失，请重新下载"
                    asset["notice_sent"] = False
                    await self._save_download_state()
                    return stats
                ok = await self._send_file_message(
                    session,
                    path,
                    asset.get("display_name") or asset.get("name") or "file",
                )
                if not ok:
                    return stats
                asset["sent"] = True
                asset["status"] = "sent"
                try:
                    os.remove(path)
                    asset["path"] = ""
                except OSError as e:
                    logger.warning(
                        f"[GitHubDynamics] 已发送文件但删除失败: {path}: {e}"
                    )
                stats["files"] += 1
                await self._save_download_state()
            if stats["files"] > 0:
                # 下载并发送完附件后补一条标题 / 版本提示，文件本身没写版本时也能确认下的是哪一版
                caption = self._manual_release_caption(item)
                if caption:
                    if await self._send_message_with_mentions(session, caption):
                        stats["caption"] = 1
                    else:
                        logger.warning(f"[GitHubDynamics] 发送下载版本提示失败: {item_id}")
            self._drop_finished_item(session, item)
            await self._save_download_state()
        return stats

    async def _cmd_redownload(self, event: AstrMessageEvent, index: Optional[str]):
        """重新下载并发送指定仓库最新的一条 Release（即使此前已经发送过）。"""
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        session = get_session_id(event)
        items = self.subscriptions.get(session, [])
        if not items:
            yield event.plain_result("当前会话没有任何订阅，请先使用 gh subscribe 添加订阅。")
            return
        if not index:
            yield event.plain_result("用法：gh download <序号>，序号可通过 gh list 查看。")
            return
        try:
            idx = int(index) - 1
        except ValueError:
            yield event.plain_result("❌ 序号必须为数字")
            return
        if idx < 0 or idx >= len(items):
            yield event.plain_result(f"❌ 序号超出范围，当前共有 {len(items)} 个订阅")
            return
        sub = items[idx]
        if sub.get("type") != "repo":
            yield event.plain_result("❌ 只有仓库订阅支持 Releases 下载推送")
            return
        repo = sub["repo"]
        if not self._download_enabled_global():
            yield event.plain_result(
                "❌ 全局下载推送开关未启用，请先在插件设置中开启 download_push_enabled"
            )
            return
        yield event.plain_result(f"⬇️ 正在下载 {repo} 的 releases…")
        async for result in self._manual_push_release(event, repo):
            yield result

    async def _cmd_list(self, event: AstrMessageEvent):
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        session = get_session_id(event)
        items = self.subscriptions.get(session, [])
        if not items:
            yield event.plain_result("当前会话没有任何订阅。使用 gh subscribe 添加订阅。")
            return
        msg = "📋 当前会话的订阅列表：\n"
        for i, sub in enumerate(items, 1):
            msg += f"{i}. {self._format_sub(sub)}\n"
        status = self._dnd_status_text() or "🌙 免打扰：已关闭（gh dnd on 可开启）"
        msg += f"\n{status}"
        global_download = "已开启" if self._download_enabled_global() else "已关闭"
        msg += f"\n⬇️ Releases 下载推送全局开关：{global_download}"
        yield event.plain_result(msg)

    async def _cmd_dnd(self, event: AstrMessageEvent, action: Optional[str]):
        """免打扰总开关：gh dnd [on|off|status]，与设置页的 dnd_enable 共用同一字段。"""
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return

        arg = (action or "").strip().lower()
        if not arg or arg in ["status", "state", "状态", "查询"]:
            if not bool(self.config.get("dnd_enable", False)):
                yield event.plain_result(
                    "🌙 免打扰总开关：已关闭\n"
                    "用 gh dnd on 开启，或到插件设置里打开「启用固定时间免打扰」。"
                )
                return
            if not self._dnd_window():
                yield event.plain_result(
                    "🌙 免打扰总开关：已开启，但时间段配置无效"
                    f"（当前 {self._dnd_range_text()}，需为 HH:MM 且起止时间不同）"
                )
                return
            if self._is_dnd_active():
                yield event.plain_result(
                    f"🌙 免打扰总开关：已开启（{self._dnd_range_text()}）\n"
                    "当前处于免打扰时段，期间暂停自动推送（gh pushnow 仍可立即推送）；"
                    "结束后会自动统一获取并发送。"
                )
            else:
                yield event.plain_result(
                    f"🌙 免打扰总开关：已开启（{self._dnd_range_text()}）\n当前不在免打扰时段。"
                )
            return

        if arg in ["on", "enable", "true", "1", "开", "开启"]:
            enable = True
        elif arg in ["off", "disable", "false", "0", "关", "关闭"]:
            enable = False
        else:
            yield event.plain_result("用法：gh dnd [on|off|status]")
            return

        if bool(self.config.get("dnd_enable", False)) == enable:
            yield event.plain_result(
                f"🌙 免打扰总开关：{'已开启' if enable else '已关闭'}（无需重复设置）"
            )
            return

        self.config["dnd_enable"] = enable
        try:
            self.config.save_config()
        except Exception as e:
            logger.error(f"[GitHubDynamics] 保存免打扰总开关失败: {e}")
            yield event.plain_result(
                "⚠️ 免打扰总开关已临时修改，但写入插件设置失败，重启后可能恢复原值。"
            )
            return

        if enable:
            if not self._dnd_window():
                yield event.plain_result(
                    "🌙 免打扰总开关：已开启，但时间段配置无效"
                    f"（当前 {self._dnd_range_text()}），请到插件设置里把开始/结束时间改成 HH:MM 且起止不同。"
                )
                return
            active = self._is_dnd_active()
            extra = "当前正处于该时段，推送已暂停。" if active else "当前不在该时段。"
            yield event.plain_result(
                f"🌙 免打扰总开关：已开启（{self._dnd_range_text()}）\n{extra}已同步到插件设置。"
            )
        else:
            yield event.plain_result(
                "🌙 免打扰总开关：已关闭\n"
                "已同步到插件设置；若刚退出免打扰时段，30 秒内会自动补发期间积压的更新。"
            )

    async def _cmd_pushnow(self, event: AstrMessageEvent, index: Optional[str] = None):
        """gh pushnow [序号]：不带序号推送全部订阅，带序号只推送该订阅（序号同 gh list）。"""
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return
        if not self.github_token:
            yield event.plain_result("❌ 未配置 github_token，无法执行推送")
            return
        # 免打扰时段内也允许手动立即推送：越过免打扰直接发；
        # 推送成功后会把游标推进到最新，清掉这段时间积累的待推送并重新累计（见下方）。
        was_dnd = self._is_dnd_active()
        session = get_session_id(event)
        items = self.subscriptions.get(session, [])
        if not items:
            yield event.plain_result("当前会话没有任何订阅，请先使用 gh subscribe 添加订阅。")
            return
        targets = items
        if index is not None:
            try:
                idx = int(index) - 1
            except (TypeError, ValueError):
                yield event.plain_result("❌ 序号必须为数字，用法：gh pushnow <序号>（序号见 gh list）")
                return
            if idx < 0 or idx >= len(items):
                yield event.plain_result(
                    f"❌ 序号超出范围，当前共有 {len(items)} 个订阅（序号见 gh list）"
                )
                return
            targets = [items[idx]]
            yield event.plain_result(
                f"🔄 正在获取第 {idx + 1} 个订阅（{self._format_sub(targets[0])}）的最新动态..."
            )
        else:
            yield event.plain_result("🔄 正在获取已订阅目标的最新动态...")

        msg_list = []
        for sub in targets:
            entries = await self._fetch_latest_entries_force(sub, include_download=True)
            if entries:
                if sub["type"] == "user":
                    msg = await self._format_user_entries(sub["username"], entries)
                elif sub["type"] == "repo":
                    msg = self._format_repo_entries(sub["repo"], sub["events"], entries)
                else:
                    msg = await self._format_project_entries(f"{sub['org']}/{sub['number']}", entries)
                if msg:
                    msg_list.append(msg)

        if msg_list:
            batches = self._batch_pushnow_messages(msg_list)
            if index is None:
                # 不带序号：预计发出的消息超过 PUSHNOW_MERGE_OVER 条时，自动合并后再按字节上限重新排版
                batches = self._merge_pushnow_batches(msg_list, batches)
            failed = False
            for idx, full_msg in enumerate(batches):
                ok = await self._send_message_with_mentions(session, full_msg)
                if not ok:
                    failed = True
                    break
                if idx < len(batches) - 1:
                    await asyncio.sleep(MESSAGE_PART_INTERVAL)
            if failed:
                yield event.plain_result(
                    "❌ 推送失败：消息可能被平台风控或长度限制拦截，"
                    "请稍后重试；也可用 gh check 单独查询某个目标。"
                )
            elif was_dnd:
                await self._reset_subscription_cursors_after_pushnow(session, targets)
        else:
            yield event.plain_result(
                "✅ 该订阅暂无最新动态。"
                if index is not None
                else "✅ 所有订阅均无最新动态。"
            )

    async def _reset_subscription_cursors_after_pushnow(self, session: str, targets: List[Dict]):
        """免打扰期间 gh pushnow 推送成功后：把订阅游标推进到当前最新。

        这样免打扰期间积累的待推送被清除，之后的新动态从最新位置重新累计；
        免打扰结束时不会再重复补发刚才已经推送过的内容。
        """
        for sub in targets:
            try:
                await self._init_subscription_cursor(session, sub)
            except Exception as e:
                logger.error(f"[GitHubDynamics] pushnow 后重置订阅游标失败: {e}")

    def _batch_pushnow_messages(self, msg_list: List[str]) -> List[str]:
        """按配置的仓库数量分条，每条消息内部仍会按字节上限继续切分。"""
        size = max(int(getattr(self, "pushnow_batch_size", 3) or 3), 1)
        batches = []
        for start in range(0, len(msg_list), size):
            text = "\n\n".join(msg_list[start:start + size])
            batches.append(self._ensure_blank_between_sections(text))
        return batches

    def _merge_pushnow_batches(self, msg_list: List[str], batches: List[str]) -> List[str]:
        """gh pushnow 不带序号时：预计要发出的消息超过 PUSHNOW_MERGE_OVER 条时，
        自动把所有批次合并成一条，再交给 _split_message_bytes 按平台字节上限重新紧密排版。
        未超过时保持按 pushnow_batch_size 分组不变。
        """
        total = sum(len(self._split_message_bytes(batch)) for batch in batches)
        if total <= PUSHNOW_MERGE_OVER:
            return batches
        merged = self._ensure_blank_between_sections("\n\n".join(msg_list))
        return [merged]

    async def _cmd_check(self, event: AstrMessageEvent, target: str):
        if not is_user_allowed(self, event):
            yield event.plain_result("❌ 你没有权限使用此指令")
            return

        session = get_session_id(event)
        if RE_PROJECT_ITEM.match(target):
            match = RE_PROJECT_ITEM.match(target)
            org, num = match.group(1), int(match.group(2))
            yield event.plain_result(f"🔄 正在查询项目 {org}/{num} ...")
            items = await self._fetch_project_items(org, num, first=self.max_entries or 10)
            if not items:
                yield event.plain_result("❌ 无法获取项目数据，请检查组织名、项目编号及 token 权限")
                return
            entries = []
            for item in items[: self.max_entries or 10]:
                entry = await self._build_project_entry_dict(item, org, num)
                if entry:
                    entries.append(entry)
            if entries:
                entries.sort(key=lambda x: x.get("raw_updated_at", ""), reverse=True)
                msg = await self._format_project_entries(f"{org}/{num}", entries)
                await self._send_message_with_mentions(session, msg)
            else:
                await self._send_message_with_mentions(session, f"🔍 项目 {org}/{num} 暂无最近动态。")
            return

        check_target, check_events = self._strip_events_suffix(target)
        check_repo = self._normalize_repo_spec(check_target) if "/" in check_target else ""
        if check_repo:
            resolved = await self._resolve_repo_spec(check_repo)
            if not resolved:
                if self._is_repo_dmca(check_repo):
                    yield event.plain_result(f"❌ {check_repo} 仓库已被DMCA，无法查询")
                    return
                yield event.plain_result(
                    f"❌ 找不到仓库 {check_repo}：GitHub 上不存在，已记录的自建实例也没有它"
                )
                return
            repo_part = resolved
            events_part = check_events or "commits"
            event_list = [e.strip().lower() for e in events_part.split(",") if e.strip()]
            events = {"issues": False, "commits": False, "releases": False}
            for e in event_list:
                if e in events:
                    events[e] = True
                else:
                    yield event.plain_result(f"❌ 无效的事件类型: {e}，可选: issues, commits, releases")
                    return
            if not any(events.values()):
                events["commits"] = True
            enabled_events = [e for e, en in events.items() if en]

            all_entries = []
            for ev_type in enabled_events:
                yield event.plain_result(f"🔄 正在查询仓库 {repo_part} 的 {ev_type} ...")
                per_page = MAX_SCAN_ENTRIES if ev_type in ("issues", "releases") else (self.max_entries or 10)
                url = self._build_repo_api_url(repo_part, ev_type, per_page=per_page)
                items = await self._rest_api_get(url, quiet_404=True)
                if items is None:
                    if await self._repo_exists(repo_part) is False:
                        await self._handle_invalid_repo(repo_part)
                    continue
                if items and ev_type == "issues":
                    items = self._filter_issue_items(items)
                elif items and ev_type == "releases":
                    items = self._filter_release_items(items)
                if items:
                    for item in items[: self.max_entries or 10]:
                        entry = await self._build_repo_entry_dict(item, ev_type, repo=repo_part)
                        if entry:
                            all_entries.append(entry)
            if repo_part in self._invalid_repos:
                yield event.plain_result(self._repo_gone_reply_text(repo_part))
                return
            if all_entries:
                unique = {e["id"]: e for e in all_entries}.values()
                ordered = sorted(unique, key=lambda x: x.get("published", ""), reverse=True)
                limited = ordered[: self.max_entries or 10]
                msg = self._format_repo_entries(repo_part, enabled_events, limited)
                await self._send_message_with_mentions(session, msg)
            else:
                await self._send_message_with_mentions(session, f"🔍 仓库 {repo_part} 暂无最近的动态。")
            return

        if not RE_USER.match(target):
            yield event.plain_result("❌ 用户名格式不正确")
            return
        yield event.plain_result(f"🔄 正在查询用户 {target} 的最新动态...")
        events = await self._fetch_user_events(target, per_page=self.max_entries or 10)
        if not events:
            yield event.plain_result(f"🔍 用户 {target} 暂无最近公开动态。")
            return
        entries = []
        for ev in events[: self.max_entries or 10]:
            entry = await self._build_user_entry_dict(ev, target)
            if entry:
                entries.append(entry)
        if entries:
            entries.sort(key=lambda x: x.get("published", ""), reverse=True)
            msg = await self._format_user_entries(target, entries)
            await self._send_message_with_mentions(session, msg)
        else:
            await self._send_message_with_mentions(session, f"🔍 用户 {target} 暂无最近动态。")

    async def _cmd_help(self, event: AstrMessageEvent):
        help_text = (
            "📦 GitHub Dynamics 插件 v0.4.0\n"
            "命令格式：gh 子命令 [参数]\n\n"
            "可用子命令：\n"
            "👉subscribe 目标（简写 sub）    - 订阅目标\n"
            "👉unsubscribe 序号（简写 unsub）    - 取消订阅\n"
            "👉setdownload 序号|作者/仓库    - 开启/关闭该仓库订阅的 Releases 下载推送\n"
            "👉download 仓库    - 立即下载并推送该仓库最新 Release（无需订阅，需全局开关；发送完附件后附版本信息）\n"
            "👉download 序号    - 重新下载并发送该订阅仓库最近一条 Release（需已订阅、总开关开）\n"
            "👉list    - 列出当前会话的订阅\n"
            "👉dnd [on|off]    - 免打扰总开关（与设置页共用；不带参数查看状态）\n"
            "👉pushnow [序号]    - 立即推送当前会话所有订阅（或指定序号，序号见 gh list）的最新 1 条动态；免打扰期间也可用，推送成功后清除期间积压并重新累计（不带序号超过 2 条自动合并）\n"
            "👉check 目标    - 查询目标的最新动态（不订阅）\n"
            "👉help    - 显示本帮助\n"
            "提示：插件设置里可调「推送消息详细程度」（message_style：detailed 详细 / concise 简洁）与「Release 是否包含预发布版」（download_prerelease：同时作用于轮询、pushnow、check、gh dl 与自动下载）。\n\n"
            "目标格式：\n"
            "- 用户：CecilyGao\n"
            "- 仓库：octocat/Hello-World[:events]   (events可选 issues,commits,releases，默认 commits，多选用逗号分隔)\n"
            "- 自建实例：git.example.com/owner/repo 或 https://git.example.com/owner/repo\n"
            "  （Gitea / Forgejo / Gogs 用 /api/v1，Gitee 用 /api/v5，自动探测）\n"
            "  （站点记录过一次后，只写 owner/repo 即可自动路由）\n"
            "- 项目：octocat/123 (即组织名/项目编号)\n\n"
            "示例：\n"
            "- gh check CecilyGao\n"
            "- gh subscribe CecilyGao/astrbot_plugin_github_dynamics:issues,commits\n"
            "- gh subscribe facebook/react:releases\n"
            "- gh subscribe AstrBotDevs/1\n"
            "- gh subscribe git.gtahub.st/TrustNo1/Darner:releases\n"
            "- gh subscribe gitee.com/owner/repo:releases   (Gitee 走自建实例接口)\n"
            "\n数据来源：GitHub / 自建 Gitea 兼容 API（Gitee 亦可用）"
        )
        yield event.plain_result(help_text)

    def _format_sub(self, sub: Dict) -> str:
        if sub["type"] == "user":
            return f"用户 {sub['username']}"
        elif sub["type"] == "repo":
            events = ", ".join(sub.get("events", ["commits"]))
            state = "开" if sub.get("download") else "关"
            return f"仓库 {sub['repo']} 的 {events}（⬇️ 下载推送：{state}）"
        else:
            return f"项目 {sub['org']}/{sub['number']}"

    # ========================= 指令组 gh（供 AstrBot「插件行为」页展示全部指令） =========================
    @filter.command_group("gh")
    def gh(self):
        """GitHub 动态推送：订阅/取消订阅、Releases 下载推送、立即推送、查询动态、免打扰总开关"""
        pass

    @staticmethod
    def _subcommand_args(event: AstrMessageEvent) -> str:
        """取「gh <子命令>」之后的参数文本（合并多余空白，和旧 gh 入口的解析保持一致）。"""
        parts = (event.message_str or "").strip().split(None, 2)
        return " ".join(parts[2].split()) if len(parts) > 2 else ""

    @gh.command("subscribe", alias={"sub"})
    async def gh_subscribe(self, event: AstrMessageEvent):
        """订阅用户 / 仓库 / 组织项目（简写 sub）"""
        target = self._subcommand_args(event)
        if not target:
            yield event.plain_result("请提供要订阅的目标。输入 'gh help' 查看格式。")
            return
        async for result in self._cmd_subscribe(event, target):
            yield result

    @gh.command("unsubscribe", alias={"unsub"})
    async def gh_unsubscribe(self, event: AstrMessageEvent):
        """取消订阅，不带序号时列出当前订阅（简写 unsub）"""
        args = self._subcommand_args(event).split()
        async for result in self._cmd_unsubscribe(event, args[0] if args else None):
            yield result

    @gh.command("setdownload", alias={"setdl"})
    async def gh_setdownload(self, event: AstrMessageEvent):
        """开启 / 关闭该仓库订阅的 Releases 下载推送（简写 setdl）"""
        args = self._subcommand_args(event).split()
        async for result in self._cmd_setdownload(event, args[0] if args else None):
            yield result

    @gh.command("download", alias={"dl"})
    async def gh_download(self, event: AstrMessageEvent):
        """立即下载并推送 Release 附件，可填仓库或序号（简写 dl）"""
        args = self._subcommand_args(event).split()
        async for result in self._cmd_download(event, args[0] if args else None):
            yield result

    @gh.command("list", alias={"ls"})
    async def gh_list(self, event: AstrMessageEvent):
        """列出当前会话的订阅（简写 ls）"""
        async for result in self._cmd_list(event):
            yield result

    @gh.command("dnd")
    async def gh_dnd(self, event: AstrMessageEvent):
        """免打扰总开关：on / off / status（不带参数查看状态）"""
        args = self._subcommand_args(event).split()
        async for result in self._cmd_dnd(event, args[0] if args else None):
            yield result

    @gh.command("pushnow", alias={"push"})
    async def gh_pushnow(self, event: AstrMessageEvent):
        """立即推送最新动态，可带序号（简写 push）"""
        args = self._subcommand_args(event).split()
        async for result in self._cmd_pushnow(event, args[0] if args else None):
            yield result

    @gh.command("check", alias={"chk"})
    async def gh_check(self, event: AstrMessageEvent):
        """查询指定目标的最新动态，不订阅（简写 chk）"""
        target = self._subcommand_args(event)
        if not target:
            yield event.plain_result("请提供要查询的目标。输入 'gh help' 查看格式。")
            return
        async for result in self._cmd_check(event, target):
            yield result

    @gh.command("help", alias={"h"})
    async def gh_help(self, event: AstrMessageEvent):
        """显示帮助（简写 h）"""
        async for result in self._cmd_help(event):
            yield result
