# -*- coding: utf-8 -*-
"""astrbot_plugin_github_dynamics 的 stub 单测（不依赖真实 AstrBot 与网络）。

运行：python -m unittest discover -s tests
"""
import asyncio
import os
import shutil
import sys
import tempfile
import types
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _mk_tmp_dir(prefix):
    path = os.path.join(str(ROOT), prefix + uuid.uuid4().hex[:10])
    os.makedirs(path, exist_ok=True)
    return path


# ---------------------------------------------------------------- aiohttp stub
try:
    import aiohttp  # noqa: F401
except Exception:  # pragma: no cover - 未安装 aiohttp 时使用 stub
    aiohttp = types.ModuleType("aiohttp")

    class _ClientSession:
        def __init__(self, *args, **kwargs):
            self.closed = False

    aiohttp.ClientSession = _ClientSession
    aiohttp.ClientTimeout = lambda *a, **k: None
    aiohttp.ClientError = Exception
    sys.modules["aiohttp"] = aiohttp


# ---------------------------------------------------------------- astrbot stub
class _StubLogger:
    def info(self, *a, **k):
        pass

    def warning(self, *a, **k):
        pass

    def error(self, *a, **k):
        pass

    def debug(self, *a, **k):
        pass


class _StubMessageChain:
    def __init__(self, chain=None, **kwargs):
        self.chain = list(chain or [])

    def message(self, text):
        self.chain.append(text)

    def at(self, name, qq=None):
        self.chain.append(f"@{name}({qq})")


class _StubFile:
    def __init__(self, name=None, file=None, **kwargs):
        self.name = name
        self.file = file


class _StubCommandGroup:
    """模拟 AstrBot 的 RegisteringCommandable（指令组）。"""

    def __init__(self, name, desc=""):
        self.group_name = name
        self.desc = desc
        self.subcommands = []  # [(name, aliases, handler, desc)]

    def command(self, name, alias=None, **kwargs):
        def deco(fn):
            self.subcommands.append(
                (name, set(alias or set()), fn, kwargs.get("desc") or (fn.__doc__ or "").strip())
            )
            return fn

        return deco


class _StubFilter:
    @staticmethod
    def command(*args, **kwargs):
        def deco(fn):
            return fn

        return deco

    @staticmethod
    def command_group(name, **kwargs):
        def deco(fn):
            return _StubCommandGroup(name, kwargs.get("desc") or (fn.__doc__ or "").strip())

        return deco


class _StubStar:
    def __init__(self, context=None):
        self.context = context
        self.kv = {}

    async def get_kv_data(self, key, default=None):
        return self.kv.get(key, default)

    async def put_kv_data(self, key, value):
        self.kv[key] = value


class _StubStarTools:
    data_dir = None

    @staticmethod
    def get_data_dir(plugin_name):
        if _StubStarTools.data_dir is None:
            _StubStarTools.data_dir = _mk_tmp_dir(".ghd-test-data-")
        return _StubStarTools.data_dir


class _StubAstrBotConfig(dict):
    def save_config(self):
        pass


class _StubAstrMessageEvent:
    pass


class _StubContext:
    pass


def _install_astrbot_stubs():
    if "astrbot" in sys.modules:
        return
    astrbot = types.ModuleType("astrbot")
    api = types.ModuleType("astrbot.api")
    api.logger = _StubLogger()
    api.AstrBotConfig = _StubAstrBotConfig
    event_mod = types.ModuleType("astrbot.api.event")
    event_mod.filter = _StubFilter()
    event_mod.AstrMessageEvent = _StubAstrMessageEvent
    event_mod.MessageChain = _StubMessageChain
    star_mod = types.ModuleType("astrbot.api.star")
    star_mod.Context = _StubContext
    star_mod.Star = _StubStar
    star_mod.StarTools = _StubStarTools

    def _register(*args, **kwargs):
        def deco(cls):
            return cls

        return deco

    star_mod.register = _register
    mc_mod = types.ModuleType("astrbot.api.message_components")
    mc_mod.File = _StubFile

    astrbot.api = api
    sys.modules["astrbot"] = astrbot
    sys.modules["astrbot.api"] = api
    sys.modules["astrbot.api.event"] = event_mod
    sys.modules["astrbot.api.star"] = star_mod
    sys.modules["astrbot.api.message_components"] = mc_mod


try:
    import astrbot  # noqa: F401
except Exception:  # pragma: no cover - 未安装 AstrBot 时使用 stub
    _install_astrbot_stubs()

import main as plugin_mod  # noqa: E402

SESSION = "aiocqhttp:FriendMessage:1328072479"


class FakeEvent:
    def __init__(self, session=SESSION, user_id="1328072479", admin=True):
        self.unified_msg_origin = session
        self._user_id = user_id
        self._admin = admin
        self.message_str = "gh pushnow"

    def is_admin(self):
        return self._admin

    def get_sender_id(self):
        return self._user_id

    def plain_result(self, text):
        return text


class FakeContext:
    def __init__(self):
        self.sent = []
        self.fail = False

    async def send_message(self, session, chain):
        if self.fail:
            raise RuntimeError("send failed")
        self.sent.append((session, chain))


def chain_text(chain):
    return "".join(part for part in chain.chain if isinstance(part, str))


def chain_files(chain):
    return [part.name for part in chain.chain if isinstance(part, _StubFile)]


BASE_CONFIG = {
    "github_token": "fake-token",
    "poll_interval": 1800,
    "pushnow_batch_size": 3,
    "max_entries": 3,
    "timezone": "Asia/Shanghai",
    "at_enable": False,
    "whitelist": [],
    "download_push_enabled": True,
    "download_poll_interval": 60,
    "download_limit_order": "latest",
    "download_max_file_mb": 200,
    "download_msg_threshold": 10,
    "download_batch_size": 10,
    "download_batch_interval": 3,
    "dnd_enable": False,
    "dnd_start": "23:00",
    "dnd_end": "08:00",
    "username_qq": [],
    "proxy": "",
    "custom_hosts": [],
    "subscriptions": [],
}


class BasePluginTest(unittest.TestCase):
    def setUp(self):
        _StubStarTools.data_dir = _mk_tmp_dir(".ghd-test-")

    def tearDown(self):
        shutil.rmtree(_StubStarTools.data_dir or "", ignore_errors=True)
        _StubStarTools.data_dir = None

    def make_plugin(self, **overrides):
        config = _StubAstrBotConfig(BASE_CONFIG)
        config.update(overrides)
        ctx = FakeContext()
        plugin = plugin_mod.GitHubDynamicsPlugin(ctx, config)
        return plugin, ctx

    @staticmethod
    def fake_download_item(plugin):
        async def _fake(session, item):
            for asset in item.get("assets", []) or []:
                if asset.get("status") == "pending":
                    d = plugin._session_download_dir(session)
                    os.makedirs(d, exist_ok=True)
                    path = os.path.join(d, asset["local_name"])
                    with open(path, "wb") as fh:
                        fh.write(b"PK\x03\x04" + b"fake zip body")
                    asset["path"] = path
                    asset["status"] = "ready"

        return _fake

    @staticmethod
    def releases_fixture():
        return [
            {
                "id": 500,
                "tag_name": "v2.0.0-beta.1",
                "name": "v2.0.0 Beta 1",
                "html_url": "https://github.com/owner/repo/releases/tag/v2.0.0-beta.1",
                "published_at": "2026-12-27T00:00:00Z",
                "body": "beta notes",
                "prerelease": True,
                "draft": False,
                "assets": [
                    {
                        "name": "app-beta.zip",
                        "size": 100,
                        "browser_download_url": "https://example.test/app-beta.zip",
                        "url": "https://example.test/api/app-beta.zip",
                    }
                ],
            },
            {
                "id": 400,
                "tag_name": "v1.5.1",
                "name": "Release 1.5.1",
                "html_url": "https://github.com/owner/repo/releases/tag/v1.5.1",
                "published_at": "2026-12-20T00:00:00Z",
                "body": "stable notes",
                "prerelease": False,
                "draft": False,
                "assets": [
                    {
                        "name": "app.zip",
                        "size": 100,
                        "browser_download_url": "https://example.test/app.zip",
                        "url": "https://example.test/api/app.zip",
                    }
                ],
            },
        ]


class MessageStyleTests(BasePluginTest):
    def _build_msgs(self, style):
        async def go():
            kwargs = {} if style is None else {"message_style": style}
            p, _ = self.make_plugin(**kwargs)
            entries = [
                {
                    "title": "[Issue] #12: 修复下载问题",
                    "link": "https://github.com/owner/repo/issues/12",
                    "published": "2026-12-27 10:00:00",
                    "content": "这是正文摘要内容",
                    "updates": ["🟢 状态：开放中"],
                    "author_display": "Alice（alice）",
                    "author_login": "alice",
                    "assignees_display": ["Bob（bob）"],
                    "id": "1",
                    "type": "issue",
                }
            ]
            user_msg = await p._format_user_entries("alice", entries)
            repo_msg = p._format_repo_entries("owner/repo", ["issues"], entries)
            proj_msg = await p._format_project_entries("org/1", entries)
            rel_msg = p._build_download_description(
                "owner/repo",
                {
                    "tag_name": "v1.2.3",
                    "name": "Release 1.2.3",
                    "published_at": "2026-12-27T02:00:00Z",
                    "body": "更新说明正文",
                    "html_url": "https://github.com/owner/repo/releases/tag/v1.2.3",
                },
            )
            return user_msg, repo_msg, proj_msg, rel_msg

        return asyncio.run(go())

    def test_detailed_is_default_and_contains_all_fields(self):
        detailed = self._build_msgs("detailed")
        default = self._build_msgs(None)
        self.assertEqual(detailed, default)
        user_msg, repo_msg, proj_msg, rel_msg = detailed
        self.assertIn("这是正文摘要内容", user_msg)
        self.assertIn("提出者：Alice（alice）", user_msg)
        self.assertIn("➤ 🟢 状态：开放中", user_msg)
        self.assertIn("https://github.com/owner/repo/issues/12", user_msg)
        self.assertIn("📝 详情：这是正文摘要内容", repo_msg)
        self.assertIn("🔔 指派给：Bob（bob）", repo_msg)
        self.assertIn("➤ 🟢 状态：开放中", proj_msg)
        self.assertIn("📝 更新说明：更新说明正文", rel_msg)

    def test_concise_keeps_title_time_link_only(self):
        user_msg, repo_msg, proj_msg, rel_msg = self._build_msgs("concise")
        for msg in (user_msg, repo_msg, proj_msg):
            self.assertIn("[Issue] #12: 修复下载问题", msg)
            self.assertIn("🕐 时间：2026-12-27 10:00:00", msg)
            self.assertIn("https://github.com/owner/repo/issues/12", msg)
            self.assertNotIn("这是正文摘要内容", msg)
            self.assertNotIn("➤", msg)
            self.assertNotIn("提出者", msg)
            self.assertNotIn("指派给", msg)
        self.assertIn("📦 仓库更新：owner/repo", rel_msg)
        self.assertIn("🏷️ 版本：v1.2.3（Release 1.2.3）", rel_msg)
        self.assertIn("🕐 发布时间：2026-12-27 10:00:00", rel_msg)
        self.assertIn("🔗 https://github.com/owner/repo/releases/tag/v1.2.3", rel_msg)
        self.assertNotIn("更新说明", rel_msg)

    def test_unknown_style_falls_back_to_detailed(self):
        self.assertEqual(self._build_msgs("whatever"), self._build_msgs("detailed"))

    def test_schema_has_new_options(self):
        import json

        schema = json.loads((ROOT / "_conf_schema.json").read_text(encoding="utf-8"))
        self.assertEqual(schema["message_style"]["options"], ["detailed", "concise"])
        self.assertEqual(schema["message_style"]["default"], "detailed")
        self.assertEqual(schema["download_prerelease"]["options"], ["stable", "include"])
        self.assertEqual(schema["download_prerelease"]["default"], "include")


class PrereleaseOptionTests(BasePluginTest):
    def test_filter_download_releases(self):
        releases = [
            {"id": 5, "tag_name": "v2.0.0-beta.1", "prerelease": True, "draft": False},
            {"id": 4, "tag_name": "v1.5.1", "prerelease": False, "draft": False},
            {"id": 3, "tag_name": "v1.5.0-draft", "prerelease": False, "draft": True},
            {"id": 2, "tag_name": "v1.4.0", "prerelease": False, "draft": False},
        ]
        p_default, _ = self.make_plugin()
        self.assertEqual([r["id"] for r in p_default._filter_download_releases(releases)], [5, 4, 2])
        p_inc, _ = self.make_plugin(download_prerelease="include")
        self.assertEqual([r["id"] for r in p_inc._filter_download_releases(releases)], [5, 4, 2])
        p_stable, _ = self.make_plugin(download_prerelease="stable")
        self.assertEqual([r["id"] for r in p_stable._filter_download_releases(releases)], [4, 2])
        # 空列表 / None 也安全
        self.assertEqual(p_stable._filter_download_releases([]), [])
        self.assertEqual(p_stable._filter_download_releases(None), [])

    def _run_manual_push(self, plugin, ctx):
        async def fake_rest(url, quiet_404=False):
            self.assertIn("/releases?per_page=50", url)
            return self.releases_fixture()

        plugin._rest_api_get = fake_rest
        plugin._download_item = self.fake_download_item(plugin)
        event = FakeEvent()

        async def go():
            out = []
            async for r in plugin._manual_push_release(event, "owner/repo"):
                out.append(r)
            return out

        return asyncio.run(go())

    def test_gh_download_include_picks_prerelease_and_sends_caption(self):
        plugin, ctx = self.make_plugin(download_prerelease="include")
        out = self._run_manual_push(plugin, ctx)
        self.assertEqual(out, [])
        self.assertEqual(len(ctx.sent), 2)
        self.assertEqual(chain_files(ctx.sent[0][1]), ["app-beta.zip"])
        caption = chain_text(ctx.sent[1][1])
        self.assertIn("📦 下载完成：owner/repo", caption)
        self.assertIn("🏷️ v2.0.0 Beta 1（v2.0.0-beta.1）", caption)
        self.assertIn("🔗 https://github.com/owner/repo/releases/tag/v2.0.0-beta.1", caption)
        # 发送完即清理状态
        self.assertEqual(plugin._download_state.get(SESSION, {}), {})

    def test_gh_download_stable_skips_prerelease_and_sends_caption(self):
        plugin, ctx = self.make_plugin(download_prerelease="stable")
        out = self._run_manual_push(plugin, ctx)
        self.assertEqual(out, [])
        self.assertEqual(len(ctx.sent), 2)
        self.assertEqual(chain_files(ctx.sent[0][1]), ["app.zip"])
        caption = chain_text(ctx.sent[1][1])
        self.assertIn("📦 下载完成：owner/repo", caption)
        self.assertIn("🏷️ Release 1.5.1（v1.5.1）", caption)
        self.assertIn("🔗 https://github.com/owner/repo/releases/tag/v1.5.1", caption)

    def test_gh_download_caption_uses_version_when_name_is_empty(self):
        plugin, ctx = self.make_plugin(download_prerelease="include")
        fixture = self.releases_fixture()

        async def fake_rest(url, quiet_404=False):
            rel = dict(fixture[1])
            rel["name"] = ""
            return [rel]

        plugin._rest_api_get = fake_rest
        plugin._download_item = self.fake_download_item(plugin)
        event = FakeEvent()

        async def go():
            async for _ in plugin._manual_push_release(event, "owner/repo"):
                pass

        asyncio.run(go())
        self.assertEqual(len(ctx.sent), 2)
        self.assertIn("🏷️ 版本：v1.5.1", chain_text(ctx.sent[1][1]))

    def test_gh_download_stable_when_only_prerelease_exists(self):
        plugin, ctx = self.make_plugin(download_prerelease="stable")
        fixture = [self.releases_fixture()[0]]

        async def fake_rest(url, quiet_404=False):
            return fixture

        plugin._rest_api_get = fake_rest
        plugin._download_item = self.fake_download_item(plugin)
        event = FakeEvent()

        async def go():
            out = []
            async for r in plugin._manual_push_release(event, "owner/repo"):
                out.append(r)
            return out

        out = asyncio.run(go())
        self.assertEqual(ctx.sent, [])
        self.assertTrue(any("暂无正式版 Release" in str(x) for x in out), out)

    def test_sweep_respects_stable_setting(self):
        plugin, _ = self.make_plugin(download_prerelease="stable")
        sub = {"type": "repo", "repo": "owner/repo", "events": ["releases"], "download": True}
        plugin.subscriptions[SESSION] = [sub]
        plugin._download_item = self.fake_download_item(plugin)

        async def fake_rest(url, quiet_404=False):
            return self.releases_fixture()

        plugin._rest_api_get = fake_rest

        async def go():
            await plugin._set_download_cursor(SESSION, "owner/repo", "__EMPTY__")
            await plugin._sweep_repo_downloads("owner/repo", [SESSION])
            return await plugin._get_download_cursor(SESSION, "owner/repo")

        cursor = asyncio.run(go())
        items = plugin._download_state.get(SESSION, {})
        self.assertEqual(len(items), 1)
        item = next(iter(items.values()))
        self.assertEqual(item["tag"], "v1.5.1")
        self.assertEqual(cursor, "400")

    def test_sweep_include_picks_prerelease(self):
        plugin, _ = self.make_plugin(download_prerelease="include")
        sub = {"type": "repo", "repo": "owner/repo", "events": ["releases"], "download": True}
        plugin.subscriptions[SESSION] = [sub]
        plugin._download_item = self.fake_download_item(plugin)

        async def fake_rest(url, quiet_404=False):
            return self.releases_fixture()

        plugin._rest_api_get = fake_rest

        async def go():
            await plugin._set_download_cursor(SESSION, "owner/repo", "__EMPTY__")
            await plugin._sweep_repo_downloads("owner/repo", [SESSION])
            return await plugin._get_download_cursor(SESSION, "owner/repo")

        cursor = asyncio.run(go())
        items = plugin._download_state.get(SESSION, {})
        item = next(iter(items.values()))
        self.assertEqual(item["tag"], "v2.0.0-beta.1")
        self.assertEqual(cursor, "500")


class PushnowDndTests(BasePluginTest):
    def _prepare(self, dnd=True, fail=False):
        plugin, ctx = self.make_plugin()
        ctx.fail = fail
        sub = {"type": "user", "username": "alice"}
        plugin.subscriptions[SESSION] = [sub]
        plugin._is_dnd_active = lambda: dnd

        async def fake_fetch_latest(sub, include_download=False):
            return [
                {
                    "title": "[PushEvent] alice/repo",
                    "link": "https://github.com/alice/repo",
                    "published": "2026-12-27 10:00:00",
                    "content": "推送了 1 个提交",
                    "updates": [],
                    "id": "777",
                    "type": "user_event",
                    "author_display": "Alice（alice）",
                    "author_login": "alice",
                    "assignees_display": [],
                }
            ]

        async def fake_user_name(username):
            return "Alice"

        async def fake_latest_user_event(username):
            return {"id": "777"}

        plugin._fetch_latest_entries_force = fake_fetch_latest
        plugin._fetch_user_name = fake_user_name
        plugin._fetch_latest_user_event = fake_latest_user_event
        return plugin, ctx, sub

    def test_pushnow_during_dnd_pushes_and_resets_cursor(self):
        plugin, ctx, sub = self._prepare(dnd=True)
        event = FakeEvent()

        async def go():
            return [r async for r in plugin._cmd_pushnow(event)]

        results = asyncio.run(go())
        self.assertEqual(len(ctx.sent), 1)
        text = chain_text(ctx.sent[0][1])
        self.assertIn("[PushEvent] alice/repo", text)
        self.assertFalse(any("暂不推送" in str(r) for r in results), results)
        key = plugin._get_cursor_key(SESSION, sub)
        self.assertEqual(plugin.kv.get(key), "777")

    def test_pushnow_outside_dnd_keeps_cursor_untouched(self):
        plugin, ctx, sub = self._prepare(dnd=False)
        event = FakeEvent()

        async def go():
            return [r async for r in plugin._cmd_pushnow(event)]

        asyncio.run(go())
        self.assertEqual(len(ctx.sent), 1)
        key = plugin._get_cursor_key(SESSION, sub)
        self.assertNotIn(key, plugin.kv)

    def test_pushnow_dnd_send_failure_does_not_reset_cursor(self):
        plugin, ctx, sub = self._prepare(dnd=True, fail=True)
        event = FakeEvent()

        async def go():
            return [r async for r in plugin._cmd_pushnow(event)]

        results = asyncio.run(go())
        self.assertTrue(any("推送失败" in str(r) for r in results), results)
        key = plugin._get_cursor_key(SESSION, sub)
        self.assertNotIn(key, plugin.kv)

    def test_pushnow_dnd_index_only_resets_that_subscription(self):
        plugin, ctx, sub = self._prepare(dnd=True)
        other = {"type": "user", "username": "bob"}
        plugin.subscriptions[SESSION].append(other)
        event = FakeEvent()

        async def go():
            return [r async for r in plugin._cmd_pushnow(event, "1")]

        asyncio.run(go())
        self.assertEqual(len(ctx.sent), 1)
        self.assertEqual(plugin.kv.get(plugin._get_cursor_key(SESSION, sub)), "777")
        self.assertNotIn(plugin._get_cursor_key(SESSION, other), plugin.kv)
class BugFixTests(BasePluginTest):
    """0.3.0 修复的回归用例。"""

    @staticmethod
    def _issue_raw(i, number, created="2026-01-02T00:00:00Z", body="body", **extra):
        d = {
            "id": i,
            "number": number,
            "title": f"issue {number}",
            "html_url": f"https://github.com/o/r/issues/{number}",
            "created_at": created,
            "state": "open",
            "body": body,
            "user": {"login": ""},
        }
        d.update(extra)
        return d

    @staticmethod
    def _commit_raw(sha, msg, date):
        return {
            "sha": sha,
            "html_url": f"https://github.com/o/r/commit/{sha}",
            "commit": {"message": msg, "committer": {"date": date}},
        }

    @staticmethod
    def _project_item(pid, updated_at, title, typename="Issue", number=1, created="2026-12-20T00:00:00Z", extra=None):
        content = {
            "__typename": typename,
            "id": "c_" + pid,
            "title": title,
            "url": f"https://github.com/o/r/issues/{number}",
            "bodyText": "b",
            "createdAt": created,
            "updatedAt": updated_at,
        }
        if typename != "DraftIssue":
            content.update(
                {
                    "number": number,
                    "state": "OPEN",
                    "author": {"login": "alice", "name": "Alice"},
                    "assignees": {"nodes": []},
                    "comments": {"nodes": []},
                    "timelineItems": {"nodes": []},
                }
            )
        if extra:
            content.update(extra)
        return {"id": pid, "createdAt": created, "updatedAt": updated_at, "content": content}

    # ---------- PushEvent ----------
    def test_pushevent_new_payload_uses_ref_and_head(self):
        p, _ = self.make_plugin()
        p._user_name_cache["alice"] = "Alice"
        ev = {
            "type": "PushEvent",
            "repo": {"name": "alice/repo"},
            "created_at": "2026-12-27T10:00:00Z",
            "payload": {
                "before": "1" * 40,
                "head": "2" * 40,
                "push_id": 1,
                "ref": "refs/heads/master",
                "repository_id": 1,
            },
        }
        entry = asyncio.run(p._build_user_entry_dict(ev, "alice"))
        self.assertIn("推送了代码到 master", entry["content"])
        self.assertIn("1111111 → 2222222", entry["content"])
        self.assertIn("📌 2222222", entry["updates"])
        self.assertNotIn("0 个提交", entry["content"])
        # before 全为 0（新分支）时不显示箭头
        ev["payload"]["before"] = "0" * 40
        entry2 = asyncio.run(p._build_user_entry_dict(ev, "alice"))
        self.assertNotIn("→", entry2["content"])
        self.assertIn("（2222222）", entry2["content"])

    def test_pushevent_old_payload_with_commits_still_works(self):
        p, _ = self.make_plugin()
        p._user_name_cache["alice"] = "Alice"
        ev = {
            "type": "PushEvent",
            "repo": {"name": "alice/repo"},
            "created_at": "2026-12-27T10:00:00Z",
            "payload": {
                "ref": "refs/heads/main",
                "commits": [
                    {"sha": "a" * 40, "message": "c1"},
                    {"sha": "b" * 40, "message": "c2"},
                    {"sha": "c" * 40, "message": "c3"},
                    {"sha": "d" * 40, "message": "c4"},
                ],
            },
        }
        entry = asyncio.run(p._build_user_entry_dict(ev, "alice"))
        self.assertEqual(entry["content"], "推送了 4 个提交到 main")
        self.assertEqual(sum(1 for u in entry["updates"] if u.startswith("📌")), 3)
        self.assertIn("... 还有 1 个提交", entry["updates"])

    # ---------- gh check 多事件排序 ----------
    def test_check_repo_merges_event_types_by_time(self):
        p, ctx = self.make_plugin(max_entries=3)

        async def fake_repo_exists(repo):
            return True

        p._repo_exists = fake_repo_exists
        issues = [
            self._issue_raw(101, 1, "2026-01-02T00:00:00Z"),
            self._issue_raw(102, 2, "2026-01-01T00:00:00Z"),
            self._issue_raw(103, 3, "2025-12-30T00:00:00Z"),
        ]
        commits = [
            self._commit_raw("b" * 40, "newest commit", "2026-01-04T00:00:00Z"),
            self._commit_raw("a" * 40, "old commit", "2025-12-31T00:00:00Z"),
        ]

        async def fake_rest(url, quiet_404=False):
            if "/issues?" in url:
                return list(issues)
            if "/commits?" in url:
                return list(commits)
            return []

        p._rest_api_get = fake_rest
        ev = FakeEvent()

        async def go():
            return [x async for x in p._cmd_check(ev, "owner/repo:issues,commits")]

        asyncio.run(go())
        text = chain_text(ctx.sent[-1][1])
        self.assertIn("[Commit]", text)
        self.assertIn("[Issue]", text)
        self.assertIn("newest commit", text)

    # ---------- issues 过滤 PR ----------
    def test_issue_items_filter_out_pull_requests(self):
        p, _ = self.make_plugin()
        pr = self._issue_raw(201, 7, pull_request={"url": "https://api.github.com/..."})
        item = self._issue_raw(202, 8)
        self.assertEqual([x["id"] for x in p._filter_issue_items([pr, item])], [202])

        async def fake_rest(url, quiet_404=False):
            return [dict(pr), dict(item)]

        p._rest_api_get = fake_rest
        news, cur = asyncio.run(p._fetch_new_repo_entries("o/r", "issues", "0"))
        self.assertEqual([e["title"] for e in news], ["[Issue] #8: issue 8"])
        self.assertEqual(cur, "202")
        latest = asyncio.run(p._fetch_latest_repo_entry("o/r", "issues"))
        self.assertIn("#8", latest["title"])

    # ---------- 正文压单行 ----------
    def test_issue_and_release_body_newlines_are_collapsed(self):
        p, _ = self.make_plugin()
        issue_raw = self._issue_raw(1, 2, body="line1\nline2\n\n  line3  ")
        e1 = asyncio.run(p._build_repo_entry_dict(issue_raw, "issues"))
        self.assertNotIn("\n", e1["content"])
        self.assertIn("line1 line2 line3", e1["content"])
        rel_raw = {
            "id": 5,
            "tag_name": "v1.0.0",
            "name": "R",
            "html_url": "https://github.com/o/r/releases/tag/v1.0.0",
            "published_at": "2026-01-02T00:00:00Z",
            "body": "a\nb\r\nc",
        }
        e2 = asyncio.run(p._build_repo_entry_dict(rel_raw, "releases"))
        self.assertNotIn("\n", e2["content"])
        self.assertIn("a b c", e2["content"])

    # ---------- 项目 V2 ----------
    def test_project_initial_cursor_uses_latest_activity(self):
        p, _ = self.make_plugin()
        items = [
            self._project_item(
                "PVTI_1",
                "2026-12-27T00:00:00Z",
                "Fix bug",
                extra={
                    "comments": {
                        "nodes": [
                            {
                                "author": {"login": "carol", "name": "Carol"},
                                "bodyText": "nice",
                                "createdAt": "2026-12-27T00:30:00Z",
                            }
                        ]
                    },
                    "timelineItems": {
                        "nodes": [
                            {
                                "__typename": "ClosedEvent",
                                "createdAt": "2026-12-27T01:00:00Z",
                                "actor": {"login": "alice", "name": "Alice"},
                            }
                        ]
                    },
                },
            )
        ]

        async def fake_fetch_project_items(org, number, first=50):
            return list(items)

        p._fetch_project_items = fake_fetch_project_items
        sub = {"type": "project", "org": "org", "number": 1}
        asyncio.run(p._init_subscription_cursor(SESSION, sub))
        self.assertEqual(asyncio.run(p._get_cursor(SESSION, sub)), "2026-12-27T01:00:00Z")

        async def empty_fetch(org, number, first=50):
            return []

        p._fetch_project_items = empty_fetch
        asyncio.run(p._init_subscription_cursor(SESSION, sub))
        self.assertEqual(asyncio.run(p._get_cursor(SESSION, sub)), "__EMPTY__")

    def test_fetch_new_project_entries_keeps_newest_when_limited(self):
        p, _ = self.make_plugin(max_entries=2)
        items = [
            self._project_item("PVTI_1", "2026-12-27T00:00:00Z", "newest"),
            self._project_item("PVTI_2", "2026-12-26T00:00:00Z", "second"),
            self._project_item("PVTI_3", "2026-12-25T00:00:00Z", "third"),
            self._project_item("PVTI_4", "2026-12-24T00:00:00Z", "oldest"),
        ]

        async def fake_fetch_project_items(org, number, first=50):
            return list(items)

        p._fetch_project_items = fake_fetch_project_items
        ne, cur = asyncio.run(p._fetch_new_project_entries("org", 1, "2000-01-01T00:00:00Z"))
        self.assertEqual([e["title"] for e in ne], ["[Issue #1] newest", "[Issue #1] second"])
        self.assertEqual(cur, "2026-12-27T00:00:00Z")

    def test_project_draft_title_creator_and_no_double_zw(self):
        p, _ = self.make_plugin()
        draft = {
            "id": "PVTI_D",
            "createdAt": "2026-12-25T00:00:00Z",
            "updatedAt": "2026-12-25T05:00:00Z",
            "content": {
                "__typename": "DraftIssue",
                "id": "DI_1",
                "title": "Draft idea",
                "bodyText": "draft",
                "createdAt": "2026-12-25T00:00:00Z",
                "updatedAt": "2026-12-25T05:00:00Z",
                "creator": {"login": "alice", "name": "Alice"},
            },
        }
        e = asyncio.run(p._build_project_entry_dict(draft, "org", 1))
        self.assertEqual(e["title"], "[Draft Issue] Draft idea")
        self.assertEqual(e["author_display"], "Alice（alice）")
        self.assertEqual(e["updates"], ["🆕 新建草稿卡片：Alice（alice）"])

        item = self._project_item(
            "PVTI_1",
            "2026-12-27T00:00:00Z",
            "Fix bug",
            extra={
                "comments": {
                    "nodes": [
                        {
                            "author": {"login": "carol", "name": "Carol"},
                            "bodyText": "ok",
                            "createdAt": "2026-12-27T00:30:00Z",
                        }
                    ]
                },
                "timelineItems": {
                    "nodes": [
                        {
                            "__typename": "ClosedEvent",
                            "createdAt": "2026-12-27T01:00:00Z",
                            "actor": {"login": "alice", "name": "Alice"},
                        }
                    ]
                },
            },
        )
        ent = asyncio.run(p._build_project_entry_dict(item, "org", 1))
        self.assertFalse(any(u.endswith("\u200e") for u in ent["updates"]))
        txt = asyncio.run(p._format_project_entries("org/1", [ent]))
        self.assertNotIn("\u200e\u200e", txt)
        self.assertIn("💬 评论", txt)

    def test_project_query_includes_draft_creator(self):
        src = (ROOT / "main.py").read_text(encoding="utf-8")
        self.assertIn("creator { login ... on User { name } }", src)

    # ---------- workflow 标题 ----------
    def test_workflow_release_title_is_version_only(self):
        for name in ("auto-release.yml", "release.yml"):
            text = (ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8")
            self.assertIn('TITLE="${TAG}"', text)
            self.assertNotIn('TITLE="GitHub Dynamics 插件', text)
class ReleasePrereleaseScopeTests(BasePluginTest):
    """download_prerelease 现在统一作用于 Releases 文本推送（轮询 / gh pushnow / gh check）与附件下载。"""

    @staticmethod
    def _releases_fixture():
        return [
            {
                "id": 500,
                "tag_name": "v2.0.0-beta.1",
                "name": "v2.0.0 Beta 1",
                "html_url": "https://github.com/o/r/releases/tag/v2.0.0-beta.1",
                "published_at": "2026-12-27T00:00:00Z",
                "body": "beta notes",
                "prerelease": True,
                "draft": False,
                "assets": [],
            },
            {
                "id": 400,
                "tag_name": "v1.5.0",
                "name": "Release 1.5.0",
                "html_url": "https://github.com/o/r/releases/tag/v1.5.0",
                "published_at": "2026-12-20T00:00:00Z",
                "body": "stable notes",
                "prerelease": False,
                "draft": False,
                "assets": [],
            },
        ]

    def _fake_rest(self, p):
        async def fake_rest(url, quiet_404=False):
            if "/releases?" in url:
                return [dict(x) for x in self._releases_fixture()]
            return []

        p._rest_api_get = fake_rest

    def test_fetch_new_repo_entries_releases_respects_mode(self):
        p_stable, _ = self.make_plugin(download_prerelease="stable")
        self._fake_rest(p_stable)
        news, cur = asyncio.run(p_stable._fetch_new_repo_entries("o/r", "releases", "0"))
        self.assertEqual([e["title"] for e in news], ["[Release] v1.5.0: Release 1.5.0"])
        self.assertEqual(cur, "400")

        p_inc, _ = self.make_plugin(download_prerelease="include")
        self._fake_rest(p_inc)
        news, cur = asyncio.run(p_inc._fetch_new_repo_entries("o/r", "releases", "0"))
        self.assertEqual(len(news), 2)
        self.assertIn("v2.0.0-beta.1", news[0]["title"])
        self.assertEqual(cur, "500")

    def test_fetch_latest_repo_entry_releases_respects_mode(self):
        p_stable, _ = self.make_plugin(download_prerelease="stable")
        self._fake_rest(p_stable)
        latest = asyncio.run(p_stable._fetch_latest_repo_entry("o/r", "releases"))
        self.assertIn("v1.5.0", latest["title"])

        p_inc, _ = self.make_plugin(download_prerelease="include")
        self._fake_rest(p_inc)
        latest = asyncio.run(p_inc._fetch_latest_repo_entry("o/r", "releases"))
        self.assertIn("v2.0.0-beta.1", latest["title"])

    def test_fetch_latest_entries_force_releases_respects_mode(self):
        sub = {"type": "repo", "repo": "o/r", "events": ["releases"]}
        p_stable, _ = self.make_plugin(download_prerelease="stable")
        self._fake_rest(p_stable)
        entries = asyncio.run(p_stable._fetch_latest_entries_force(sub, include_download=True))
        self.assertEqual([e["title"] for e in entries], ["[Release] v1.5.0: Release 1.5.0"])

        p_inc, _ = self.make_plugin(download_prerelease="include")
        self._fake_rest(p_inc)
        entries = asyncio.run(p_inc._fetch_latest_entries_force(sub, include_download=True))
        self.assertEqual([e["title"] for e in entries], ["[Release] v2.0.0-beta.1: v2.0.0 Beta 1"])

    def test_cmd_check_releases_respects_mode(self):
        async def fake_repo_exists(repo):
            return True

        p, ctx = self.make_plugin(download_prerelease="stable")
        p._repo_exists = fake_repo_exists
        self._fake_rest(p)
        ev = FakeEvent()

        async def go():
            return [x async for x in p._cmd_check(ev, "o/r:releases")]

        asyncio.run(go())
        text = chain_text(ctx.sent[-1][1])
        self.assertIn("v1.5.0", text)
        self.assertNotIn("v2.0.0-beta.1", text)

        p2, ctx2 = self.make_plugin(download_prerelease="include")
        p2._repo_exists = fake_repo_exists
        self._fake_rest(p2)

        async def go2():
            return [x async for x in p2._cmd_check(ev, "o/r:releases")]

        asyncio.run(go2())
        text2 = chain_text(ctx2.sent[-1][1])
        self.assertIn("v2.0.0-beta.1", text2)

    def test_poll_releases_text_respects_mode(self):
        async def fake_repo_exists(repo):
            return True

        # stable：轮询 Release 文本推送不出现预发布版
        p, ctx = self.make_plugin(download_prerelease="stable")
        p._repo_exists = fake_repo_exists
        self._fake_rest(p)
        sub = {"type": "repo", "repo": "o/r", "events": ["releases"]}
        p.subscriptions[SESSION] = [sub]

        async def poll(p):
            await p._set_cursor(SESSION, sub, "0", "releases")
            ctx.sent.clear()
            await p._do_poll()

        asyncio.run(poll(p))
        text = chain_text(ctx.sent[0][1])
        self.assertIn("v1.5.0", text)
        self.assertNotIn("v2.0.0-beta.1", text)

        # include：预发布版也会推
        p2, ctx2 = self.make_plugin(download_prerelease="include")
        p2._repo_exists = fake_repo_exists
        self._fake_rest(p2)
        p2.subscriptions[SESSION] = [dict(sub)]

        async def poll2():
            await p2._set_cursor(SESSION, sub, "0", "releases")
            ctx2.sent.clear()
            await p2._do_poll()

        asyncio.run(poll2())
        text2 = chain_text(ctx2.sent[0][1])
        self.assertIn("v2.0.0-beta.1", text2)


class CommandGroupRegistrationTests(BasePluginTest):
    """AstrBot「插件行为」页读取的指令组 / 子命令注册。"""

    EXPECTED = {
        "subscribe": {"sub"},
        "unsubscribe": {"unsub"},
        "setdownload": {"setdl"},
        "download": {"dl"},
        "list": {"ls"},
        "dnd": set(),
        "pushnow": {"push"},
        "check": {"chk"},
        "help": {"h"},
    }

    def test_gh_is_command_group_with_all_subcommands(self):
        grp = plugin_mod.GitHubDynamicsPlugin.gh
        self.assertIsInstance(grp, _StubCommandGroup)
        self.assertEqual(grp.group_name, "gh")
        self.assertTrue(grp.desc)
        got = {name: aliases for name, aliases, fn, desc in grp.subcommands}
        self.assertEqual(got, self.EXPECTED)
        for name, aliases, fn, desc in grp.subcommands:
            self.assertTrue(desc, f"{name} 缺少描述")
            self.assertTrue(callable(fn))

    def test_subcommand_args_parsing(self):
        p, _ = self.make_plugin()
        ev = FakeEvent()
        ev.message_str = "gh check   owner/repo:issues, commits"
        self.assertEqual(p._subcommand_args(ev), "owner/repo:issues, commits")
        ev.message_str = "gh sub torvalds"
        self.assertEqual(p._subcommand_args(ev), "torvalds")
        ev.message_str = "gh list"
        self.assertEqual(p._subcommand_args(ev), "")
        ev.message_str = "gh dnd"
        self.assertEqual(p._subcommand_args(ev), "")

    def test_subcommand_handlers_dispatch(self):
        p, _ = self.make_plugin()
        ev = FakeEvent()

        async def collect(agen):
            return [x async for x in agen]

        ev.message_str = "gh list"
        out = asyncio.run(collect(p.gh_list(ev)))
        self.assertIn("当前会话没有任何订阅", out[0])

        ev.message_str = "gh sub"
        out = asyncio.run(collect(p.gh_subscribe(ev)))
        self.assertIn("请提供要订阅的目标", out[0])

        ev.message_str = "gh chk"
        out = asyncio.run(collect(p.gh_check(ev)))
        self.assertIn("请提供要查询的目标", out[0])

        ev.message_str = "gh dl"
        out = asyncio.run(collect(p.gh_download(ev)))
        self.assertIn("用法", out[0])

        ev.message_str = "gh dnd"
        out = asyncio.run(collect(p.gh_dnd(ev)))
        self.assertIn("免打扰总开关", out[0])

        ev.message_str = "gh unsub"
        out = asyncio.run(collect(p.gh_unsubscribe(ev)))
        self.assertIn("当前会话没有任何订阅", out[0])

        ev.message_str = "gh setdl"
        out = asyncio.run(collect(p.gh_setdownload(ev)))
        self.assertIn("当前会话没有任何订阅", out[0])

        ev.message_str = "gh push"
        out = asyncio.run(collect(p.gh_pushnow(ev)))
        self.assertIn("当前会话没有任何订阅", out[0])

        ev.message_str = "gh h"
        out = asyncio.run(collect(p.gh_help(ev)))
        self.assertIn("GitHub Dynamics 插件", out[0])


if __name__ == "__main__":
    unittest.main()
