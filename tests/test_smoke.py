# -*- coding: utf-8 -*-
"""基础 smoke 测试：仓库文件的静态校验（不需要 astrbot / aiohttp）。"""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class RepoSmokeTests(unittest.TestCase):
    def test_schema_is_valid_json(self):
        data = json.loads((ROOT / "_conf_schema.json").read_text(encoding="utf-8"))
        self.assertIsInstance(data, dict)
        for key in ("github_token", "download_push_enabled", "download_prerelease", "message_style"):
            self.assertIn(key, data)

    def test_metadata_version_format(self):
        text = (ROOT / "metadata.yaml").read_text(encoding="utf-8")
        m = re.search(r"^version:\s*v(\d+\.\d+\.\d+)\s*$", text, re.M)
        self.assertIsNotNone(m, "metadata.yaml 缺少形如 version: v0.1.21 的版本号")
        self.assertTrue((ROOT / "README.md").is_file())
        self.assertTrue((ROOT / "CHANGELOG.md").is_file())
        changed = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
        self.assertIn("# 更新日志", changed)


if __name__ == "__main__":
    unittest.main()