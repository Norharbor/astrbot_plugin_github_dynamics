#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成 GitHub Release 正文：CHANGELOG 当前版本条目 + 本次提交列表 + 安装说明。

用法：python scripts/render_release_body.py [version]
环境变量 COMMITS（可选）：每行一条提交标题，如「- feat: ...」。
"""
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PREFIX = "astrbot_plugin_github_dynamics"


def main() -> int:
    text = (ROOT / "metadata.yaml").read_text(encoding="utf-8")
    m = re.search(r"^version:\s*v?(\d+\.\d+\.\d+)\s*$", text, re.M)
    default_version = m.group(1) if m else "0.0.0"
    version = (sys.argv[1] if len(sys.argv) > 1 else "").strip() or default_version

    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    pattern = re.compile(
        rf"^## \[{re.escape(version)}\][^\n]*\n.*?(?=^## \[|\Z)", re.M | re.S
    )
    hit = pattern.search(changelog)
    sections = []
    if hit:
        sections.append(hit.group(0).strip())

    commits = [line.rstrip() for line in os.environ.get("COMMITS", "").splitlines() if line.strip()]
    if commits:
        sections.append(f"## 本次更新（v{version}）\n\n" + "\n".join(commits))

    sections.append(
        "### 安装\n\n"
        f"下载下方 `{PREFIX}-v{version}.zip`，在 AstrBot 插件管理页上传安装"
        "（或解压到 `data/plugins/` 后重载插件）。已有配置与订阅数据保留。\n\n"
        "附件中的 `SHA256SUMS.txt` 可用于校验 zip 完整性。"
    )
    print("\n\n".join(sections))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())