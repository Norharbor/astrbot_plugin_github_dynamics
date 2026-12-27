#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""版本号递增脚本（唯一版本号写入者）。

用法：python scripts/bump_version.py <patch|minor>

从 metadata.yaml 读取当前版本（形如 v0.1.21），按规则递增后同步写回：
  1. metadata.yaml 的 version: vX.Y.Z（带 v，唯一真源）
  2. main.py 的 @register(...) 第 4 个参数（不带 v）
  3. main.py 的 _cmd_help 标题「📦 GitHub Dynamics 插件 vX.Y.Z」
  4. CHANGELOG.md：把 ## [Unreleased] 改成 ## [X.Y.Z] - YYYY-MM-DD（Asia/Shanghai 当天）；
     没有 [Unreleased] 时就在「# 更新日志」下自动插入一行新版本标题。

最后在 stdout 打印新版本号（不带 v），供 GitHub Actions 捕获。
"""
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
META = ROOT / "metadata.yaml"
MAIN = ROOT / "main.py"
CHANGELOG = ROOT / "CHANGELOG.md"
TZ = timezone(timedelta(hours=8))  # Asia/Shanghai（无夏令时）


def read_norm(path: Path):
    raw = path.read_bytes().decode("utf-8")
    crlf = "\r\n" in raw
    return raw.replace("\r\n", "\n"), crlf


def write_same(path: Path, text: str, crlf: bool):
    if crlf:
        text = text.replace("\n", "\r\n")
    path.write_bytes(text.encode("utf-8"))


def main() -> int:
    kind = (sys.argv[1] if len(sys.argv) > 1 else "").strip().lower()
    if kind not in ("patch", "minor"):
        print("用法：python scripts/bump_version.py <patch|minor>", file=sys.stderr)
        return 1

    meta, meta_crlf = read_norm(META)
    m = re.search(r"^version:\s*v?(\d+)\.(\d+)\.(\d+)\s*$", meta, re.M)
    if not m:
        print("无法从 metadata.yaml 读取 version（应形如 version: v0.1.21）", file=sys.stderr)
        return 1
    major, minor, patch = (int(x) for x in m.groups())
    if kind == "minor":
        new_version = f"{major}.{minor + 1}.0"
    else:
        new_version = f"{major}.{minor}.{patch + 1}"

    # 1) metadata.yaml（带 v）
    meta = meta[: m.start()] + f"version: v{new_version}" + meta[m.end():]
    write_same(META, meta, meta_crlf)

    # 2) main.py：@register 第 4 个参数 + _cmd_help 标题
    main_text, main_crlf = read_norm(MAIN)
    start = main_text.find("@register(")
    if start < 0:
        print("main.py 中找不到 @register(", file=sys.stderr)
        return 1
    end = main_text.find(")\n", start)
    if end < 0:
        print("main.py 中找不到 @register(...) 的结尾", file=sys.stderr)
        return 1
    block = main_text[start:end]
    mb = re.search(r'"(\d+\.\d+\.\d+)"', block)
    if not mb:
        print("main.py 的 @register(...) 中找不到版本号参数", file=sys.stderr)
        return 1
    block = block[: mb.start(1)] + new_version + block[mb.end(1):]
    main_text = main_text[:start] + block + main_text[end:]

    mh = re.search(r"📦 GitHub Dynamics 插件 v\d+\.\d+\.\d+", main_text)
    if not mh:
        print("main.py 的 _cmd_help 中找不到版本号标题", file=sys.stderr)
        return 1
    main_text = main_text[: mh.start()] + f"📦 GitHub Dynamics 插件 v{new_version}" + main_text[mh.end():]
    write_same(MAIN, main_text, main_crlf)

    # 3) CHANGELOG.md：## [Unreleased] -> ## [X.Y.Z] - YYYY-MM-DD
    cl, cl_crlf = read_norm(CHANGELOG)
    today = datetime.now(TZ).strftime("%Y-%m-%d")
    if "## [Unreleased]" in cl:
        cl = cl.replace("## [Unreleased]", f"## [{new_version}] - {today}", 1)
    else:
        cl = cl.replace("# 更新日志\n", f"# 更新日志\n\n## [{new_version}] - {today}\n", 1)
    write_same(CHANGELOG, cl, cl_crlf)

    print(new_version)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())