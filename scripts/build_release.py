#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""构建 GitHub Release 附件包。

读取 metadata.yaml 的版本号，生成：
  - dist/astrbot_plugin_github_dynamics-vX.Y.Z.zip（9 个固定文件，前缀 astrbot_plugin_github_dynamics/）
  - dist/SHA256SUMS.txt（<sha256>  <文件名>）
"""
import hashlib
import re
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PREFIX = "astrbot_plugin_github_dynamics"
FILES = [
    "main.py",
    "README.md",
    "CHANGELOG.md",
    "_conf_schema.json",
    "metadata.yaml",
    "requirements.txt",
    "LICENSE",
    "logo.png",
    ".gitignore",
]


def read_version() -> str:
    text = (ROOT / "metadata.yaml").read_text(encoding="utf-8")
    m = re.search(r"^version:\s*v?(\d+\.\d+\.\d+)\s*$", text, re.M)
    if not m:
        raise SystemExit("无法从 metadata.yaml 读取 version")
    return m.group(1)


def main() -> int:
    version = read_version()
    dist = ROOT / "dist"
    dist.mkdir(parents=True, exist_ok=True)
    zip_path = dist / f"{PREFIX}-v{version}.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for name in FILES:
            src = ROOT / name
            if not src.is_file():
                raise SystemExit(f"缺少文件：{name}")
            zf.write(src, f"{PREFIX}/{name}")
    digest = hashlib.sha256(zip_path.read_bytes()).hexdigest()
    sums = dist / "SHA256SUMS.txt"
    sums.write_text(f"{digest}  {zip_path.name}\n", encoding="utf-8", newline="\n")
    print(f"built {zip_path.relative_to(ROOT)} ({zip_path.stat().st_size} bytes)")
    print(f"sha256 {digest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())