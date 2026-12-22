"""Build a clean ZIP and manage numbered GitHub releases created by this workflow."""

import ast
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

FILES = (
    ".gitignore",
    "README.md",
    "requirements.txt",
    "bot.py",
    "queue_store.py",
    "test_groups.py",
    "test_settings.py",
    "test_queue.py",
)
TAG = re.compile(r"v[0-9]+\.[0-9]+\.[0-9]+")
MARK = re.compile(r"^<!-- shimarin-release:([1-9][0-9]*) -->$", re.MULTILINE)


def clean_source():
    source = Path("bot.py").read_text(encoding="utf-8")
    tokens = [
        node.value
        for node in ast.parse(source).body
        if isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "TOKEN" for t in node.targets)
    ]
    if len(tokens) != 1 or ast.literal_eval(tokens[0]) != "":
        raise ValueError("Release requires an empty TOKEN in bot.py")
    return source


def build_single(path):
    source = clean_source()
    module = Path("queue_store.py").read_text(encoding="utf-8")
    dependency = "from queue_store import MAX_BACKUP, Queue"
    boundary = "bot: Bot | None = None"
    if source.count(dependency) != 1 or source.count(boundary) != 1:
        raise ValueError("Standalone build needs updated module boundaries")
    source = source.replace(dependency, "").replace(boundary, module + "\n\n" + boundary)
    compile(source, "bot.py", "exec")
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(source.encode("utf-8"))
    return hashlib.sha256(target.read_bytes()).hexdigest()


def build(path):
    clean_source()
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as archive:
        for filename in FILES:
            archive.write(filename, f"ShimaRin/{filename}")
    with ZipFile(path) as archive:
        if archive.testzip():
            raise ValueError("ZIP verification failed")
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def gh(*args):
    return subprocess.check_output(["gh", *args], text=True, encoding="utf-8")


def releases():
    pages = json.loads(
        gh("api", "--paginate", "--slurp", "repos/{owner}/{repo}/releases?per_page=100")
    )
    return [item for page in pages for item in page]


def numbered(items):
    result = {}
    for item in items:
        if item["draft"] or item["prerelease"] or not TAG.fullmatch(item["tag_name"]):
            continue
        marker = MARK.search((item["body"] or "").replace("\r\n", "\n"))
        if marker:
            n = int(marker[1])
            if n in result:
                raise ValueError("Duplicate release number, cleanup refused")
            result[n] = item
    return result


def expired(records):
    return [n for n in sorted(records)[:-5] if n % 10 != 0]


def publish():
    tag = os.environ["GITHUB_REF_NAME"]
    if not TAG.fullmatch(tag):
        raise ValueError("Expected vMAJOR.MINOR.PATCH")
    items = releases()
    records = numbered(items)
    archive = f"ShimaRin-{tag}.zip"
    if not any(item["tag_name"] == tag for item in items):
        digest = build(archive)
        single = build_single("dist/bot.py")
        n = max(records, default=0) + 1
        notes = (
            f"<!-- shimarin-release:{n} -->\nРелиз №{n} · ShimaRin {tag}\n\n"
            "Для хостинга с загрузкой одного файла скачайте **bot.py**. "
            "Нужны Python, aiogram и aiohttp. Для модульной установки скачайте ZIP.\n\n"
            "При обновлении сохраните settings.json, прежний admins.json и queue.sqlite3. "
            "Проверьте список постоянных администраторов перед запуском.\n\n"
            f"SHA-256 bot.py: `{single}`\n\nSHA-256 {archive}: `{digest}`"
        )
        gh(
            "release",
            "create",
            tag,
            archive,
            "dist/bot.py",
            "--verify-tag",
            "--title",
            f"ShimaRin {tag}",
            "--generate-notes",
            "--notes",
            notes,
        )
    records = numbered(releases())
    current = next((r for r in records.values() if r["tag_name"] == tag), None)
    available = (
        {a["name"] for a in current["assets"] if a["state"] == "uploaded" and a["size"] > 0}
        if current
        else set()
    )
    if not {archive, "bot.py"} <= available:
        raise RuntimeError("Both release files must be uploaded before cleanup")
    for n in expired(records):
        item = records[n]
        print(f"Removing release #{n} ({item['tag_name']}), preserving its tag")
        gh("api", "--method", "DELETE", f"repos/{{owner}}/{{repo}}/releases/{int(item['id'])}")


if __name__ == "__main__":
    if sys.argv[1:] == ["build"]:
        print(build("ShimaRin.zip"))
        print(build_single("dist/bot.py"))
    elif sys.argv[1:] == ["publish"]:
        publish()
    else:
        raise SystemExit("Usage: python release.py build | publish")
