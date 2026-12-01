from dataclasses import dataclass
import hashlib
from itertools import count
import json
import os
from pathlib import Path
import subprocess
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen


class ReleaseError(RuntimeError):
    pass


class GitHubHTTPError(ReleaseError):
    def __init__(self, method, path, status):
        super().__init__(f"GitHub {method} {path} 返回 HTTP {status}")
        self.status = status


class GitHubRelease:
    def __init__(self, repository, token):
        self.base_url = f"https://api.github.com/repos/{repository}"
        self.token = token

    def open(self, path, *, method="GET", data=None, headers=None):
        url = self.base_url + path if path.startswith("/") else path
        request = Request(url, method=method, data=data, headers={
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            **(headers or {}),
        })
        # 附件下载可能重定向到签名 URL，认证头只发送给原始地址。
        request.add_unredirected_header("Authorization", f"Bearer {self.token}")
        try:
            return urlopen(request, timeout=120)
        except HTTPError as error:
            error.close()
            raise GitHubHTTPError(method, urlsplit(url).path, error.code) from None

    def json(self, path, *, method="GET", payload=None):
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = None if data is None else {"Content-Type": "application/json"}
        with self.open(path, method=method, data=data, headers=headers) as response:
            return json.load(response)

    def pages(self, path):
        for page in count(1):
            items = self.json(f"{path}?per_page=100&page={page}")
            yield from items
            if len(items) < 100:
                return

    def verify_tag(self, tag, commit):
        target = self.json(f"/git/ref/tags/{quote(tag, safe='')}")["object"]
        while target["type"] == "tag":
            target = self.json(f"/git/tags/{target['sha']}")["object"]
        if target["type"] != "commit" or target["sha"] != commit:
            raise ReleaseError(f"标签 {tag} 指向 {target['sha']}，构建提交为 {commit}")

    def find(self, tag):
        try:
            return self.json(f"/releases/tags/{quote(tag, safe='')}")
        except GitHubHTTPError as error:
            if error.status != 404:
                raise

        # 按标签查询不保证返回草稿。仅在明确 404 后通过列表查找同标签草稿。
        matches = [release for release in self.pages("/releases") if release["tag_name"] == tag]
        if len(matches) > 1:
            raise ReleaseError(f"标签 {tag} 存在多条 Release 记录")
        return matches[0] if matches else None

    def assets(self, release_id):
        return {asset["name"]: asset for asset in self.pages(f"/releases/{release_id}/assets")}

    def upload(self, release, package):
        url = release["upload_url"].split("{", 1)[0]
        if urlsplit(url).netloc != "uploads.github.com" or not url.startswith("https://"):
            raise ReleaseError("GitHub 返回了意外的附件上传地址")
        url += "?" + urlencode({"name": package.path.name})
        with package.path.open("rb") as binary:
            with self.open(url, method="POST", data=binary, headers={
                "Content-Type": "application/octet-stream",
                "Content-Length": str(package.size),
            }) as response:
                return json.load(response)

    def asset_digest(self, asset):
        digest = asset.get("digest")
        if digest:
            return digest.lower()
        # 旧附件可能没有摘要，按 ID 下载验证原始字节。
        with self.open(f"/releases/assets/{asset['id']}", headers={
            "Accept": "application/octet-stream",
        }) as response:
            return f"sha256:{hashlib.file_digest(response, 'sha256').hexdigest()}"


@dataclass(frozen=True)
class Package:
    path: Path
    size: int
    digest: str


def read_packages(directory, tag):
    names = [
        f"CloudProbeWebDAV-{tag}-Windows-x64.zip",
        f"CloudProbe_{tag}_linux_amd64.tar.gz",
        f"CloudProbe_{tag}_linux_arm64.tar.gz",
    ]
    entries = {path.name: path for path in directory.iterdir()}
    if set(entries) != set(names):
        raise ReleaseError(f"下载的产物应恰好包含 {', '.join(names)}")

    packages = []
    for name in names:
        path = entries[name]
        size = path.stat().st_size
        if not path.is_file() or size == 0:
            raise ReleaseError(f"产物 {name} 无效或为空")
        with path.open("rb") as binary:
            digest = hashlib.file_digest(binary, "sha256").hexdigest()
        packages.append(Package(path, size, f"sha256:{digest}"))
    return packages


def verify_asset(api, asset, package):
    name = package.path.name
    if asset["name"] != name or asset["state"] != "uploaded":
        raise ReleaseError(f"同名附件 {name} 的状态为 {asset['state']} 或名称异常，已有记录需确认")
    if asset["size"] != package.size or api.asset_digest(asset) != package.digest:
        raise ReleaseError(f"同名附件 {name} 内容冲突")


def is_run_draft(release, marker):
    return release["draft"] and marker in (release["body"] or "").splitlines()


def find_run_draft(api, release, marker):
    latest = api.find(release["tag_name"])
    if (
        latest is None
        or latest["id"] != release["id"]
        or latest["tag_name"] != release["tag_name"]
        or not is_run_draft(latest, marker)
    ):
        return None
    return latest


def clear_failed_upload(api, release, name, marker):
    latest = find_run_draft(api, release, marker)
    if latest is None:
        print(f"附件 {name} 上传失败。草稿归属待确认，保留可能存在的占位")
        return

    asset = api.assets(latest["id"]).get(name)
    if asset is None or asset["state"] != "starter":
        return

    author = (latest.get("author") or {}).get("id")
    uploader = (asset.get("uploader") or {}).get("id")
    if not author or uploader != author or asset["size"] != 0 or asset.get("digest"):
        print(f"附件 {name} 的占位归属或内容状态待确认，保留记录")
        return

    with api.open(f"/releases/assets/{asset['id']}", method="DELETE"):
        print(f"已清理本次失败上传留下的空占位 {name}")


def publish(api, directory, tag, commit, run_id):
    packages = read_packages(directory, tag)
    api.verify_tag(tag, commit)
    marker = f"<!-- cloudprobe-release-run: {run_id}, commit: {commit} -->"
    release = api.find(tag)
    if release is None:
        api.verify_tag(tag, commit)
        release = api.json("/releases", method="POST", payload={
            "tag_name": tag,
            "draft": True,
            "generate_release_notes": True,
            "body": f"{marker}\n\n",
        })
        print(f"已创建 {tag} 的 Release 草稿")
    if release["tag_name"] != tag:
        raise ReleaseError(f"GitHub 返回了与 {tag} 不一致的 Release 标签")

    release_path = f"/releases/{release['id']}"
    assets = api.assets(release["id"])
    missing = []
    for package in packages:
        asset = assets.get(package.path.name)
        if asset is None:
            missing.append(package)
        else:
            verify_asset(api, asset, package)
            print(f"复用附件 {package.path.name}")

    for package in missing:
        api.verify_tag(tag, commit)
        print(f"上传附件 {package.path.name}", flush=True)
        try:
            asset = api.upload(release, package)
        except GitHubHTTPError as error:
            if error.status == 502:
                clear_failed_upload(api, release, package.path.name, marker)
            raise
        verify_asset(api, asset, package)

    if is_run_draft(release, marker):
        api.verify_tag(tag, commit)
        assets = api.assets(release["id"])
        for package in packages:
            asset = assets.get(package.path.name)
            if asset is None:
                raise ReleaseError(f"公开前缺少预期附件 {package.path.name}")
            verify_asset(api, asset, package)

        latest = find_run_draft(api, release, marker)
        if latest is None or any(latest[field] != release[field] for field in ("name", "body", "prerelease")):
            raise ReleaseError(f"Release {tag} 的草稿状态或说明已变更，停止公开")

        release = api.json(release_path, method="PATCH", payload={"draft": False})
        if release["draft"]:
            raise ReleaseError(f"Release {tag} 仍处于草稿状态")
        print(f"已公开 Release {tag}")
    elif missing:
        api.verify_tag(tag, commit)

    print(release["html_url"])


def checked_out_commit():
    head = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD"], text=True).strip()
    for source in ("GITHUB_SHA", "WINDOWS_SOURCE_SHA", "LINUX_SOURCE_SHA"):
        revision = os.environ[source] + "^{commit}"
        commit = subprocess.check_output(["git", "rev-parse", "--verify", revision], text=True).strip()
        if commit != head:
            raise ReleaseError(f"{source} 对应提交 {commit}，发布工作区提交为 {head}")
    return head


def main():
    if os.environ.get("GITHUB_EVENT_NAME") != "push" or os.environ.get("GITHUB_REF_TYPE") != "tag":
        raise ReleaseError("发布步骤仅用于由标签推送触发的 Actions 运行")
    api = GitHubRelease(os.environ["GITHUB_REPOSITORY"], os.environ["GH_TOKEN"])
    publish(api, Path(sys.argv[1]), os.environ["GITHUB_REF_NAME"], checked_out_commit(), os.environ["GITHUB_RUN_ID"])


if __name__ == "__main__":
    try:
        main()
    except (ReleaseError, OSError, URLError, subprocess.CalledProcessError, ValueError) as error:
        sys.exit(f"发布失败。{error}")
