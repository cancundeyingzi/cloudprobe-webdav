import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

from publish_release import GitHubRelease, ReleaseError, checked_out_commit, publish


REPOSITORY = "fixture-owner/cloudprobe"
TAG = "v9.1.2"
COMMIT = "a" * 40
ANNOTATED_TAG = "b" * 40
RUN_ID = "123"
PUBLISHER_ID = 42
RUN_MARKER = f"<!-- cloudprobe-release-run: {RUN_ID}, commit: {COMMIT} -->"
FILES = {
    f"CloudProbeWebDAV-{TAG}-Windows-x64.zip": b"windows package",
    f"CloudProbe_{TAG}_linux_amd64.tar.gz": b"linux amd64 package",
    f"CloudProbe_{TAG}_linux_arm64.tar.gz": b"linux arm64 package",
}
WINDOWS, AMD64, ARM64 = FILES


def fixture_release(*, draft, body):
    return {
        "id": 7,
        "tag_name": TAG,
        "draft": draft,
        "prerelease": False,
        "body": body,
        "name": "更新说明",
        "author": {"id": PUBLISHER_ID},
        "upload_url": f"https://uploads.github.com/repos/{REPOSITORY}/releases/7/assets{{?name,label}}",
        "html_url": f"https://github.com/{REPOSITORY}/releases/tag/{TAG}",
    }


class GitHubFixture:
    def __init__(self):
        self.release = None
        self.assets = {}
        self.content = {}
        self.tag_object = {"type": "tag", "sha": ANNOTATED_TAG}
        self.tag_target = {"type": "commit", "sha": COMMIT}
        self.lookup_failure = None
        self.upload_failure = None
        self.failed_upload_asset = None
        self.after_upload = lambda name: None
        self.writes = []
        self.downloads = []

    def add_asset(self, name, content, *, state="uploaded", digest=True, uploader_id=PUBLISHER_ID):
        asset_id = len(self.assets) + 1
        asset = {
            "id": asset_id,
            "name": name,
            "state": state,
            "size": len(content),
            "digest": f"sha256:{hashlib.sha256(content).hexdigest()}" if digest else None,
            "uploader": {"id": uploader_id},
        }
        self.assets[name] = asset
        self.content[asset_id] = content
        return asset

    def open(self, request, *, timeout):
        url = urlsplit(request.full_url)
        path = url.path.removeprefix(f"/repos/{REPOSITORY}")
        method = request.get_method()

        def fail(status):
            raise HTTPError(request.full_url, status, "fixture", None, io.BytesIO())

        if url.netloc == "uploads.github.com" and method == "POST" and path == "/releases/7/assets":
            name = parse_qs(url.query)["name"][0]
            self.writes.append(("upload", name))
            if name == self.upload_failure:
                if self.failed_upload_asset is not None:
                    self.add_asset(name, **self.failed_upload_asset)
                self.after_upload(name)
                fail(502)
            if name in self.assets:
                fail(422)
            content = request.data.read()
            if int(request.get_header("Content-length")) != len(content):
                fail(400)
            result = self.add_asset(name, content).copy()
            self.after_upload(name)
        elif url.netloc == "api.github.com":
            if method == "GET" and path == f"/git/ref/tags/{TAG}":
                result = {"object": self.tag_object}
            elif method == "GET" and path == f"/git/tags/{ANNOTATED_TAG}":
                result = {"object": self.tag_target}
            elif method == "GET" and path == f"/releases/tags/{TAG}":
                if self.lookup_failure is not None:
                    fail(self.lookup_failure)
                if not self.release or self.release["draft"]:
                    fail(404)
                result = self.release
            elif method == "GET" and path == "/releases":
                result = [self.release] if self.release else []
            elif method == "GET" and path == "/releases/7/assets":
                result = list(self.assets.values())
            elif method == "GET" and path.startswith("/releases/assets/"):
                asset_id = int(path.rsplit("/", 1)[1])
                self.downloads.append(asset_id)
                if request.get_header("Accept") != "application/octet-stream":
                    fail(400)
                return io.BytesIO(self.content[asset_id])
            elif method == "DELETE" and path.startswith("/releases/assets/"):
                asset_id = int(path.rsplit("/", 1)[1])
                name = next(name for name, asset in self.assets.items() if asset["id"] == asset_id)
                self.writes.append(("delete", name))
                del self.assets[name]
                del self.content[asset_id]
                return io.BytesIO()
            elif method == "POST" and path == "/releases":
                payload = json.loads(request.data)
                self.writes.append(("create", payload))
                if self.release is not None:
                    fail(422)
                self.release = fixture_release(draft=payload["draft"], body=payload["body"] + "自动说明")
                result = self.release
            elif method == "PATCH" and path == "/releases/7":
                payload = json.loads(request.data)
                self.writes.append(("publish", payload))
                self.release.update(payload)
                result = self.release
            else:
                raise AssertionError(f"unexpected request {method} {path}")
        else:
            raise AssertionError(f"unexpected host {url.netloc}")

        return io.BytesIO(json.dumps(result).encode("utf-8"))


class PublishReleaseTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for name, content in FILES.items():
            (self.directory / name).write_bytes(content)
        self.github = GitHubFixture()
        self.enterContext(patch("publish_release.urlopen", side_effect=self.github.open))
        self.enterContext(patch("sys.stdout", io.StringIO()))
        self.api = GitHubRelease(REPOSITORY, "mock-token")

    def publish(self):
        publish(self.api, self.directory, TAG, COMMIT, RUN_ID)

    def test_first_publish_from_annotated_tag_and_noop_retry(self):
        self.publish()
        create = self.github.writes[0][1]
        self.assertEqual(create["tag_name"], TAG)
        self.assertIn(COMMIT, create["body"])
        self.assertNotIn("target_commitish", create)
        self.assertIs(create["draft"], True)
        self.assertIs(create["generate_release_notes"], True)
        self.assertEqual(self.github.writes[1:], [
            ("upload", WINDOWS), ("upload", AMD64), ("upload", ARM64), ("publish", {"draft": False}),
        ])
        self.assertEqual(set(self.github.assets), set(FILES))
        self.assertFalse(self.github.release["draft"])

        self.github.writes.clear()
        self.publish()
        self.assertEqual(self.github.writes, [])

    def test_partial_upload_retries_only_missing_asset(self):
        self.github.upload_failure = ARM64
        self.github.failed_upload_asset = {"content": b"", "state": "starter", "digest": False}
        with self.assertRaisesRegex(ReleaseError, "502"):
            self.publish()
        self.assertTrue(self.github.release["draft"])
        self.assertEqual(self.github.writes[-2:], [("upload", ARM64), ("delete", ARM64)])
        original_notes = self.github.release["body"]
        original_assets = copy.deepcopy(self.github.assets)
        self.assertEqual(set(original_assets), {WINDOWS, AMD64})

        self.github.upload_failure = None
        self.github.writes.clear()
        self.publish()
        self.assertEqual(self.github.writes, [("upload", ARM64), ("publish", {"draft": False})])
        self.assertEqual(self.github.release["body"], original_notes)
        for name, asset in original_assets.items():
            self.assertEqual(self.github.assets[name], asset)

    def test_same_size_conflict_stops_before_any_writes(self):
        original_release = fixture_release(draft=False, body="手写说明")
        self.github.release = original_release.copy()
        conflicting = self.github.add_asset(ARM64, b"x" * len(FILES[ARM64]))
        with self.assertRaisesRegex(ReleaseError, "内容冲突"):
            self.publish()
        self.assertEqual(self.github.writes, [])
        self.assertEqual(self.github.assets, {ARM64: conflicting})
        self.assertEqual(self.github.release, original_release)

    def test_missing_assets_in_existing_releases_preserve_notes_and_status(self):
        for draft in (True, False):
            with self.subTest(draft=draft):
                original_release = fixture_release(draft=draft, body="手写说明")
                self.github.release = original_release.copy()
                self.github.assets.clear()
                self.github.writes.clear()
                self.github.downloads.clear()
                original = self.github.add_asset(WINDOWS, FILES[WINDOWS], digest=False)
                unrelated = self.github.add_asset("manual-notes.txt", b"preserve")
                self.publish()
                self.assertEqual(self.github.writes, [("upload", AMD64), ("upload", ARM64)])
                self.assertEqual(self.github.downloads, [original["id"]])
                self.assertEqual(self.github.assets[WINDOWS], original)
                self.assertEqual(self.github.assets["manual-notes.txt"], unrelated)
                self.assertEqual(self.github.release, original_release)

    def test_incomplete_same_name_asset_is_preserved(self):
        self.github.release = fixture_release(draft=True, body=RUN_MARKER)
        starter = self.github.add_asset(WINDOWS, b"", state="starter", digest=False)
        with self.assertRaisesRegex(ReleaseError, "starter"):
            self.publish()
        self.assertEqual(self.github.writes, [])
        self.assertEqual(self.github.assets, {WINDOWS: starter})

    def test_502_preserves_unattributed_or_nonempty_records(self):
        starter = {"content": b"", "state": "starter", "digest": False}
        cases = {
            "manual draft": (True, "手写说明", starter),
            "published release": (False, RUN_MARKER, starter),
            "foreign uploader": (True, RUN_MARKER, {**starter, "uploader_id": 99}),
            "nonempty starter": (True, RUN_MARKER, {**starter, "content": b"partial"}),
            "uploaded": (True, RUN_MARKER, {"content": FILES[WINDOWS]}),
        }
        for case, (draft, body, reported_asset) in cases.items():
            with self.subTest(case=case):
                original = fixture_release(draft=draft, body=body)
                self.github.release = original.copy()
                self.github.assets.clear()
                self.github.content.clear()
                self.github.writes.clear()
                self.github.upload_failure = WINDOWS
                self.github.failed_upload_asset = reported_asset

                with self.assertRaisesRegex(ReleaseError, "502"):
                    self.publish()
                self.assertEqual(self.github.writes, [("upload", WINDOWS)])
                self.assertIn(WINDOWS, self.github.assets)
                self.assertEqual(self.github.release, original)

    def test_502_preserves_placeholder_when_release_id_changes(self):
        self.github.release = fixture_release(draft=True, body=RUN_MARKER)
        self.github.upload_failure = WINDOWS
        self.github.failed_upload_asset = {"content": b"", "state": "starter", "digest": False}
        self.github.after_upload = lambda name: self.github.release.update(id=8)

        with self.assertRaisesRegex(ReleaseError, "502"):
            self.publish()
        self.assertEqual(self.github.writes, [("upload", WINDOWS)])
        self.assertEqual(self.github.assets[WINDOWS]["state"], "starter")
        self.assertEqual(self.github.release["id"], 8)

    def test_publish_stops_if_draft_is_modified_during_upload(self):
        changes = (
            {"id": 8},
            {"body": "手写说明"},
            {"body": f"{RUN_MARKER}\n人工编辑"},
            {"name": "手写标题"},
            {"prerelease": True},
            {"draft": False},
        )
        for change in changes:
            with self.subTest(change=change):
                original = fixture_release(draft=True, body=RUN_MARKER)
                self.github.release = original.copy()
                self.github.assets.clear()
                self.github.content.clear()
                self.github.writes.clear()

                def edit_after_upload(name):
                    if name == ARM64:
                        self.github.release.update(change)

                self.github.after_upload = edit_after_upload
                with self.assertRaisesRegex(ReleaseError, "草稿状态或说明已变更"):
                    self.publish()
                self.assertEqual(self.github.writes, [("upload", name) for name in FILES])
                self.assertEqual(self.github.release, {**original, **change})

    def test_publish_stops_if_verified_assets_change_during_upload(self):
        for replacement in (None, b"x" * len(FILES[WINDOWS])):
            with self.subTest(replacement=replacement):
                self.github.release = fixture_release(draft=True, body=RUN_MARKER)
                self.github.assets.clear()
                self.github.content.clear()
                self.github.writes.clear()

                def edit_after_upload(name):
                    if name != ARM64:
                        return
                    if replacement is None:
                        del self.github.assets[WINDOWS]
                    else:
                        self.github.add_asset(WINDOWS, replacement)

                self.github.after_upload = edit_after_upload
                with self.assertRaisesRegex(ReleaseError, "缺少预期附件|内容冲突"):
                    self.publish()
                self.assertEqual(self.github.writes, [("upload", name) for name in FILES])
                self.assertTrue(self.github.release["draft"])

    def test_failed_lookup_other_than_404_prevents_creation(self):
        for status in (403, 429, 502):
            with self.subTest(status=status):
                self.github.lookup_failure = status
                with self.assertRaisesRegex(ReleaseError, str(status)):
                    self.publish()
                self.assertEqual(self.github.writes, [])

    def test_moved_tag_prevents_mutations(self):
        self.github.tag_target["sha"] = "c" * 40
        with self.assertRaisesRegex(ReleaseError, "构建提交"):
            self.publish()
        self.assertEqual(self.github.writes, [])

    def test_tag_move_during_existing_release_upload_stops_update(self):
        for existing, uploaded in (((), WINDOWS), ((WINDOWS, AMD64), ARM64)):
            with self.subTest(uploaded=uploaded):
                self.github.release = fixture_release(draft=False, body="手写说明")
                self.github.tag_target["sha"] = COMMIT
                self.github.assets.clear()
                self.github.content.clear()
                self.github.writes.clear()
                for name in existing:
                    self.github.add_asset(name, FILES[name])
                self.github.after_upload = lambda name: self.github.tag_target.update(sha="c" * 40)

                with self.assertRaisesRegex(ReleaseError, "构建提交"):
                    self.publish()
                self.assertEqual(self.github.writes, [("upload", uploaded)])
                self.assertEqual(set(self.github.assets), {*existing, uploaded})

    def test_mismatched_build_source_is_rejected(self):
        other = "c" * 40
        with patch.dict("os.environ", {"GITHUB_SHA": COMMIT, "WINDOWS_SOURCE_SHA": other}):
            with patch("publish_release.subprocess.check_output", side_effect=[COMMIT, COMMIT, other]):
                with self.assertRaisesRegex(ReleaseError, "WINDOWS_SOURCE_SHA"):
                    checked_out_commit()
