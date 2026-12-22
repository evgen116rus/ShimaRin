import unittest
from unittest.mock import patch

import release


def item(n):
    return {
        "id": n,
        "tag_name": f"v1.0.{n}",
        "body": f"<!-- shimarin-release:{n} -->\n",
        "draft": False,
        "prerelease": False,
        "assets": [
            {"name": f"ShimaRin-v1.0.{n}.zip", "state": "uploaded", "size": 10},
            {"name": "bot.py", "state": "uploaded", "size": 10},
        ],
    }


class ReleaseTests(unittest.TestCase):
    def test_local_token_blocks_release(self):
        with (
            patch.object(release.Path, "read_text", return_value='TOKEN = "example"'),
            self.assertRaises(ValueError),
        ):
            release.clean_source()

    def test_retention_after_pruning(self):
        records = {}
        for n in range(1, 38):
            self.assertEqual(max(records, default=0) + 1, n)
            records[n] = item(n)
            for old in release.expired(records):
                del records[old]
        self.assertEqual(sorted(records), [10, 20, 30, 33, 34, 35, 36, 37])

    def test_ignore_unmanaged(self):
        items = [
            dict(item(1), body="manual"),
            dict(item(2), draft=True),
            dict(item(3), prerelease=True),
            item(4),
        ]
        self.assertEqual(list(release.numbered(items)), [4])
        with self.assertRaises(ValueError):
            release.numbered([item(1), item(1)])

    @patch.dict("os.environ", GITHUB_REF_NAME="v1.0.7")
    def test_verify_before_delete(self):
        items = [item(i) for i in range(1, 8)]
        with (
            patch.object(release, "releases", return_value=items),
            patch.object(release, "gh") as gh,
        ):
            items[-1]["assets"].pop()
            with self.assertRaises(RuntimeError):
                release.publish()
            gh.assert_not_called()
            items[-1] = item(7)
            release.publish()
            self.assertEqual(
                [c.args[-1] for c in gh.call_args_list],
                ["repos/{owner}/{repo}/releases/1", "repos/{owner}/{repo}/releases/2"],
            )
