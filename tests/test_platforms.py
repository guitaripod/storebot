"""The platform of every rating and review, against a mocked lookup and App Store Connect."""

import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import storebot

PLAIN = {
    "1": {"kind": "software", "userRatingCount": 2, "averageUserRating": 3.0},
    "2": {"kind": "software", "userRatingCount": 7, "averageUserRating": 4.0},
    "3": {"kind": "mac-software", "userRatingCount": 5, "averageUserRating": 5.0},
}
MAC = {
    "1": {"kind": "software", "userRatingCount": 1, "averageUserRating": 5.0},
    "3": {"kind": "mac-software", "userRatingCount": 5, "averageUserRating": 5.0},
}


def answer(apps):
    return [{"trackId": int(app_id), **app} for app_id, app in apps.items()]


class Platforms(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        for name, value in {
            "STATE_FILE": root / "state.json",
            "FEED_FILE": root / "feed.json",
            "FEED_ALIVE": root / "feed.alive",
            "LOG_DIR": root,
            "TERRITORY_ALPHA2": {"USA": "us"},
        }.items():
            patch = mock.patch.object(storebot, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.stores = {None: dict(PLAIN), "desktopSoftware": dict(MAC), "tvSoftware": {}}
        self.bot = storebot.StoreBot()
        self.bot.review_seconds = 0
        self.bot._apps_cache = {
            "at": time.time(),
            "apps": [{"id": app_id, "attributes": {"name": f"App {app_id}"}} for app_id in PLAIN],
        }
        self.bot._lookup = lambda ids, country, entity=None: answer(self.stores[entity])
        self.bot._page_stars = lambda app_id, store, country: None
        self.versions = {}
        self.reviews = {}
        self.asked = []
        self.bot.asc_get = self.asc

    def asc(self, path):
        self.asked.append(path)
        parts = path.partition("?")[0].split("/")
        if parts[2] == "apps" and parts[4] == "appStoreVersions":
            return {"data": [
                {"id": version, "attributes": {"platform": platform, "createdDate": created}}
                for version, platform, created in self.versions.get(parts[3], [])
            ]}
        return {"data": [{"id": review} for review in self.reviews.get(parts[3], [])]}

    def sweep(self):
        self.bot._last_store_sweep = {}
        self.bot._sweep_ratings()

    def ratings(self):
        return [entry for entry in self.bot._feed_entries if entry["kind"] == "rating"]

    def test_each_platform_counts_apart_and_the_app_adds_them_up(self):
        self.sweep()
        self.assertEqual(self.bot.state["rating_counts"], {"1": {"us": 2}, "2": {"us": 7}, "3": {"us": 5}, "1:mac": {"us": 1}})
        summary = self.bot._ratings_summary()
        self.assertEqual((summary["1"]["count"], summary["1"]["average"]), (3, 3.67))
        self.assertEqual(summary["1"]["countries"], [{"country": "US", "count": 3, "average": 3.67}])
        self.assertEqual([(row["platform"], row["count"]) for row in summary["1"]["platforms"]], [("ios", 2), ("mac", 1)])
        self.assertEqual([(row["platform"], row["count"]) for row in summary["3"]["platforms"]], [("mac", 5)])
        self.assertEqual(self.ratings(), [])

    def test_a_new_rating_on_the_mac_is_told_as_the_macs(self):
        self.sweep()
        self.stores["desktopSoftware"]["1"] = {"userRatingCount": 2, "averageUserRating": 4.5}
        self.stores[None]["2"] = {"kind": "software", "userRatingCount": 8, "averageUserRating": 4.125}
        self.sweep()
        told = {entry["id"]: (entry["app_id"], entry["platform"], entry["rating"]["stars"]) for entry in self.ratings()}
        self.assertEqual(told, {"rating:1:mac:us:2": ("1", "mac", 4), "rating:2:us:8": ("2", "ios", 5)})

    def test_a_lookup_that_ignores_the_store_is_not_taken_for_it(self):
        self.stores["desktopSoftware"] = dict(PLAIN)
        self.sweep()
        self.assertNotIn("1:mac", self.bot.state["rating_counts"])

    def test_the_other_stores_take_turns(self):
        asked = []
        self.bot._lookup = lambda ids, country, entity=None: asked.append(entity) or answer(self.stores[entity])
        for _ in range(3):
            self.bot._sweep_ratings()
        self.assertEqual(asked, [None, "desktopSoftware", None, "tvSoftware", None])

    def test_no_address_is_asked_for_twice(self):
        asked = []

        def get(url, timeout, params):
            asked.append(json.dumps(params))
            return mock.Mock(json=lambda: {"results": []})

        with mock.patch.object(storebot.requests, "get", get):
            storebot.StoreBot._lookup("1", "us")
            storebot.StoreBot._lookup("1", "us")
        self.assertEqual(len(set(asked)), 2)

    def test_a_review_is_placed_by_the_version_that_lists_it(self):
        self.versions["1"] = [
            ("mac-2", "MAC_OS", "2026-12-01T00:00:00Z"),
            ("ios-2", "IOS", "2026-11-20T00:00:00Z"),
            ("ios-1", "IOS", "2026-10-01T00:00:00Z"),
        ]
        self.versions["2"] = [("only", "TV_OS", "2026-10-01T00:00:00Z")]
        self.reviews = {"mac-2": ["r1"], "ios-1": ["r2"]}
        self.bot._feed_entries = [
            {"id": f"review:{review}", "kind": "review", "app_id": app, "at": at, "received_at": 1}
            for review, app, at in [
                ("r1", "1", 1_797_000_000_000), ("r2", "1", 1_795_600_000_000),
                ("gone", "1", 1_795_600_000_000), ("r3", "2", 1_797_000_000_000),
            ]
        ]
        self.bot._feed_place()
        self.assertEqual([entry["platform"] for entry in self.bot._feed_entries], ["mac", "ios", "", "tv"])
        reads = [path for path in self.asked if "customerReviews" in path]
        self.assertEqual(len(reads), 3)
        self.asked.clear()
        self.bot._feed_place()
        self.assertEqual(self.asked, [])

    def test_every_storefront_that_rated_an_app_is_named_and_they_add_up(self):
        rows = [(f"{chr(65 + n // 26)}{chr(65 + n % 26)}", n + 1, 4.0) for n in range(60)]
        total = self.bot._rating_total(rows)
        self.assertEqual(len(total["countries"]), 60)
        self.assertEqual(sum(row["count"] for row in total["countries"]), total["count"])
        self.assertEqual(total["countries"][0]["count"], 60)

    def test_a_review_waits_for_the_next_poll_when_this_one_read_its_share(self):
        self.versions["1"] = [("mac-2", "MAC_OS", "2026-12-01T00:00:00Z"), ("ios-1", "IOS", "2026-10-01T00:00:00Z")]
        self.reviews = {"ios-1": ["r1"]}
        with mock.patch.multiple(storebot, VERSION_READS_PER_POLL=1, VERSION_READS_AT_ONCE=1):
            self.assertIsNone(self.bot._review_store("1", "r1", 1_797_000_000_000, 0))
            self.bot._version_reads = 0
            self.assertEqual(self.bot._review_store("1", "r1", 1_797_000_000_000, 0), "ios")

    def test_a_mac_review_uses_up_the_macs_new_rating(self):
        self.sweep()
        self.versions["1"] = [("mac-2", "MAC_OS", "2026-12-01T00:00:00Z"), ("ios-1", "IOS", "2026-10-01T00:00:00Z")]
        self.reviews = {"mac-2": ["r1"]}
        review = {"id": "r1", "attributes": {"rating": 4, "territory": "USA", "createdDate": "2026-12-10T00:00:00Z"}}
        self.bot.state.update(
            reviews_seen={app_id: [] for app_id in PLAIN}, feed_seeded=True, feed_reviews_seeded=True,
            feed_ratings_seeded=True)
        answers = self.bot.asc_get
        self.bot.asc_get = lambda path: (
            {"data": [review] if "/apps/1/" in path else []} if "sort=-createdDate" in path else answers(path))
        self.stores["desktopSoftware"]["1"] = {"userRatingCount": 2, "averageUserRating": 4.5}
        self.bot._last_store_sweep = {}
        self.bot._tick_reviews()
        self.assertEqual([entry["platform"] for entry in self.bot._feed_entries], ["mac"])
        self.assertEqual(self.bot.state["rating_holds"], {})
        self.assertEqual(self.bot.state["review_pending"], {})


if __name__ == "__main__":
    unittest.main()
