"""Ratings and reviews whose stars their authors changed, against a mocked lookup and App Store Connect."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import storebot

DAY = 24 * 3600


class Changes(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.now = 1_798_000_000.0
        for target, name, value in [
            (storebot, "STATE_FILE", root / "state.json"),
            (storebot, "FEED_FILE", root / "feed.json"),
            (storebot, "FEED_ALIVE", root / "feed.alive"),
            (storebot, "LOG_DIR", root),
            (storebot, "TERRITORY_ALPHA2", {"USA": "us"}),
            (storebot.time, "time", lambda: self.now),
        ]:
            patch = mock.patch.object(target, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.bot = storebot.StoreBot()
        self.bot.review_seconds = 1800
        self.bot._apps_cache = {"at": self.now * 2, "apps": [{"id": "1", "attributes": {"name": "App"}}]}
        self.bot.state.update(
            reviews_seen={"1": []}, feed_seeded=True, feed_reviews_seeded=True, feed_ratings_seeded=True)
        self.stars = [3, 5]
        self.reviews = []
        self.bot._lookup = self.lookup
        self.page = None
        self.bot._page_stars = lambda app_id, store, country: self.page
        self.bot.asc_get = self.asc

    def lookup(self, ids, country, entity=None):
        if entity:
            return []
        n = len(self.stars)
        return [{"trackId": 1, "kind": "software", "userRatingCount": n,
                 "averageUserRating": round(sum(self.stars) / n, 5) if n else 0.0}]

    def asc(self, path):
        if "appStoreVersions" in path.partition("?")[0]:
            return {"data": [{"id": "v", "attributes": {"platform": "IOS", "createdDate": "2026-01-01T00:00:00Z"}}]}
        return {"data": [
            {"id": review, "attributes": {
                "rating": stars, "title": title, "body": "Words", "reviewerNickname": author, "territory": "USA",
                "createdDate": "2026-12-10T00:00:00Z"}}
            for review, stars, title, author in self.reviews
        ]}

    def poll(self, times=1):
        for _ in range(times):
            self.now += 1801
            self.bot._last_store_sweep = {}
            self.bot._tick_reviews()

    def changes(self):
        return [(row["kind"], row["from"], row["to"], row["by"], row["exact"])
                for row in self.bot.state.get("rating_changes") or []]

    def told(self):
        return [entry["rating"]["stars"] for entry in self.bot._feed_entries if entry["kind"] == "rating"]

    def written(self):
        self.reviews = [("r1", 3, "Why 3 stars?", "Ann")]
        self.stars = [3]
        self.poll()
        self.stars = [3, 3]
        self.poll(4)

    def test_a_rating_without_words_that_moves_is_told_once_it_holds(self):
        self.poll(3)
        self.stars = [5, 5]
        self.poll(2)
        self.assertEqual(self.changes(), [])
        self.assertEqual(self.bot._ratings_summary()["1"]["average"], 5.0)
        self.poll(3)
        self.assertEqual(self.changes(), [("rating", 3, 5, 2, True)])
        feed = json.loads(storebot.FEED_FILE.read_text())
        self.assertEqual((feed["changes"][0]["country"], feed["changes"][0]["platform"]), ("US", "ios"))
        self.assertEqual((feed["changes"][0]["average_before"], feed["changes"][0]["average"]), (4.0, 5.0))
        self.assertEqual(feed["entries"], [])

    def test_a_move_from_before_the_sums_were_followed_has_no_exact_time(self):
        self.poll()
        self.bot.state.pop("rating_moves", None)
        self.stars = [5, 5]
        self.poll(4)
        self.assertEqual(self.changes(), [("rating", 3, 5, 2, False)])

    def test_stars_are_named_only_when_one_answer_fits(self):
        self.assertEqual(self.bot._stars_moved(1, 4, 1), (4, 5))
        self.assertEqual(self.bot._stars_moved(9, 30, 4), (1, 5))
        self.assertEqual(self.bot._stars_moved(9, 30, 2), (None, None))
        self.assertEqual(self.bot._stars_moved(9, 30, 7), (None, None))

    def test_a_cache_that_wobbles_tells_a_change_once(self):
        self.poll(3)
        for stars in ([5, 5], [3, 5]) * 6:
            self.stars = stars
            self.poll()
        self.assertEqual(self.changes(), [])
        for stars in ([5, 5], [3, 5], [5, 5]):
            self.stars = stars
            self.poll(10)
            self.assertEqual(len(self.changes()), 1)

    def test_a_rating_changed_back_for_good_is_told_too(self):
        self.poll(3)
        self.stars = [5, 5]
        self.poll(4)
        self.stars = [3, 5]
        self.poll(60)
        self.assertEqual([row[3] for row in self.changes()], [-2, 2])

    def test_a_count_gone_for_days_comes_back_as_someone_elses(self):
        self.poll(3)
        self.stars = [5]
        self.poll(4)
        self.now += 4 * DAY
        self.stars = [5, 5]
        self.poll(5)
        self.assertEqual(self.changes(), [])

    def test_a_new_rating_is_never_a_change(self):
        self.poll(3)
        self.stars = [3, 5, 1]
        self.poll(5)
        self.assertEqual(self.changes(), [])
        self.assertEqual(self.told(), [1])

    def test_a_change_just_before_a_new_rating_is_told_apart_from_it(self):
        self.poll(3)
        self.stars = [5, 5]
        self.poll()
        self.stars = [5, 5, 4]
        self.poll(5)
        self.assertEqual(self.changes(), [("rating", 3, 5, 2, True)])
        self.assertEqual(self.told(), [4])

    def test_an_edited_review_takes_its_new_stars_and_is_one_change(self):
        self.written()
        self.reviews = [("r1", 5, "Now 5", "Ann")]
        self.poll()
        self.stars = [3, 5]
        self.poll(5)
        self.assertEqual(self.changes(), [("review", 3, 5, 2, True)])
        entry = next(entry for entry in self.bot._feed_entries if entry["kind"] == "review")
        self.assertEqual((entry["review"]["stars"], entry["review"]["title"]), (5, "Now 5"))
        self.assertIn("Now 5", entry["text"])
        self.assertEqual(self.bot.state["rating_changes"][0]["review"], "review:r1")

    def test_the_average_may_tell_an_edit_before_the_review_does(self):
        self.written()
        self.stars = [3, 5]
        self.poll(5)
        self.assertEqual([row[0] for row in self.changes()], ["rating"])
        self.reviews = [("r1", 5, "Now 5", "Ann")]
        self.poll(3)
        self.assertEqual(self.changes(), [("review", 3, 5, 2, True)])

    def test_edits_keep_the_first_stars_and_one_taken_back_is_gone(self):
        self.written()
        self.reviews = [("r1", 4, "Better", "Ann")]
        self.poll()
        self.reviews = [("r1", 5, "Best", "Ann")]
        self.poll()
        self.assertEqual(self.changes(), [("review", 3, 5, 2, True)])
        self.reviews = [("r1", 3, "Worse", "Ann")]
        self.poll()
        self.assertEqual(self.changes(), [])

    def test_other_words_alone_are_no_change(self):
        self.written()
        self.reviews = [("r1", 3, "Still 3", "Ann")]
        self.poll()
        self.assertEqual(self.changes(), [])
        self.assertIn("Still 3", [entry.get("review", {}).get("title") for entry in self.bot._feed_entries])

    def test_a_review_written_again_replaces_the_one_that_is_gone(self):
        self.written()
        self.reviews = [("r2", 5, "Fixed", "Ann")]
        self.stars = [3, 5]
        self.poll(5)
        self.assertEqual(self.changes(), [("review", 3, 5, 2, True)])
        reviews = [entry["id"] for entry in self.bot._feed_entries if entry["kind"] == "review"]
        self.assertEqual(reviews, ["review:r2"])
        self.assertEqual(self.bot.state["review_pending"], {})

    def test_words_that_come_before_the_moved_average_are_its_change(self):
        self.poll(3)
        self.reviews = [("r9", 5, "Fixed it", "Bob")]
        self.poll()
        self.stars = [5, 5]
        self.poll(5)
        self.assertEqual(self.changes(), [("review", 3, 5, 2, True)])
        self.assertEqual(self.bot.state["review_pending"], {})

    def test_words_that_come_after_the_moved_average_are_its_change(self):
        self.poll(3)
        self.stars = [5, 5]
        self.poll(5)
        self.reviews = [("r9", 5, "Fixed it", "Bob")]
        self.poll()
        self.assertEqual(self.changes(), [("review", 3, 5, 2, True)])
        self.assertEqual(self.bot.state["review_pending"], {})

    def show(self, *stars):
        self.stars = list(stars)
        self.page = [self.stars.count(star) for star in (5, 4, 3, 2, 1)]

    def test_a_new_rating_is_in_the_feed_as_soon_as_it_is_in_the_total(self):
        self.poll(2)
        self.stars = [3, 5, 5]
        self.poll()
        feed = json.loads(storebot.FEED_FILE.read_text())
        self.assertEqual(feed["ratings"]["1"]["count"], 3)
        self.assertEqual([entry["rating"]["stars"] for entry in feed["entries"]], [5])
        self.poll(5)
        self.assertEqual(self.told(), [5])

    def test_several_new_ratings_are_told_one_by_one_by_the_page(self):
        self.show(3, 5)
        self.poll(2)
        self.show(3, 5, 5, 1, 4)
        self.poll()
        self.assertEqual(sorted(self.told()), [1, 4, 5])
        self.poll(3)
        self.assertEqual(len(self.told()), 3)

    def test_a_page_that_lags_the_lookup_is_not_believed(self):
        self.show(3, 5)
        self.poll(2)
        self.stars = [3, 5, 5, 1]
        self.poll()
        self.assertEqual(self.told(), [None])

    def test_a_change_the_page_shows_too_is_told_at_once_with_its_stars(self):
        self.show(1, 2, 3, 4, 5, 5, 5)
        self.poll(2)
        self.show(1, 4, 3, 4, 5, 5, 5)
        self.poll()
        self.assertEqual(self.changes(), [("rating", 2, 4, 2, True)])
        self.poll(5)
        self.assertEqual(len(self.changes()), 1)

    def test_a_sum_just_left_waits_even_when_the_page_shows_it(self):
        self.show(3, 5)
        self.poll(2)
        self.show(5, 5)
        self.poll()
        self.show(3, 5)
        self.poll(3)
        self.assertEqual(len(self.changes()), 1)

    def test_words_take_the_place_of_the_rating_told_before_them(self):
        self.now = storebot.datetime(2026, 12, 11, tzinfo=storebot.timezone.utc).timestamp()
        self.poll(2)
        self.stars = [3, 5, 4]
        self.poll()
        self.assertEqual(self.told(), [4])
        self.reviews = [("r1", 4, "Good", "Ann")]
        self.poll()
        self.assertEqual([entry["id"] for entry in self.bot._feed_entries], ["review:r1"])
        self.assertEqual(self.bot.state["review_pending"], {})
        self.stars = [3, 5, 4, 5]
        self.poll()
        self.assertEqual(self.told(), [5])

    def test_words_written_after_a_rating_was_told_are_someone_elses(self):
        self.now = storebot.datetime(2026, 12, 8, tzinfo=storebot.timezone.utc).timestamp()
        self.poll(2)
        self.stars = [3, 5, 4]
        self.poll()
        self.now += 2 * DAY
        self.reviews = [("r1", 4, "Good", "Ann")]
        self.poll()
        self.assertEqual(sorted(entry["kind"] for entry in self.bot._feed_entries), ["rating", "review"])

    def test_words_never_counted_do_not_swallow_a_later_rating(self):
        self.poll(2)
        self.reviews = [("r1", 4, "Good", "Ann")]
        self.poll()
        self.now += 4 * DAY
        self.stars = [3, 5, 5]
        self.poll()
        self.assertEqual(self.told(), [5])

    def test_a_rating_held_by_an_older_storebot_is_told(self):
        self.poll(2)
        self.bot.state["rating_holds"] = {"1": {"us": {
            "stars": 1, "sum_delta": 5, "written_sum": 0, "n": 2, "avg": 4.0, "acc_avg": 3.0,
            "star_guess": 5, "seen_at": self.now - 60}}}
        self.poll()
        self.assertEqual(self.told(), [5])
        self.assertEqual(self.bot.state["rating_holds"], {})


if __name__ == "__main__":
    unittest.main()
