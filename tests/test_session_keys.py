"""Session-key / dedupe correctness tests (no network).

Covers: movie included in session keys and dedupe keys (BMS + District),
and the varchar(600) overflow guard (hash fallback) in session_key_for.
"""

import os
import sys
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from backend.scrapers import parser as bms_parser
from backend.scrapers import show_log
from backend.scrapers.district import parser as district_parser


def bms_row(movie: str, venue: str = "V", time: str = "7:00 PM",
            session_id: str = "s1", audi: str = "") -> dict:
    return {
        "movie": movie,
        "venue": venue,
        "address": "",
        "chain": "C",
        "time": time,
        "audi": audi,
        "session_id": session_id,
        "totalSeats": 100,
        "sold": 50,
        "available": 50,
        "gross": 12500.0,
        "source": "BMS",
    }


class SessionKeyTest(unittest.TestCase):
    def test_movie_is_part_of_the_key(self):
        k1 = show_log.session_key_for("Movie A", "Venue", "7:00 PM", "s1", "")
        k2 = show_log.session_key_for("Movie B", "Venue", "7:00 PM", "s1", "")
        self.assertNotEqual(k1, k2)
        self.assertIn("Movie A", k1)

    def test_short_key_is_not_hashed(self):
        key = show_log.session_key_for("M", "V", "7:00 PM", "s1", "QA")
        self.assertEqual(key, "M|V|7:00 PM|s1|QA")

    def test_overflow_is_capped_at_the_column_width(self):
        # Worst case: movie(400) + venue(300) + audi(200) + time(20) +
        # session_id(100) + separators = ~1028 chars > varchar(600).
        key = show_log.session_key_for(
            "M" * 400, "V" * 300, "12:34 PM", "1" * 100, "A" * 200
        )
        self.assertLessEqual(len(key), show_log.SESSION_KEY_MAX_LEN)
        self.assertTrue(key.startswith("sha1:"))

    def test_overflow_fallback_still_distinguishes_keys(self):
        k1 = show_log.session_key_for(
            "M" * 400, "V" * 300, "12:34 PM", "1" * 100, "A" * 200
        )
        k2 = show_log.session_key_for(
            "M" * 399 + "N", "V" * 300, "12:34 PM", "1" * 100, "A" * 200
        )
        self.assertLessEqual(len(k1), show_log.SESSION_KEY_MAX_LEN)
        self.assertLessEqual(len(k2), show_log.SESSION_KEY_MAX_LEN)
        self.assertNotEqual(k1, k2)

    def test_show_log_record_uses_movie_in_session_key(self):
        row_a = bms_row("Movie A")
        row_b = bms_row("Movie B")
        rec_a = show_log._show_log_record(row_a, date(2026, 1, 1))
        rec_b = show_log._show_log_record(row_b, date(2026, 1, 1))
        self.assertNotEqual(rec_a["session_key"], rec_b["session_key"])
        self.assertLessEqual(len(rec_a["session_key"]), 600)

    def test_district_show_log_record_uses_movie_in_session_key(self):
        from backend.scrapers.district.show_log import _district_show_log_record

        row_a = bms_row("Movie A")
        row_b = bms_row("Movie B")
        rec_a = _district_show_log_record(row_a, date(2026, 1, 1))
        rec_b = _district_show_log_record(row_b, date(2026, 1, 1))
        self.assertNotEqual(rec_a["session_key"], rec_b["session_key"])


class DedupeKeyTest(unittest.TestCase):
    def test_bms_dedupe_includes_movie(self):
        rows = [
            bms_row("Movie A"),
            bms_row("Movie B"),  # same venue/time/session/audi, other movie
            bms_row("Movie A"),  # exact duplicate -> collapsed
        ]
        out = bms_parser.dedupe_rows(rows)
        self.assertEqual({r["movie"] for r in out}, {"Movie A", "Movie B"})
        self.assertEqual(len(out), 2)

    def test_district_dedupe_includes_movie(self):
        rows = [
            bms_row("Movie A"),
            bms_row("Movie B"),
            bms_row("Movie A"),
        ]
        out = district_parser.dedupe_rows(rows)
        self.assertEqual({r["movie"] for r in out}, {"Movie A", "Movie B"})
        self.assertEqual(len(out), 2)


class ParseDefensiveTest(unittest.TestCase):
    def _entry(self, venue_name: str, title: str, session_id: str) -> dict:
        return {
            "Venues": {
                "VenueName": venue_name,
                "VenueAdd": "addr",
                "VenueCompName": "Chain",
            },
            "Event": [{
                "EventTitle": title,
                "ChildEvents": [{
                    "EventDimension": "2D",
                    "EventLanguage": "Hindi",
                    "ShowTimes": [{
                        "ShowDateCode": "20260101",
                        "ShowTime": "7:30 PM",
                        "Attributes": "",
                        "SessionId": session_id,
                        "Categories": [
                            {"MaxSeats": 100, "SeatsAvail": 40, "CurPrice": 200}
                        ],
                    }],
                }],
            }],
        }

    def test_multiple_show_details_entries_are_all_parsed(self):
        data = {"ShowDetails": [
            self._entry("Venue One", "Movie One", "s1"),
            self._entry("Venue Two", "Movie Two", "s2"),
        ]}
        rows = bms_parser.parse_payload(data, "20260101")
        self.assertEqual({r["venue"] for r in rows}, {"Venue One", "Venue Two"})
        self.assertEqual(len(rows), 2)

    def test_single_show_details_entry_still_works(self):
        data = {"ShowDetails": [self._entry("Venue One", "Movie One", "s1")]}
        rows = bms_parser.parse_payload(data, "20260101")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["totalSeats"], 100)
        self.assertEqual(rows[0]["sold"], 60)


if __name__ == "__main__":
    unittest.main()
