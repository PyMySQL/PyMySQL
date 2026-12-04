import datetime
from decimal import Decimal
from unittest import TestCase

from pymysql import converters
from pymysql.err import ProgrammingError

__all__ = ["TestConverter"]


class TestConverter(TestCase):
    def test_escape_string(self):
        self.assertEqual(converters.escape_string("foo\nbar"), "foo\\nbar")

    def test_convert_datetime(self):
        expected = datetime.datetime(2007, 2, 24, 23, 6, 20)
        dt = converters.convert_datetime("2007-02-24 23:06:20")
        self.assertEqual(dt, expected)

    def test_convert_datetime_with_fsp(self):
        expected = datetime.datetime(2007, 2, 24, 23, 6, 20, 511581)
        dt = converters.convert_datetime("2007-02-24 23:06:20.511581")
        self.assertEqual(dt, expected)

    def test_convert_datetime_rejects_non_dot_fraction(self):
        raw = "2007-02-24 23:06:20X511581"
        self.assertEqual(converters.convert_datetime(raw), raw)

    def test_convert_datetime_edge_cases(self):
        # Valid formats: T separator, bytes/bytearray, 1..6 fractional digits, 1-digit fields
        self.assertEqual(
            converters.convert_datetime("2007-02-24T23:06:20"),
            datetime.datetime(2007, 2, 24, 23, 6, 20),
        )
        self.assertEqual(
            converters.convert_datetime(b"2007-02-24 23:06:20.5"),
            datetime.datetime(2007, 2, 24, 23, 6, 20, 500000),
        )
        self.assertEqual(
            converters.convert_datetime(bytearray(b"2007-02-24 23:06:20.123")),
            datetime.datetime(2007, 2, 24, 23, 6, 20, 123000),
        )
        self.assertEqual(
            converters.convert_datetime("2007-2-5 3:6:2"),
            datetime.datetime(2007, 2, 5, 3, 6, 2),
        )
        # Formats accepted by fromisoformat() in Python 3.11+ that MySQL/DATETIME_RE reject
        rejected = (
            "2007-02-24t23:06:20",
            "2007-02-24X23:06:20",
            "2007-02-24 23:06:20,511581",
            "2007-02-24 23:06:20.1+0000",
            "2007-02-24 23:06:20.12345Z",
            "2007-02-24 23:06:20+00:00",
            "2007-02-24 23:06:20.1234567",
            "2007-W08-6 23:06:20",
            "2007-02-24 24:00:00",
            "2007-02-31 23:06:20",
            "0000-00-00 00:00:00",
        )
        for raw in rejected:
            self.assertEqual(converters.convert_datetime(raw), raw)
        # Date-only fallback
        self.assertEqual(
            converters.convert_datetime("2007-02-24"),
            datetime.date(2007, 2, 24),
        )

    def _test_convert_timedelta(self, with_negate=False, with_fsp=False):
        d = {"hours": 789, "minutes": 12, "seconds": 34}
        s = "%(hours)s:%(minutes)s:%(seconds)s" % d
        if with_fsp:
            d["microseconds"] = 511581
            s += ".%(microseconds)s" % d

        expected = datetime.timedelta(**d)
        if with_negate:
            expected = -expected
            s = "-" + s

        tdelta = converters.convert_timedelta(s)
        self.assertEqual(tdelta, expected)

    def test_convert_timedelta(self):
        self._test_convert_timedelta(with_negate=False, with_fsp=False)
        self._test_convert_timedelta(with_negate=True, with_fsp=False)

    def test_convert_timedelta_with_fsp(self):
        self._test_convert_timedelta(with_negate=False, with_fsp=True)
        self._test_convert_timedelta(with_negate=False, with_fsp=True)

    def test_convert_timedelta_rejects_non_dot_fraction(self):
        raw = "25:06:17X511581"
        self.assertEqual(converters.convert_timedelta(raw), raw)

    def test_escape_timedelta(self):
        # MySQL TIME allows negatives, and a timedelta is the registered param
        # encoder, so a negative value must escape to its real magnitude with a
        # single leading sign -- not with complemented sub-hour fields.
        cases = {
            datetime.timedelta(hours=1, minutes=30): "'01:30:00'",
            datetime.timedelta(days=1, hours=2): "'26:00:00'",
            -datetime.timedelta(minutes=30): "'-00:30:00'",
            -datetime.timedelta(hours=1, minutes=30): "'-01:30:00'",
            datetime.timedelta(seconds=83579, microseconds=51000): "'23:12:59.051000'",
            -datetime.timedelta(
                seconds=83579, microseconds=51000
            ): "'-23:12:59.051000'",
        }
        for tdelta, expected in cases.items():
            self.assertEqual(converters.escape_timedelta(tdelta), expected)
            # the escaped literal must re-parse to the same duration
            self.assertEqual(
                converters.convert_timedelta(
                    converters.escape_timedelta(tdelta).strip("'")
                ),
                tdelta,
            )

    def test_convert_time(self):
        expected = datetime.time(23, 6, 20)
        time_obj = converters.convert_time("23:06:20")
        self.assertEqual(time_obj, expected)

    def test_convert_time_with_fsp(self):
        expected = datetime.time(23, 6, 20, 511581)
        time_obj = converters.convert_time("23:06:20.511581")
        self.assertEqual(time_obj, expected)

    def test_convert_time_rejects_non_dot_fraction(self):
        raw = "23:06:20X511581"
        self.assertEqual(converters.convert_time(raw), raw)

    def test_decimal_special_values(self):
        values = (
            Decimal("NaN"),
            Decimal("sNaN"),
            Decimal("Infinity"),
            Decimal("-Infinity"),
        )
        for value in values:
            with self.assertRaisesRegex(
                ProgrammingError, f"{str(value).lower()} can not be used with MySQL"
            ):
                converters.Decimal2Literal(value, None)
