import datetime
import enum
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

    def test_escape_item_subclasses(self):
        # Subclasses must use their base type's encoder instead of being
        # quoted as strings (e.g. IntEnum members used as parameters).
        class Color(enum.IntEnum):
            RED = 1

        class MyInt(int):
            pass

        class MyDecimal(Decimal):
            pass

        class MyDateTime(datetime.datetime):
            pass

        self.assertEqual(converters.escape_item(Color.RED), "1")
        self.assertEqual(converters.escape_item(MyInt(5)), "5")
        self.assertEqual(converters.escape_item(MyDecimal("1.5")), "1.5")
        self.assertEqual(
            converters.escape_item(MyDateTime(2020, 1, 2, 3, 4, 5)),
            "'2020-01-02 03:04:05'",
        )
        # Subclasses overriding __str__/__repr__ must not inject SQL
        # through the unquoted numeric encoders.
        class EvilInt(int):
            def __str__(self):
                return "1; DROP TABLE users; --"

        class EvilFloat(float):
            def __repr__(self):
                return "1e0; DROP TABLE users; --"

        class EvilDecimal(Decimal):
            def __format__(self, spec):
                return "1.5; DROP TABLE users; --"

        self.assertEqual(converters.escape_item(EvilInt(1)), "1")
        self.assertEqual(converters.escape_item(EvilFloat(1.5)), "1.5e0")
        self.assertEqual(converters.escape_item(EvilDecimal("1.5")), "1.5")

        # Exact types keep their existing escaping.
        self.assertEqual(converters.escape_item(1), "1")
        self.assertEqual(converters.escape_item(True), "1")
        self.assertEqual(converters.escape_item("foo"), "'foo'")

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
