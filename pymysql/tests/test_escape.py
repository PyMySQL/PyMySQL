"""Unit tests for Connection.escape() that do not need a live server."""

import pymysql
from pymysql.constants import SERVER_STATUS


class Custom:
    """A type with no registered encoder, so escape() falls back to str."""

    def __init__(self, value):
        self.value = value

    def __str__(self):
        return self.value


def connection(no_backslash_escapes=False):
    conn = pymysql.connect(defer_connect=True)
    conn.server_status = (
        SERVER_STATUS.SERVER_STATUS_NO_BACKSLASH_ESCAPES if no_backslash_escapes else 0
    )
    return conn


def test_escape_fallback_default_sql_mode():
    conn = connection()
    assert conn.escape(Custom("foo'bar")) == "'foo\\'bar'"
    assert conn.escape(Custom("foo\\bar")) == "'foo\\\\bar'"


def test_escape_fallback_no_backslash_escapes():
    conn = connection(no_backslash_escapes=True)
    assert conn.escape(Custom("foo'bar")) == "'foo''bar'"
    assert conn.escape(Custom("foo\\bar")) == "'foo\\bar'"
    # A backslash is a literal here, so the quote must not be left unescaped.
    assert conn.escape(Custom("foo\\' OR 1=1 -- ")) == "'foo\\'' OR 1=1 -- '"


def test_escape_fallback_custom_encoder_still_wins():
    """A user-supplied fallback encoder keeps control of quoting."""
    conn = connection(no_backslash_escapes=True)

    def encode(value, mapping=None):
        return "custom"

    assert conn.escape(Custom("foo'bar"), {str: encode}) == "custom"
