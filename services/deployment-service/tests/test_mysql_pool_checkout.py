import mysql.connector
import pytest

from scripts.mysql_pool_checkout import checkout_live_connection

OpErr = mysql.connector.errors.OperationalError
PoolErr = mysql.connector.errors.PoolError


class FakeCnx:
    def __init__(self, ping_error=None):
        self.ping_error = ping_error
        self.pings = []
        self.closed = False

    def ping(self, reconnect=False, attempts=1, delay=0):
        self.pings.append((reconnect, attempts, delay))
        if self.ping_error:
            raise self.ping_error

    def close(self):
        self.closed = True


class FakePool:
    def __init__(self, items):
        self.items = list(items)
        self.calls = 0

    def get_connection(self):
        self.calls += 1
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_live_connection_is_pinged_with_reconnect_and_returned():
    cnx = FakeCnx()
    got = checkout_live_connection(FakePool([cnx]), sleep_s=0)
    assert got is cnx
    assert cnx.pings and cnx.pings[0][0] is True  # reconnect=True


def test_stale_connection_is_discarded_and_next_one_used():
    dead = FakeCnx(ping_error=OpErr("MySQL Connection not available."))
    live = FakeCnx()
    pool = FakePool([dead, live])
    got = checkout_live_connection(pool, sleep_s=0, ping_delay_s=0)
    assert got is live
    assert dead.closed is True
    assert pool.calls == 2


def test_gives_up_after_validate_attempts_with_original_error():
    dead = [FakeCnx(ping_error=OpErr("MySQL Connection not available.")) for _ in range(3)]
    with pytest.raises(OpErr, match="not available"):
        checkout_live_connection(FakePool(dead), sleep_s=0, ping_delay_s=0, validate_attempts=3)


def test_waits_for_free_pool_slot_then_succeeds():
    cnx = FakeCnx()
    pool = FakePool([PoolErr("pool exhausted"), PoolErr("pool exhausted"), cnx])
    assert checkout_live_connection(pool, sleep_s=0) is cnx


def test_pool_exhausted_raises_pool_error():
    pool = FakePool([PoolErr("pool exhausted")] * 3)
    with pytest.raises(PoolErr):
        checkout_live_connection(pool, attempts=3, sleep_s=0)


def test_non_connection_errors_are_not_swallowed():
    class Boom(Exception):
        pass

    cnx = FakeCnx(ping_error=Boom("unexpected"))
    with pytest.raises(Boom):
        checkout_live_connection(FakePool([cnx]), sleep_s=0)
