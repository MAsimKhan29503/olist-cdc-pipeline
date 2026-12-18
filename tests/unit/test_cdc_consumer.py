import json
from datetime import datetime
from decimal import Decimal

from consumer import cdc_consumer as c


class FakeMsg:
    """Just enough of a Kafka message for parse()."""

    def __init__(self, key, value, topic="olist.public.orders", partition=0, offset=0):
        self._key, self._value = key, value
        self._topic, self._partition, self._offset = topic, partition, offset

    def key(self):
        return None if self._key is None else json.dumps(self._key).encode()

    def value(self):
        return None if self._value is None else json.dumps(self._value).encode()

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset


def event(table, op, before=None, after=None, lsn=1, ts_ms=1):
    return c.Event(topic=f"olist.public.{table}", partition=0, offset=0, key=None, table=table,
                   op=op, before=before, after=after, lsn=lsn, ts_ms=ts_ms, event_ts_ms=ts_ms)


def test_parse_tombstone_returns_none():
    assert c.parse(FakeMsg({"order_id": "A"}, None)) is None


def test_parse_update_event():
    envelope = {
        "before": {"order_id": "A", "order_status": "created"},
        "after": {"order_id": "A", "order_status": "approved"},
        "source": {"table": "orders", "lsn": 123, "ts_ms": 456},
        "op": "u",
        "ts_ms": 789,
    }
    ev = c.parse(FakeMsg({"order_id": "A"}, envelope, offset=7))
    assert (ev.table, ev.op, ev.lsn, ev.ts_ms, ev.event_ts_ms, ev.offset) == ("orders", "u", 123, 456, 789, 7)
    assert ev.after["order_status"] == "approved"


def test_convert_microsecond_timestamps():
    values = c.convert(c.TABLES["orders"], {"order_id": "A", "order_purchase_timestamp": 1_500_000_000_000_000})
    assert values[0] == "A"
    assert values[3] == datetime(2017, 7, 14, 2, 40, 0)  # 1,500,000,000 s after 1970


def test_convert_decimals_and_nulls():
    values = c.convert(c.TABLES["order_items"], {"order_id": "A", "order_item_id": 1, "price": "29.90"})
    cols = c.TABLES["order_items"]["cols"]
    assert values[cols.index("price")] == Decimal("29.90")
    assert values[cols.index("freight_value")] is None


def test_upsert_sql_has_lsn_guard():
    sql, template = c.UPSERT["orders"]
    assert "ON CONFLICT (order_id) DO UPDATE" in sql
    assert "WHERE t._source_lsn <= EXCLUDED._source_lsn" in sql
    assert template.endswith(", now())")


def test_delete_sql_uses_composite_key():
    sql = c.DELETE["order_items"]
    assert "t.order_id = d.order_id AND t.order_item_id = d.order_item_id" in sql
    assert "t._source_lsn <= d.lsn::bigint" in sql


class FakeCursor:
    rowcount = 0


def capture_execute_values(monkeypatch):
    calls = []

    def fake(cur, sql, rows, template=None, page_size=100):
        rows = list(rows)
        calls.append((sql, rows))
        cur.rowcount = len(rows)

    monkeypatch.setattr(c, "execute_values", fake)
    return calls


def test_apply_keeps_only_last_event_per_key(monkeypatch):
    calls = capture_execute_values(monkeypatch)
    events = [
        event("orders", "c", after={"order_id": "A", "order_status": "created"}, lsn=10),
        event("orders", "u", after={"order_id": "A", "order_status": "approved"}, lsn=20),
        event("orders", "c", after={"order_id": "B", "order_status": "created"}, lsn=15),
        event("orders", "d", before={"order_id": "B", "order_status": "created"}, lsn=30),
    ]
    upserted, deleted = c.apply_current_state(FakeCursor(), events)

    upsert_calls = [rows for sql, rows in calls if sql.startswith("INSERT INTO cdc.orders")]
    delete_calls = [rows for sql, rows in calls if sql.startswith("DELETE FROM cdc.orders")]
    assert len(upsert_calls) == 1 and len(upsert_calls[0]) == 1  # only order A is upserted
    row = upsert_calls[0][0]
    assert row[0] == "A" and row[2] == "approved" and row[-2] == 20  # the latest version, with its LSN
    assert delete_calls == [[("B", 30)]]  # B was created then deleted in the same batch
    assert (upserted, deleted) == (1, 1)


def test_unknown_table_is_ignored(monkeypatch):
    calls = capture_execute_values(monkeypatch)
    c.apply_current_state(FakeCursor(), [event("payments", "c", after={"payment_id": "P"})])
    assert calls == []