"""Redis ACK regressions using a private broker, without a FireX run or mocks."""

from contextlib import closing

import pytest
from kombu import Connection, Producer, Queue
from kombu.asynchronous import Hub
from redis import Redis

from firexapp.engine.default_celery_config import Channel, QoS
from firexapp.testing.redis_broker import private_redis_broker


@pytest.mark.parametrize("ack_already_queued", [True, False], ids=["queued", "late"])
def test_late_ack_survives_reconnect(tmp_path, caplog, ack_already_queued):
    options = {"unacked_restore_limit": 0}
    with (
        private_redis_broker(tmp_path) as url,
        Redis.from_url(url, socket_timeout=2) as broker,
        Connection(url, transport_options=options) as original,
        Connection(url, transport_options=options) as replacement,
        closing(Hub()) as hub,
        closing(hub.create_loop(sleep=lambda _delay: None)) as tick,
    ):
        queue = Queue("late-ack", channel=original)
        queue.declare()
        Producer(original).publish("old", routing_key=queue.name, serializer="json")
        old = queue.get(no_ack=False)
        channel = old.channel
        if ack_already_queued:
            hub.call_soon(old.ack)

        # Disconnect only our private broker's socket, then perform Celery's
        # reconnect cleanup before executing the old-channel ACK callback.
        assert broker.client_kill_filter(_id=channel.client.client_id()) == 1
        original.collect()
        assert channel.closed and channel.connection is None
        queue = queue.bind(replacement)
        assert queue.get(no_ack=False) is None, "Reconnect restored the old delivery"
        if not ack_already_queued:
            hub.call_soon(old.ack)
        next(tick)
        assert old.acknowledged

        # Recovery must permit subsequent deliveries and real ACKs, not just
        # suppress the exception. Only the skipped old delivery stays in Redis.
        Producer(replacement).publish(
            "fresh", routing_key=queue.name, serializer="json"
        )
        fresh = queue.get(no_ack=False)
        assert fresh.payload == "fresh"
        hub.call_soon(fresh.ack)
        next(tick)
        assert fresh.acknowledged
        assert broker.hkeys(channel.qos.unacked_key) == [old.delivery_tag.encode()]
        assert broker.zrange(channel.qos.unacked_index_key, 0, -1) == [
            old.delivery_tag.encode()
        ]
        assert queue.get(no_ack=False) is None, "ACK processing reran a delivery"
        warnings = [r for r in caplog.records if "redis_ack_skipped" in r.getMessage()]
        assert [r.delivery_tag for r in warnings] == [old.delivery_tag]


@pytest.mark.parametrize(
    "restore_at_shutdown,restore_limit", [(True, 0), (False, None)]
)
def test_ack_is_not_suppressed_when_restoration_is_enabled(
    restore_at_shutdown, restore_limit
):
    channel = object.__new__(Channel)
    channel.closed = True
    channel.connection = None
    channel.unacked_restore_limit = restore_limit
    channel._qos = QoS(channel)
    channel.qos.restore_at_shutdown = restore_at_shutdown
    try:
        with pytest.raises(AttributeError, match="has no attribute 'client'"):
            channel.basic_ack("old-delivery")
    finally:
        channel.qos.restore_at_shutdown = False
