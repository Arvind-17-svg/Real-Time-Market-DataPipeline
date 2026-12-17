"""Consumer lag per group and partition, read without joining any group.

Committed offsets come from the admin API (`list_consumer_group_offsets`), and the log
start and end of each partition from `list_offsets`, so the monitor never triggers a
rebalance or moves a group's offsets. The arithmetic is in pure functions
(`partition_lag`, `summarize`), unit-tested without Kafka.

    lag = high - max(committed, low)

`low` matters when retention deleted records a group never read: they can no longer be
processed, so they are not counted. A group that has not committed yet has no lag value.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from confluent_kafka import OFFSET_INVALID, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from market_stream.config import Settings


@dataclass(frozen=True)
class PartitionLag:
    group: str
    topic: str
    partition: int
    committed: int | None  # None: the group has not committed this partition
    low: int  # first offset still in the log
    high: int  # next offset to be written

    @property
    def lag(self) -> int | None:
        if self.committed is None:
            return None
        return max(self.high - max(self.committed, self.low), 0)


@dataclass(frozen=True)
class GroupLag:
    group: str
    total_lag: int | None  # None if no partition has a commit yet
    partitions: int
    uncommitted_partitions: int  # partitions with records but no commit


def partition_lag(
    group: str,
    topic: str,
    committed: Mapping[int, int | None],
    low: Mapping[int, int],
    high: Mapping[int, int],
) -> list[PartitionLag]:
    return [PartitionLag(group, topic, p, committed.get(p), low[p], high[p]) for p in sorted(high)]


def summarize(rows: Iterable[PartitionLag]) -> list[GroupLag]:
    by_group: dict[str, list[PartitionLag]] = {}
    for row in rows:
        by_group.setdefault(row.group, []).append(row)
    out = []
    for group, parts in by_group.items():
        lags = [p.lag for p in parts if p.lag is not None]
        out.append(
            GroupLag(
                group=group,
                total_lag=sum(lags) if lags else None,
                partitions=len(parts),
                uncommitted_partitions=sum(
                    1 for p in parts if p.committed is None and p.high > p.low
                ),
            )
        )
    return out


def consumer_groups(settings: Settings) -> dict[str, str]:
    """The pipeline's consumer groups, by role."""
    return {
        "candles": settings.candles_group_id,
        "spikes": settings.spikes_group_id,
        "gaps": settings.gaps_group_id,
        "raw_sink": settings.raw_sink_group_id,
    }


class LagMonitor:
    def __init__(self, admin: AdminClient, *, timeout_s: float = 10.0) -> None:
        self._admin = admin
        self._timeout = timeout_s

    def partitions(self, topic: str) -> list[int]:
        metadata = self._admin.list_topics(topic, timeout=self._timeout).topics[topic]
        if metadata.error is not None:
            raise RuntimeError(f"topic {topic}: {metadata.error}")
        return sorted(metadata.partitions)

    def watermarks(self, topic: str) -> tuple[dict[int, int], dict[int, int]]:
        """(low, high) offsets per partition."""
        parts = self.partitions(topic)
        low = self._offsets(topic, parts, OffsetSpec.earliest())
        high = self._offsets(topic, parts, OffsetSpec.latest())
        return low, high

    def committed(self, group: str, topic: str, partitions: list[int]) -> dict[int, int | None]:
        request = ConsumerGroupTopicPartitions(
            group, [TopicPartition(topic, p) for p in partitions]
        )
        [future] = self._admin.list_consumer_group_offsets(
            [request], request_timeout=self._timeout
        ).values()
        result = future.result()
        return {
            tp.partition: (None if tp.offset == OFFSET_INVALID or tp.offset < 0 else tp.offset)
            for tp in result.topic_partitions
        }

    def consumer_lag(self, groups: Iterable[str], topic: str) -> list[PartitionLag]:
        low, high = self.watermarks(topic)
        rows: list[PartitionLag] = []
        for group in groups:
            rows += partition_lag(
                group, topic, self.committed(group, topic, sorted(high)), low, high
            )
        return rows

    def message_count(self, topic: str) -> int:
        """Records currently retained in the topic (e.g. the dead-letter topic)."""
        low, high = self.watermarks(topic)
        return sum(high[p] - low[p] for p in high)

    def _offsets(self, topic: str, partitions: list[int], spec: OffsetSpec) -> dict[int, int]:
        futures = self._admin.list_offsets(
            {TopicPartition(topic, p): spec for p in partitions}, request_timeout=self._timeout
        )
        return {tp.partition: future.result().offset for tp, future in futures.items()}
