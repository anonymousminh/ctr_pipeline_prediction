from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Literal

from ctr_pipeline.config import FeatureConfig, smoothed_ctr

MessageKind = Literal["IMPRESSION", "OUTCOME"]


@dataclass(frozen=True, slots=True)
class ImpressionEvent:
    id: str
    hour_idx: int
    publisher_key: str


@dataclass(frozen=True, slots=True)
class OutcomeEvent:
    id: str
    hour_idx: int
    publisher_key: str
    click: int


@dataclass(frozen=True, slots=True)
class FeatureOutput:
    id: str
    hour_idx: int
    pub_imps_24h_v1: int
    pub_ctr_24h_v1: float
    feature_version: str


@dataclass(slots=True)
class EngineMetrics:
    impressions_read: int = 0
    outcomes_read: int = 0
    features_emitted: int = 0
    rejected: int = 0
    duplicate: int = 0
    late_outcome: int = 0


@dataclass(slots=True)
class _KeyState:
    buckets: dict[int, tuple[int, int]] = field(default_factory=dict)
    max_impression_hour: int = -(10**9)


class PublisherFeatureEngine:
    """Streaming reference for completed-hour publisher features."""

    def __init__(self, config: FeatureConfig | None = None) -> None:
        self.config = config or FeatureConfig()
        self.metrics = EngineMetrics()
        self._keys: dict[str, _KeyState] = {}
        # IDs are deduplicated across all publishers, per message type, and only
        # remembered for the latest hour seen and the one before it.
        self._seen: dict[int, set[tuple[MessageKind, str]]] = {}
        self._max_hour = -(10**9)

    def _is_duplicate(self, kind: MessageKind, event_id: str, hour: int) -> bool:
        if hour > self._max_hour:
            self._max_hour = hour
            for old in [h for h in self._seen if h < hour - 1]:
                del self._seen[old]
        item = (kind, event_id)
        if any(item in ids for ids in self._seen.values()):
            return True
        self._seen.setdefault(hour, set()).add(item)
        return False

    def _state(self, publisher_key: str) -> _KeyState:
        return self._keys.setdefault(publisher_key, _KeyState())

    def window_totals(
        self, publisher_key: str, impression_hour: int
    ) -> tuple[int, int]:
        st = self._state(publisher_key)
        w = self.config.window_hours
        lo = impression_hour - w
        n = c = 0
        for h in range(lo, impression_hour):
            b_imps, b_clicks = st.buckets.get(h, (0, 0))
            n += b_imps
            c += b_clicks
        return n, c

    def _cleanup(self, st: _KeyState, hour: int) -> None:
        cutoff = hour - self.config.window_hours
        drop = [h for h in st.buckets if h < cutoff]
        for h in drop:
            del st.buckets[h]

    def on_impression(self, event: ImpressionEvent) -> FeatureOutput | None:
        if not event.id:
            self.metrics.rejected += 1
            return None
        if not event.publisher_key:
            self.metrics.rejected += 1
            return None

        if self._is_duplicate("IMPRESSION", event.id, event.hour_idx):
            self.metrics.duplicate += 1
            return None
        st = self._state(event.publisher_key)

        self.metrics.impressions_read += 1
        st.max_impression_hour = max(st.max_impression_hour, event.hour_idx)

        n, c = self.window_totals(event.publisher_key, event.hour_idx)
        ctr = smoothed_ctr(n, c, alpha=self.config.alpha, p0=self.config.p0)
        self._cleanup(st, event.hour_idx)

        self.metrics.features_emitted += 1
        return FeatureOutput(
            id=event.id,
            hour_idx=event.hour_idx,
            pub_imps_24h_v1=n,
            pub_ctr_24h_v1=ctr,
            feature_version=self.config.feature_version,
        )

    def on_outcome(self, event: OutcomeEvent) -> None:
        if not event.id or event.click not in (0, 1):
            self.metrics.rejected += 1
            return
        if not event.publisher_key:
            self.metrics.rejected += 1
            return

        if self._is_duplicate("OUTCOME", event.id, event.hour_idx):
            self.metrics.duplicate += 1
            return
        st = self._state(event.publisher_key)

        if st.max_impression_hour > event.hour_idx:
            self.metrics.late_outcome += 1
            self.metrics.rejected += 1
            return

        self.metrics.outcomes_read += 1
        imps, clicks = st.buckets.get(event.hour_idx, (0, 0))
        st.buckets[event.hour_idx] = (imps + 1, clicks + event.click)
        self._cleanup(st, event.hour_idx)

    def process(
        self,
        messages: Iterator[tuple[MessageKind, ImpressionEvent | OutcomeEvent]],
    ) -> list[FeatureOutput]:
        outputs: list[FeatureOutput] = []
        for kind, msg in messages:
            if kind == "IMPRESSION":
                assert isinstance(msg, ImpressionEvent)
                out = self.on_impression(msg)
                if out is not None:
                    outputs.append(out)
            else:
                assert isinstance(msg, OutcomeEvent)
                self.on_outcome(msg)
        return outputs
