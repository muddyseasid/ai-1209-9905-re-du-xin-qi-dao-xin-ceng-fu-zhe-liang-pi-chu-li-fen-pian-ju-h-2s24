"""Data transfer objects for multi-regime parity checks, fault replay, and benchmarks."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ParityRegimeDelta:
    """Maximum absolute numerical drift of one execution regime against full-batch baseline."""

    regime_name: str
    active_count: int
    max_mean_delta: float
    max_variance_delta: float
    max_param_delta: float
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "regime_name": self.regime_name,
            "active_count": self.active_count,
            "max_mean_delta": self.max_mean_delta,
            "max_variance_delta": self.max_variance_delta,
            "max_param_delta": self.max_param_delta,
            "passed": self.passed,
        }


@dataclass(frozen=True)
class ParityReport:
    """Aggregated equivalence report across single, micro, full, shuffled, shard, and padded modes."""

    tolerance: float
    baseline_digest: str
    baseline_active_count: int
    regimes: tuple[ParityRegimeDelta, ...]
    overall_max_delta: float
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "tolerance": self.tolerance,
            "baseline_digest": self.baseline_digest,
            "baseline_active_count": self.baseline_active_count,
            "overall_max_delta": self.overall_max_delta,
            "passed": self.passed,
            "regimes": [r.to_dict() for r in self.regimes],
        }


@dataclass(frozen=True)
class FaultReplayReport:
    """End-to-end fault replay verification covering concurrency, idempotency, retraction, rollback."""

    idempotent_replay_verified: bool
    optimistic_lock_conflict_caught: bool
    stale_accumulator_blocked: bool
    retraction_max_delta: float
    rollback_version: int
    isolation_resets: int
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotent_replay_verified": self.idempotent_replay_verified,
            "optimistic_lock_conflict_caught": self.optimistic_lock_conflict_caught,
            "stale_accumulator_blocked": self.stale_accumulator_blocked,
            "retraction_max_delta": self.retraction_max_delta,
            "rollback_version": self.rollback_version,
            "isolation_resets": self.isolation_resets,
            "passed": self.passed,
        }


@dataclass(frozen=True)
class BenchmarkReport:
    """Throughput, P95 latency, and tracemalloc O(N) memory scaling summary."""

    items_processed: int
    batches_executed: int
    elapsed_ms: float
    throughput_items_per_sec: float
    p95_batch_latency_ms: float
    peak_mem_n_kib: float
    peak_mem_2n_kib: float
    memory_growth_ratio: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "items_processed": self.items_processed,
            "batches_executed": self.batches_executed,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_items_per_sec": round(self.throughput_items_per_sec, 2),
            "p95_batch_latency_ms": round(self.p95_batch_latency_ms, 4),
            "peak_mem_n_kib": round(self.peak_mem_n_kib, 2),
            "peak_mem_2n_kib": round(self.peak_mem_2n_kib, 2),
            "memory_growth_ratio": round(self.memory_growth_ratio, 3),
        }
