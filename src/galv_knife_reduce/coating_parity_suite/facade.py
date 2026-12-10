"""Five-regime numerical parity verifier, fault replay harness, and O(N) memory benchmark."""

from __future__ import annotations

import json
import random
import time
import tracemalloc
from typing import Sequence

from ..airknife_shard_agg.dto import ShardAggregateBatch
from ..airknife_shard_agg.facade import AirKnifeShardAggregator
from ..coating_param_step.dto import ParamStepResult, StalePolicyVersionError
from ..coating_param_step.facade import CoatingParamStepper
from ..dross_anomaly_gate.facade import DrossAnomalyGate
from ..galv_policy_store.dto import (
    CoilShardCommit,
    GalvPolicyVersion,
    OptimisticVersionConflictError,
)
from ..galv_policy_store.facade import GalvPolicyStore
from ..strip_coil_intake.dto import CoilGaugeFrame, IntakeConfig
from ..strip_coil_intake.facade import StripCoilIntakeService
from .dto import BenchmarkReport, FaultReplayReport, ParityRegimeDelta, ParityReport


class CoatingParitySuite:
    """Verifies split/shuffle/shard/mask numerical equivalence and O(N) runtime bounds."""

    def __init__(self) -> None:
        self._intake = StripCoilIntakeService()
        self._aggregator = AirKnifeShardAggregator()
        self._dross_gate = DrossAnomalyGate()

    @staticmethod
    def _compare_batches(baseline: ShardAggregateBatch, candidate: ShardAggregateBatch) -> tuple[float, float]:
        if set(baseline.zone_states.keys()) != set(candidate.zone_states.keys()):
            return (float("inf"), float("inf"))
        max_mean_d, max_var_d = 0.0, 0.0
        for z_idx, base_acc in baseline.zone_states.items():
            cand_acc = candidate.zone_states[z_idx]
            if base_acc.count != cand_acc.count:
                return (float("inf"), float("inf"))
            max_mean_d = max(max_mean_d, abs(base_acc.mean_gsm - cand_acc.mean_gsm))
            max_var_d = max(max_var_d, abs(base_acc.variance_gsm - cand_acc.variance_gsm))
        return (max_mean_d, max_var_d)

    @staticmethod
    def _compare_param_steps(baseline: ParamStepResult, candidate: ParamStepResult) -> float:
        if set(baseline.zone_offsets.keys()) != set(candidate.zone_offsets.keys()):
            return float("inf")
        max_d = 0.0
        for z_idx, b_off in baseline.zone_offsets.items():
            c_off = candidate.zone_offsets[z_idx]
            max_d = max(
                max_d,
                abs(b_off.pressure_offset_kpa - c_off.pressure_offset_kpa),
                abs(b_off.gap_offset_mm - c_off.gap_offset_mm),
            )
        return max_d

    def _run_param_step(self, batches: Sequence[ShardAggregateBatch], policy: GalvPolicyVersion) -> ParamStepResult:
        stepper = CoatingParamStepper(policy_version=policy.version)
        for batch in batches:
            stepper.accumulate_shard(batch, policy)
        return stepper.commit_step(policy)

    def verify_five_regime_parity(
        self,
        frames: Sequence[CoilGaugeFrame],
        policy: GalvPolicyVersion,
        watermark_ms: int,
        micro_batch_size: int = 7,
        num_shards: int = 4,
        pad_count: int = 12,
        seed: int = 202611,
        tolerance: float = 1e-12,
    ) -> ParityReport:
        """Compare single, micro-batch, shuffled, sharded, and padded modes vs full-batch."""
        cfg = IntakeConfig(watermark_ms=watermark_ms)
        full_in = self._intake.ingest_frames(frames, cfg)
        base = self._aggregator.reduce_frames(full_in.canonical_frames, "full", policy.version, policy.gap_nominal_mm)
        base_step = self._run_param_step([base], policy)

        singles = [
            self._aggregator.reduce_frames([f], f"single-{i}", policy.version, policy.gap_nominal_mm)
            for i, f in enumerate(full_in.canonical_frames)
        ]
        single_m = self._aggregator.merge_batches(singles, "single-merged", policy.version)

        step_sz = max(1, micro_batch_size)
        micros = [
            self._aggregator.reduce_frames(full_in.canonical_frames[i : i + step_sz], f"micro-{i}", policy.version, policy.gap_nominal_mm)
            for i in range(0, len(full_in.canonical_frames), step_sz)
        ]
        micro_m = self._aggregator.merge_batches(micros, "micro-merged", policy.version)

        shuf_frames = list(frames)
        random.Random(seed).shuffle(shuf_frames)
        shuf_b = self._aggregator.reduce_frames(
            self._intake.ingest_frames(shuf_frames, cfg).canonical_frames, "shuffled", policy.version, policy.gap_nominal_mm
        )

        shard_res = [
            self._aggregator.reduce_frames(
                self._intake.ingest_frames(b, cfg).canonical_frames, f"shard-{i}", policy.version, policy.gap_nominal_mm
            )
            for i, b in enumerate(self._intake.partition_by_shard(frames, max(2, num_shards)))
        ]
        shard_m = self._aggregator.merge_batches(shard_res, "multi-shard", policy.version)

        padded = self._intake.inject_padding_slots(frames, pad_count, watermark_ms)
        pad_b = self._aggregator.reduce_frames(
            self._intake.ingest_frames(padded, cfg).canonical_frames, "padded", policy.version, policy.gap_nominal_mm
        )

        regimes = (
            self._make_delta("single_record", base, single_m, base_step, self._run_param_step(singles, policy), tolerance),
            self._make_delta("micro_batch", base, micro_m, base_step, self._run_param_step(micros, policy), tolerance),
            self._make_delta("shuffled_order", base, shuf_b, base_step, self._run_param_step([shuf_b], policy), tolerance),
            self._make_delta("multi_shard", base, shard_m, base_step, self._run_param_step(shard_res, policy), tolerance),
            self._make_delta("padded_masked", base, pad_b, base_step, self._run_param_step([pad_b], policy), tolerance),
        )
        overall = max(max(r.max_mean_delta, r.max_variance_delta, r.max_param_delta) for r in regimes)
        return ParityReport(tolerance, base.digest, base.total_active_count, regimes, overall, all(r.passed for r in regimes))

    def _make_delta(
        self,
        name: str,
        baseline: ShardAggregateBatch,
        candidate: ShardAggregateBatch,
        base_step: ParamStepResult,
        cand_step: ParamStepResult,
        tolerance: float,
    ) -> ParityRegimeDelta:
        mean_d, var_d = self._compare_batches(baseline, candidate)
        param_d = self._compare_param_steps(base_step, cand_step)
        return ParityRegimeDelta(name, candidate.total_active_count, mean_d, var_d, param_d, max(mean_d, var_d, param_d) <= tolerance)

    def run_fault_replay(self, frames: Sequence[CoilGaugeFrame], watermark_ms: int) -> FaultReplayReport:
        """Exercise optimistic locking, idempotency, retraction parity, and version rollback."""
        store = GalvPolicyStore(":memory:")
        try:
            pol_v1 = store.get_active_policy()
            cfg = IntakeConfig(watermark_ms=watermark_ms)
            agg_shards: list[ShardAggregateBatch] = []
            for idx, bucket in enumerate(self._intake.partition_by_shard(frames, num_shards=3)):
                in_res = self._intake.ingest_frames(bucket, cfg)
                agg = self._aggregator.reduce_frames(in_res.canonical_frames, f"shard-{idx}", pol_v1.version, pol_v1.gap_nominal_mm)
                agg_shards.append(agg)
                dross = self._dross_gate.evaluate_coils(in_res.canonical_frames, agg, pol_v1)
                store.commit_batch_shard(
                    CoilShardCommit(
                        f"replay-shard-{idx}", agg.shard_id, pol_v1.version, watermark_ms,
                        agg.total_active_count, len(dross.quarantined_coils), agg.digest, json.dumps(agg.to_dict()),
                    ),
                    expected_version=pol_v1.version,
                )

            dup = CoilShardCommit(
                "replay-shard-0", agg_shards[0].shard_id, pol_v1.version, watermark_ms,
                agg_shards[0].total_active_count, 0, agg_shards[0].digest, json.dumps(agg_shards[0].to_dict()),
            )
            dup_out = store.commit_batch_shard(dup, expected_version=pol_v1.version)
            idempotent_ok = dup_out.idempotent_replay and not dup_out.applied

            merged_all = self._aggregator.merge_batches(agg_shards, "all-shards", pol_v1.version)
            after_ret = self._aggregator.retract_batch(merged_all, agg_shards[2], "post-retract")
            direct_rem = self._aggregator.merge_batches(agg_shards[:2], "direct-01", pol_v1.version)
            store.retract_shard("replay-shard-2", reason="late-coil-edge-defect")
            retraction_delta = max(self._compare_batches(direct_rem, after_ret))

            stepper = CoatingParamStepper(policy_version=pol_v1.version)
            stepper.accumulate_shard(agg_shards[0], pol_v1)
            pol_v2 = store.publish_policy(
                GalvPolicyVersion(2, "gi-z120-tight-edge", 122.0, 122.0, 35.5, 1.10, 2.25, 0.06, 0.35, 0.90, watermark_ms + 100),
                expected_version=1,
            )

            conflict_caught = False
            try:
                store.commit_batch_shard(
                    CoilShardCommit("stale-v1-batch", "shard-stale", 1, watermark_ms, 1, 0, "stale-digest", "{}"),
                    expected_version=1,
                )
            except OptimisticVersionConflictError:
                conflict_caught = True

            stale_acc_blocked = False
            try:
                stepper.commit_step(pol_v2)
            except StalePolicyVersionError:
                stale_acc_blocked = True

            stepper.reset_for_policy(pol_v2)
            rolled = store.rollback_policy(target_version=1, expected_version=2, reason="canary-revert")
            final_state = stepper.reset_for_policy(rolled)
            passed = (
                idempotent_ok and conflict_caught and stale_acc_blocked
                and retraction_delta <= 1e-12 and rolled.version == 1 and final_state.isolation_resets == 2
            )
            return FaultReplayReport(
                idempotent_ok, conflict_caught, stale_acc_blocked,
                retraction_delta, rolled.version, final_state.isolation_resets, passed,
            )
        finally:
            store.close()

    def _measure_streaming_peak_kib(self, total_items: int, batch_size: int) -> tuple[float, float, list[float]]:
        zones = 6
        coils = max(1, total_items // (zones * 4))
        frames = self._intake.generate_synthetic_coil_frames(coils, zones, 4, include_anomalies=False)[:total_items]
        cfg = IntakeConfig(watermark_ms=max((f.ts_ms for f in frames), default=1_700_000_000_000) + 1000)

        tracemalloc.start()
        t0 = time.perf_counter()
        latencies_ms: list[float] = []
        running = self._aggregator.reduce_frames([], "init", 1)
        step = max(1, batch_size)
        for idx in range(0, len(frames), step):
            b0 = time.perf_counter()
            in_res = self._intake.ingest_frames(frames[idx : idx + step], cfg)
            shard = self._aggregator.reduce_frames(in_res.canonical_frames, f"bench-{idx}", 1)
            running = self._aggregator.merge_batches([running, shard], "stream", 1)
            latencies_ms.append((time.perf_counter() - b0) * 1000.0)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        return (peak_bytes / 1024.0, elapsed_ms, latencies_ms)

    def run_linear_memory_benchmark(self, num_items: int = 480, batch_size: int = 48) -> BenchmarkReport:
        """Benchmark throughput, P95 latency, and bounded O(N) peak memory growth."""
        n = max(48, num_items)
        peak_n, elapsed_ms, latencies = self._measure_streaming_peak_kib(n, batch_size)
        peak_2n, _, _ = self._measure_streaming_peak_kib(n * 2, batch_size)
        latencies.sort()
        p95_idx = min(len(latencies) - 1, max(0, int(len(latencies) * 0.95))) if latencies else 0
        p95_ms = latencies[p95_idx] if latencies else 0.0
        throughput = (n / (elapsed_ms / 1000.0)) if elapsed_ms > 0.0 else 0.0
        return BenchmarkReport(n, len(latencies), elapsed_ms, throughput, p95_ms, peak_n, peak_2n, peak_2n / max(1.0, peak_n))
