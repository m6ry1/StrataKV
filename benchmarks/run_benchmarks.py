"""Reproducible benchmark harness for StrataKV + dark-mode chart generator."""

from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from stratakv import BloomFilter, StrataKV  # noqa: E402


def run_all() -> dict[str, object]:
    results: dict[str, object] = {}
    counts = [1000, 2500, 5000]
    write_ops: list[float] = []
    hit_ops: list[float] = []
    miss_ops: list[float] = []
    bloom_skip_rates: list[float] = []
    write_amps: list[float] = []

    for n in counts:
        with tempfile.TemporaryDirectory() as tmp:
            with StrataKV(
                tmp,
                sync_on_write=False,
                memtable_max_bytes=24 * 1024,
                l0_compaction_trigger=4,
                base_level_bytes=48 * 1024,
                target_sstable_bytes=24 * 1024,
            ) as db:
                t0 = time.perf_counter()
                for i in range(n):
                    db.put(f"key:{i:06d}".encode(), f"val-{i:06d}-stratakv-payload".encode())
                t_w = time.perf_counter() - t0
                db.flush()
                db.compact()

                t1 = time.perf_counter()
                for i in range(n):
                    _ = db.get(f"key:{i:06d}".encode())
                t_h = time.perf_counter() - t1

                skips_before = db.bloom_skips
                t2 = time.perf_counter()
                for i in range(n):
                    _ = db.get(f"missing:{i:06d}".encode())
                t_m = time.perf_counter() - t2
                skips_miss = db.bloom_skips - skips_before

                st = db.stats()
                write_ops.append(n / t_w)
                hit_ops.append(n / t_h)
                miss_ops.append(n / t_m)
                bloom_skip_rates.append(min(100.0, (skips_miss / max(1, n)) * 100.0))
                write_amps.append(float(st["compaction"]["write_amplification"]))  # type: ignore[index]

    # Bloom filter false positive curve
    fp_targets = [0.10, 0.05, 0.02, 0.01, 0.005, 0.001]
    fp_measured: list[float] = []
    bits_per_key: list[float] = []
    for target in fp_targets:
        bf = BloomFilter(expected_items=2000, false_positive_rate=target)
        for i in range(2000):
            bf.add(f"in:{i}".encode())
        fps = sum(1 for i in range(10000) if f"out:{i}".encode() in bf)
        fp_measured.append((fps / 10000) * 100.0)
        bits_per_key.append(bf.num_bits / 2000.0)

    results = {
        "counts": counts,
        "write_ops": [round(x, 1) for x in write_ops],
        "hit_ops": [round(x, 1) for x in hit_ops],
        "miss_ops": [round(x, 1) for x in miss_ops],
        "bloom_skip_rates": [round(x, 2) for x in bloom_skip_rates],
        "write_amps": [round(x, 3) for x in write_amps],
        "fp_targets_pct": [round(x * 100.0, 2) for x in fp_targets],
        "fp_measured_pct": [round(x, 3) for x in fp_measured],
        "bits_per_key": [round(x, 2) for x in bits_per_key],
    }
    return results


def render_chart(data: dict[str, object], out_path: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    plt.rcParams.update({
        "figure.facecolor": "#0D1117",
        "axes.facecolor": "#161B22",
        "axes.edgecolor": "#30363D",
        "axes.labelcolor": "#C9D1D9",
        "text.color": "#F0F6FC",
        "xtick.color": "#8B949E",
        "ytick.color": "#8B949E",
        "grid.color": "#21262D",
        "font.family": "DejaVu Sans",
    })

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.2), dpi=180)
    fig.patch.set_facecolor("#0D1117")

    counts = data["counts"]
    x = np.arange(len(counts))
    w = 0.26

    ax1.bar(x - w, data["write_ops"], width=w, color="#22D3EE", label="Sequential Writes")
    ax1.bar(x, data["hit_ops"], width=w, color="#10B981", label="Point Reads (Hit)")
    ax1.bar(x + w, data["miss_ops"], width=w, color="#A78BFA", label="Point Reads (Miss + Bloom)")
    ax1.set_xticks(x)
    ax1.set_xticklabels([f"{c:,} keys" for c in counts])
    ax1.set_ylabel("Throughput (ops/sec)")
    ax1.set_title("StrataKV Throughput Across Dataset Sizes", fontsize=12, fontweight="bold", pad=12)
    ax1.grid(axis="y", linestyle="--", alpha=0.6)
    ax1.legend(facecolor="#0D1117", edgecolor="#30363D", fontsize=8.5)
    for bar_group in ax1.containers:
        ax1.bar_label(bar_group, fmt="%.0f", fontsize=7.2, color="#E6EDF3", padding=2)

    fp_targets = data["fp_targets_pct"]
    fp_measured = data["fp_measured_pct"]
    bpk = data["bits_per_key"]
    ax2.plot(bpk, fp_measured, marker="o", linewidth=2.4, color="#22D3EE", label="Empirical FP Rate (%)")
    ax2.plot(bpk, fp_targets, marker="s", linestyle="--", linewidth=1.8, color="#F59E0B", label="Target FP Rate (%)")
    ax2.set_xlabel("Filter Memory Budget (bits / key)")
    ax2.set_ylabel("False Positive Rate (%)")
    ax2.set_title("Double-Hashed Bloom Filter Accuracy vs. Memory", fontsize=12, fontweight="bold", pad=12)
    ax2.grid(True, linestyle="--", alpha=0.6)
    ax2.legend(facecolor="#0D1117", edgecolor="#30363D", fontsize=8.5)

    fig.suptitle("StrataKV Live Benchmark Suite  •  Zero-Dependency Pure Python 3.11", fontsize=13.5, fontweight="bold", y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.93])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, facecolor="#0D1117", bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    metrics = run_all()
    out_img = ROOT / "assets" / "benchmarks.png"
    render_chart(metrics, out_img)
    (ROOT / "benchmarks" / "latest_results.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))
