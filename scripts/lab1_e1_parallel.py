"""LAB 1 - E1: so sanh local[1] va local[2] (tep tu viet).

Thiet ke thi nghiem:
- Moi cau hinh chay trong mot tien trinh Python/JVM rieng (master khong doi duoc trong cung JVM).
- Cau hinh khac giu co dinh nhu common.py: shuffle.partitions=4, default.parallelism=2,
  driver.memory=2g -> so partition dau vao bang nhau (2) o ca hai cau hinh; chi so luong
  thread executor (so task chay dong thoi) thay doi.
- 1 lan warm-up (bo qua) + RUNS lan do; bao cao median, min, max.
- CPU/RAM: lay mau psutil cua tien trinh JVM moi 0.2 s trong luc do.

Chay: .\\.venv\\Scripts\\python.exe scripts\\lab1_e1_parallel.py
"""
import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import threading
import time

import psutil

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MASTERS = ["local[1]", "local[2]"]
RUNS = 5
N_ROWS = 30_000_000


def workload(spark):
    """CPU-bound: tao cot tinh toan, groupBy/agg (co shuffle), action collect."""
    from pyspark.sql import functions as F
    df = (spark.range(0, N_ROWS)
          .withColumn("k", F.col("id") % 100)
          .withColumn("v", F.sqrt(F.col("id").cast("double")) * F.sin(F.col("id"))))
    rows = df.groupBy("k").agg(F.sum("v").alias("s"), F.count("*").alias("c")).collect()
    assert len(rows) == 100 and sum(r["c"] for r in rows) == N_ROWS
    return df.rdd.getNumPartitions()


class Sampler(threading.Thread):
    def __init__(self, pid):
        super().__init__(daemon=True)
        self.procs = [psutil.Process(pid)] + psutil.Process(pid).children(recursive=True)
        self.cpu, self.rss, self.stop_flag = [], [], False
        for p in self.procs:
            p.cpu_percent(None)

    def run(self):
        while not self.stop_flag:
            time.sleep(0.2)
            cpu = rss = 0.0
            for p in self.procs:
                try:
                    cpu += p.cpu_percent(None)
                    rss += p.memory_info().rss
                except psutil.Error:
                    pass
            self.cpu.append(cpu)
            self.rss.append(rss / 2**20)


def worker(master):
    from pyspark.sql import SparkSession
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    t0 = time.perf_counter()
    spark = (SparkSession.builder.appName(f"Lab1-E1-{master}").master(master)
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.default.parallelism", "2")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    startup = time.perf_counter() - t0
    spark.sparkContext.setLogLevel("ERROR")
    try:
        workload(spark)  # warm-up: JIT, nap class, khoi tao Python worker
        sampler = Sampler(os.getpid())
        sampler.start()
        times, parts = [], None
        for _ in range(RUNS):
            t = time.perf_counter()
            parts = workload(spark)
            times.append(time.perf_counter() - t)
        sampler.stop_flag = True
        sampler.join()
        return {"master": master, "startup_sec": startup, "runs_sec": times,
                "median_sec": statistics.median(times), "min_sec": min(times),
                "max_sec": max(times), "input_partitions": parts,
                "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
                "default_parallelism": spark.sparkContext.defaultParallelism,
                "cpu_percent_mean": statistics.mean(sampler.cpu),
                "cpu_percent_max": max(sampler.cpu),
                "rss_mb_max": max(sampler.rss)}
    finally:
        spark.stop()


def main():
    results = []
    for m in MASTERS:
        print(f"== Running {m} ({RUNS} timed runs + 1 warm-up, {N_ROWS:,} rows) ...", flush=True)
        out = subprocess.run([sys.executable, __file__, "--worker", m], capture_output=True,
                             text=True, cwd=ROOT_DIR, check=True)
        # Tren Windows, spark.stop() in them dong "SUCCESS: ... terminated" -> lay dong JSON
        res = json.loads(next(l for l in out.stdout.splitlines() if l.startswith('{"master"')))
        results.append(res)
        print(json.dumps(res, indent=2), flush=True)
    speedup = results[0]["median_sec"] / results[1]["median_sec"]
    report = {"workload": f"range({N_ROWS:,}) -> withColumn x2 -> groupBy(100 keys).agg -> collect",
              "runs_per_config": RUNS, "machine": {
                  "os": platform.platform(), "logical_cpus": psutil.cpu_count(),
                  "physical_cores": psutil.cpu_count(logical=False),
                  "ram_gb": round(psutil.virtual_memory().total / 2**30, 1)},
              "results": results, "speedup_local2_vs_local1": speedup}
    out_dir = os.path.join(ROOT_DIR, "reports", "lab1")
    os.makedirs(os.path.join(out_dir, "figures"), exist_ok=True)
    with open(os.path.join(out_dir, "lab1_e1_parallel.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(f"Speedup local[2] vs local[1] (median): {speedup:.2f}x")

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(6, 4))
    med = [r["median_sec"] for r in results]
    err = [[r["median_sec"] - r["min_sec"] for r in results],
           [r["max_sec"] - r["median_sec"] for r in results]]
    bars = ax.bar(MASTERS, med, yerr=err, capsize=6, color=["#8c8c8c", "#2b6cb0"])
    for b, v, r in zip(bars, med, results):
        ax.text(b.get_x() + b.get_width() / 2, r["max_sec"] + 0.05, f"{v:.2f}s",
                ha="center", va="bottom")
    ax.set_ylim(0, max(r["max_sec"] for r in results) * 1.15)
    ax.set_ylabel("Thoi gian (giay) - median, thanh loi = min/max")
    ax.set_title(f"E1: local[1] vs local[2] ({RUNS} lan/cau hinh, speedup {speedup:.2f}x)")
    fig.tight_layout()
    fig.savefig(os.path.join(out_dir, "figures", "e1_local1_vs_local2.png"), dpi=150)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--worker")
    a = ap.parse_args()
    if a.worker:
        print(json.dumps(worker(a.worker)))
    else:
        main()
