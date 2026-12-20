"""LAB 1 - E2: truy van tu thiet ke tren Bike Sharing (tep tu viet).

Cau hoi: Nhu cau thue trung binh theo tung gio trong ngay khac nhau the nao giua
ngay lam viec (workingday=1) va ngay nghi/le (workingday=0)? Gio cao diem la gio nao?

Truy van Spark: filter -> groupBy(hr).agg(avg, count, sum) -> orderBy.
Kiem chung doc lap: tinh lai TOAN BO bang bang thu vien csv chuan cua Python
(khong dung Spark, khong dung pandas) va so sanh tung gia tri; in them 2 vi du tinh tay.
"""
import csv
import json
from collections import defaultdict

from common import ROOT, spark_session
from pyspark.sql import functions as F

CSV = ROOT / "data/raw/hour.csv"
OUT = ROOT / "reports" / "lab1"


def spark_query(spark):
    df = spark.read.csv(str(CSV), header=True, inferSchema=True)
    by_hr = (df.filter(F.col("weathersit") <= 3)          # filter: bo thoi tiet cuc doan (muc 4) neu co
             .groupBy("workingday", "hr")
             .agg(F.round(F.avg("cnt"), 4).alias("avg_cnt"),
                  F.count("*").alias("n_hours"),
                  F.sum("cnt").alias("sum_cnt"))
             .orderBy("workingday", "hr"))
    by_hr.show(48, truncate=False)
    top = (by_hr.filter(F.col("workingday") == 1)
           .orderBy(F.col("avg_cnt").desc()).limit(3))
    print("Top 3 gio cao diem ngay lam viec:")
    top.show()
    return [r.asDict() for r in by_hr.collect()], [r.asDict() for r in top.collect()]


def python_check():
    s, n = defaultdict(int), defaultdict(int)
    with CSV.open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if int(row["weathersit"]) <= 3:
                k = (int(row["workingday"]), int(row["hr"]))
                s[k] += int(row["cnt"])
                n[k] += 1
    return s, n


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    spark = spark_session("Lab1-E2-Query")
    try:
        rows, top = spark_query(spark)
    finally:
        spark.stop()

    s, n = python_check()
    mismatches = []
    for r in rows:
        k = (r["workingday"], r["hr"])
        py_avg = round(s[k] / n[k], 4)
        if (r["sum_cnt"], r["n_hours"]) != (s[k], n[k]) or abs(r["avg_cnt"] - py_avg) > 1e-4:
            mismatches.append({"key": k, "spark": r, "python": [s[k], n[k], py_avg]})
    print(f"Kiem chung Python doc lap: {len(rows)} nhom, {len(mismatches)} sai lech")
    examples = []
    for k in [(1, 8), (0, 13)]:
        examples.append({"workingday": k[0], "hr": k[1], "sum_cnt": s[k], "n_hours": n[k],
                         "avg_by_hand": s[k] / n[k],
                         "spark_avg": next(r["avg_cnt"] for r in rows if (r["workingday"], r["hr"]) == k)})
        print(f"  Vi du workingday={k[0]}, hr={k[1]}: {s[k]} / {n[k]} = {s[k] / n[k]:.4f}")
    assert not mismatches, mismatches

    (OUT / "lab1_e2_query.json").write_text(json.dumps(
        {"question": "avg cnt theo gio, ngay lam viec vs ngay nghi",
         "query": "filter(weathersit<=3).groupBy(workingday,hr).agg(avg,count,sum).orderBy(workingday,hr)",
         "rows": rows, "top3_workingday": top,
         "verification": {"method": "csv module (no Spark/pandas)", "groups_checked": len(rows),
                          "mismatches": len(mismatches), "hand_examples": examples}},
        indent=2, ensure_ascii=False), encoding="utf-8")
    with (OUT / "lab1_e2_query.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["workingday", "hr", "avg_cnt", "n_hours", "sum_cnt"])
        w.writeheader()
        w.writerows(rows)

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(8, 4))
    for wd, label, color in [(1, "Ngay lam viec (workingday=1)", "#2b6cb0"),
                             (0, "Ngay nghi/le (workingday=0)", "#dd6b20")]:
        xs = [r["hr"] for r in rows if r["workingday"] == wd]
        ys = [r["avg_cnt"] for r in rows if r["workingday"] == wd]
        ax.plot(xs, ys, marker="o", ms=3, label=label, color=color)
    ax.set_xticks(range(0, 24, 2))
    ax.set_xlabel("Gio trong ngay (hr)")
    ax.set_ylabel("So luot thue trung binh / gio (cnt)")
    ax.set_title("E2: Nhu cau thue trung binh theo gio (du lieu synthetic)")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    (OUT / "figures").mkdir(exist_ok=True)
    fig.savefig(OUT / "figures" / "e2_avg_cnt_by_hour.png", dpi=150)
    print("Saved reports/lab1/lab1_e2_query.json, .csv, figures/e2_avg_cnt_by_hour.png")


if __name__ == "__main__":
    main()
