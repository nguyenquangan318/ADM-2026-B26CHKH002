"""LAB 1 - Buoc 6.3: khao sat so bo Bike Sharing bang Spark (tep tu viet).

Phan loi theo dung mau trong Lab Guide; phan mo rong (tu viet) luu ket qua
ra reports/lab1/lab1_explore.json de lam minh chung, khong chi chup man hinh.
"""
import json

from common import ROOT, spark_session

spark = spark_session("Lab1-BikeSharing-Exploration")
try:
    df = spark.read.csv(str(ROOT / "data/raw/hour.csv"),
                        header=True, inferSchema=True)
    df.printSchema()
    df.show(10, truncate=False)
    n_rows = df.count()
    print("Number of rows:", n_rows)
    print("Number of columns:", len(df.columns))
    desc = df.select("temp", "hum", "windspeed", "cnt").describe()
    desc.show()

    # --- Mo rong tu viet: luu minh chung dang JSON ---
    # Kiem tra rang buoc cnt = casual + registered (co so cho phan tich leakage)
    mismatch = df.filter(df.cnt != df.casual + df.registered).count()
    result = {
        "source": "data/raw/hour.csv (synthetic, generate_data.py seed=2026)",
        "rows": n_rows,
        "columns": len(df.columns),
        "schema": [(f.name, f.dataType.simpleString()) for f in df.schema.fields],
        "describe": {r["summary"]: {c: float(r[c]) for c in ("temp", "hum", "windspeed", "cnt")}
                     for r in desc.collect()},
        "cnt_neq_casual_plus_registered": mismatch,
        "date_range": [str(v) for v in df.selectExpr("min(dteday)", "max(dteday)").first()],
    }
    out = ROOT / "reports" / "lab1" / "lab1_explore.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
    print("Rows with cnt != casual + registered:", mismatch)
    print("Saved:", out.relative_to(ROOT))
finally:
    spark.stop()
