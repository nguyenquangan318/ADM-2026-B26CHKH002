"""LAB 1: ve so do pipeline KDD 4 Lab (tep tu viet) -> reports/lab1/figures/pipeline_kdd_4labs.png"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

from common import ROOT

STEPS = [
    ("Input\nhour.csv", "data/raw (CSV)\n17 cot, synthetic", "Lab 1", "#e2e8f0"),
    ("Spark\nlocal[2]", "Ingestion\nschema tuong minh", "Lab 2", "#bee3f8"),
    ("Parquet\nBronze", "lake/bronze\n(+ streaming file)", "Lab 2", "#bee3f8"),
    ("Silver", "Lam sach, kiem tra\nchat luong du lieu", "Lab 3", "#c6f6d5"),
    ("Machine\nLearning", "LR / RF / MLP\nchia train/test theo thoi gian", "Lab 4", "#fefcbf"),
    ("Metrics", "RMSE / MAE / R2\nso voi baseline", "Lab 4", "#fed7d7"),
]
KDD = [("Selection", 0, 0), ("Ingestion / Preprocessing", 1, 2), ("Cleaning / Transformation", 3, 3),
       ("Data Mining", 4, 4), ("Interpretation / Evaluation", 5, 5)]

fig, ax = plt.subplots(figsize=(13, 4.2))
ax.set_xlim(0, 13)
ax.set_ylim(0, 4.2)
ax.axis("off")
w, h, gap, y = 1.75, 1.2, 0.35, 1.9
xs = [0.3 + i * (w + gap) for i in range(len(STEPS))]
for x, (title, sub, lab, col) in zip(xs, STEPS):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.03", fc=col, ec="#2d3748"))
    ax.text(x + w / 2, y + h * 0.62, title, ha="center", va="center", fontsize=11, weight="bold")
    ax.text(x + w / 2, y - 0.35, sub, ha="center", va="top", fontsize=8.5, color="#2d3748")
    ax.text(x + w / 2, y + h + 0.12, lab, ha="center", va="bottom", fontsize=9, color="#4a5568")
for x in xs[:-1]:
    ax.annotate("", xy=(x + w + gap - 0.02, y + h / 2), xytext=(x + w + 0.02, y + h / 2),
                arrowprops=dict(arrowstyle="-|>", lw=1.6, color="#2d3748"))
for name, a, b in KDD:
    x0, x1 = xs[a] + 0.05, xs[b] + w - 0.05
    ax.plot([x0, x1], [3.75, 3.75], color="#805ad5", lw=3, solid_capstyle="butt")
    ax.text((x0 + x1) / 2, 3.85, name, ha="center", va="bottom", fontsize=8.5, color="#553c9a")
ax.text(0.3, 0.15, "Quy trinh KDD (Fayyad et al., 1996) anh xa vao 4 Lab; toan bo chay local, khong cloud.",
        fontsize=8.5, style="italic", color="#4a5568")
out = ROOT / "reports" / "lab1" / "figures" / "pipeline_kdd_4labs.png"
out.parent.mkdir(parents=True, exist_ok=True)
fig.savefig(out, dpi=160, bbox_inches="tight")
print("Saved", out.relative_to(ROOT))
