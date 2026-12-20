# ADM-2026-B26CHKH002 — Khai phá dữ liệu nâng cao (4 Lab Spark local)

Repository xuyên suốt 4 Lab của học phần Khai phá dữ liệu nâng cao 2026: dự báo nhu cầu thuê xe đạp theo giờ (Bike Sharing) bằng Apache Spark chạy **local**, không cloud.

| Lab | Nội dung | Tag | Báo cáo |
|---|---|---|---|
| Lab 01 | Thiết lập Spark local, smoke test, khảo sát dữ liệu | `lab01` | `reports/lab1/ADM_B26CHKH002_Lab01.pdf` |
| Lab 02–04 | Bronze/streaming → Silver → ML/ANN | `lab02`… | (sẽ cập nhật) |

## Môi trường đã kiểm chứng

| Thành phần | Phiên bản |
|---|---|
| OS | Windows 11 Home 10.0.26300 x64 — i7-13650HX (14C/20T), RAM 15,7 GB |
| Python | 3.11.9 (venv `.venv`) |
| Java | OpenJDK Temurin 17.0.21.1 |
| PySpark | 3.5.10, master `local[2]` |
| Thư viện | `requirements.txt` (+ `matplotlib`, `psutil` cho E1/E2 và hình) |

## Cài đặt và chạy Lab 1 (PowerShell, tại thư mục gốc repo)

```powershell
. .\set_env.ps1                     # đặt JAVA_HOME = JDK 17 cho phiên hiện tại (không sửa biến hệ thống)
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip install matplotlib psutil
.\.venv\Scripts\python.exe scripts\lab1_smoke.py          # -> reports/lab1_environment.json
.\.venv\Scripts\python.exe scripts\lab1_explore.py        # -> reports/lab1/lab1_explore.json
.\.venv\Scripts\python.exe scripts\lab1_e1_parallel.py    # E1 -> reports/lab1/lab1_e1_parallel.json + figures/
.\.venv\Scripts\python.exe scripts\lab1_e2_query.py       # E2 -> reports/lab1/lab1_e2_query.{json,csv} + figures/
.\.venv\Scripts\python.exe scripts\lab1_pipeline_diagram.py
.\build_report.ps1 -MaHV B26CHKH002                          # HTML -> PDF bằng Edge headless
```

## Dữ liệu

Phương án A — **dữ liệu synthetic** `data/raw/hour.csv` (17.544 × 17), tạo bởi `scripts/generate_data.py` (seed 2026), dùng nhất quán cho 4 Lab. Không phải dữ liệu quan sát thực tế. Schema theo UCI Bike Sharing: Fanaee-T, H. (2013), DOI 10.24432/C5W894, CC BY 4.0. Chi tiết: `data/PROVENANCE.md`.

## Kết quả Lab 1

| Hạng mục | Kết quả | Minh chứng |
|---|---|---|
| Smoke test | local[2], 10.000 dòng, 2 partition, 5 nhóm × 2.000 | `reports/lab1/lab1_environment.json` |
| Thay đổi cá nhân | 10 nhóm × 1.000 (sau đó khôi phục mặc định) | `lab1_environment_10groups.json`, `evidence/change_5_to_10.diff` |
| Khảo sát | 17.544 dòng × 17 cột, 0 null, 0 dòng vi phạm `cnt = casual + registered` | `lab1_explore.json`, `evidence/lab1_explore.log` |
| E1 | median local[1] 1,70 s vs local[2] 0,93 s → 1,81× | `lab1_e1_parallel.json`, `figures/e1_local1_vs_local2.png` |
| E2 | Avg `cnt` theo giờ × workingday; 48/48 nhóm khớp kiểm chứng Python độc lập | `lab1_e2_query.{json,csv}`, `figures/e2_avg_cnt_by_hour.png` |

## Hạn chế

- Dữ liệu synthetic: kết quả chỉ minh họa kỹ thuật, không suy rộng về hành vi người dùng thật.
- Thời gian E1 đo trên laptop, có thể nhiễu do tiến trình nền và điều chỉnh xung nhịp CPU.
- `inferSchema` chỉ dùng để khảo sát; Lab 2 sẽ khai báo schema tường minh.

## Phân định đóng góp

- **Có sẵn trong Starter:** `scripts/common.py`, `scripts/lab1_smoke.py`, `scripts/generate_data.py`, `scripts/lab2_*`–`lab4_*`, `data/raw/hour.csv`.
- **Tự viết:** `scripts/lab1_explore.py` (lõi theo mẫu Lab Guide + phần mở rộng lưu JSON/kiểm tra ràng buộc), `scripts/lab1_e1_parallel.py`, `scripts/lab1_e2_query.py`, `scripts/lab1_pipeline_diagram.py`, `set_env.ps1`, `build_report.ps1`, `data/PROVENANCE.md`, `README.md`, báo cáo `reports/lab1/`.
- **AI hỗ trợ:** Claude Code (Anthropic) hỗ trợ cài đặt môi trường, soạn script mở rộng, vẽ hình và soạn báo cáo; học viên chạy lại, kiểm tra số liệu và chịu trách nhiệm về nội dung.

---

# Phụ lục: README gốc của gói Starter

## ADM 2026 | Four progressive local Spark labs

4 bài thực hành để học viên cao học PTIT chạy offline (sau khi cài phần mềm).

## Môi trường chuẩn
- Windows 10/11 x64 (PowerShell) hoặc Ubuntu 22.04/24.04.
- Python 3.11 x64, OpenJDK/Temurin 17, RAM >= 8 GB (khuyến nghị 16 GB), trống >= 6 GB.
- PySpark 3.5.10, chế độ `local[2]`; không yêu cầu Docker, Kafka, Hadoop cluster, cloud, GPU.
- Lưu thư mục ở đường dẫn đơn giản, không dấu, ví dụ `C:\ADM_Labs`.

## Windows PowerShell (chạy tại thư mục có README)
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
java -version
.\.venv\Scripts\python.exe scripts\lab1_smoke.py
.\.venv\Scripts\python.exe scripts\generate_data.py
.\.venv\Scripts\python.exe scripts\lab2_batch.py
.\.venv\Scripts\python.exe scripts\lab2_query.py
.\.venv\Scripts\python.exe scripts\lab2_stream.py
.\.venv\Scripts\python.exe scripts\lab3_clean.py
.\.venv\Scripts\python.exe scripts\lab3_validate.py
.\.venv\Scripts\python.exe scripts\lab4_models.py
.\.venv\Scripts\python.exe scripts\lab4_nn.py
.\.venv\Scripts\python.exe scripts\lab4_temporal.py
```

## Ubuntu
```bash
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python scripts/lab1_smoke.py
.venv/bin/python scripts/generate_data.py
.venv/bin/python scripts/lab2_batch.py
.venv/bin/python scripts/lab2_query.py
.venv/bin/python scripts/lab2_stream.py
.venv/bin/python scripts/lab3_clean.py
.venv/bin/python scripts/lab3_validate.py
.venv/bin/python scripts/lab4_models.py
.venv/bin/python scripts/lab4_nn.py
.venv/bin/python scripts/lab4_temporal.py
```

Đối với Windows, cần cấu hình `JAVA_HOME` là thư mục JDK 17 (không phải `bin`). Khuyến nghị `java -version` và biến `JAVA_HOME` đều trỏ JDK 17; khởi động lại PowerShell sau khi thay đổi biến hệ thống. Nếu Windows phát sinh lỗi Hadoop native/winutils, thử chạy trong WSL2 Ubuntu, KHÔNG lấy winutils.exe từ nguồn không rõ xuất xứ.

## Dữ liệu và tính minh bạch
- `scripts/generate_data.py` tạo **dữ liệu nhân tạo** theo schema của UCI Bike Sharing với 17.544 quan sát, không truy cập mạng.
- Học viên có thể **thay** `data/raw/hour.csv` bằng dữ liệu thật `hour.csv` của UCI, URL: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset (CC BY 4.0). Phải nêu dữ liệu thật / mô phỏng trong báo cáo, ghi nguồn.
- `lake/scale_demo` chỉ nhân bản dữ liệu 10 lần để thử nghiệm kỹ thuật; KHÔNG coi là 175 nghìn quan sát độc lập.
- `lab2_stream.py` dùng **file source**; đây là mô phỏng luồng phát sự kiện trên máy local, không phải Kafka production và không chứng minh độ trễ đầu-cuối production.
- **Cảnh báo:** `lab2_stream.py` xóa thư mục `stream/inbox`, `stream/checkpoint`, `lake/stream_bronze` khi chạy lại để có thí nghiệm tái lập. Sao lưu nếu cần.
- `lab3_clean.py` chủ động đưa lỗi vào dữ liệu ở bộ nhớ phục vụ bài tập; dữ liệu đầu vào Bronze không bị sửa.
- `lab4_nn.py` dùng MLP 2 tầng ẩn chạy CPU với scikit-learn, không phải huấn luyện deep learning phân tán.

## Kết quả kiểm tra cơ bản
- `reports/lab1_environment.json`: Spark local; 10.000 bản ghi; 5 nhóm × 2.000.
- `reports/lab2_batch.json`: Bronze bằng số bản ghi CSV; scale_demo = 10 × Bronze.
- `reports/lab2_stream.json`: 4 JSON files; 120 events được Spark tiếp nhận.
- `reports/lab3_quality.json`: thống kê lỗi và số bản ghi Silver.
- `reports/lab4_models.json`: mô hình LR, RF, baseline; RMSE/MAE/R²; tách train/test theo thời gian.
- `reports/lab4_nn.json`: kết quả MLP CPU.
- `reports/lab4_temporal.json`: thống kê dữ liệu động theo năm/tháng.

## Sử dụng trong chấm điểm
Mã nguồn là ví dụ tham chiếu có thể chạy, **không phải đáp án cho điểm tối đa**. Học viên cần giải thích, thực hiện tối thiểu 2 thay đổi được kiểm chứng, kiểm tra đầu ra, phân tích hạn chế và demo được trên máy mình. Xem 4 tài liệu Lab Guide và tài liệu Kế hoạch - Rubric.

## Tài liệu nguồn
1. Đề cương PTIT Advanced Data Mining 2026 (user-provided).
2. Apache Spark 3.5.10: https://spark.apache.org/docs/3.5.10/
3. Spark Structured Streaming: https://spark.apache.org/docs/3.5.10/structured-streaming-programming-guide.html
4. UCI Bike Sharing: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset — Fanaee-T, H., 2013, DOI:10.24432/C5W894, CC BY 4.0.

## Deep Learning mở rộng tùy chọn — PyTorch CPU

Có thể cài riêng PyTorch CPU, không thay đổi requirements.txt bắt buộc:

```powershell
.\.venv\Scripts\python.exe -m pip install torch --index-url https://download.pytorch.org/whl/cpu
.\.venv\Scripts\python.exe scripts\lab4_torch_optional.py
```

Mô hình minh họa gồm hai hidden layers (32,16), 100 epochs, chạy CPU; kết quả tại `reports/lab4_torch_optional.json`. **Không cần làm phần này để hoàn thành các yêu cầu cốt lõi.**
