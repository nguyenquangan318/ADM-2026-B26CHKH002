# Dữ liệu đầu vào — PROVENANCE

## Nguồn được chọn cho cả 4 Lab: Phương án A — dữ liệu synthetic

| Mục | Giá trị |
|---|---|
| Tệp | `data/raw/hour.csv` |
| Loại | **Dữ liệu mô phỏng (synthetic)**, KHÔNG phải dữ liệu quan sát thực tế |
| Cách tạo | `scripts/generate_data.py` (có sẵn trong Starter), `random.seed(2026)` |
| Khoảng thời gian | 2011-01-01 00:00 → 2012-12-31 23:00, đủ mọi giờ (731 ngày × 24 giờ) |
| Số dòng / cột | 17.544 dòng dữ liệu (+1 dòng header) / 17 cột |
| Kích thước | 1.260.317 byte |
| SHA-256 | `82d75562815c6f1f1be4c8e254bcb7182317bb34bde8dbeb770aba7c452b57c8` |
| Ngày kiểm tra | 2026-12-20 (tệp có sẵn trong Starter, ngày ghi 2026-12-06) |
| Thay đổi đã thực hiện | Không. Không chạy lại generator, không dùng `--force`, không sửa tệp |
| Giấy phép | Sinh bởi mã của gói Starter học phần; schema mô phỏng theo UCI Bike Sharing (CC BY 4.0) |
| Kiểm tra (Lab 1) | `scripts/lab1_explore.py`: 17.544 × 17; 0 dòng vi phạm `cnt = casual + registered` |

Schema theo UCI Bike Sharing: Fanaee-T, H. (2013). Bike Sharing [Dataset]. UCI Machine Learning Repository.
DOI: 10.24432/C5W894. License: CC BY 4.0. https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset

## Khác biệt so với UCI cần lưu ý khi diễn giải

- UCI `hour.csv` có 17.379 dòng (thiếu một số giờ); synthetic có đủ 17.544 giờ.
- Mã hóa `season` trong generator: 1 = tháng 12/1/2, 2 = tháng 3–5, 3 = tháng 6–8, 4 = tháng 9–11.
  Cách mã hóa và phân phối có thể khác UCI.
- Kết quả trên dữ liệu synthetic chỉ minh họa kỹ thuật, không suy rộng thành kết luận về hành vi người dùng thật.
- `lake/scale_demo` (Lab 2) chỉ nhân bản dữ liệu 10 lần để thử kỹ thuật, không phải 175.440 quan sát độc lập.
