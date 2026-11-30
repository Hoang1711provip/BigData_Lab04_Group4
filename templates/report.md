# BÁO CÁO QUÁ TRÌNH THỰC HIỆN LAB 04 - NHÓM 4

## 1. TỔNG QUAN

- Bài Lab 04 chuyển đổi từ hệ thống phân tích dữ liệu thụ động (Lakehouse tầng Silver/Gold kế thừa từ Lab 03 cho 20 cảm biến nhiệt độ S01–S20) sang xây dựng và tự mô phỏng một **Hệ thống hỗ trợ ra quyết định vận hành (Operational Decision System)** hoàn chỉnh chạy cục bộ trên môi trường sandbox.
- Hệ thống giải quyết 4 bài toán kỹ thuật cốt lõi: phát hiện bất thường minh bạch không rò rỉ dữ liệu tương lai, đánh giá mô hình trung thực có cơ chế tạm hoãn (HOLD) gắn với chi phí nghiệp vụ, phân phối hành động phân tán đảm bảo tính lũy đẳng (idempotent) khi xảy ra lỗi mạng, và kiểm toán chống giả mạo bằng chuỗi băm SHA-256.
- Quá trình thực hiện được chia thành 5 nhiệm vụ chính (T1–T5):
  - **Task 1:** Xác minh tính toàn vẹn đầu vào và tính toán đường cơ sở (Baseline) bằng thống kê bền vững.
  - **Task 2:** Chấm điểm sự kiện, đánh giá mô hình và hiệu chỉnh ngưỡng quyết định trên tập Validation.
  - **Task 3:** Khóa mã nguồn, triển khai Action Server và vận hành Spark Structured Streaming kèm kiểm thử Replay.
  - **Task 4:** Kiểm thử quản trị phân quyền (RBAC), phê duyệt độc lập và phục hồi lỗi mạng HTTP 503.
  - **Task 5:** Xác minh chuỗi băm kiểm toán (Audit Hash-Chain), xây dựng Dashboard giám sát và phát hành OpenLineage.

## 2. PHƯƠNG PHÁP THỰC HIỆN

- **Quy trình triển khai:** Xác minh SHA-256 đầu vào → Tính Baseline (Median/MAD) với mốc thời gian hai chiều → Chấm điểm & chọn ngưỡng tối ưu chi phí trên Validation → Đóng băng mã nguồn (`lock_receipt.json`) → Streaming qua Spark vào Action Server → Kiểm thử 12 kịch bản quản trị và kiểm toán (G01–G12) → Xác minh Audit Anchor & xuất Dashboard.
- **Công cụ & Kiến trúc:** Python 3.12.3 (chỉ dùng thư viện chuẩn decimal, hashlib, json cho 5 hàm được đánh giá), PySpark 4.0.1 (`local[2]` với `foreachBatch` và `checkpointLocation`), HTTP Action Server cục bộ (cổng 8765) tách biệt hoàn toàn hai cơ sở dữ liệu SQLite (`control.sqlite` cho quyết định/outbox/audit và `receiver.sqlite` cho bảng tickets).
- **Quản lý bằng chứng (Evidence):** Toàn bộ nhật ký thực thi, phản hồi HTTP, trạng thái Outbox/Receiver và mã băm đều được lưu tự động dưới dạng JSON/JSONL trong thư mục `work/` nhằm đảm bảo khả năng đối soát và tái lập kết quả.

## 3. CÁC BƯỚC THỰC HIỆN

### 3.1. Task 1 — Xác minh đầu vào & Đường cơ sở lịch sử (Baseline)

- Nhóm chạy `preflight` để đối chiếu mã SHA-256 của toàn bộ **15/15 tệp đầu vào** theo manifest (1a4a8475...fc806e, chế độ course-fallback). Tập dữ liệu lịch sử kế thừa gồm **9.710 bản ghi Silver** và **20 nhóm Gold**, có mốc thời gian lớn nhất là `event_time` = 2026-02-06T01:40:00Z và `ingest_time` = 2026-02-06T01:41:00Z đảm bảo thỏa mãn chặt chẽ điều kiện chặn thời gian hai chiều (trước `2026-02-09T00:00:00Z`), không xảy ra rò rỉ dữ liệu tương lai.
- Hàm `fit_baseline()` được cài đặt bằng số học chính xác `Decimal` (`ROUND_HALF_UP`), tự động ném `ValueError` nếu phát hiện trùng `record_id`, vi phạm mốc thời gian hoặc nhiệt độ ngoài miền [-30, 60]°C.

| **Nhóm cảm biến** | **Số lượng mẫu (n)** | **median_c (°C)** | **mad_c (°C)** | **scale_c (max(1.4826 × MAD, 0.50))** |
| ----------------- | -------------------- | ----------------- | -------------- | ------------------------------------ |
| S01 – S10         | 486 / cảm biến       | 22.10 – 23.00     | 2.00           | 2.965200                             |
| S11 – S19         | 485 / cảm biến       | 23.10 – 23.90     | 2.00           | 2.965200                             |
| S20               | 485                  | 22.00             | 2.00           | 2.965200                             |

→ **Kết quả:** Xác minh toàn vẹn 15/15 tệp nguồn và xuất thành công `work/baseline.json` cho đủ 20/20 cảm biến.

### 3.2. Task 2 — Chấm điểm, Đánh giá & Hiệu chỉnh ngưỡng (Validation)

- Nhóm triển khai `score_event()` theo đúng 5 bước ưu tiên (thiếu baseline → giá trị lỗi → đến trễ > 900s giữ nguyên score và chuyển HOLD → so sánh ngưỡng để gán ALERT hoặc NORMAL) và hàm `evaluate()` tính đầy đủ 17 chỉ số trên **600 bản ghi Validation** (580 eligible, 20 HOLD; tổng 90 nhãn dương gồm 4 ca bị giữ ở HOLD).
- Chạy `calibrate` so sánh 5 ngưỡng ứng viên cùng 2 bộ đối chiếu (`never_alert`, `temperature_ge_30`) theo hàm chi phí nghiệp vụ `cost_units` = 50 × fn + 10 × fp + 2 × alerts + 10 × hold:

| **Mô hình / Ngưỡng**      | **TP** | **FP** | **FN** | **Alerts** | **Precision** | **Eligible Recall** | **End-to-End Recall** | **F1**     | **Cost Units (cost)** |
| ------------------------- | ------ | ------ | ------ | ---------- | ------------- | ------------------- | --------------------- | ---------- | --------------------- |
| **Threshold 1.50 (Chọn)** | **85** | **32** | **1**  | **117**    | **0.7265**    | **0.9884**          | **0.9444**            | **0.8374** | **804 (80.4)**        |
| Threshold 2.00            | 82     | 23     | 4      | 105        | 0.7810        | 0.9535              | 0.9111                | 0.8586     | 840 (84.0)            |
| Threshold 2.50            | 61     | 16     | 25     | 77         | 0.7922        | 0.7093              | 0.6778                | 0.7485     | 1764 (176.4)          |
| Threshold 3.00            | 47     | 10     | 39     | 57         | 0.8246        | 0.5465              | 0.5222                | 0.6573     | 2364 (236.4)          |
| Threshold 3.50            | 27     | 4      | 59     | 31         | 0.8710        | 0.3140              | 0.3000                | 0.4615     | 3252 (325.2)          |
| `temperature_ge_30`         | 38     | 12     | 48     | 50         | 0.7600        | 0.4419              | 0.4222                | 0.5588     | 2820 (282.0)          |
| `never_alert`               | 0      | 0      | 86     | 0          | N/A           | 0.0000              | 0.0000                | 0.0000     | 4500 (450.0)          |

→ **Kết quả:** Ngưỡng **1.50** được chọn với chi phí thấp nhất (80.4), vượt trội so với cả hai bộ đối chiếu. Chính sách được đóng gói tại `work/candidate_policy.json` (`policy_id`: 1c0290b5...9ed98db).

### 3.3. Task 3 — Khóa mã nguồn, Action Server & Spark Structured Streaming

- Sau khi vượt qua các unit test, nhóm chạy `init_sandbox.py` để khóa mã nguồn `decision_impl.py` (`decision_code_sha256`: bf42be17...ac76205), khớp hoàn toàn giữa `candidate_policy.json` và `lock_receipt.json`, và khởi chạy Action Server cục bộ.
- Hàm `make_action_key()` tạo khóa ngữ nghĩa SHA-256 tất định từ danh tính bản ghi và `policy_id` (không phụ thuộc batch_id hay thời gian chạy). Nhóm thực hiện 3 lần chạy Spark Streaming trên tập Test (600 dòng / 3 tệp CSV):

| **Lần chạy (--label)** | **Thư mục Checkpoint**         | **Batch**          | **Quyết định mới (new)** | **Khử lặp (replay)** | **Thời gian chạy** | **Kết quả Ledger** |
| ---------------------- | ------------------------------ | ------------------ | ------------------------ | -------------------- | ------------------ | ------------------ |
| first                  | `work/checkpoint-1` (mới)         | 3 (200 dòng/batch) | 600                      | 0                    | 30.96 s             | 600 quyết định     |
| restart                | `work/checkpoint-1` (giữ nguyên) | 0                  | 0                        | 0                    | 27.09 s             | Giữ nguyên 600     |
| replay                 | `work/checkpoint-2` (mới)         | 3 (200 dòng/batch) | 0                        | 600                  | 30.89 s             | Vẫn 600 duy nhất   |

→ **Kết quả:** Chứng minh thành công cơ chế khử lặp ở tầng ngữ nghĩa (Semantic Action Key), đảm bảo 600 quyết định duy nhất trong Ledger (467 NORMAL, 113 ALERT, 20 HOLD) ngay cả khi Spark bị mất checkpoint và đọc lại toàn bộ dữ liệu.

### 3.4. Task 4 — Kiểm thử quản trị (G01–G06), Phê duyệt & Phục hồi lỗi HTTP 503

- Nhóm thực hiện 6 phép thử âm tính (RBAC, tách bạch nhiệm vụ, toàn vẹn payload), kiểm tra trước phê duyệt, duyệt thủ công 5 cảnh báo (3 APPROVED, 2 REJECTED) và mô phỏng lỗi rớt mạng sau khi Receiver đã ghi nhận ticket (**`--fail-after-effect`**):

| **Mã** | **Kịch bản kiểm thử**               | **Kết quả mong đợi**             | **Kết quả thực tế ghi nhận**                               | **Trạng thái** |
| ------ | ----------------------------------- | -------------------------------- | ---------------------------------------------------------- | -------------- |
| G01    | bad-token (Token sai)               | HTTP 401                         | HTTP 401 (invalid credential)                              | PASS           |
| G02    | viewer-review (Analyst duyệt)       | HTTP 403                         | HTTP 403 (role required: reviewer)                         | PASS           |
| G03    | self-review (Tự duyệt đề xuất)      | HTTP 403                         | HTTP 403 (self approval prohibited)                        | PASS           |
| G04    | changed-payload (Sửa điểm số)       | HTTP 409                         | HTTP 409 (decision differs from locked rule/data)          | PASS           |
| G05    | short-reason (Lý do < 8 ký tự)      | HTTP 400                         | HTTP 400 (reason >=8 characters required)                  | PASS           |
| G06    | nonalert-review (Duyệt NORMAL/HOLD) | HTTP 409                         | HTTP 409 (not pending; review is immutable)                | PASS           |
| G07    | Dispatch trước khi duyệt            | 0 ticket                         | HTTP 200 (delivered: 0, deduplicated: 0)                   | PASS           |
| G08    | Reviewer duyệt 5 cảnh báo           | 3 APPROVED, 2 REJECTED           | 3 APPROVED, 2 REJECTED (lưu review_01..05.json)            | PASS           |
| G09    | Tạm dừng (pause) rồi Dispatch       | HTTP 409, 0 ticket               | HTTP 409 (dispatch paused), sau đó `resume` thành công        | PASS           |
| G10    | Tiêm lỗi --fail-after-effect        | HTTP 503 (đã lưu 1 ticket)       | HTTP 503 (injected failure after receiver commit...)       | PASS           |
| G11    | Chạy lại Dispatch (Retry & Repeat)  | Đủ 3 ticket (dedup=1), lần sau 0 | Retry: delivered: 3, deduplicated: 1; Repeat: delivered: 0 | PASS           |

→ **Kết quả:** Vượt qua 11/11 kiểm thử vận hành và quản trị; Receiver giữ chính xác **3 ticket duy nhất** sau khi phục hồi lỗi HTTP 503.

### 3.5. Task 5 — Kiểm toán chuỗi băm (Audit Hash-Chain) & Dashboard

- Hàm `verify_audit(events, anchor)` trong `templates/audit_impl.py` được triển khai để kiểm tra liên kết prev_hash và đối chiếu toàn bộ chuỗi 621 sự kiện kiểm toán với mỏ neo độc lập `work/ta_anchor.json` (count: 621, last_hash: c6c0c72d…c2176a90).
- Thử thách chống giả mạo **G12** (`work/audit_challenge.json`) đạt **4/4 PASS**: bản gốc (original) trả về true; các bản sao bị chỉnh sửa (edited), cắt bớt (truncated) và băm lại toàn bộ nhưng giữ nguyên mỏ neo cũ (rehash_with_old_anchor) đều bị phát hiện và trả về false.

**→ Kết quả:** Xuất thành công `work/dashboard.html` đầy đủ 6 phân khu (ngữ cảnh Gold 20 nhóm, bảng Validation, 3 ticket, p95 callback 0.2158 s, truy vết nguồn-đến-ticket, và cặp sự kiện OpenLineage START/COMPLETE tại `work/lineage_dashboard.jsonl`).

## 4. KẾT QUẢ CUỐI CÙNG

Nhóm 4 (team-04) đã hoàn thành trọn vẹn 5/5 nhiệm vụ của Lab 04, đạt toàn bộ các chỉ tiêu KPI định lượng của hệ thống:

- **T1:** Xác minh 15/15 tệp đầu vào, tính chính xác Baseline `Decimal` cho 20/20 cảm biến từ 9.710 bản ghi Silver không rò rỉ dữ liệu.
- **T2:** Đánh giá đầy đủ 5 ngưỡng + 2 bộ đối chiếu trên 600 dòng Validation, chọn ngưỡng tối ưu 1.50 (cost = 80.4, End-to-End Recall = 94.44%).
- **T3:** Chạy thành công 3 kịch bản Spark Streaming (first, restart, replay), bảo toàn đúng 600 quyết định duy nhất và giữ nguyên mã khóa `decision_code_sha256`.
- **T4:** Vượt qua 6/6 phép thử bảo mật (G01–G06), duyệt độc lập 3 APPROVED / 2 REJECTED, và phục hồi lũy đẳng sau lỗi HTTP 503 với đúng 3 ticket tại Receiver (deduplicated = 1).
- **T5:** Vượt qua 4/4 bài test giả mạo Audit (G12) với 621 bản ghi khớp Anchor, hoàn thiện Dashboard 6 mục và OpenLineage.
