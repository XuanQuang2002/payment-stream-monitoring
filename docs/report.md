# Giám sát giao dịch thanh toán theo thời gian thực trên dữ liệu PaySim

**Báo cáo kỹ thuật, Đề tài P3, Project Module 3, BK Fintech Data Engineer**

Học viên: Phạm Xuân Quang
Mã nguồn: README.md trong repo mô tả cách chạy lại toàn bộ hệ thống từ một máy sạch.

## 1. Bài toán và mục tiêu

Một ví điện tử hoặc ngân hàng xử lý liên tục các giao dịch chuyển tiền, rút tiền và thanh toán. Đội vận hành cần
biết ngay trong vài giây: hệ thống đang xử lý bao nhiêu giao dịch, tổng giá trị là bao nhiêu, tài khoản nào đang có
hành vi bất thường. Đội phân tích lại cần toàn bộ lịch sử giao dịch để chạy báo cáo và đối soát.

Dự án xây dựng một pipeline dữ liệu streaming nhỏ đáp ứng cả hai nhu cầu đó:

- **Luồng realtime (hot path):** đọc sự kiện từ Kafka, kiểm tra hợp lệ, tính KPI theo cửa sổ 1 và 5 phút,
  chạy 3 luật cảnh báo rủi ro, lưu vào SQLite và hiển thị trên dashboard Streamlit.
- **Luồng lịch sử (historical path):** lưu toàn bộ sự kiện gốc vào data lake S3 (SeaweedFS), nạp vào ClickHouse
  và chạy các truy vấn báo cáo.
- **Giám sát vận hành:** Prometheus và Grafana theo dõi consumer lag, throughput và độ trễ của pipeline.

Mục tiêu không phải là throughput cao, mà là một hệ thống **chạy ổn định, có kiểm thử và có số liệu rõ ràng**:

1. Một sự kiện lỗi không bao giờ làm dừng pipeline, mà được chuyển sang topic `dead-letter-events`.
2. Không mất dữ liệu khi một service bị dừng rồi khởi động lại (at-least-once kết hợp ghi idempotent).
3. Hai luồng độc lập cho ra cùng một con số KPI trên cùng một tập sự kiện (đối soát).
4. Mọi kết quả trong báo cáo này đều có thể chạy lại được, với cùng `--seed` và `--limit`.

## 2. Dữ liệu

### 2.1 Nguồn dữ liệu

PaySim (Kaggle, *Synthetic Financial Datasets For Fraud Detection*) là dữ liệu giả lập giao dịch mobile money, được
sinh ra từ log thật của một dịch vụ tài chính di động ở châu Phi. File gốc có **6.362.620 dòng** và **743 step**,
trong đó **8.213 giao dịch** được gắn nhãn gian lận (khoảng 0,13%).

| Cột | Ý nghĩa |
|---|---|
| `step` | Đơn vị thời gian của mô phỏng, 1 step = 1 giờ |
| `type` | Loại giao dịch: CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER |
| `amount` | Số tiền giao dịch |
| `nameOrig`, `oldbalanceOrg`, `newbalanceOrig` | Tài khoản gửi, số dư trước và sau giao dịch |
| `nameDest`, `oldbalanceDest`, `newbalanceDest` | Tài khoản nhận, số dư trước và sau giao dịch |
| `isFraud` | Nhãn gian lận (chỉ dùng để đánh giá, xem mục 2.5) |
| `isFlaggedFraud` | Cờ của luật có sẵn trong mô phỏng (chuyển trên 200.000 trong một giao dịch) |

Tên cột được giữ nguyên như trong PaySim, kể cả cách viết không nhất quán (`oldbalanceOrg` và `newbalanceOrig`),
để tránh nhầm lẫn khi đối chiếu với file gốc.

### 2.2 Tập dữ liệu dùng trong dự án

Để chạy được trên laptop, mỗi lần replay chỉ đọc N dòng đầu bằng tham số `--limit`. Không cần tạo file con:
bỏ `--limit` thì simulator đọc hết file, kiến trúc không đổi. Các kết quả trong báo cáo dùng **10.000 dòng đầu**:

| Chỉ số | Giá trị |
|---|---|
| Số dòng | 10.000 |
| Step | 1 đến 7 (7 giờ thời gian mô phỏng) |
| PAYMENT / CASH_IN / CASH_OUT / TRANSFER / DEBIT | 5.465 / 1.949 / 1.321 / 921 / 344 |
| Tổng `amount` | 1.035.466.899,49 |
| Giao dịch gian lận (`isFraud = 1`) | 68 (0,68%): 35 CASH_OUT và 33 TRANSFER |
| `isFlaggedFraud = 1` | 0 |

Giống như toàn bộ file, gian lận trong PaySim chỉ xuất hiện ở hai loại TRANSFER và CASH_OUT.

### 2.3 Từ dòng CSV thành sự kiện

Simulator (`src/simulator/`) đọc từng dòng CSV và tạo một sự kiện JSON gồm phần vỏ (envelope) chuẩn và phần
`payload` chứa các cột PaySim đã đổi sang đúng kiểu dữ liệu (số nguyên, số thực, chuỗi). Ví dụ dòng đầu tiên:

```json
{
  "event_id": "547345cae1cef37239ddbf234790d2b19d97b10adc0c306e224492a566e734b0",
  "event_type": "transaction.created",
  "event_time": "2026-01-01T00:00:00+00:00",
  "producer_time": "<thời điểm simulator gửi, UTC>",
  "schema_version": 1,
  "payload": {
    "step": 1, "type": "PAYMENT", "amount": 9839.64,
    "nameOrig": "C1231006815", "oldbalanceOrg": 170136.0, "newbalanceOrig": 160296.36,
    "nameDest": "M1979787155", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
    "isFraud": 0, "isFlaggedFraud": 0
  }
}
```

**`event_id` ổn định.** PaySim không có cột mã giao dịch, nên `event_id = sha256("<seed>:<số thứ tự dòng>")`.
Cùng một dòng và cùng seed luôn cho cùng một id. Nhờ vậy, khi Kafka giao lại một sự kiện (at-least-once), các
nơi ghi dữ liệu nhận ra bản trùng và bỏ qua nó. Đổi seed thì sinh ra một tập id mới, dùng khi cần replay lại
cùng dữ liệu như những sự kiện khác.

**`schema_version`.** Cho phép thay đổi cấu trúc sự kiện sau này mà consumer vẫn biết cách đọc bản cũ.

### 2.4 Ánh xạ `step` sang thời gian

PaySim không có ngày giờ thật, chỉ có `step` (1 step = 1 giờ). Dự án chọn một mốc cố định:

```
event_time = 2026-01-01T00:00:00Z + (step - 1) giờ
```

Như vậy step 1 là 00:00 ngày 01/01/2026 và step 7 là 06:00 cùng ngày. Mốc cố định giúp mọi lần replay cho cùng
`event_time`, nên các báo cáo lịch sử theo giờ luôn ra cùng kết quả.

Mỗi sự kiện mang hai mốc thời gian với hai vai trò khác nhau:

| Trường | Loại thời gian | Dùng cho |
|---|---|---|
| `event_time` | Thời gian nghiệp vụ (event time): giao dịch xảy ra lúc nào | Báo cáo lịch sử theo step/giờ trong ClickHouse |
| `producer_time` | Thời gian replay: simulator gửi sự kiện lúc nào | Cửa sổ KPI 1 và 5 phút, đo độ trễ và độ tươi của dữ liệu |

Cửa sổ realtime không thể dùng `event_time`, vì mọi giao dịch trong cùng một step có cùng một giờ: 10.000 dòng chỉ
nằm trong 7 giá trị thời gian khác nhau, nên cửa sổ 1 phút theo `event_time` sẽ vô nghĩa. Với `producer_time`, tốc độ
replay (1, 10 hoặc 50 sự kiện/giây, tham số `--rate`) quyết định số giao dịch rơi vào mỗi cửa sổ.

### 2.5 Nhãn `isFraud`

`isFraud` được giữ trong sự kiện nhưng **không bao giờ là đầu vào của luật cảnh báo**. Trong thực tế, nhãn gian lận
chỉ có sau khi điều tra, nên một luật dựa vào nhãn sẽ trông hoàn hảo khi thử nghiệm nhưng không dùng được khi vận
hành (rò rỉ nhãn, *label leakage*). Nhãn chỉ được dùng **sau đó**, trong ClickHouse, để đo xem cảnh báo trùng với
giao dịch gian lận đến mức nào (precision và recall, mục 6).

### 2.6 Sự kiện lỗi có chủ đích

Để kiểm thử luồng dead-letter, simulator có tùy chọn `--bad-every N`: sau mỗi N sự kiện hợp lệ, gửi thêm một bản sao
bị **xóa trường `payload.amount`** và có `event_id` mang hậu tố `-bad`. Hậu tố này để bản lỗi không bị nhầm là bản
trùng của sự kiện hợp lệ gốc. Trong bài kiểm thử độ tin cậy, `--bad-every 100` sinh 100 sự kiện lỗi trên 10.000
sự kiện hợp lệ.

## 3. Kiến trúc

### 3.1 Sơ đồ tổng thể

![Kiến trúc hệ thống](architecture.png)

Mã nguồn sơ đồ là `docs/architecture.mmd` (Mermaid), nên sơ đồ được quản lý phiên bản cùng mã nguồn.

### 3.2 Hai luồng độc lập

Simulator ghi mọi sự kiện vào topic `transaction-events`. Hai consumer group đọc topic này **độc lập** với nhau
(fan-out): mỗi group có offset riêng, nên một group dừng lại thì group kia vẫn chạy bình thường.

| | Luồng realtime (hot path) | Luồng lịch sử (historical path) |
|---|---|---|
| Consumer group | `consumer-rt` | `archiver` |
| Xử lý | Kiểm tra hợp lệ, KPI theo cửa sổ, trạng thái theo tài khoản, 3 luật cảnh báo | Ghi nguyên văn sự kiện theo lô |
| Lưu trữ | SQLite (một file) | SeaweedFS (S3) rồi ClickHouse |
| Đọc bởi | Dashboard Streamlit, tự làm mới | 5 truy vấn báo cáo SQL |
| Độ tươi | Vài giây | Khoảng 10 đến 30 giây (lô 10 giây cộng chu kỳ nạp 15 giây) |
| Điểm mạnh | Nhanh, đơn giản | Đầy đủ lịch sử, truy vấn phân tích nặng |

Kiến trúc này gần với mô hình *Lambda* (một luồng nhanh, một luồng đầy đủ). Phương án khác là *Kappa*: chỉ một luồng
streaming và phát lại Kafka khi cần lịch sử. Kappa đơn giản hơn về khái niệm, nhưng cần giữ Kafka rất lâu và cần một
stream processor (Flink, Spark), là những công cụ ngoài phạm vi đề tài. Cái giá của Lambda là phải chứng minh hai
luồng cho cùng kết quả; việc này do service `reconcile` đảm nhận (mục 4.7).

### 3.3 Các topic Kafka

| Topic | Partition | Key | Ghi bởi | Đọc bởi |
|---|---|---|---|---|
| `transaction-events` | 3 | `nameOrig` (tài khoản gửi) | simulator | `consumer-rt`, `archiver` |
| `risk-alerts` | 1 | tài khoản bị cảnh báo | `consumer-rt` | hệ thống bên ngoài (ví dụ đội điều tra) |
| `dead-letter-events` | 1 | key của sự kiện gốc | `consumer-rt` | người vận hành, để điều tra và sửa |

Các topic được tạo một lần bởi service `kafka-init` khi Kafka đã healthy, nên số partition luôn cố định và không
phụ thuộc vào cấu hình tự tạo topic.

### 3.4 Partition key và thứ tự

Kafka chỉ đảm bảo thứ tự **bên trong một partition**. Với key là `nameOrig`, mọi giao dịch của cùng một tài khoản gửi
luôn vào cùng một partition (Kafka hash key để chọn partition), nên được đọc đúng thứ tự gửi. Điều này quan trọng
khi xử lý số dư: giao dịch sau của một tài khoản phải được xử lý sau giao dịch trước. Ba partition cho phép sau này
chạy tới 3 instance consumer song song mà vẫn giữ thứ tự theo tài khoản.

Phương án khác:

- **Không có key:** sự kiện được rải đều, tải cân bằng hơn, nhưng mất thứ tự theo tài khoản.
- **Key là `nameDest`:** giữ thứ tự theo tài khoản nhận; phù hợp nếu mọi luật đều theo người nhận.

Một quan sát trên dữ liệu: trong 10.000 dòng đầu, **không có `nameOrig` nào lặp lại**, trong khi có 6.397 tài khoản
nhận khác nhau. Vì vậy luật "nhiều giao dịch trong thời gian ngắn" đếm theo **tài khoản nhận** (mục 4.2). Sự kiện
của cùng một tài khoản nhận nằm rải rác trên cả 3 partition. Hiện tại số đếm vẫn đúng vì chỉ có một instance
`consumer-rt` đọc cả 3 partition và ghi vào một SQLite. Nếu chạy nhiều instance, trạng thái đếm phải được chia theo
người nhận (ví dụ thêm một topic có key là `nameDest`).

### 3.5 Lựa chọn công nghệ

| Thành phần | Công cụ (phiên bản) | Lý do chọn | Phương án khác |
|---|---|---|---|
| Message broker | Apache Kafka 3.9.1, chế độ KRaft | Chuẩn công nghiệp; KRaft không cần ZooKeeper nên chỉ một container | Redpanda, RabbitMQ |
| Thư viện Kafka | `confluent-kafka` 2.16.2 | Bọc librdkafka (C), ổn định, hỗ trợ đủ commit thủ công và producer idempotent | `kafka-python` (thuần Python, ít được bảo trì) |
| Lưu trữ realtime | SQLite (thư viện chuẩn Python) | Không cần server; transaction ACID đủ cho một consumer | PostgreSQL |
| Dashboard nghiệp vụ | Streamlit 1.68 | Viết dashboard bằng Python thuần, ít mã | Grafana (để dành cho giám sát vận hành) |
| Data lake | SeaweedFS 4.56 (API S3) | MinIO không còn phát hành image công khai; mã chỉ dùng API S3 (`boto3`) nên đổi kho chỉ là đổi cấu hình | MinIO, AWS S3 |
| Kho phân tích | ClickHouse 25.8 | Lưu trữ cột, đọc trực tiếp JSON trên S3 bằng hàm `s3()`, truy vấn tổng hợp nhanh | DuckDB, PostgreSQL |
| Đo lag Kafka | `kafka-exporter` v1.12.0 | Đọc offset của mọi consumer group từ broker, không cần sửa consumer | Burrow, tự tính lag trong consumer |
| Giám sát | Prometheus v3.16.0, Grafana 13.3.3 | Bộ đôi chuẩn cho metrics và dashboard vận hành | Datadog (trả phí) |
| Đóng gói | Docker Compose | Toàn bộ hệ thống chạy bằng một lệnh trên một máy | Kubernetes (quá lớn cho đề tài) |

### 3.6 Triển khai bằng Docker Compose

Hệ thống gồm 13 service trong một Compose project (10 service chạy lâu dài và 3 service chạy một lần: kafka-init, simulator, reconcile). Các service gọi nhau bằng tên service trên mạng nội bộ của Compose
(ví dụ `kafka:29092`); ra ngoài máy chỉ mở các cổng cần dùng (Kafka 9092, S3 8333, ClickHouse HTTP 8123,
dashboard 8501, Prometheus 9090, Grafana 3000).

- **Health check** cho mọi service chạy lâu dài: Kafka (liệt kê topic), SeaweedFS, ClickHouse (`/ping`),
  Prometheus, Grafana, kafka-exporter và dashboard qua HTTP. Ba consumer Python (`consumer-rt`, `archiver`,
  `loader`) không có cổng HTTP để hỏi, nên mỗi vòng lặp chạm vào một file heartbeat; health check báo lỗi nếu file
  này cũ hơn 30 giây, tức là vòng lặp đã bị treo.
- **Volume** cho mọi dữ liệu cần giữ lại: dữ liệu Kafka, file SQLite, dữ liệu SeaweedFS, ClickHouse, Prometheus và
  Grafana. `archiver` và `loader` không cần volume: offset nằm trong Kafka, file nằm trong SeaweedFS, và danh sách
  file đã nạp nằm trong ClickHouse.
- **Bí mật** (mật khẩu ClickHouse, khóa S3, mật khẩu Grafana) nằm trong file `.env` không được đưa lên git; repo chỉ
  có `.env.example` với giá trị mẫu.
- `depends_on` với `condition: service_healthy` bảo đảm consumer chỉ khởi động khi Kafka đã sẵn sàng.

## 4. Triển khai

Mã nguồn Python nằm trong `src/`, mỗi service một thư mục. Sáu service Python (simulator, consumer-rt, archiver, loader, dashboard, reconcile) dùng chung một Docker image (Python 3.12)
### 4.1 Simulator

- Đọc CSV bằng `csv.DictReader` và `--limit` dòng đầu, dựng sự kiện như mục 2.3, gửi vào `transaction-events` với
  key `nameOrig`.
- **Tốc độ ổn định:** sự kiện thứ n được gửi tại thời điểm `start + n / rate`, thay vì `sleep(1 / rate)` sau mỗi
  sự kiện. Thời gian dựng và gửi sự kiện không bị cộng dồn thành sai lệch.
- **Producer an toàn:** `acks=all` (broker chỉ xác nhận khi đã ghi xong) và `enable.idempotence=True` (Kafka loại
  bản trùng do producer tự gửi lại khi mạng lỗi).
- **Tuần tự hóa rõ ràng:** sự kiện là dict Python, được `json.dumps` thành bytes UTF-8; key là `nameOrig` dạng bytes.
- **Ghi log kết quả gửi:** callback `on_delivery` đếm số sự kiện được broker xác nhận (`ok`) và số bị từ chối
  (`failed`, có ghi log lỗi). Cuối cùng `flush` chờ các sự kiện còn lại và in một dòng tổng kết:
  `Replay finished: valid=10000 bad=100 ok=10100 failed=0 not_delivered=0`.

### 4.2 Consumer realtime (`consumer-rt`)

Vòng lặp xử lý một message:

```
poll → kiểm tra hợp lệ ──lỗi──→ gửi dead-letter (chờ broker xác nhận) ──┐
             │                                                         │
             └─hợp lệ─→ một transaction SQLite:                        │
                          insert sự kiện (bỏ qua nếu trùng event_id)   │
                          cập nhật cửa sổ, tổng theo tài khoản,        │
                          số đếm người nhận, lưu cảnh báo              │
                        → gửi cảnh báo vào risk-alerts                 │
                                                                       ↓
                                                    commit offset (đồng bộ)
```

**Kiểm tra hợp lệ.** `parse_event` kiểm tra: JSON hợp lệ; đủ 6 trường vỏ; đúng `event_type` và `schema_version`;
thời gian là chuỗi ISO có múi giờ; payload đủ trường; các trường số thật sự là số (loại cả `true`/`false`); `type`
thuộc 5 loại đã biết; `amount > 0`; `oldbalanceOrg` không âm. Lỗi đầu tiên được trả về thành một câu lý do dễ đọc.

**Dead-letter.** Sự kiện lỗi không làm dừng consumer. Nó được gửi vào `dead-letter-events` kèm lý do, vị trí gốc
(`source_topic`, `source_partition`, `source_offset`), thời điểm lỗi và nguyên văn nội dung, đủ để tìm lại và sửa.
Consumer chờ broker xác nhận đã lưu bản dead-letter rồi mới commit; nếu không gửi được, consumer dừng trước khi
commit, nên sự kiện lỗi không bị mất.

**Commit offset thủ công.** `enable.auto.commit=False`; offset chỉ được commit **sau khi** sự kiện đã được lưu
(hoặc đã vào dead-letter). Nếu consumer chết giữa chừng, sự kiện chưa commit sẽ được đọc lại khi khởi động: không
mất dữ liệu, nhưng có thể xử lý lại (*at-least-once*). Auto-commit có thể commit trước khi lưu xong, nên khi chết sẽ
mất sự kiện (*at-most-once*). *Exactly-once* thật sự cần transaction của Kafka trên cả hai đầu, phức tạp hơn nhiều
so với nhu cầu của đề tài.

**Ghi idempotent.** `event_id` là khóa chính của bảng `transactions`, ghi bằng `INSERT OR IGNORE`. Khi một sự kiện
được giao lại, câu insert không thêm dòng nào; các bảng tổng hợp chỉ được cập nhật khi insert thật sự thêm dòng mới,
và tất cả nằm **trong cùng một transaction SQLite**. Vì vậy một sự kiện không bao giờ bị đếm hai lần, kể cả khi
consumer chết giữa chừng (transaction chưa xong thì không có gì được ghi).

**Cửa sổ thời gian.** Cửa sổ trượt cố định không chồng lên nhau (*tumbling window*) 1 phút và 5 phút theo
`producer_time`. Ví dụ, sự kiện lúc 06:51:14 thuộc cửa sổ 1 phút 06:51:00 và cửa sổ 5 phút 06:50:00. Bảng
`window_stats` có khóa `(window_minutes, window_start, type)` và được cộng dồn bằng upsert
(`INSERT … ON CONFLICT DO UPDATE`).

**Trạng thái qua nhiều sự kiện.** `account_totals` giữ tổng số giao dịch và tổng tiền đã gửi và đã nhận của từng tài
khoản (dùng cho bảng top tài khoản). `receiver_step_counts` đếm số giao dịch của mỗi tài khoản nhận trong từng step,
dùng cho luật velocity. Trạng thái nằm trong SQLite trên volume, nên còn nguyên khi consumer khởi động lại.

**Ba luật cảnh báo (không dùng `isFraud`).** Ngưỡng được chọn từ phân tích số tiền và số dư trên toàn bộ 6.362.620
dòng:

| Luật | Điều kiện | Tài khoản bị cảnh báo |
|---|---|---|
| `large_amount` | `amount` lớn hơn hoặc bằng phân vị 99% của loại giao dịch đó (ví dụ PAYMENT 60.000, CASH_OUT 580.000, TRANSFER 10.000.000) | Người gửi |
| `balance_mismatch` | Số dư mới của người gửi lệch quá 0,01 so với số dư cũ cộng/trừ `amount`; bỏ qua hai mẫu đã biết của PaySim (tài khoản không theo dõi số dư, và số dư bị cắt về 0) | Người gửi |
| `velocity` | Tài khoản nhận đạt đúng 10 giao dịch trong cùng một step | Người nhận |

Luật velocity đếm theo step (giờ logic) chứ không theo giây thực, nên cùng một lần replay cho cùng cảnh báo ở mọi tốc
độ 1, 10 hay 50 sự kiện/giây. Điều kiện "đúng 10" giúp mỗi tài khoản chỉ bị cảnh báo một lần mỗi step.

**Cảnh báo at-least-once (mẫu outbox).** Cảnh báo được ghi vào SQLite cùng transaction với sự kiện, sau đó mới gửi
lên `risk-alerts`. Nếu consumer chết sau khi ghi nhưng trước khi gửi, sự kiện được đọc lại, cảnh báo đã lưu được gửi
lại. Mỗi cảnh báo có `alert_id = sha256(rule:event_id)` cố định, nên bên nhận có thể loại bản trùng.

**Metrics.** Consumer mở cổng 8000 cho Prometheus: bộ đếm `consumer_rt_events_total` theo kết quả (`stored`,
`duplicate`, `invalid`) và histogram `consumer_rt_latency_seconds` (từ `producer_time` đến lúc lưu xong vào SQLite).

### 4.3 Archiver

- Consumer group riêng `archiver`, commit thủ công.
- Gom sự kiện thành **lô nhỏ** (micro-batch): ghi khi đủ 500 sự kiện hoặc sau 10 giây, tùy điều kiện nào đến trước.
  Ghi từng sự kiện một sẽ tạo quá nhiều file nhỏ trên S3; lô quá lớn thì dữ liệu lịch sử bị trễ lâu.
- Đường dẫn theo kiểu Hive, phân vùng theo **ngày logic** (`event_time`) và **loại sự kiện**:
  `raw-events/date=2026-01-01/event_type=transaction.created/part-<partition>-<offset đầu>-<offset cuối>.jsonl`.
  Mỗi file là JSON Lines (một sự kiện nguyên văn trên một dòng). Tên file cho biết chính xác file chứa partition và
  khoảng offset nào của Kafka.
- **Ghi xong mới commit.** Nếu archiver chết sau khi ghi nhưng trước khi commit, lô đó được ghi lại khi khởi động:
  data lake là at-least-once, và bản trùng được loại ở ClickHouse theo `event_id`.
- Sự kiện lỗi được bỏ qua (luồng realtime đã chuyển chúng vào dead-letter), nhưng vẫn được tính vào lô để offset của chúng được commit. Lỗi ở điểm này được phát hiện nhờ bài kiểm thử độ tin cậy (mục 5.2 và 7.1).

### 4.4 Loader và ClickHouse

Loader theo mô hình **ELT**: dữ liệu được nạp nguyên văn, rồi được biến đổi bên trong kho.

- Mỗi 15 giây, loader liệt kê các file trong lake, so với danh sách file đã nạp (`DISTINCT source_file` trong
  `raw_events`), và nạp từng file mới bằng một câu `INSERT INTO raw_events SELECT … FROM s3(...)`. ClickHouse tự đọc
  và ép kiểu JSON; Python không phải đọc dữ liệu. Mỗi file là một lần insert nguyên tử, nên một file không bao giờ bị
  nạp hai lần hoặc nạp một nửa.
- **Bronze, `raw_events`:** bảng MergeTree, giống lake từng dòng, kể cả bản trùng. Dùng để kiểm tra đầy đủ và để đối
  soát.
- **Silver, `transactions`:** một materialized view chép mọi lần insert vào `raw_events` sang bảng này. Bảng dùng
  engine ReplacingMergeTree với khóa sắp xếp `event_id`, nên bản trùng được gộp lại; truy vấn dùng `FINAL` để chắc chắn
  chỉ thấy một bản cho mỗi sự kiện.
- **View `alerts`:** tính lại 3 luật trên silver bằng SQL, với cùng ngưỡng được import từ `rules.py`, nên hai luồng
  không thể lệch ngưỡng. Đây là nơi duy nhất `isFraud` được đọc, để so cảnh báo với nhãn.
- Cột tiền dùng `Decimal(18, 2)` để tổng chính xác đến từng xu, không có sai số số thực.
- Năm truy vấn báo cáo trong `sql/`: số tiền theo loại, theo step (có tổng lũy kế), tài khoản nhận nổi bật, cảnh báo
  theo luật và theo step, và tỉ lệ khớp giữa cảnh báo và nhãn gian lận (precision, recall).

### 4.5 Dashboard nghiệp vụ (Streamlit)

Dashboard đọc SQLite ở chế độ chỉ đọc (`PRAGMA query_only = ON`) và tự làm mới định kỳ:

- 4 chỉ số: tổng giao dịch, tổng tiền, tổng cảnh báo, số giao dịch trong phút gần nhất.
- Biểu đồ theo thời gian: số giao dịch và số tiền theo cửa sổ 1 hoặc 5 phút (chọn được, có thể xem toàn bộ cửa sổ).
- Tỉ trọng theo loại giao dịch; số cảnh báo mỗi phút theo luật.
- Bảng: cảnh báo theo luật, top tài khoản gửi và nhận theo số tiền, các cảnh báo mới nhất.

Dashboard nghiệp vụ (Streamlit) được tách riêng khỏi dashboard vận hành (Grafana): một bên trả lời "kinh doanh đang
diễn ra thế nào", một bên trả lời "pipeline có khỏe không".

### 4.6 Giám sát vận hành

Prometheus thu thập metrics mỗi 5 giây từ `kafka-exporter` (offset và lag của mọi consumer group) và từ
`consumer-rt:8000`. Grafana được cấu hình hoàn toàn bằng file (datasource và dashboard), nên một máy mới có ngay
dashboard mà không cần thao tác tay. Dashboard "Payment pipeline" có 5 panel, bao phủ bốn tín hiệu vàng
(*golden signals*):

| Panel | Câu hỏi | Tín hiệu |
|---|---|---|
| Scrape targets up | Các nguồn metrics còn sống không? | Lỗi |
| Consumer lag theo group | Mỗi consumer chậm bao nhiêu message? | Độ bão hòa |
| Throughput | Bao nhiêu message/giây được ghi vào topic và được mỗi group đọc? | Lưu lượng |
| Độ trễ p50 và p95 | Bao lâu từ lúc gửi đến lúc vào SQLite? | Độ trễ |
| Sự kiện theo kết quả | Bao nhiêu sự kiện được lưu, trùng, hoặc vào dead-letter mỗi giây? | Lỗi |

Lag được tính bởi broker (offset cuối của topic trừ offset đã commit của group), nên vẫn đo được kể cả khi consumer
đã dừng hẳn. Đây chính là lúc cần đo lag nhất.

![Grafana khi chạy bình thường](evidence/grafana_normal_traffic.png)

### 4.7 Đối soát hai luồng (`reconcile`)

`reconcile` so sánh KPI của từng cửa sổ 1 và 5 phút, theo từng loại giao dịch (số giao dịch và tổng tiền), giữa
`window_stats` trong SQLite và cùng KPI tính lại từ bronze trong ClickHouse. Có ba điểm cần chú ý:

- **Lần thấy đầu tiên:** bronze có thể chứa bản trùng (at-least-once), mỗi bản mang `producer_time` của lần gửi.
  Luồng realtime chỉ đếm lần đầu tiên, nên phía ClickHouse lấy `min(producer_time)` theo `event_id` trước khi chia cửa sổ.
- **Mốc cắt (watermark):** cửa sổ mới nhất có thể vẫn đang nhận dữ liệu ở một trong hai luồng. Mặc định chỉ so sánh
  các cửa sổ đã đóng ở cả hai luồng, tức là trước cửa sổ chứa thời điểm mới nhất mà **cả hai** đã thấy.
- **`--all-windows`:** khi pipeline đã chạy hết (lag bằng 0, đã nạp xong), so sánh cả cửa sổ cuối cùng.

Lệnh kết thúc với mã 1 nếu có bất kỳ khác biệt nào, nên có thể dùng trong script kiểm thử.

### 4.8 Log và truy vết

Mọi service ghi log theo cùng một định dạng (thời gian, mức, tên service, nội dung). Khóa để truy vết một sự kiện là
**địa chỉ Kafka của nó**, `topic[partition]@offset`. Địa chỉ này xuất hiện trong log của consumer, trong bản ghi
dead-letter (`source_partition`, `source_offset`) và trong tên file trên lake. Khi được gán partition, mỗi consumer
ghi một dòng cho mỗi partition với offset sẽ đọc tiếp (`Assigned transaction-events[0], resuming at offset 5557`),
nên sau khi khởi động lại có thể đối chiếu trực tiếp với offset đã commit trong Kafka.

## 5. Kiểm thử

### 5.1 Unit test và lint

Dự án có **103 unit test** (pytest) và kiểm tra lint, định dạng bằng ruff. Unit test không cần Docker: SQLite chạy
trong bộ nhớ hoặc thư mục tạm, còn Kafka, S3 và ClickHouse được thay bằng đối tượng giả (ví dụ một consumer giả trả
về danh sách message định sẵn).

| Phần | Số test | Nội dung chính |
|---|---|---|
| Simulator | 9 | `event_id` ổn định, ánh xạ step, sự kiện lỗi, lịch gửi theo tốc độ |
| Consumer realtime | 43 | Kiểm tra hợp lệ (13), luật cảnh báo (9), lưu trữ và idempotency (10), xử lý message, dead-letter, metrics |
| Archiver | 15 | Đường dẫn phân vùng, gom file, ghi S3, commit sau khi ghi, sự kiện lỗi cuối lô vẫn được commit |
| Loader | 10 | Chỉ nạp file mới, câu `INSERT … FROM s3()`, schema bronze, silver và view `alerts` |
| Đối soát | 8 | Mốc cắt cửa sổ, so sánh KPI, chế độ `--all-windows` |
| Dashboard | 13 | Truy vấn KPI và cửa sổ, nút làm mới, hiển thị toàn bộ cửa sổ |
| Dùng chung | 5 | Health check bằng heartbeat, log offset khi được gán partition |

Một số test quan trọng nhất khi bảo vệ thiết kế:

- Cùng một sự kiện được insert hai lần thì chỉ được đếm một lần, kể cả trong cửa sổ, tổng tài khoản và số đếm của luật velocity.
- Sự kiện thiếu trường bị từ chối với lý do rõ ràng, sự kiện hợp lệ được nhận.
- Archiver không commit offset nếu ghi S3 thất bại.
- Nhãn `isFraud` không được lưu ở luồng realtime, nên không luật nào có thể đọc nó.

### 5.2 Bài kiểm thử độ tin cậy

`tests/reliability_test.sh` chạy một kịch bản cố định trên toàn bộ hệ thống thật:

1. Từ chối chạy nếu `transaction-events` không rỗng, để kết quả không bị lẫn với lần chạy trước.
2. Replay 10.000 dòng PaySim, seed 42, 50 sự kiện/giây, kèm một sự kiện lỗi sau mỗi 100 sự kiện hợp lệ.
3. Sau 60 giây, dừng `consumer-rt` trong 30 giây rồi khởi động lại; ghi lag lúc dừng và lúc khởi động lại.
4. Chờ đến khi lag của cả hai consumer group bằng 0 và ClickHouse đã nạp đủ (tối đa 5 phút).
5. Đếm ở mọi nơi lưu trữ (Kafka, SQLite, dead-letter, lake, bronze, silver), chạy `reconcile --all-windows`,
   in bảng kết quả và `RESULT: PASS` hoặc `FAIL`. Script trả về mã 0 chỉ khi mọi kiểm tra đều đạt.

Lần chạy đầu tiên của script đã **thất bại** và tìm ra một lỗi thật (mục 7.1).

### 5.3 Chạy lại từ máy sạch

Repo được clone vào một thư mục mới và chạy đúng theo README, với volume Docker mới hoàn toàn. Tất cả service đều
healthy, replay 1.000 sự kiện chạy qua cả hai luồng, và trong môi trường Python mới (3.12.13) cả 103 test đều đạt,
ruff không báo lỗi. Những chỗ README còn thiếu (tạo thư mục `data/`, cảnh báo về mật khẩu mẫu trong `.env`, danh sách
cổng, tạo `.venv`) đã được sửa.

## 6. Kết quả

### 6.1 Bài kiểm thử độ tin cậy

Kết quả lần chạy cố định (toàn bộ output: `evidence/reliability_test.txt`):

| Hạng mục | Giá trị |
|---|---|
| Sự kiện producer đã gửi | 10.100 (10.000 hợp lệ + 100 lỗi), `failed=0` |
| Sự kiện hợp lệ được consumer realtime xử lý | 10.000 |
| Sự kiện lỗi vào dead-letter | 100 |
| Bản ghi gốc trong SeaweedFS (S3) | 10.000 |
| Bản ghi trong ClickHouse (bronze / silver) | 10.000 / 10.000 |
| Consumer lag trước sự cố | 0 |
| Consumer lag trong sự cố (lúc khởi động lại) | 1.564 |
| Consumer lag sau khi phục hồi | 0 |
| Đối soát `--all-windows` | Khớp: 20 cửa sổ 1 phút và 10 cửa sổ 5 phút, tổng 1.035.466.899,49 ở cả hai luồng |

![Grafana trong bài kiểm thử độ tin cậy](evidence/grafana_reliability_test.png)

Cách đọc dashboard:

- **Lag (vàng, `consumer-rt`)** tăng tuyến tính trong 30 giây consumer dừng, vì producer vẫn gửi 50 sự kiện/giây,
  và đạt khoảng 1.900 trên biểu đồ (cao hơn con số 1.564 ghi lúc khởi động lại, vì consumer cần vài giây để tham gia
  lại group trong khi sự kiện vẫn đến). Sau khi khởi động lại, lag về 0 trong chưa đến một phút. Lag của `archiver`
  (xanh lá) dao động hình răng cưa đến khoảng 500 là bình thường: đó là lô đang gom, chưa commit.
- **Throughput:** khi đuổi kịp, `consumer-rt` xử lý khoảng 85 message/giây, nhanh hơn tốc độ gửi 50/giây; vì vậy lag
  giảm được.
- **Độ trễ p95** vọt lên khoảng 52 giây đúng lúc phục hồi: đó là các sự kiện đã phải chờ trong lúc consumer dừng. Khi
  chạy bình thường, p50 và p95 gần 0.
- **Sự kiện theo kết quả:** đường `invalid` luôn có giá trị nhỏ nhưng khác 0 (1 sự kiện lỗi mỗi 100), trong khi
  `stored` vẫn chạy: sự kiện lỗi không làm dừng pipeline.

Pipeline chạy hết dữ liệu (lag bằng 0 và ClickHouse nạp đủ) **17 giây** sau khi simulator gửi sự kiện cuối cùng.

### 6.2 Kịch bản sự cố

**Kịch bản 1: dừng archiver trong khi sự kiện vẫn đến** (`--limit 7000`, archiver dừng từ 03:14:41 đến 03:16:17
UTC; bằng chứng: `evidence/failure_archiver.txt`, `evidence/grafana_archiver_stopped.png`,
`evidence/grafana_archiver_recovered.png`)

| | Trước | Trong | Sau |
|---|---|---|---|
| Message trong Kafka | 16.433 | 20.996 | 23.433 (+7.000) |
| ClickHouse bronze | 16.430 | 17.930 | 23.430 (+7.000) |
| ClickHouse silver / SQLite | 6.000 / 6.000 | 6.000 / 6.000 | 7.000 / 7.000 |
| Lag archiver | 0 | 2.848 (đỉnh 5.098) | 0 |
| Lag `consumer-rt` | 0 | 0 | 0 |

- Luồng realtime không bị ảnh hưởng: lag `consumer-rt` luôn bằng 0, vì hai group có offset riêng.
- Archiver khởi động lại từ offset đã commit và đuổi kịp với tốc độ khoảng 100 sự kiện/giây. Lô đang giữ trong bộ
  nhớ lúc dừng chưa được ghi và chưa được commit, nên được đọc lại: lake không thiếu và không thừa bản ghi nào
  (bronze tăng đúng 7.000). Tổng offset lúc khởi động lại (6.102 + 5.640 + 6.191 = 17.933) đúng bằng 16.433 sự kiện
  trước đó cộng 1.500 sự kiện đã lưu trước khi dừng.
- Vì sao bronze là 16.430 trong khi silver chỉ 6.000? Các lần replay trước dùng cùng seed nên có cùng `event_id`.
  Bronze giữ mọi bản, silver (ReplacingMergeTree) và SQLite (`INSERT OR IGNORE`) chỉ giữ một bản cho mỗi sự kiện.
  Đây là bằng chứng trực tiếp cho thiết kế at-least-once kết hợp ghi idempotent. (3 message chênh lệch giữa Kafka và bronze là các sự kiện lỗi từ những lần thử trước; archiver bỏ qua chúng nên chúng không có trong lake.)

**Kịch bản 2: dừng consumer realtime trong khi sự kiện vẫn đến** (`--limit 6000`; bằng chứng:
`evidence/grafana_consumer_rt_stopped.png`, `evidence/grafana_consumer_rt_recovered.png`,
`evidence/logs_restart.txt`)

- Lag `consumer-rt` tăng từ 0 lên **3.308**, trong khi archiver vẫn theo kịp; ô "targets up" của `consumer-rt`
  chuyển sang đỏ.
- Khi khởi động lại, consumer ghi log offset sẽ đọc tiếp cho từng partition (5.557, 5.158, 5.630), **đúng bằng**
  `CURRENT-OFFSET` mà `kafka-consumer-groups.sh --describe` cho thấy trong lúc consumer dừng.
- Lag về 0 và SQLite có đúng **6.000** dòng: không mất, không đếm trùng.

**Kịch bản 3: sự kiện lỗi** (bằng chứng: `evidence/logs_bad_event.txt`)

Một sự kiện thiếu trường được gửi vào `transaction-events[0]@5482`. Cùng địa chỉ đó xuất hiện ở ba nơi: log của
`consumer-rt` (`Invalid event at transaction-events[0]@5482, sent to dead-letter: missing envelope fields: …`), log
của archiver (`not archived`), và bản ghi trong `dead-letter-events` (`source_partition: 0`, `source_offset: 5482`,
kèm nguyên văn sự kiện). Bộ đếm `consumer_rt_events_total{result="invalid"}` tăng lên 1 và consumer vẫn tiếp tục xử
lý các sự kiện sau. Trong bài kiểm thử độ tin cậy, cả 100 sự kiện lỗi đều đi theo đúng đường này.

### 6.3 Đối soát realtime và lịch sử

Trên tập 10.000 sự kiện, `reconcile --all-windows` cho kết quả khớp tuyệt đối ở cả 20 cửa sổ 1 phút và 10 cửa sổ
5 phút, theo từng loại giao dịch, cả số giao dịch lẫn tổng tiền (1.035.466.899,49), đúng bằng tổng tính trực tiếp từ
file CSV (mục 2.2). Hai luồng dùng hai công nghệ lưu trữ khác nhau (SQLite với số thực và ClickHouse với
`Decimal`) nhưng cho cùng kết quả đến từng xu. Trong kịch bản 1, chế độ mặc định (có mốc cắt) cũng khớp ở 38 cửa sổ
1 phút và 33 cửa sổ 5 phút, ngay sau khi archiver khởi động lại và chưa đuổi kịp: mốc cắt chỉ so các cửa sổ mà cả hai luồng đã có đủ.

### 6.4 Truy vấn báo cáo trên ClickHouse

Toàn bộ kết quả: `evidence/clickhouse_queries.txt`. Một số điểm đáng chú ý:

| Loại | Số giao dịch | Tổng tiền | Tỉ trọng tiền |
|---|---|---|---|
| TRANSFER | 921 | 434.393.811,92 | 41,95% |
| CASH_IN | 1.949 | 327.512.868,82 | 31,62% |
| CASH_OUT | 1.321 | 229.203.200,82 | 22,13% |
| PAYMENT | 5.465 | 43.126.669,69 | 4,16% |
| DEBIT | 344 | 1.230.348,24 | 0,11% |

- PAYMENT chiếm 55% số giao dịch nhưng chỉ 4% số tiền; TRANSFER chỉ 9% số giao dịch nhưng chiếm 42% số tiền.
  Đếm số giao dịch và cộng số tiền cho hai bức tranh rất khác nhau.
- Theo step, hoạt động cao nhất ở step 1 (2.708 giao dịch) và step 7 (2.836), thấp nhất ở step 3 đến 5 (khoảng
  550 đến 670), giống chu kỳ ngày đêm.
- Tài khoản nhận nổi bật nhất (`C985934102`) nhận 62 giao dịch trong cả 7 step, trong đó 32 giao dịch trong một step.
- Có 138 cảnh báo (64 `large_amount`, 23 `balance_mismatch`, 51 `velocity`), trong đó 76 cảnh báo ở step 1, chủ yếu
  là velocity. Số cảnh báo theo luật trên ClickHouse **trùng khớp** với SQLite, dù hai bên tính độc lập (Python và
  SQL).

### 6.5 Cảnh báo so với nhãn gian lận

| Luật | Cảnh báo | Trúng giao dịch gian lận | Precision | Recall |
|---|---|---|---|---|
| `large_amount` | 64 | 6 | 9,4% | 8,8% |
| `balance_mismatch` | 23 | 0 | 0% | 0% |
| `velocity` | 51 | 0 | 0% | 0% |
| Bất kỳ luật nào | 133 sự kiện | 6 | 4,5% | 8,8% |

(133 sự kiện vì 5 sự kiện vi phạm hai luật cùng lúc. Recall tính trên 68 giao dịch gian lận.)

- `large_amount` có precision 9,4%, gấp khoảng **14 lần** tỉ lệ gian lận nền (0,68%): luật có giá trị sàng lọc,
  nhưng phần lớn cảnh báo vẫn là giao dịch bình thường.
- `velocity` và `balance_mismatch` không trúng giao dịch gian lận nào. Điều này phù hợp với cách PaySim sinh gian lận:
  kẻ gian chiếm tài khoản, chuyển toàn bộ số dư (TRANSFER) rồi rút ra (CASH_OUT). Đây là hai giao dịch lớn, không
  phải nhiều giao dịch nhỏ đến cùng một người nhận, và số dư vẫn được ghi đúng.
- Vì vậy hai luật này nên được xem là luật **chất lượng dữ liệu và vận hành** (phát hiện số dư bất thường, tài khoản
  nhận quá bận), không phải luật phát hiện gian lận. Đây là kết quả trung thực của việc không dùng `isFraud` làm
  đầu vào.

## 7. Hạn chế và bài học

### 7.1 Lỗi do bài kiểm thử độ tin cậy tìm ra

Lần chạy đầu tiên của `tests/reliability_test.sh` hết thời gian chờ và báo thất bại: lag của archiver dừng ở **1** và không bao giờ về 0. Nguyên nhân là sự kiện cuối cùng của dòng dữ liệu là một sự kiện lỗi (sự kiện thứ 10.000 kéo theo một sự kiện lỗi). Archiver bỏ qua sự kiện lỗi, nhưng chỉ commit offset khi có bản ghi để ghi ra lake. Lô cuối cùng rỗng, nên offset của sự kiện lỗi không bao giờ được commit.

Cách sửa: archiver đếm mọi message đã đọc kể từ lần commit trước (hợp lệ hay không), và khi lô đến hạn thì commit kể
cả khi không có gì để ghi (log `Archived 0 events in 0 files`). Một unit test mới tái hiện đúng trường hợp này. Nguyên
tắc rút ra: **commit những gì đã đọc, không chỉ những gì đã lưu**. Bỏ qua một message cũng là đã xử lý xong message đó.

Unit test trước đó không bắt được lỗi này vì chúng chỉ thử từng lô riêng lẻ; lỗi chỉ xuất hiện ở **cuối dòng dữ
liệu**, khi không còn sự kiện nào đến để kích hoạt lô tiếp theo. Đây là lý do cần cả unit test lẫn kiểm thử toàn hệ
thống.

### 7.2 Hạn chế

- **Dữ liệu nhỏ so với thực tế.** 10.000 dòng chỉ trải trên 7 step, và không tài khoản gửi nào xuất hiện hai lần, nên
  đảm bảo thứ tự theo `nameOrig` (mục 3.4) chưa thật sự được kiểm chứng trên dữ liệu này.
- **Một instance `consumer-rt`.** Trạng thái đếm của luật velocity theo người nhận, trong khi topic được chia theo người
  gửi. Muốn chạy nhiều instance, cần chia trạng thái theo người nhận (ví dụ một topic trung gian có key `nameDest`).
- **Một broker Kafka, replication factor 1.** Hệ thống chịu được lỗi của consumer, nhưng không chịu được lỗi của
  broker. Môi trường thật cần ít nhất 3 broker và `min.insync.replicas = 2`.
- **Tiền lưu bằng số thực trong SQLite.** Đối soát khớp vì cả hai bên được làm tròn đến 2 chữ số; với khối lượng lớn
  hơn nên lưu số nguyên theo xu, giống `Decimal(18, 2)` bên ClickHouse.
- **Cửa sổ theo thời gian replay.** Cửa sổ realtime dùng `producer_time`, không xử lý sự kiện đến muộn. Với dữ liệu có
  thời gian nghiệp vụ chi tiết, nên dùng `event_time` kèm watermark.
- **Luật cảnh báo đơn giản.** Ngưỡng cố định (phân vị 99%), precision tốt nhất chỉ 9,4%, và hai luật không trúng gian
  lận nào (mục 6.5). Hướng tốt hơn là luật dựa trên chuỗi giao dịch, ví dụ TRANSFER rút hết số dư rồi CASH_OUT ngay
  sau đó.
- **Dead-letter chỉ để điều tra.** Chưa có công cụ sửa và gửi lại sự kiện từ `dead-letter-events`.
- **Bronze tăng theo mỗi lần replay** và loader liệt kê toàn bộ lake mỗi 15 giây. Với hàng triệu file, cần chính sách
  lưu giữ và một danh sách file đã nạp có chỉ mục.
- **Giám sát chưa có cảnh báo tự động.** Grafana hiển thị lag và độ trễ, nhưng chưa có luật cảnh báo (Alertmanager)
  khi lag vượt ngưỡng. Archiver chỉ được giám sát qua lag và health check, loader chỉ qua health check; cả hai chưa có metrics riêng. Biểu đồ dùng `rate[1m]` nên làm mượt các đỉnh ngắn, và p95 độ trễ có một đỉnh nhỏ lúc consumer vừa khởi động.

### 7.3 Bài học

- **Thiết kế khóa idempotent ngay từ đầu.** Vì `event_id` ổn định có từ simulator, mọi nơi ghi (SQLite, silver, cảnh
  báo) đều loại bản trùng dễ dàng, và at-least-once trở thành lựa chọn an toàn thay vì rủi ro.
- **Đối soát phải hiểu ngữ nghĩa của từng luồng.** So sánh bronze trực tiếp với SQLite sẽ sai khi có bản trùng; phải
  đếm theo lần thấy đầu tiên, và chỉ so các cửa sổ đã đóng.
- **Đo lag ở broker, không ở consumer.** Một consumer đã chết không thể tự báo cáo lag của nó.
- **Một kịch bản cố định và tự kiểm tra** (exit code 0 hoặc 1) đáng giá hơn nhiều lần thử bằng tay: nó tìm ra lỗi ở
  mục 7.1, và chạy lại được sau khi sửa.
- **Chạy lại từ máy sạch** phát hiện những bước README mà người viết đã quen đến mức quên ghi lại.

## Phụ lục: Danh mục bằng chứng

Tất cả nằm trong `docs/evidence/`. Cách tạo lại từng file được mô tả trong README.

| File | Nội dung | Mục |
|---|---|---|
| `reliability_test.txt` | Output đầy đủ của bài kiểm thử độ tin cậy, bảng kết quả, `RESULT: PASS` | 5.2, 6.1 |
| `grafana_reliability_test.png` | Grafana trong bài kiểm thử độ tin cậy | 6.1 |
| `grafana_normal_traffic.png` | Grafana khi chạy bình thường | 4.6 |
| `failure_archiver.txt` | Số đếm trước, trong, sau khi dừng archiver; log khởi động lại; kết quả đối soát | 6.2 |
| `grafana_archiver_stopped.png`, `grafana_archiver_recovered.png` | Lag archiver tăng và trở về 0 | 6.2 |
| `grafana_consumer_rt_stopped.png`, `grafana_consumer_rt_recovered.png` | Lag `consumer-rt` tăng và trở về 0 | 6.2 |
| `logs_restart.txt` | Offset đã commit lúc dừng và offset tiếp tục trong log khi khởi động lại | 6.2 |
| `logs_bad_event.txt` | Truy vết một sự kiện lỗi qua log, dead-letter và metrics | 6.2 |
| `reconcile_kpi.txt` | Kết quả đối soát trên tập 10.000 sự kiện | 6.3 |
| `clickhouse_queries.txt` | Kết quả 5 truy vấn báo cáo | 6.4, 6.5 |
| `streamlit_dashboard.png` | Dashboard nghiệp vụ: 4 chỉ số, biểu đồ theo cửa sổ, tỉ trọng theo loại | 4.5 |
| `data_samples.txt` | Mẫu dữ liệu ở mọi nơi lưu trữ: file trên lake, bronze, SQLite, risk-alerts, dead-letter | 4.2 đến 4.4 |
| `unit_tests.txt` | Output của pytest (103 test) và ruff | 5.1 |
| `compose_health.txt` | Trạng thái và health check của mọi service | 3.6 |