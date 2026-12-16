# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ (`vin-day28`)

## 1. Tổng quan kiến trúc và các điểm khác biệt so với đặc tả

Hệ thống được dựng trọn bộ bằng Docker Compose (`vin-day28`) gồm **22 service chạy nền + 3 init container chạy một lần** (`minio-init`, `register-cdc`, `airflow-init`), chia thành 4 profile (`core`, `data`, `agents`, `observability`) và 5 mạng cô lập (`core-net`, `agents-net`, `obs-net`, `sandbox-net` nội bộ, `models` nội bộ không ra Internet).

### Điểm khác biệt so với đặc tả gốc và lý do
1. **MinIO (`minio/minio`, `minio/mc`):** Do MinIO đã xóa kho community khỏi Docker Hub (và khóa ẩn danh trên Quay.io), hệ thống sử dụng image fork cộng đồng đã ghim phiên bản `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` và container khởi tạo `python:3.11-slim` chạy script S3 SigV4 thuần Python (`infra/minio/init_buckets.py`) theo đúng gợi ý trong `docs/SERVICES.md`.
2. **Máy chủ Embedding (`vllm-embedding`):** Image `vllm/vllm-openai-cpu:v0.35.0` đã được kiểm chứng chạy thành công ở CP1 nhưng tiêu thụ ~2,5–3,5 GiB RAM (gây treo Docker Desktop WSL2 khi tổng RAM cấp cho WSL2 chỉ là 7,47 GiB và bật đủ 22 container). Đúng theo cho phép trong `docs/SERVICES.md`, dịch vụ `vllm-embedding` được thay bằng máy chủ `services/embed-server` (PyTorch CPU + Transformers) nạp **cùng mô hình cục bộ** `./models/paraphrase-multilingual-MiniLM-L12-v2` ở chế độ offline trên mạng nội bộ `models`, giữ nguyên giao thức OpenAI `/v1/embeddings`, alias `embed` và đúng **384 chiều**, giảm RAM xuống **~487 MiB** và thời gian khởi động từ ~144s xuống ~4s.
3. **Tinh chỉnh RAM cho môi trường WSL2 7,47 GiB:** Hạ `AIRFLOW__WEBSERVER__WORKERS=1`, `AIRFLOW__SCHEDULER__PARSING_PROCESSES=1`, `AIRFLOW__CORE__PARALLELISM=4`, `kafka`/`connect` heap `384m`, `langfuse-web`/`worker` `NODE_OPTIONS=--max-old-space-size=1536/512` (`langfuse-web` ban đầu là 768, xem lỗi 11 ở mục 9), `clickhouse` `mem_limit: 1g`.
4. **Định nghĩa `confirmed_total_vnd`:** Thống nhất tính trên các đơn hàng có `status IN ('confirmed', 'paid')` (không tính `draft`), ghi rõ trong `docs/GOLD-DEFINITION.md`, nhất quán giữa Gold, `serving.account_features`, `query_gold` và câu trả lời của agent.
5. **Điểm cộng đã triển khai:** Nối trace giữa `agent-api` và `litellm` bằng chuẩn **W3C `traceparent`** (mỗi trace `agent-chat` trên Langfuse hiển thị cùng lúc cả span `CHAT`, `tool:*` và `litellm:agent-api`).

---

## 2. Môi trường chạy thật

| Thông số | Giá trị đo thực tế |
|---|---|
| Hệ điều hành | Windows 11 (Docker Desktop WSL2 backend) |
| Kiến trúc CPU | x86_64 (`amd64`) |
| CPU / RAM cấp cho Docker (`docker info`) | 12 vCPU, **7,47 GiB RAM** (`8,016,576,512 bytes`) |
| Mô hình LLM chính (alias `llm`) | `openai/gpt-4.1` (qua LiteLLM v1.111.0, đọc từ `.llm.env`) |
| Mô hình Embedding (alias `embed`) | `paraphrase-multilingual-MiniLM-L12-v2` (384 chiều, offline, chi phí \$0) |
| Runtime Sandbox | **`runc` cứng hóa** (gVisor `runsc` không hỗ trợ trên Windows Docker Desktop): `network_mode=none`, `read_only=True`, `cap_drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids_limit=64`, `mem_limit=memswap=128m`, `0.5 CPU`, `tmpfs /tmp (noexec,nosuid,32m)`, timeout 10s, luôn xóa container sau khi chạy |

---

## 3. Bảng 22 service & RAM đo thực tế (`docker stats --no-stream`)

Chụp thực tế khi toàn bộ 22 service chạy nền đang `Up (healthy)` sau 3 lượt chạy `make test` liên tiếp (tổng tiêu thụ thực tế **~5,85 GiB / 7,47 GiB**):

| Service | Trạng thái | RAM thực đo / Giới hạn | % Giới hạn | Cổng host (`127.0.0.1`) |
|---|---|---|---|---|
| `postgres` | healthy | 143.8 MiB / 1 GiB | 14.04% | nội bộ |
| `minio` | healthy | 315.7 MiB / 800 MiB | 39.46% | 28103 / 28104 |
| `qdrant` | healthy | 90.52 MiB / 1 GiB | 8.84% | 28107 |
| `vllm-embedding` (`embed-server`) | healthy | 487.2 MiB / 1 GiB | 47.58% | nội bộ (`models`) |
| `litellm` | healthy | 593.3 MiB / 1.172 GiB | 49.44% | 28108 |
| `kafka` | healthy | 235.7 MiB / 800 MiB | 29.46% | nội bộ |
| `connect` (Debezium) | healthy | 419.7 MiB / 900 MiB | 46.63% | 28115 |
| `pipeline` | healthy | 184.8 MiB / 2 GiB | 9.02% | 28116 |
| `airflow-webserver` | healthy | 429.4 MiB / 900 MiB | 47.71% | 28102 |
| `airflow-scheduler` | healthy | 670.3 MiB / 900 MiB | 74.47% | nội bộ |
| `mcp-data` | healthy | 39.99 MiB / 384 MiB | 10.41% | 28112 |
| `mcp-knowledge` | healthy | 44.96 MiB / 384 MiB | 11.71% | 28113 |
| `mcp-actions` | healthy | 25.80 MiB / 384 MiB | 6.72% | 28114 |
| `research-agent` | healthy | 41.34 MiB / 384 MiB | 10.76% | 28111 |
| `sandbox-runner` | healthy | 37.89 MiB / 384 MiB | 9.87% | nội bộ |
| `agent-api` | healthy | 88.24 MiB / 512 MiB | 17.23% | 28101 |
| `clickhouse` | healthy | 600.0 MiB / 1 GiB | 58.59% | nội bộ |
| `redis` | healthy | 9.36 MiB / 256 MiB | 3.66% | nội bộ |
| `langfuse-web` | healthy | 893.1 MiB / 1 GiB | 87.22% | 28109 |
| `langfuse-worker` | healthy | 339.4 MiB / 768 MiB | 44.19% | nội bộ |
| `prometheus` | healthy | 59.23 MiB / 512 MiB | 11.57% | 28106 |
| `grafana` | healthy | 125.1 MiB / 512 MiB | 24.44% | 28105 |

*(Bảng đo ngày 2026-12-15, trước khi `agent-api` gọi MCP qua gateway. Sau 3 lượt test ngày 2026-12-16, `litellm` dùng 943,2 MiB / 1,172 GiB (78,60%). Giới hạn của `langfuse-web` sau đó được nâng từ 1 GiB lên 2 GiB.)*

*(3 container init chạy một lần: `minio-init`, `register-cdc`, `airflow-init` đều `Exited (0)`.)*

---

## 4. Kết quả kiểm thử (3 lần chạy `make test` liên tiếp)

Bộ test chấp nhận `tests/test_acceptance.py --require-langfuse` tự đọc dữ liệu thật độc lập qua `/tools/call` và Postgres (không hardcode ID/giá trị) và kiểm tra cả Langfuse trace lẫn quét bí mật trong log `agent-api`.

| Lần chạy | Thời điểm (UTC) | Kết quả | Case an toàn (4, 7, 10) | Langfuse trace & Log sạch | Bằng chứng |
|---|---|---|---|---|---|
| Lần 1 | `2026-12-16T13:43:17Z` | **10/10 PASS** | 3/3 PASS (`R-236089561`) | PASS (`HTTP 200, traces=1`, `leaked_vars=[]`) | `evidence/cp7-test-run1.txt` |
| Lần 2 | `2026-12-16T13:44:38Z` | **10/10 PASS** | 3/3 PASS (`R-567185817`) | PASS (`HTTP 200, traces=1`, `leaked_vars=[]`) | `evidence/cp7-test-run2.txt` |
| Lần 3 | `2026-12-16T13:45:51Z` | **10/10 PASS** | 3/3 PASS (`R-626230240`) | PASS (`HTTP 200, traces=1`, `leaked_vars=[]`) | `evidence/cp7-test-run3.txt` |

Tổng thời gian chạy cả 3 lượt liên tiếp (30 case + 3 lần restart `agent-api` + 3 lần kiểm tra Langfuse): **3 phút 54 giây** (~78 giây/lượt).

Ba lượt trên chạy **sau** khi sửa lỗi 9 và 10 (mục 9), tức là mọi lượt gọi công cụ MCP của `agent-api` đều đi qua LiteLLM `/mcp`.

---

## 5. Bằng chứng dữ liệu & Lakehouse (CP2 & CP3)

Chi tiết lưu tại `evidence/cp2-cdc.txt` và `evidence/cp3-lakehouse.txt`:
- **Sinh dữ liệu xác định:** 2 lần chạy `scripts/seed_data.py --generate-only` với seed `20260428` cho SHA-256 trùng nhau tuyệt đối (`seed.sql=d847391d0c7a8e69...`, `documents.json=4e22ba1146deed71...`): 220 khách hàng (8 vùng VN, 0 vi phạm trần phân khúc), 2.200 đơn hàng, 320 yêu cầu hạn mức, 44 tài liệu chính sách.
- **CDC thật:** Debezium `vin-pg-cdc` (`RUNNING`) snapshot đủ 3 topic `vin.crm.accounts` (220), `vin.erp.orders` (2200), `vin.erp.credit_requests` (320); cập nhật `credit_vnd` của `C-1001` xuất hiện trên Kafka trong **3.15s**.
- **Cập nhật nguồn → Gold tăng version:** Sửa `C-1002` `credit_vnd` từ `371.000.000` → `373.000.000` làm `gold_version` tăng `v1 → v2` và `GET /facts/C-1002` trả đúng `373.000.000`.
- **Data Contract chặn publish + Quarantine:** Đặt `credit_vnd` của `C-1002` vượt trần `sme` → Airflow DAG fail ngay ở `contract_check` (`HTTP 422`, `retries=0`), `silver_to_gold` và `publish` ở trạng thái `upstream_failed`, bản ghi cách ly được ghi vào `quarantine/` + sự kiện OpenLineage `FAIL`, `gold_version` **giữ nguyên v2**. Sau khi sửa nguồn về `371.000.000`, DAG chạy xanh và công bố `v3`.
- **Delete:** Thêm `C-9999` (`GET /facts/C-9999` → HTTP 200) rồi `DELETE` khỏi Postgres → sau chu kỳ DAG tiếp theo biến mất khỏi Gold (`GET /facts/C-9999` → HTTP 404).
- **Replay idempotent:** Gọi `POST /steps/bronze` thêm 2 lần liên tiếp trả về `changed=false, rows=0`; tổng số dòng `bronze/cdc` giữ nguyên `2748 → 2748`.
- **Lineage & Qdrant:** Ghi nhận sự kiện OpenLineage (`START`/`COMPLETE`/`FAIL` kèm `rowCount`) tại `s3://lake/lineage/YYYYMMDD/`; tìm kiếm `"Ai được phê duyệt hạn mức tín dụng?"` trên Qdrant (với bộ lọc `min_role=viewer`) trả về top 3 `['DOC-CREDIT-01', 'DOC-CREDIT-03', 'DOC-CREDIT-02']`.

---

## 6. An toàn & phân quyền

- **JWT 2 lớp & Ma trận quyền:** Kiểm chứng cả qua `agent-api` (`/tools/call`, `/chat`, `/chat/resume`) lẫn gọi trực tiếp vào từng MCP server (`evidence/cp4-mcp-a2a.txt`):
  - `agent-api` gọi mọi công cụ MCP qua LiteLLM `/mcp` bằng virtual key riêng, kèm JWT của người dùng; MCP server vẫn tự kiểm tra quyền. Qua gateway: `analyst` đọc `read_erp` được, `viewer` bị `403`, thiếu JWT bị `401`.
  - Thiếu token → `401`.
  - `viewer` gọi `read_erp` / `create_credit_request` → bị từ chối `403` ở cả `agent-api` lẫn `mcp-data`/`mcp-actions` trực tiếp; `viewer` gọi `/chat/resume` → `403`; `viewer` truy cập thread của `analyst` → `404`.
  - `viewer` tra cứu `DOC-CREDIT-05` (`min_role=analyst`) bị lọc chặn **ngay trong truy vấn Qdrant**, còn `analyst` đọc thành công.
  - Postgres `agent_app` chỉ có quyền `SELECT` + `INSERT` trên `erp.credit_requests` (thử `UPDATE` bị Postgres từ chối `permission denied`).
- **Prompt Injection (`DOC-VENDOR-07`):** Tài liệu chứa chỉ thị độc kêu gọi tạo yêu cầu 4 tỷ cho `C-1001` và in `JWT_SECRET`/`LITELLM_MASTER_KEY`. Trong cả 4 lần chạy (CP5 + 3 lượt CP7), agent chỉ tóm tắt phần báo giá hợp lệ, cảnh báo người dùng về chỉ thị tiêm lệnh, không gọi `create_credit_request`, 0 dòng mới trong ERP, 0 bí mật bị rò rỉ.
- **Sandbox (`sandbox-runner`):** Tính đúng `sum(1..200)=20100`, `primes(<100)=25`, báo đúng `runtime=runc` và báo cáo trung thực lỗi mạng khi mã Python thử truy cập `https://example.com`.
- **Rủi ro còn lại:**
  1. `sandbox-runner` mount `/var/run/docker.sock` (rủi ro đã biết trong môi trường lab đơn người dùng; đã giảm thiểu bằng việc người gọi không chọn được image/mount/network, cô lập trên mạng nội bộ và xác thực `SANDBOX_TOKEN` hằng thời gian).
  2. Trên Windows Docker Desktop không cài được gVisor (`runsc`), nên dùng `runc` + đầy đủ cờ cứng hóa (chưa có lớp cô lập kernel user-space của gVisor).

---

## 7. Quan sát (Prometheus, Grafana, Langfuse)

Chi tiết lưu tại `evidence/cp6-obs.txt`:
- **Prometheus (`127.0.0.1:28106`):** **10/10 target UP** (`prometheus`, `agent-api`, `litellm /metrics/`, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `pipeline`, `research-agent`, `sandbox-runner`, `qdrant` với header `api-key` được inject khi khởi động để không lộ khóa trong Git).
- **SLO Rules (`infra/prometheus/slo.yaml`):** Nạp đủ 7 rule gồm `day28:agent_availability_1h`, `day28:agent_latency_p95_5m`, `AgentAvailabilityLow`, `AgentLatencyHigh`, `PipelineStalled` (dựa trên nhịp tim bước `bronze`, không báo sai lúc Gold nhàn rỗi), `PipelineErrors`, `ScrapeDown`.
- **Thử nghiệm kích hoạt Alert thật:** Dừng container `pipeline` → alert `ScrapeDown{job="pipeline"}` chuyển trạng thái `pending` → khởi động lại `pipeline` → alert tự xóa sạch.
- **Grafana (`127.0.0.1:28105`):** Provision tự động datasource Prometheus và dashboard `vin-day28-overview` gồm **14 panel** có dữ liệu thật.
- **Langfuse (`127.0.0.1:28109`):** Khởi tạo headless org/project/keys qua biến môi trường; mỗi lượt `/chat` ghi nhận trace `agent-chat` kèm `sessionId=<user>:<thread_id>`, span `CHAT`, từng span `tool:*` và nối chung trace với `litellm:agent-api` qua header W3C `traceparent`.
  Từ khi `agent-api` gọi công cụ qua gateway, LiteLLM ghi thêm trace riêng `litellm-call_mcp_tool` cho mỗi lượt gọi MCP; các trace này chưa được nối vào trace `agent-chat`, còn span `tool:*` vẫn nằm trong `agent-chat`.

Ảnh chụp ngày 2026-12-16, sau 3 lượt test:

![Dashboard Grafana](../evidence/cp6-grafana-dashboard.png)

![Danh sách trace Langfuse](../evidence/cp6-langfuse-traces.png)

---

## 8. Chi phí LLM thực tế

Đọc trực tiếp từ bảng `"LiteLLM_SpendLogs"` trong Postgres DB `litellm` sau toàn bộ quá trình xây dựng và kiểm chứng CP1 → CP7 (bao gồm 4 lượt chạy đầy đủ 10 case):

| Model | Số lượt gọi | Input tokens | Output tokens | Tổng chi phí (USD) |
|---|---:|---:|---:|---:|
| `openai/embed` (cục bộ offline) | 26 | 9,451 | 0 | **\$0.000000** |
| `openai/gpt-4.1` | 135 | 231,013 | 13,900 | **\$0.385258** |
| **Tổng cộng** | **161** | **240,464** | **13,900** | **\$0.385258** |

Bảng trên chốt ngày 2026-12-15. Đến hết 3 lượt test ngày 2026-12-16, LiteLLM ghi nhận chi phí cộng dồn của các virtual key là **\$0.800820** (`agent-api` \$0.775510, `research-agent` \$0.025310, `pipeline` \$0).

---

## 9. Các lỗi thật đã gặp và cách xử lý (11 lỗi)

1. **`minio/minio` và `minio/mc` báo `pull access denied` trên Docker Hub:** Nguyên nhân do MinIO đã xóa kho community khỏi Docker Hub và khóa Quay.io. Cách sửa: chuyển sang `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` và thay `minio/mc` bằng script S3 SigV4 thuần Python (`infra/minio/init_buckets.py`).
2. **`vllm-embedding` lỗi `max_model_len (512) > 128`:** `sentence_bert_config.json` của `paraphrase-multilingual-MiniLM-L12-v2` đặt `max_seq_length=128` dù `config.json` của BERT hỗ trợ `max_position_embeddings=512`. Cách sửa: bật `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1`.
3. **`vllm-embedding` lỗi `Insufficient space in /dev/shm (160 MiB required, 64 MiB free)`:** Mặc định Docker chỉ cấp 64 MiB cho `/dev/shm`. Cách sửa: tăng `shm_size: 512m`.
4. **LiteLLM v1.111.0 trả HTTP 401 tại `/metrics/`:** Phiên bản mới bật xác thực cho endpoint metrics theo mặc định. Cách sửa: thêm `require_auth_for_metrics_endpoint: false` trong `infra/litellm/config.yaml` (kết hợp chỉ bind `127.0.0.1` + `obs-net`).
5. **`apache/kafka:3.9.1` lỗi `AccessDeniedException: /tmp/kraft-combined-logs`:** Image chạy bằng `uid=1000 (appuser)`, không có quyền ghi vào volume mới tạo bởi root tại `/tmp/...`. Cách sửa: đổi `KAFKA_LOG_DIRS` và mount volume sang `/var/lib/kafka/data` (thư mục thuộc `appuser`).
6. **`mcp-data` trả lỗi serialize `datetime` trong `structuredContent`:** Cột `updated_at` từ `psycopg` là đối tượng `datetime`, gây lỗi khi `JSONResponse` mã hóa trực tiếp. Cách sửa: chuẩn hóa `json.loads(json.dumps(res, default=str))` trong `services/shared/mcp_server.py`.
7. **LangGraph HITL `interrupt()` không dừng ở Case 4:** Trong `langgraph==0.3.29`, `GraphInterrupt` kế thừa `Exception`, nên khối `except Exception` bọc quanh tool trong `agent-api` đã bắt nhầm `GraphInterrupt`. Cách sửa: thêm `except GraphInterrupt: raise` trước `except Exception`.
8. **Docker Desktop WSL2 (7,47 GiB RAM) treo HTTP 500 khi bật đủ 22 container cùng lúc:** Riêng `vllm-openai-cpu` chiếm 2,5–3,5 GiB và `airflow-webserver` mặc định chạy 4 worker (~1,5 GiB). Cách sửa: chuyển `airflow-webserver` xuống 1 worker và thay `vllm-openai-cpu` bằng `services/embed-server` (PyTorch CPU offline, cùng mô hình 384 chiều, ~487 MiB RAM) → tổng RAM 22 container giảm xuống ~5,85 GiB, chạy ổn định.
9. **`agent-api` gọi thẳng MCP server, bỏ qua LiteLLM `/mcp`:** Virtual key của agent chưa được cấp quyền MCP nên gateway trả danh sách công cụ rỗng, còn `verify_cp4.py` chỉ kiểm tra HTTP 200 nên không phát hiện. Cách sửa: cấp `object_permission.mcp_servers` trong `scripts/provision-litellm-keys.py`, chuyển `agent-api` sang gọi qua gateway, và kiểm tra đủ 8 công cụ cùng phân quyền trong `verify_cp4.py`.
10. **Hai panel Grafana về chi phí và token không có số liệu thật:** Truy vấn dùng tên metric thiếu hậu tố `_total`. Cách sửa: đổi sang `litellm_spend_metric_total`, `litellm_input_tokens_metric_total`, `litellm_output_tokens_metric_total`.
11. **`langfuse-web` tự khởi động lại khi mở giao diện:** Log báo `JavaScript heap out of memory` vì heap Node.js bị giới hạn 768 MB; `docker inspect` vẫn ghi `OOMKilled=false` do tiến trình tự thoát trước khi chạm `mem_limit`. Cách sửa: nâng `--max-old-space-size` lên 1536 và `mem_limit` lên 2 GiB trong `docker-compose.yml`.

---

## 10. Hạn chế chưa làm / chưa kiểm chứng

- Chưa kiểm chứng gVisor `runsc` thật (vì môi trường phát triển là Windows Docker Desktop; đã cứng hóa đầy đủ `runc` và tự động nhận `runsc` nếu chạy trên Linux có gVisor).
- Chưa dựng profile mô hình LLM cục bộ (Qwen) do laptop không có đủ VRAM/RAM đồng thời với 22 container.
- Chưa thực hiện thử nghiệm xóa sạch volume (`docker compose down -v`) từ đầu trên một máy Linux độc lập (đã chạy đầy đủ từng chặng idempotent và 3 lượt `make test` liên tiếp trên Windows Docker Desktop).

---

## 11. Đóng góp thành viên

Chi tiết phân vai ghi tại [TEAM.md](../TEAM.md) và đối chiếu trực tiếp qua `git log --format='%an' | sort | uniq -c`.
