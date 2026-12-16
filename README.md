# Capstone Day 28 · Trợ lý dữ liệu nội bộ (vin-day28)

Nền tảng **trợ lý dữ liệu nội bộ** chạy hoàn toàn bằng Docker Compose (22 service chạy nền + 3 init container) dành cho nhà phân phối thiết bị văn phòng: trả lời tiếng Việt dựa trên dữ liệu thật (CRM/ERP → Debezium CDC → Kafka → Delta Lakehouse trên MinIO → Airflow → Gold & Qdrant RAG), kiểm soát phân quyền JWT 2 lớp, duyệt người (Human-in-the-Loop) trước khi ghi ERP, sandbox Python cứng hóa không mạng, A2A Research Agent, và giám sát đầy đủ bằng Prometheus + Grafana + Langfuse.

![Tổng quan kiến trúc](assets/diagrams/overview.png)

---

## Khởi chạy từ máy trống (≤ 10 lệnh)

> Yêu cầu máy: Docker Desktop (Docker Compose v2), Python 3.11+, Git, `make` (Linux/macOS/WSL/Git Bash — trên PowerShell có thể chạy trực tiếp các lệnh tương đương bên dưới), RAM cấp cho Docker ≥ 8 GiB (khuyến nghị 12 GiB), 40 GiB đĩa trống.

### Cách 1: Dùng `Makefile` (Linux / macOS / WSL / Git Bash)
```bash
git clone <link-repo-cong-khai> && cd <thu-muc-repo>
cat > .llm.env <<'EOF'
LLM_MODEL=openai/gpt-4.1
LLM_API_KEY=<nhap-api-key-cua-ban>
EOF
chmod 600 .llm.env
make up        # tự sinh .env, tải model embedding 384d, seed DB, dựng 22 container & chờ healthy
make status    # kiểm tra trạng thái tất cả container
make verify    # kiểm chứng từng chặng CP1, CP2, CP3, CP4, CP6
make test      # chạy bộ chấp nhận 10 case + kiểm tra trace Langfuse & log sạch bí mật
```

### Cách 2: PowerShell trên Windows (không cần cài `make`)
```powershell
# 1. Tạo .llm.env (đã gitignore, KHÔNG commit)
"LLM_MODEL=openai/gpt-4.1`nLLM_API_KEY=<nhap-api-key-cua-ban>`n" | Set-Content -NoNewline -Encoding UTF8 .llm.env

# 2. Sinh bí mật nội bộ (.env) & tải mô hình embedding 384 chiều vào ./models/
python scripts/init-env.py
python scripts/download-models.py

# 3. Dựng Core + tạo LiteLLM virtual keys + nạp dữ liệu mẫu xác định
docker compose -p vin-day28 --profile core up -d --build
python scripts/wait-ready.py --stage core --timeout 360
python scripts/provision-litellm-keys.py
python scripts/seed_data.py

# 4. Dựng đủ toàn bộ 22 service & chờ sẵn sàng
docker compose -p vin-day28 --profile core --profile data --profile agents --profile observability up -d --build
python scripts/wait-ready.py --stage all --timeout 360

# 5. Chạy bộ kiểm thử chấp nhận 10 case
python tests/test_acceptance.py --require-langfuse
```

*Lưu ý:* Hỗ trợ đổi nhà cung cấp/model linh hoạt qua `.llm.env` (`LLM_MODEL` và `LLM_API_KEY`, ví dụ `openai/gpt-4.1`, `openai/gpt-4o-mini`, `openrouter/anthropic/claude-3.5-haiku`...). Chạy lại `make up` trên hệ đang chạy hoàn toàn idempotent.

---

## Bảng cổng dịch vụ (chỉ bind `127.0.0.1`)

| Cổng (`127.0.0.1`) | Service | Vai trò |
|---|---|---|
| `28101` | `agent-api` | FastAPI + LangGraph ReAct Agent, Postgres checkpoint, HITL, `/auth/login`, `/chat`, `/chat/resume`, `/tools/call`, `/sandbox/probe` |
| `28102` | `airflow-webserver` | Giao diện Airflow (`LocalExecutor`, 2 DAG: `cdc_lakehouse` 1 phút, `docs_rag_pipeline` 10 phút) |
| `28103` / `28104` | `minio` (`pgsty/minio`) | S3 API & Web Console (3 bucket: `lake`, `artifacts`, `langfuse`) |
| `28105` | `grafana` | Dashboard quan sát SLO (14 panel đã provision sẵn) |
| `28106` | `prometheus` | Thu thập metrics 10/10 target + 7 SLO recording/alert rules |
| `28107` | `qdrant` | Vector DB collection `docs` (384 chiều cosine, lọc RBAC `min_role` trực tiếp trong truy vấn) |
| `28108` | `litellm` | LLM Gateway (alias `llm`, `embed`, `/mcp`, `/metrics/`, virtual keys có ngân sách) |
| `28109` | `langfuse-web` | Tracing UI (`agent-chat` nối span `CHAT`, `tool:*` và `litellm:agent-api` bằng W3C `traceparent`) |
| `28111` | `research-agent` | A2A JSON-RPC server (`/.well-known/agent-card.json` công khai, `POST /` yêu cầu `A2A_TOKEN`) |
| `28112` | `mcp-data` | Streamable HTTP `/mcp`: `describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage` |
| `28113` | `mcp-knowledge` | Streamable HTTP `/mcp`: `search_documents`, `get_document` |
| `28114` | `mcp-actions` | Streamable HTTP `/mcp`: `create_credit_request` (idempotent, chỉ `analyst`/`admin`) |
| `28115` | `connect` | Debezium PostgreSQL CDC Connect REST API (`vin-pg-cdc` → 3 topic `vin.*`) |
| `28116` | `pipeline` | Lakehouse FastAPI + DuckDB + Delta Lake + ODCS Data Contract (24 checks) + OpenLineage |
| *(nội bộ)* | `postgres`, `kafka`, `vllm-embedding`, `sandbox-runner`, `airflow-scheduler`, `clickhouse`, `redis`, `langfuse-worker` | Không mở cổng host (`vllm-embedding` trên mạng `models` nội bộ offline; `sandbox-runner` trên `sandbox-net`) |

---

## Các mục tiêu `Makefile`
- `make models` — tải mô hình `paraphrase-multilingual-MiniLM-L12-v2` (384 chiều) vào `./models/` một lần.
- `make up` — khởi động idempotent toàn bộ 22 container theo đúng thứ tự phụ thuộc và chờ sẵn sàng.
- `make status` — xem trạng thái toàn bộ container.
- `make verify` — chạy lần lượt bộ kiểm chứng từng chặng CP1, CP2, CP3, CP4, CP6.
- `make test` — chạy đủ 10 case chấp nhận ([tests/ACCEPTANCE.md](tests/ACCEPTANCE.md)) + kiểm tra Langfuse trace & quét log bí mật.
- `make stop` — tạm dừng toàn bộ container.

---

## Tài liệu, bằng chứng & thành viên
- **Báo cáo tổng kết:** [submission/REPORT.md](submission/REPORT.md)
- **Định nghĩa chỉ số Gold:** [docs/GOLD-DEFINITION.md](docs/GOLD-DEFINITION.md)
- **Hợp đồng dữ liệu (ODCS YAML):** [contracts/day28-contract.yaml](contracts/day28-contract.yaml)
- **Bằng chứng kiểm chứng thực tế:** [evidence/](evidence/) (`cp1-core.txt`, `cp2-cdc.txt`, `cp3-lakehouse.txt`, `cp4-mcp-a2a.txt`, `cp5-agent.txt`, `cp6-obs.txt`, `cp7-test-run1/2/3.txt`)
- **Thành viên & phân vai:** [TEAM.md](TEAM.md)
