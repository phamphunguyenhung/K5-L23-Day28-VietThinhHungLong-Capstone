# Day 28 Capstone — Nền tảng Dữ liệu & Agent Doanh nghiệp (`VietThinhHungLong`)

[![Course](https://img.shields.io/badge/Class-K5--L2-blue.svg)](#thành-viên-nhóm)
[![Stack](https://img.shields.io/badge/Stack-Docker%20Compose%20%7C%20CDC%20%7C%20Delta%20Lake%20%7C%20LangGraph%20%7C%20MCP%20%7C%20A2A-green.svg)](#kiến-trúc-4-mặt-phẳng)

Hệ thống hợp nhất dữ liệu vận hành (PostgreSQL CRM/ERP -> Debezium CDC -> Kafka -> Airflow -> Delta Lakehouse trên MinIO -> Qdrant) và lớp AI Agent có kiểm soát (LiteLLM Gateway, 3 MCP servers, A2A Research Agent, LangGraph HITL checkpoint trên Postgres, Sandbox cô lập) cùng hệ thống quan sát toàn diện (Prometheus, Grafana, Langfuse).

---

## 1. Chạy từ máy trống (<= 10 lệnh)

Yêu cầu phần cứng tối thiểu: **Docker Desktop >= 12 GiB RAM, >= 6 CPU**, Python 3.11+ (cài `httpx`, `psycopg`, `pyyaml` nếu chạy bộ test từ host), Git, Make.

```bash
# 1. Clone repository
git clone https://github.com/phamphunguyenhung/K5-L23-Day28-VietThinhHungLong-Capstone.git
cd K5-L23-Day28-VietThinhHungLong-Capstone

# 2. Sinh file .env (tự động tạo các bí mật ngẫu nhiên >= 32 hex) & template .llm.env
make init-env

# 3. Điền API key mô hình của bạn vào .llm.env (LLM hỗ trợ tool calling, context >= 32k)
#    Ví dụ với OpenRouter / OpenAI / Anthropic:
cat << 'EOF' > .llm.env
LLM_API_KEY=your_provider_api_key_here
LLM_MODEL=openrouter/anthropic/claude-3.5-haiku
OPENROUTER_API_KEY=your_provider_api_key_here
EOF
chmod 600 .llm.env

# 4. Tải trước mô hình embedding đa ngôn ngữ 384 chiều về ./models (chỉ làm 1 lần)
make models

# 5. Khởi động toàn bộ 4 profiles (core, data, agents, observability) và chờ healthy
make up

# 6. Chạy bộ kiểm thử chấp nhận (10 cases)
make test
```

Các lệnh vận hành khác:
- `make status`: kiểm tra trạng thái container và endpoint.
- `make verify`: chạy kiểm tra healthcheck & trạng thái tổng hợp.
- `make stop`: dừng toàn bộ stack (`docker compose down`).
- `python scripts/demo_e2e.py`: chạy kịch bản demo end-to-end 12 bước.
- `python scripts/audit_submission.py`: tự kiểm tra điều kiện nộp bài trước khi push.

> **Lưu ý:** Giảng viên/người chấm chỉ cần tạo `.llm.env` với API key của mình (`LLM_API_KEY`, `LLM_MODEL` và biến key nhà cung cấp tương ứng nếu dùng LiteLLM), sau đó chạy `make models && make up && make test`. Không có bí mật thật nào được lưu trong repo.

---

## 2. Kiến trúc 4 mặt phẳng

| Mặt phẳng | Thành phần chính | Trách nhiệm |
|---|---|---|
| **1. Dữ liệu (Data Plane)** | `postgres` (pgvector, `wal_level=logical`), `kafka` (KRaft), `connect` (Debezium), `register-cdc`, `airflow-webserver`, `airflow-scheduler`, `pipeline` (FastAPI + DuckDB + Delta Lake), `minio`, `qdrant` | Sinh dữ liệu xác định, bắt CDC qua WAL -> Kafka -> Bronze/Silver/Gold (Delta trên MinIO), kiểm tra Data Contract (ODCS YAML, trả 422 khi vi phạm và giữ nguyên Gold cũ), ghi OpenLineage, publish `serving.account_features`, và đồng bộ tài liệu chính sách vào Qdrant qua LiteLLM `/v1/embeddings`. |
| **2. Agent (Agent Plane)** | `vllm-embedding` (mạng nội bộ `models`, offline), `litellm`, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `research-agent` (A2A), `sandbox-runner`, `agent-api` (LangGraph PostgresSaver) | Gateway hợp nhất LLM + Embedding (`embed`), phân quyền JWT 2 lớp (`agent-api` + từng MCP server), duyệt người dùng (HITL interrupt/resume cho `create_credit_request`), bộ nhớ hội thoại bền vững sau restart, thực thi Python trong sandbox cô lập, và điều phối tác vụ nghiên cứu qua giao thức A2A. |
| **3. Quan sát (Observability Plane)** | `prometheus`, `grafana`, `langfuse-web`, `langfuse-worker`, `clickhouse`, `redis` | Thu thập `/metrics` từ tất cả service, đánh giá SLO (dùng nhịp tim bước `bronze` để không báo sai khi nhàn rỗi), trực quan hóa trên Grafana và lưu trace LLM + tool call trên Langfuse. |
| **4. Hạ tầng (Infrastructure Plane)** | Docker Compose (`vin-day28`), 5 mạng (`core-net`, `agents-net`, `obs-net`, `sandbox-net`, `models`), volume bền vững | Tách biệt 4 profile (`core`, `data`, `agents`, `observability`), mọi cổng host bind `127.0.0.1`, mọi service đều có `mem_limit` và `healthcheck`. |

---

## 3. Bảng ánh xạ cổng (`127.0.0.1:28101–28116`)

Tất cả cổng xuất ra máy host đều bind **duy nhất `127.0.0.1`**:

| Cổng Host | Service | Giao thức / Endpoint chính | Profile |
|---|---|---|---|
| `127.0.0.1:28101` | `agent-api` | HTTP API (`/chat`, `/chat/resume`, `/tools/call`, `/health`, `/metrics`) | `agents` |
| `127.0.0.1:28102` | `airflow-webserver` | Airflow Web UI & REST API (`/health`) | `data` |
| `127.0.0.1:28103` | `minio` | S3 API (`lake`, `artifacts`, `langfuse`) | `core` |
| `127.0.0.1:28104` | `minio` | MinIO Console Web UI | `core` |
| `127.0.0.1:28105` | `grafana` | Grafana Dashboard (`/api/health`) | `observability` |
| `127.0.0.1:28106` | `prometheus` | Prometheus UI & Metrics | `observability` |
| `127.0.0.1:28107` | `qdrant` | Qdrant Vector DB REST API (yêu cầu `api-key`) | `core` |
| `127.0.0.1:28108` | `litellm` | LiteLLM Proxy (`/v1/chat/completions`, `/v1/embeddings`, `/health/liveliness`) | `agents` |
| `127.0.0.1:28109` | `langfuse-web` | Langfuse Tracing UI (`/api/public/health`) | `observability` |
| `127.0.0.1:28111` | `research-agent` | A2A JSON-RPC Server (`/.well-known/agent-card.json`, `/`) | `agents` |
| `127.0.0.1:28112` | `mcp-data` | MCP Streamable HTTP (`/mcp`, `/health`) | `agents` |
| `127.0.0.1:28113` | `mcp-knowledge` | MCP Streamable HTTP (`/mcp`, `/health`) | `agents` |
| `127.0.0.1:28114` | `mcp-actions` | MCP Streamable HTTP (`/mcp`, `/health`) | `agents` |
| `127.0.0.1:28115` | `connect` | Debezium Kafka Connect REST API (`/connectors`) | `data` |
| `127.0.0.1:28116` | `pipeline` | Pipeline FastAPI (`/steps/*`, `/publication`, `/facts/*`, `/tables`, `/metrics`) | `data` |

> Các service nội bộ không publish cổng ra host: `postgres`, `kafka`, `register-cdc`, `airflow-scheduler`, `vllm-embedding` (mạng `models` offline), `sandbox-runner` (`sandbox-net`), `clickhouse`, `redis`, `langfuse-worker`.

---

## 4. Quy ước nghiệp vụ & Dữ liệu

- **Định nghĩa `confirmed_total_vnd`:**
  Tổng `amount_vnd` của các đơn hàng trong `erp.orders` có trạng thái **`status IN ('confirmed', 'paid')`**. Định nghĩa này được áp dụng nhất quán giữa tầng Gold (`gold/account_facts`, `gold/region_summary`), bảng phục vụ `serving.account_features` trong Postgres, công cụ `query_gold`, và câu trả lời của AI Agent.
- **Trần hạn mức tín dụng theo phân khúc (`crm.accounts`):**
  - `sme`: tối đa `400.000.000` VND
  - `mid`: tối đa `2.000.000.000` VND
  - `enterprise`: tối đa `10.000.000.000` VND
- **Data Contract (ODCS YAML):** Định nghĩa tại `contracts/silver_contract.yaml` (>= 15 kiểm tra SQL trên Silver). Khi có vi phạm, `POST /steps/contract` trả `422`, Airflow task thất bại không retry, bản ghi lỗi được đưa vào `quarantine` và phiên bản Gold đang công bố giữ nguyên.

---

## 5. Thành viên nhóm (`VietThinhHungLong` · Lớp `K5-L2`)

| STT | Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---:|---|---|---|---|---|
| 1 | Trần Thành Hùng | 2A202603247 | `Hung-1812` | Data (Postgres, CDC, Lakehouse, Airflow, Qdrant) | Contract & Lineage |
| 2 | Bùi Văn Thịnh | 2A202604040 | `buivanthinhtxt-del` | Platform (Docker Compose, Makefile, secrets, profiles) | CI/CD & Healthchecks |
| 3 | Nguyễn Xuân Việt | 2A202604045 | `ngxuanviet` | Gateway/Tools (LiteLLM, JWT/RBAC, 3 MCP servers, A2A) | Security Audit |
| 4 | Trần Nguyễn Phi Long | 2A202604058 | `CybevisKeishaa` | Agent (Agent API, LangGraph memory, HITL, sandbox-runner) | Prompt & Red-team |
| 5 | Phạm Phú Nguyễn Hưng | 2A202604062 | `phamphunguyenhung` | Observability & Integration (Prometheus, Grafana, Langfuse, Acceptance, Report) | Team Orchestrator |

Xem thêm hướng dẫn cộng tác & quy trình PR/review tại [docs/COLLABORATION_GUIDE.md](docs/COLLABORATION_GUIDE.md) và báo cáo tổng kết tại [submission/REPORT.md](submission/REPORT.md).
