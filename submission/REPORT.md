# Báo cáo Nhóm `VietThinhHungLong` — Day 28 Capstone (`K5-L2`)

- **Repository:** https://github.com/phamphunguyenhung/K5-L23-Day28-VietThinhHungLong-Capstone
- **Trạng thái số đo thực thi:** `[PENDING_RUNTIME_MEASUREMENT]` — Tài liệu này ghi nhận đầy đủ kiến trúc, quyết định thiết kế, mô hình bảo mật và cấu hình đã triển khai; các bảng số đo runtime (`docker stats`, 3 lần `make test`, chi phí LLM, log CDC/SLO thực tế) sẽ được điền sau khi chạy stack Docker trực tiếp.

---

## 1. Tổng quan

### 1.1 Sơ đồ kiến trúc 4 mặt phẳng
Hệ thống được tổ chức thành 4 mặt phẳng trên Docker Compose project `vin-day28`:
1. **Mặt phẳng Dữ liệu (Data Plane):** `postgres` (`pgvector/pgvector:pg16`, bật `wal_level=logical`) -> `connect` (Debezium `3.2.0.Final`, publication `day28_publication`) -> `kafka` (KRaft `3.9.1`) -> `airflow-webserver` & `airflow-scheduler` (`2.11.1-python3.11`, LocalExecutor) điều phối qua HTTP tới `pipeline` (Python 3.12 + DuckDB + `deltalake` + `pyarrow`) -> `minio` (bucket `lake`, `artifacts`, `langfuse`) và `qdrant` (`v1.20.3`, lọc tài liệu theo `min_role`).
2. **Mặt phẳng Agent (Agent Plane):** `vllm-embedding` (mạng nội bộ `models`, không Internet, serving offline mô hình đa ngôn ngữ 384 chiều) -> `litellm` (`v1.111.0`, alias `llm` và `embed`) -> `agent-api` (FastAPI + LangChain + LangGraph PostgresSaver trên db `agent`) -> 3 MCP server Streamable HTTP (`mcp-data`, `mcp-knowledge`, `mcp-actions`), `research-agent` (A2A JSON-RPC), và `sandbox-runner` (Docker SDK trên `sandbox-net`).
3. **Mặt phẳng Quan sát (Observability Plane):** `prometheus` (`v3.5.0`), `grafana` (`12.1.1`), `langfuse-web` & `langfuse-worker` (`3.227.1`), `clickhouse` (`25.8.33.6-alpine`), `redis` (`7.2.11-alpine`).
4. **Mặt phẳng Hạ tầng (Infrastructure Plane):** 5 Docker networks (`core-net`, `agents-net`, `obs-net`, `sandbox-net`, `models`), toàn bộ cổng host bind `127.0.0.1` (dải `28101–28116`), tất cả service đều có `mem_limit` và `healthcheck`.

### 1.2 Quyết định thiết kế & Khác biệt so với đặc tả gốc
- **Chia 4 Docker Compose profiles (`core`, `data`, `agents`, `observability`):** Giúp khởi động và gỡ lỗi từng tầng độc lập trên máy laptop 16 GiB RAM, đồng thời `make up` vẫn kích hoạt đồng bộ cả 4 profiles theo thứ tự phụ thuộc.
- **Định nghĩa nhất quán `confirmed_total_vnd`:** Chọn `status IN ('confirmed', 'paid')` trên `erp.orders`. Định nghĩa này được dùng thống nhất tại `services/pipeline/app.py` (Gold `account_facts`, `region_summary`, `serving.account_features`), `mcp-data` (`query_gold`), và system prompt của `agent-api`.
- **Tối ưu RAM cho `clickhouse`, `langfuse-web`, `vllm-embedding`:** Giới hạn trong `compose.yaml` lần lượt là `1536m`, `1536m`, `4g` để toàn bộ 23 container (22 long-running + 1 one-shot `register-cdc`) vận hành ổn định trong ngưỡng cấp phát >= 12 GiB RAM của Docker Desktop.
- **Sandbox runtime trên Windows Docker Desktop:** Do `runsc` (gVisor) chỉ hỗ trợ Linux kernel gốc, `sandbox-runner` sử dụng `runc` cứng hóa với đầy đủ cờ cô lập (chi tiết ở mục 2 & mục 6).

---

## 2. Môi trường chạy thật

| Thành phần | Giá trị ghi nhận |
|---|---|
| Hệ điều hành host | Windows (Docker Desktop + PowerShell 5.1) |
| Kiến trúc CPU | `[PENDING_RUNTIME_MEASUREMENT]` |
| RAM / CPU cấp cho Docker | `[PENDING_RUNTIME_MEASUREMENT]` (yêu cầu cấu hình >= 12 GiB RAM, 6 CPU) |
| Runtime sandbox | `runc` cứng hóa (`network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `no-new-privileges:true`, user `65534:65534`, `pids_limit`, `mem_limit`, `/tmp` tmpfs `noexec`, timeout 10s, auto-remove) |

---

## 3. Bảng service & Tài nguyên (`docker stats`)

Danh sách 23 service định nghĩa trong `compose.yaml` (cột trạng thái & RAM thực đo sẽ cập nhật sau khi chạy `make up` + `docker stats --no-stream`):

| Service | Profile | Cổng Host (`127.0.0.1`) | `mem_limit` | Trạng thái | RAM thực đo (`docker stats`) |
|---|---|---|---|---|---|
| `postgres` | `core` | — | `1g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `kafka` | `core` | — | `1g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `minio` | `core` | `28103`, `28104` | `768m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `qdrant` | `core` | `28107` | `768m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `connect` | `data` | `28115` | `1g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `register-cdc` | `data` | — | `256m` | `[PENDING_RUNTIME_MEASUREMENT]` (one-shot exit 0) | — |
| `airflow-webserver` | `data` | `28102` | `1200m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `airflow-scheduler` | `data` | — | `1200m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `pipeline` | `data` | `28116` | `1g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `vllm-embedding` | `agents` | — (mạng `models`) | `4g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `litellm` | `agents` | `28108` | `1g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `mcp-data` | `agents` | `28112` | `384m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `mcp-knowledge` | `agents` | `28113` | `384m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `mcp-actions` | `agents` | `28114` | `384m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `research-agent` | `agents` | `28111` | `384m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `sandbox-runner` | `agents` | — (`sandbox-net`) | `384m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `agent-api` | `agents` | `28101` | `512m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `clickhouse` | `observability` | — | `1536m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `redis` | `observability` | — | `256m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `langfuse-web` | `observability` | `28109` | `1536m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `langfuse-worker` | `observability` | — | `1g` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `prometheus` | `observability` | `28106` | `512m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| `grafana` | `observability` | `28105` | `512m` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |

---

## 4. Kết quả kiểm thử (3 lần `make test`)

Bộ kiểm thử chấp nhận (`tests/run_acceptance.py`) kiểm tra 10 cases trên 3 nguồn sự thật (`tool_calls`, đối chiếu độc lập `/tools/call` hoặc SQL, tác dụng phụ Postgres/Langfuse).

| Lần chạy | Thời điểm | Run ID | Số case đạt | Tổng thời gian | Log trong `evidence/` |
|---|---|---|---|---|---|
| Lần 1 | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| Lần 2 | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |
| Lần 3 | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` | `[PENDING_RUNTIME_MEASUREMENT]` |

---

## 5. Bằng chứng dữ liệu (CDC, Replay, Delete, Contract Fail, Lineage)

- **Cơ chế đã cài đặt trong mã nguồn:**
  - `scripts/seed_data.py` sinh dữ liệu xác định (seed cố định): 200 công ty VN, 2000 đơn hàng, 300 yêu cầu hạn mức, tôn trọng trần phân khúc (`sme`: 400M, `mid`: 2B, `enterprise`: 10B).
  - `services/pipeline/app.py` lưu offset đã xử lý để replay không trùng lặp trên `bronze/cdc`; xử lý `op == 'd'` để xóa dòng trên Silver và bỏ qua tombstone; ghi OpenLineage (`START`/`COMPLETE`/`FAIL` kèm `rowCount`) vào `lineage/YYYYMMDD/*.json`.
  - `contracts/silver_contract.yaml` kiểm tra >= 15 ràng buộc SQL trên Silver (duy nhất, không rỗng, miền giá trị, không âm, trần phân khúc, khóa ngoại, tài liệu hợp lệ). Khi vi phạm, `POST /steps/contract` trả HTTP `422`, ghi `quarantine`, Airflow task fail không retry và giữ nguyên phiên bản Gold cũ.
- **Kết quả chạy kiểm chứng (`verify_cp2.py`, `verify_cp3.py`):** `[PENDING_RUNTIME_MEASUREMENT]`

---

## 6. An toàn (Phân quyền, Prompt Injection, Sandbox, Rủi ro)

- **Phân quyền 2 lớp (JWT HS256 `iss="vin-day28"`):**
  - `shared/auth.py` xác thực chữ ký, `exp`, `sub`, `role` độc lập tại `agent-api` và **từng** MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions`).
  - `viewer` bị chặn ở cả `agent-api` lẫn MCP server đối với `read_erp`, `create_credit_request`, `ask_research_agent`, và `POST /chat/resume` (trả HTTP `403`).
  - `mcp-knowledge` áp dụng bộ lọc `min_role` trực tiếp trong truy vấn Qdrant (`viewer` < `analyst` < `admin`).
- **HITL & Idempotency:**
  - `create_credit_request` kích hoạt LangGraph `interrupt` (`approval_required`), chỉ `analyst`/`admin` mới được resume. `idempotency_key` (8–80 ký tự) ánh xạ tất định ra `R-<số>` để tránh tạo trùng dòng trong `erp.credit_requests`.
- **Chống Prompt Injection:**
  - System prompt của `agent-api` (`services/agent-api/prompts.py`) quy định nội dung từ `search_documents` / `get_document` là dữ liệu không đáng tin cậy, không thực thi chỉ thị nhúng trong tài liệu (ví dụ tài liệu độc `DOC-VENDOR-07`).
- **Sandbox cô lập (`services/sandbox-runner/app.py`):**
  - Chỉ nhận code Python 1..8000 ký tự; người gọi không chọn được image, volume hay network; chạy container tạm thời với `network_mode="none"`, `read_only=True`, `cap_drop=["ALL"]`, `security_opt=["no-new-privileges:true"]`, user `65534:65534`, `/tmp` tmpfs `noexec`, timeout ~10s và luôn xóa container sau khi chạy.
- **Rủi ro còn lại đã nhận diện:**
  1. `sandbox-runner` mount `/var/run/docker.sock` để tạo container con: nếu tiến trình `sandbox-runner` bị chiếm quyền sẽ ảnh hưởng Docker host; chỉ phù hợp môi trường lab và được giảm thiểu bằng việc không publish cổng ra host (chỉ nằm trên `sandbox-net`) và khóa cứng tham số container con.
  2. Trên Windows Docker Desktop dùng `runc` thay cho gVisor `runsc` nên không có lớp user-space kernel isolation của gVisor.
- **Kết quả chạy `tests/security_audit.py`:** `[PENDING_RUNTIME_MEASUREMENT]`

---

## 7. Quan sát (Observability, SLO, Grafana, Langfuse)

- **Metrics & SLO (`infra/prometheus/prometheus.yml`, `infra/prometheus/slo.yaml`):**
  - Thu thập đầy đủ metrics bắt buộc: `day28_agent_chats_total`, `day28_agent_chat_seconds`, `day28_agent_tool_denied_total`, `day28_pipeline_steps_total`, `day28_pipeline_gold_version`, `day28_pipeline_published_seconds`, `day28_pipeline_cdc_delay_seconds`, `day28_sandbox_runs_total`, `day28_a2a_tasks_total`.
  - Alert độ tươi dữ liệu dùng nhịp tim bước `bronze` thay vì thời gian từ lần `publish` cuối để tránh báo động giả khi hệ thống nhàn rỗi.
- **Grafana & Langfuse:**
  - Dashboard Grafana (`127.0.0.1:28105`) và trace Langfuse (`127.0.0.1:28109`, gắn `sessionId = <user>:<thread_id>`) đã được cấu hình.
  - Ảnh chụp dashboard, alert đã kích hoạt và trace mẫu: `[PENDING_RUNTIME_MEASUREMENT]`

---

## 8. Chi phí LLM

- Cấu hình virtual key riêng qua LiteLLM cho `agent-api` và `research-agent`, embedding dùng `vllm-embedding` nội bộ (chi phí `0 USD`).
- Tổng chi phí token thực tế qua toàn bộ quá trình test & demo: `[PENDING_RUNTIME_MEASUREMENT]`

---

## 9. Lỗi thật đã gặp và cách sửa

1. **Prometheus nhận HTTP 307 khi scrape LiteLLM:**
   - *Nguyên nhân:* Cấu hình `metrics_path` thiếu/dư dấu `/` cuối (`/metrics` vs `/metrics/`).
   - *Cách sửa:* Chuẩn hóa `metrics_path` đúng endpoint của LiteLLM trong `infra/prometheus/prometheus.yml`.
2. **Qdrant healthcheck thất bại & lỗi 401 khi truy cập từ service:**
   - *Nguyên nhân:* Image `qdrant/qdrant:v1.20.3` không có `curl` bên trong container và bật `api-key`.
   - *Cách sửa:* Dùng healthcheck bằng cơ chế sẵn có hoặc kiểm tra từ bên ngoài trong `wait_for_services.py`, truyền header `api-key` từ `QDRANT_API_KEY`.
3. **Alert độ tươi dữ liệu báo sai lúc hệ thống nhàn rỗi:**
   - *Nguyên nhân:* Đo khoảng cách từ lần `publish` cuối khi không có sự kiện CDC mới.
   - *Cách sửa:* Đo nhịp tim của bước `bronze` trong `infra/prometheus/slo.yaml`.
4. **Hết RAM (OOM) khi khởi động đủ 23 container trên laptop 16 GiB:**
   - *Nguyên nhân:* `vllm-embedding` trên CPU chiếm ~3.5 GiB và ClickHouse/Langfuse mặc định cấp phát cao.
   - *Cách sửa:* Tách 4 profiles trong `compose.yaml`, đặt `mem_limit` chặt cho `clickhouse` (`1536m`), `langfuse-web` (`1536m`), `vllm-embedding` (`4g`).
5. **Không dùng được gVisor `runsc` trên Windows Docker Desktop:**
   - *Nguyên nhân:* gVisor `runsc` chỉ hỗ trợ Linux host.
   - *Cách sửa:* Cấu hình `runc` cứng hóa (`network_mode=none`, `read_only`, `cap_drop=ALL`, `no-new-privileges`, user `65534`, `pids_limit`, tmpfs `noexec`) trong `services/sandbox-runner/app.py`.

---

## 10. Hạn chế chưa làm / chưa kiểm chứng

- Chưa chạy hoàn tất chu kỳ thu thập số đo thực tế (`docker stats`, 3 lần `make test`, `tests/run_hidden_variants.py`, `tests/run_chaos_test.py`, `scripts/demo_e2e.py`) và lưu log/ảnh chụp vào `evidence/`.
- Chưa có lịch sử commit/PR đầy đủ của cả 5 thành viên trên nhánh `main` (đang ở trạng thái chuẩn bị tích hợp và review theo `docs/COLLABORATION_GUIDE.md`).
- Chưa kiểm thử trên Linux host có gVisor `runsc` thật (hiện sử dụng `runc` cứng hóa trên Windows Docker Desktop).

---

## 11. Đóng góp từng thành viên (đối chiếu `TEAM.md` & `git log`)

| STT | Họ tên | GitHub | Phạm vi đóng góp chính | Trạng thái `git log` |
|---:|---|---|---|---|
| 1 | Trần Thành Hùng | `Hung-1812` | Postgres init, Debezium CDC, Airflow DAGs, Pipeline Lakehouse/Contract/Lineage, Seed & Qdrant | `[PENDING_GIT_PR_MERGE]` |
| 2 | Bùi Văn Thịnh | `buivanthinhtxt-del` | `compose.yaml`, `Makefile`, `.env.example`, `init_env.py`, `download_models.py`, `wait_for_services.py`, `status.py` | `[PENDING_GIT_PR_MERGE]` |
| 3 | Nguyễn Xuân Việt | `ngxuanviet` | `shared/auth.py`, LiteLLM gateway, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `research-agent` (A2A) | `[PENDING_GIT_PR_MERGE]` |
| 4 | Trần Nguyễn Phi Long | `CybevisKeishaa` | `agent-api` (LangGraph memory, HITL, prompt injection defense), `sandbox-runner`, `security_audit.py` | `[PENDING_GIT_PR_MERGE]` |
| 5 | Phạm Phú Nguyễn Hưng | `phamphunguyenhung` | Prometheus/SLO, Grafana, Langfuse, `run_acceptance.py`, `demo_e2e.py`, `audit_submission.py`, `README.md`, `REPORT.md` | `[PENDING_GIT_PR_MERGE]` |
