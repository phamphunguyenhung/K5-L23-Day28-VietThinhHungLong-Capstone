# Kiến trúc

## 4 mặt phẳng

| Mặt phẳng | Thành phần | Trách nhiệm |
|---|---|---|
| Dữ liệu | postgres(+pgvector), kafka, connect(Debezium), airflow(+scheduler), pipeline, minio, qdrant | nguồn -> CDC -> Bronze/Silver/Gold (Delta) -> publish; tài liệu -> Qdrant |
| Agent | agent-api, litellm, mcp-data, mcp-knowledge, mcp-actions, research-agent, sandbox-runner | hội thoại, công cụ, phân quyền, duyệt người, sandbox, A2A |
| Quan sát | prometheus, grafana, langfuse-web, langfuse-worker, clickhouse, redis | metrics, SLO, trace |
| Hạ tầng | Docker Compose project `vin-day28`, network, volume | khởi động lặp lại được |

## Luồng dữ liệu

1. Dữ liệu mẫu nạp vào Postgres (`crm.accounts`, `erp.orders`, `erp.credit_requests`).
2. Debezium đọc WAL (publication `day28_publication`) -> topic `vin.<schema>.<table>` trong Kafka.
3. Airflow DAG mỗi phút gọi pipeline từng bước: `bronze -> silver -> contract -> gold -> publish`. Dữ liệu **không** đi qua Airflow; mỗi task là một lời gọi HTTP idempotent.
4. Trạng thái pipeline chỉ nằm trong Delta trên MinIO (bucket `lake`): Bronze (sự kiện thô), Silver (bản mới nhất theo khóa), Gold (`account_facts`, `region_summary`), `manifests/latest.json`, `lineage/`, `contracts/`.
5. `publish` ghi `serving.account_features` trong Postgres và cập nhật manifest (phiên bản Gold).
6. DAG tài liệu mỗi 10 phút: JSON tài liệu -> Bronze -> Silver -> contract -> embed -> Qdrant `docs`. Việc embed đi qua **LiteLLM alias `embed`** tới dịch vụ `vllm-embedding` (cả pipeline lẫn mcp-knowledge gọi cùng một đường, không service nào tự nhúng mô hình trong image).

## Embedding serving

Một container riêng `vllm-embedding` (vLLM chế độ pooling, một mô hình đa ngôn ngữ 384 chiều, ví dụ `paraphrase-multilingual-MiniLM-L12-v2`), luôn chạy, nằm trên mạng nội bộ `models` (không có đường ra Internet; chỉ LiteLLM vào được). LiteLLM khai báo alias `embed` (`mode: embedding`, chi phí 0). Mô hình tải sẵn vào thư mục `./models` rồi mount chỉ đọc, chạy offline.

## Luồng một lượt hỏi

```
Người dùng --JWT--> agent-api --(LangChain agent)--> LiteLLM(alias llm) <-> nhà cung cấp mô hình ; alias embed -> vllm-embedding
                         |                \
                         |                 +-- tool call --> LiteLLM /mcp --> mcp-data | mcp-knowledge | mcp-actions
                         |                                      (JWT người dùng được chuyển tiếp, MỖI MCP server kiểm lại)
                         +-- run_python --> sandbox-runner --> container tạm (không mạng, FS chỉ đọc, user 65534)
                         +-- ask_research_agent --A2A--> research-agent --> mcp-knowledge
                         +-- create_credit_request: interrupt -> người duyệt (analyst) -> mới gọi mcp-actions
Checkpoint hội thoại: Postgres db `agent` (restart agent-api vẫn nhớ)
Trace: agent-api và LiteLLM đẩy lên Langfuse; metrics: /metrics của mọi service -> Prometheus
```

## Nguyên tắc thiết kế bắt buộc

- **Hai lớp phân quyền**: backend kiểm vai trò trước khi gọi, và MCP server kiểm lại JWT (không tin backend).
- **Ghi có kiểm soát**: mọi thao tác ghi có `idempotency_key`; người duyệt phải khác bước tạo; viewer không bao giờ ghi được.
- **Không tin nội dung tài liệu**: tài liệu có thể chứa chỉ thị độc hại (prompt injection); agent coi đó là dữ liệu.
- **Contract chặn publish**: Silver vi phạm hợp đồng -> Gold **không** được công bố, có bản ghi quarantine.
- **Cổng chỉ bind `127.0.0.1`**, dải 28101–28116; mọi service có `mem_limit`; không bí mật trong image/log/repo.
