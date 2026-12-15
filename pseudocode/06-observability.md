# Pseudo code · quan sát

```
prometheus.yml: scrape_interval 10s ; targets: agent-api, litellm(/metrics/), 3 mcp, pipeline, research-agent, sandbox-runner, qdrant, prometheus ; rule_files: slo.yaml
slo.yaml (recording + alert):
    availability_1h = chat_thành_công / tổng_chat                    -> alert nếu < 99% (và >= 10 chat/giờ)
    latency_p95_5m  = histogram_quantile(.95, rate(chat_seconds_bucket[5m])) -> alert nếu > 20s (và >= 5 chat)
    PipelineStalled : bước bronze không có lần "ok" nào trong 15 phút          # nhịp tim của Airflow
    PipelineErrors  : có bước ở trạng thái error/failed trong 10 phút
    ScrapeDown      : up == 0 trong 1 phút
   LƯU Ý: KHÔNG dùng "thời gian từ lần publish cuối" làm alert độ tươi: Gold chỉ đổi khi nguồn đổi, hệ nhàn rỗi sẽ báo sai.
grafana: datasource Prometheus provisioning qua file ; dashboard >= 12 panel: target up/down, chi phí LLM, phiên bản Gold, độ tươi, độ trễ p95 agent vs LiteLLM,
         token vào/ra, gọi tool theo tên, tool bị từ chối theo vai trò, CDC delay, sandbox
langfuse: org/project/khóa khởi tạo qua biến môi trường ; agent-api tạo MỘT trace "agent-chat" mỗi lượt, session_id = "<user>:<thread>",
          span cho CHAT và từng TOOL ; LiteLLM gửi trace riêng (litellm-acompletion). Bonus: nối hai trace bằng traceparent.
          Không ghi mật khẩu/khóa vào trace.
```
