# Pseudo code · sandbox-runner và A2A

```
sandbox.run(code):
    xác thực bearer SANDBOX_TOKEN (so sánh hằng thời gian)
    c = tạo container từ IMAGE cố định với: lệnh ["python","-I","-c",code], network none, read_only, cap_drop ALL,
        no-new-privileges, pids_limit, mem_limit (=memswap), cpu giới hạn, user 65534, tmpfs /tmp noexec, runtime = runsc nếu có
    thử: start ; chờ tối đa TIMEOUT ; quá hạn -> kill, exit=137, timed_out=true
         đọc stdout (cắt 4000) và stderr (cắt 2000), oom_killed, runtime thật từ container attrs
    cuối cùng (luôn): xóa container
    đếm metric theo outcome (ok|error|timeout)
agent tool run_python: gọi /run ; kết quả lỗi mạng/ghi file phải được báo THẬT cho người dùng

research-agent (A2A):
    agent card: name, description, url, skills[policy-research], capabilities
    execute(question):
        task.working("Đang tìm tài liệu")
        token = issue("research-agent", role="research", ttl=120)
        hits = mcp_knowledge.search_documents(question, top_k=4)
        task.working("Tìm thấy N tài liệu")
        câu_trả_lời = LLM(alias llm, temperature 0, chỉ dùng hits, <=5 câu, trích [DOC-...])
        task.artifact("answer", câu_trả_lời) ; task.artifact("sources", danh sách doc_id) ; task.complete()
        bất kỳ lỗi -> task.failed(thông điệp ngắn)
    middleware: /health, /metrics, agent card công khai; mọi POST cần bearer A2A_TOKEN
```
