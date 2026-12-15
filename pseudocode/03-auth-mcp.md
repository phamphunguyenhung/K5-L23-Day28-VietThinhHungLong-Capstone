# Pseudo code · JWT, MCP server, LiteLLM gateway

```
issue(sub, role, ttl): ký HS256 {iss, sub, role, iat, exp = iat + ttl}
verify(token):
    giải mã với: thuật toán cố định HS256 (KHÔNG nhận "none"), issuer đúng, bắt buộc có exp/sub/role
    role phải thuộc tập hợp biết trước -> ngược lại Forbidden

MCP server khởi động: tạo server, mỗi tool đăng ký kèm docstring (hợp đồng cho mô hình)
mỗi tool(args, ctx):
    claims = verify(header Authorization của request)       # đọc từ request MCP, không từ tham số tool
    nếu role ∉ TOOL_ROLES[tool] -> Forbidden (đếm metric denied)
    kiểm tra tham số (kiểu, khoảng, độ dài) -> lỗi rõ ràng
    thực thi; trả dict/list có cấu trúc ; mọi lời gọi đếm metric theo tool

LiteLLM:
    model_list: alias `llm` -> nhà cung cấp do nhóm chọn (khóa và tên model lấy từ biến môi trường, không ghi vào YAML)
    general: master_key, database (Postgres db litellm)
    callbacks: prometheus + langfuse (OTel)
    mcp_servers: 3 server phía sau MỘT endpoint /mcp ; header x-mcp-<server>-authorization chuyển tiếp JWT người dùng
    virtual key cho agent-api, research-agent: có max_budget
agent-api lấy tool qua LiteLLM /mcp (cache danh sách theo vai trò, TTL ~5 phút) ; mỗi request gắn JWT người dùng + traceparent
```
Prometheus scrape `litellm:4000/metrics/` (có dấu `/` cuối; không có nó trả 307).
