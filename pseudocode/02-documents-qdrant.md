# Pseudo code · tài liệu -> Qdrant

```
docs_bronze: đọc file tài liệu (JSON) ; nếu revision (hash nội dung) chưa có trong bronze -> nối vào bronze/documents, changed=true
docs_silver: bản mới nhất theo doc_id
docs_contract: mỗi tài liệu có id đúng dạng, title/content không rỗng, min_role ∈ {viewer,analyst,admin}, category hợp lệ
docs_embed:
    đảm bảo collection `docs` tồn tại: vector 384 chiều, cosine; payload index: doc_id, category, min_role
    với mỗi tài liệu: vec = POST litellm/v1/embeddings {model:"embed", input:[...]}   # theo lô 16; dịch vụ vllm-embedding chạy cục bộ, không tốn phí; kiểm số chiều = 384, sai thì báo lỗi
    upsert point(id = số xác định từ doc_id, vector, payload = toàn bộ trường)
    xóa point của tài liệu không còn trong silver
```
Truy vấn: `embed(query)` (cùng alias `embed` qua LiteLLM) -> search với `filter.must = [min_role ∈ vai_trò_được_phép(role), category?]`.
