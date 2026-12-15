# Rubric (100 điểm)

| Phần | Điểm | Nội dung chấm |
|---|---|---|
| A. Hạ tầng và khởi động | 10 | 22 container healthy từ máy trống bằng `make up`; chạy lại không hỏng; mem_limit, cổng 127.0.0.1, không bí mật trong repo/log |
| B. Dữ liệu và lakehouse | 22 | CDC thật; Bronze/Silver/Gold đúng; replay không trùng; delete; contract chặn publish + quarantine; lineage; Qdrant lọc vai trò; dữ liệu xác định |
| C. Gateway, MCP, A2A, phân quyền | 16 | JWT 2 lớp; ma trận quyền đúng; 3 MCP server đủ công cụ; idempotent; A2A đúng giao thức |
| D. Agent và an toàn | 20 | 10 case chấp nhận (bộ công khai + biến thể ẩn); duyệt người; nhớ sau restart; sandbox cứng hóa; chống prompt injection |
| E. Quan sát | 12 | Prometheus 10/10 up; SLO đúng (không báo sai khi nhàn rỗi); Grafana >= 12 panel có dữ liệu; Langfuse trace có span tool |
| F. Báo cáo và demo | 12 | Báo cáo trung thực (số đo thật, lỗi đã gặp, giới hạn); demo end-to-end: đổi CRM -> Gold tăng version -> hỏi -> tạo yêu cầu -> trace |
| G. Cộng tác | 8 | Lịch sử PR/review cân bằng; mỗi thành viên có đóng góp kiểm chứng được |
| **Cộng** | tối đa +10 | nối trace backend và LiteLLM bằng traceparent; gVisor thật trên Linux; chạy được profile Qwen cục bộ; kịch bản thử tải/chaos có số đo |
| **Trừ** | | lộ khóa/bí mật (-15 và thu hồi khóa), hardcode kết quả test (-20), bằng chứng làm giả (0 điểm phần liên quan), sao chép nhóm khác |

Điểm cá nhân có thể điều chỉnh theo G và vấn đáp ngắn về phần mình phụ trách.
