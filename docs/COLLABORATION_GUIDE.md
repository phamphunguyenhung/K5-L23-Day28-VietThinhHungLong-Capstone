# Hướng dẫn Cộng tác, Phân nhánh & Review PR (`VietThinhHungLong`)

Tài liệu này quy định quy trình làm việc trên Git/GitHub cho 5 thành viên nhóm `VietThinhHungLong` (lớp `K5-L2`) nhằm đảm bảo:
- Mọi thành viên đều có commit và PR/review kiểm chứng được trong lịch sử `git log`.
- Không ghi đè chéo module, không squash làm mất dấu vết đóng góp, không force-push sau hạn nộp.
- Tuyệt đối không commit bí mật (`.env`, `.llm.env`, API key, token).

---

## 1. Phân quyền Module & Review Matrix

| STT | Thành viên | GitHub | Nhánh làm việc (`feat/*`) | Phạm vi sở hữu chính | Reviewer bắt buộc |
|---:|---|---|---|---|---|
| 1 | Trần Thành Hùng | `Hung-1812` | `feat/data-lakehouse` | `infra/postgres/`, `infra/debezium/`, `infra/airflow/`, `services/pipeline/`, `contracts/`, `data/policies/`, `scripts/seed_data.py` | `phamphunguyenhung`, `buivanthinhtxt-del` |
| 2 | Bùi Văn Thịnh | `buivanthinhtxt-del` | `feat/platform-compose` | `compose.yaml`, `Makefile`, `.env.example`, `.gitignore`, `scripts/init_env.py`, `scripts/download_models.py`, `scripts/wait_for_services.py`, `scripts/status.py` | `Hung-1812`, `ngxuanviet` |
| 3 | Nguyễn Xuân Việt | `ngxuanviet` | `feat/gateway-mcp-a2a` | `shared/auth.py`, `infra/litellm/`, `services/mcp-data/`, `services/mcp-knowledge/`, `services/mcp-actions/`, `services/research-agent/` | `CybevisKeishaa`, `phamphunguyenhung` |
| 4 | Trần Nguyễn Phi Long | `CybevisKeishaa` | `feat/agent-hitl-sandbox` | `services/agent-api/`, `services/sandbox-runner/`, `tests/security_audit.py` | `ngxuanviet`, `phamphunguyenhung` |
| 5 | Phạm Phú Nguyễn Hưng | `phamphunguyenhung` | `feat/obs-integration-report` | `infra/prometheus/`, `infra/grafana/`, `tests/run_acceptance.py`, `tests/run_hidden_variants.py`, `tests/run_chaos_test.py`, `scripts/demo_e2e.py`, `scripts/audit_submission.py`, `README.md`, `submission/REPORT.md` | `CybevisKeishaa`, `Hung-1812` |

---

## 2. Quy trình Branch -> Commit -> PR -> Merge

1. **Tạo nhánh từ `main` mới nhất:**
   ```bash
   git checkout main
   git pull origin main
   git checkout -b feat/<ten-module>
   ```
2. **Commit nhỏ, rõ ràng (Conventional Commits):**
   - Ví dụ: `feat(pipeline): add silver contract check and quarantine writer`
   - Mỗi thành viên tự commit phần mình phụ trách bằng đúng GitHub email/username đã đăng ký trong `TEAM.md`.
3. **Tự kiểm tra trước khi mở PR:**
   ```bash
   python scripts/audit_submission.py
   ```
   - Đảm bảo không có `.env`, `.llm.env`, khóa API trong diff (`git diff --cached`).
   - Đảm bảo mọi cổng mới (nếu có) đều bind `127.0.0.1` và có `mem_limit` + `healthcheck`.
4. **Mở Pull Request vào `main`:**
   - Tiêu đề PR theo format: `[<Module>] <Mô tả ngắn gọn>`.
   - Mô tả rõ: (1) File thay đổi, (2) Cách kiểm thử đã chạy (`verify_cp*.py` hoặc `make test`), (3) Ảnh hưởng tới hợp đồng API/Data (nếu có).
   - Tag **ít nhất 1 Reviewer** theo bảng trên.
5. **Merge bằng `Create a merge commit` (KHÔNG `Squash and merge`):**
   - Giữ nguyên toàn bộ lịch sử commit của từng thành viên để đáp ứng tiêu chí chấm điểm G (Cộng tác).
   - Không `git push --force` lên `main`.

---

## 3. Quy tắc Xử lý Xung đột & Thay đổi Hợp đồng

- Mọi thay đổi liên quan đến **Hợp đồng API** (`docs/API-SPEC.md`), **Schema DB / Lakehouse** (`docs/DATA-SPEC.md`), hoặc **Biến môi trường** (`.env.example`) phải được thống nhất trong nhóm trước khi merge và cập nhật đồng bộ tài liệu liên quan.
- File `compose.yaml` và `.env.example` do `buivanthinhtxt-del` giữ đầu mối tích hợp; các thành viên khác gửi PR hoặc phối hợp review trực tiếp khi thêm biến môi trường / healthcheck.
- Sau khi merge các PR lớn vào `main`, `phamphunguyenhung` chạy lại `make up && make test`, `scripts/demo_e2e.py`, và `scripts/audit_submission.py`, lưu log thật vào `evidence/` và cập nhật số đo thực tế vào `submission/REPORT.md`.
