-- Case 2: số lần lỗi liên tiếp của một việc, để backoff tăng dần (ADR-0015). Lưu ở DB chứ không ở bộ nhớ: lần thử sau
-- thường rơi vào instance khác. Về 0 khi một đơn vị việc xong.
-- DEFAULT là hằng số nên PostgreSQL không ghi lại bảng, chỉ giữ khóa ACCESS EXCLUSIVE trong chốc lát.
ALTER TABLE sync_cursor ADD COLUMN consecutive_failures integer NOT NULL DEFAULT 0;
