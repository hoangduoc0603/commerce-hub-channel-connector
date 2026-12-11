-- Case 2: hàm nhận việc chéo Workspace (ADR-0015, ADR-0010 mục "2026-11-13").
-- Vì sao cần: lúc instance hỏi "việc nào tới hạn" thì chưa có Workspace để đặt, nên RLS trả 0 dòng.
-- Phần quyền (1, 2, 4, 5) chép mẫu V202612011030 của workspace; Claude dựng. Thân hàm (3) là PHẦN LÕI: chủ repo viết.
-- Chữ ký hàm chỉ là chỗ giữ; chủ repo đổi tham số, kiểu trả về tùy thiết kế (sửa GRANT ở 4 theo).
-- File chưa commit nên sửa thẳng file này; sau khi commit thì thêm migration mới.

-- 1. Đang là channel_connector_owner (chủ bảng). BYPASSRLS chỉ bỏ qua policy, không thay cho GRANT. Chỉ cấp đúng các
--    cột hàm cần: hàm viết sai cũng không đọc hay ghi được cột khác. Thiết kế cần cột khác thì cấp thêm ở đây.
GRANT SELECT (id, workspace_id, status) ON shop TO channel_connector_lookup;
GRANT SELECT (workspace_id, shop_id, kind, next_run_at, lease_owner, lease_until) ON sync_cursor
    TO channel_connector_lookup;
-- Hàm chỉ ghi cột lease (ADR-0015, "Hệ quả"). Quyền UPDATE trên một cột cũng đủ cho SELECT … FOR UPDATE.
GRANT UPDATE (lease_owner, lease_until) ON sync_cursor TO channel_connector_lookup;

-- 2. Từ PostgreSQL 15, role thường không tạo được object trong schema public. Cấp tạm, thu hồi ở phần 5.
GRANT CREATE ON SCHEMA public TO channel_connector_lookup;

-- 3. Hàm thuộc role đang tạo nó; SECURITY DEFINER chạy bằng quyền chủ hàm.
SET ROLE channel_connector_lookup;

CREATE FUNCTION claim_due_syncs(p_lease_owner text, p_max integer)
    RETURNS TABLE (workspace_id uuid, shop_id uuid, kind text)
    LANGUAGE plpgsql
    VOLATILE
    SECURITY DEFINER
    -- pg_temp đứng cuối: không ghi thì bảng tạm trùng tên được tìm trước bảng thật.
    SET search_path = public, pg_temp
AS $$
BEGIN
    -- ◀── chủ repo viết (case 2).
    RAISE EXCEPTION 'claim_due_syncs is not implemented yet (case 2)';
END
$$;

-- 4. Hàm mới mặc định cho PUBLIC gọi. Thu hồi trước, rồi chỉ cấp cho runtime. Cùng transaction với CREATE.
REVOKE EXECUTE ON FUNCTION claim_due_syncs(text, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION claim_due_syncs(text, integer) TO channel_connector_app;

-- 5. Trở lại chủ schema để thu hồi quyền tạm. Ghi rõ owner thay vì RESET ROLE (RESET ROLE về role đăng nhập).
SET ROLE channel_connector_owner;
REVOKE CREATE ON SCHEMA public FROM channel_connector_lookup;
