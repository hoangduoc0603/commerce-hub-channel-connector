-- Case 2: hàm nhận việc chéo Workspace (ADR-0015, ADR-0010 mục "2026-11-13").
-- Vì sao cần: lúc instance hỏi "việc nào tới hạn" thì chưa có Workspace để đặt, nên RLS trả 0 dòng.
-- Phần quyền (1, 2, 4, 5) chép mẫu V202612011030 của workspace, hàm (3) do Claude viết theo yêu cầu của chủ repo
-- (2026-12-12).
-- Đổi tham số thì sửa cả kiểu tham số ở REVOKE và GRANT (phần 4): PostgreSQL nhận diện hàm bằng tên cộng kiểu tham số.
-- File chưa push và chưa chạy trên lab nên sửa thẳng file này; sau đó thì thêm migration mới.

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

-- p_lease_owner: ID instance nhận việc. p_lease_ttl: lease sống bao lâu (Java truyền từ SyncProperties.leaseTtl, nên đổi
-- TTL không cần migration). p_max: số việc tối đa trả về.
CREATE FUNCTION claim_due_syncs(p_lease_owner text, p_lease_ttl interval, p_max integer)
    -- Chỉ trả ID (ADR-0015): dữ liệu khác đọc lại trong context Workspace của việc.
    RETURNS TABLE (workspace_id uuid, shop_id uuid, kind text)
    -- sql, không phải plpgsql: không cần biến hay IF, và tên cột trả về không đụng tên cột của bảng.
    LANGUAGE sql
    -- Hàm ghi lease nên phải VOLATILE; STABLE thì PostgreSQL cấm UPDATE.
    VOLATILE
    SECURITY DEFINER
    -- pg_temp đứng cuối: không ghi thì bảng tạm trùng tên được tìm trước bảng thật.
    SET search_path = public, pg_temp
AS $$
    -- Chọn, khóa và ghi lease trong MỘT câu lệnh: khóa dòng giữ từ lúc chọn tới lúc người gọi commit.
    WITH due AS (
        SELECT c.workspace_id, c.shop_id, c.kind
        FROM sync_cursor c
        JOIN shop s ON s.workspace_id = c.workspace_id AND s.id = c.shop_id
        WHERE c.next_run_at <= now()
          -- Chưa ai giữ (NULL), hoặc người giữ đã quá hạn (pod chết, pod treo).
          AND (c.lease_until IS NULL OR c.lease_until <= now())
          AND s.status = 'Active'
        -- Việc chờ lâu nhất trước, để không Shop nào bị bỏ đói khi số việc tới hạn nhiều hơn p_max.
        ORDER BY c.next_run_at
        LIMIT p_max
        -- OF c: chỉ khóa sync_cursor (role này không có quyền UPDATE trên shop).
        -- SKIP LOCKED: dòng instance khác đang nhận thì bỏ qua, không chờ.
        FOR UPDATE OF c SKIP LOCKED
    )
    UPDATE sync_cursor c
    SET lease_owner = p_lease_owner,
        lease_until = now() + p_lease_ttl
    FROM due
    WHERE c.workspace_id = due.workspace_id AND c.shop_id = due.shop_id AND c.kind = due.kind
    RETURNING c.workspace_id, c.shop_id, c.kind
$$;

-- 4. Hàm mới mặc định cho PUBLIC gọi. Thu hồi trước, rồi chỉ cấp cho runtime. Cùng transaction với CREATE.
REVOKE EXECUTE ON FUNCTION claim_due_syncs(text, interval, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION claim_due_syncs(text, interval, integer) TO channel_connector_app;

-- 5. Trở lại chủ schema để thu hồi quyền tạm. Ghi rõ owner thay vì RESET ROLE (RESET ROLE về role đăng nhập).
SET ROLE channel_connector_owner;
REVOKE CREATE ON SCHEMA public FROM channel_connector_lookup;
