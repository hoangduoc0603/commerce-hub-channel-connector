-- Case 7 (N7): việc TOKEN được nhận trước việc ORDER. Chỉ đổi ORDER BY; chữ ký, quyền và phần còn lại giữ nguyên
-- V202612111210 (lý do từng dòng ghi ở đó).
-- Vì sao: claim_due_syncs nhận việc chờ lâu nhất trước. Khi API đơn hỏng, việc ORDER lùi lịch và chất đống với
-- next_run_at cũ, nên một việc TOKEN vừa tới hạn xếp sau tất cả chúng, trong khi slot của instance (max-concurrent) là
-- tài nguyên chung của hai loại. Token hết hạn là Shop ngừng nhận đơn, còn ORDER trễ vài phút thì không mất gì
-- (checkpoint, F5.2b), nên TOKEN đi trước. Việc TOKEN hiếm (mỗi Shop 4 giờ một lần) nên không bỏ đói ORDER.

GRANT CREATE ON SCHEMA public TO channel_connector_lookup;
SET ROLE channel_connector_lookup;

CREATE OR REPLACE FUNCTION claim_due_syncs(p_lease_owner text, p_lease_ttl interval, p_max integer)
    RETURNS TABLE (workspace_id uuid, shop_id uuid, kind text)
    LANGUAGE sql
    VOLATILE
    SECURITY DEFINER
    SET search_path = public, pg_temp
AS $$
    WITH due AS (
        SELECT c.workspace_id, c.shop_id, c.kind
        FROM sync_cursor c
        JOIN shop s ON s.workspace_id = c.workspace_id AND s.id = c.shop_id
        WHERE c.next_run_at <= now()
          AND (c.lease_until IS NULL OR c.lease_until <= now())
          AND s.status = 'Active'
        -- TOKEN trước, rồi việc chờ lâu nhất trước.
        ORDER BY (c.kind = 'TOKEN') DESC, c.next_run_at
        LIMIT p_max
        FOR UPDATE OF c SKIP LOCKED
    )
    UPDATE sync_cursor c
    SET lease_owner = p_lease_owner,
        lease_until = now() + p_lease_ttl
    FROM due
    WHERE c.workspace_id = due.workspace_id AND c.shop_id = due.shop_id AND c.kind = due.kind
    RETURNING c.workspace_id, c.shop_id, c.kind
$$;

-- CREATE OR REPLACE giữ quyền EXECUTE đã cấp ở V202612111210.
SET ROLE channel_connector_owner;
REVOKE CREATE ON SCHEMA public FROM channel_connector_lookup;
