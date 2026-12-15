-- Case 6 (docs/cases/06-webhook.md): webhook inbox (F5.2a, BR-30, BR-31, BR-20, F5.2b).
-- Endpoint nhận webhook chỉ kiểm chữ ký rồi ghi một dòng vào đây (ghi bền), trả 200. Việc gọi sàn lấy chi tiết đơn
-- chạy sau, ở WebhookWorker, theo mẫu hàng đợi có lease của sync_cursor (ADR-0015). Lý do không tách service ingress
-- và không dùng Kafka làm chỗ ghi bền: ADR-0023.
-- Chạy bằng channel_connector_migrator sau SET ROLE channel_connector_owner, như các migration trước.

-- 1. Bảng. channel_connector_app có DML nhờ ALTER DEFAULT PRIVILEGES ở V202612111200.
CREATE TABLE webhook_inbox (
    workspace_id        uuid        NOT NULL,
    -- UUIDv7 do connector sinh lúc nhận (ADR-0009).
    id                  uuid        NOT NULL,
    shop_id             uuid        NOT NULL,
    -- Loại push của sàn. Shopee 3: order_status_push. Case 6 chỉ ghi loại này.
    push_code           integer     NOT NULL,
    channel_order_id    text        NOT NULL,
    -- Trạng thái và update_time ghi trong push. KHÔNG dùng để cập nhật Order (BR-31: webhook chỉ là tín hiệu): chỉ dùng
    -- để chống trùng và để đối soát đo push bị mất (F5.2b).
    channel_status      text        NOT NULL,
    channel_update_time timestamptz NOT NULL,
    -- Body đã kiểm chữ ký, giữ để điều tra và để xử lý lại nếu cách đọc thay đổi. Push đơn không có PII.
    payload             jsonb       NOT NULL,
    received_at         timestamptz NOT NULL DEFAULT now(),
    -- 'Pending': chờ lấy chi tiết. 'Done': đã gửi ChannelOrderSynced (hoặc không còn gì để gửi).
    -- 'Abandoned': lỗi quá max-attempts lần; đối soát (F5.2b) là lưới an toàn.
    status              text        NOT NULL DEFAULT 'Pending',
    attempts            integer     NOT NULL DEFAULT 0,
    next_attempt_at     timestamptz NOT NULL DEFAULT now(),
    lease_owner         text,
    lease_until         timestamptz,
    processed_at        timestamptz,
    PRIMARY KEY (workspace_id, id),
    FOREIGN KEY (workspace_id, shop_id) REFERENCES shop (workspace_id, id),
    -- Chống trùng theo NỘI DUNG thay đổi, không theo byte của body: sàn gửi lại cùng thay đổi khi không nhận 2xx
    -- (300 s, 1800 s, 10800 s), và field timestamp ở ngoài data có thể khác giữa các lần gửi (AS-14). Trùng mà lọt
    -- qua đây cũng vô hại (BR-20): chỉ tốn thêm một lời gọi sàn.
    CONSTRAINT webhook_inbox_change_key
        UNIQUE (workspace_id, shop_id, push_code, channel_order_id, channel_status, channel_update_time),
    CONSTRAINT webhook_inbox_status_check CHECK (status IN ('Pending', 'Done', 'Abandoned')),
    CONSTRAINT webhook_inbox_lease_check CHECK ((lease_owner IS NULL) = (lease_until IS NULL))
);
ALTER TABLE webhook_inbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_inbox FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON webhook_inbox FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);

-- Dòng tới hạn cho claim_webhook_inbox. Partial: dòng Done và Abandoned không bao giờ được nhận nữa.
CREATE INDEX webhook_inbox_due ON webhook_inbox (next_attempt_at) WHERE status = 'Pending';
-- Đối soát hỏi "đơn này đã có push nào với update_time ≥ bản của sàn chưa".
CREATE INDEX webhook_inbox_order ON webhook_inbox (workspace_id, shop_id, channel_order_id, channel_update_time);
-- Dọn dòng cũ.
CREATE INDEX webhook_inbox_purge ON webhook_inbox (received_at) WHERE status <> 'Pending';

-- Push của Shopee mang shop_id của sàn, không mang Workspace: endpoint tìm Shop theo (marketplace, channel_shop_id).
CREATE INDEX shop_channel_id ON shop (marketplace, channel_shop_id);

-- 2. Quyền theo cột cho role chủ các hàm chéo Workspace (mẫu V202612111210).
GRANT SELECT (marketplace, channel_shop_id) ON shop TO channel_connector_lookup;
GRANT SELECT (workspace_id, id, shop_id, channel_order_id, status, next_attempt_at, lease_owner, lease_until,
              received_at)
    ON webhook_inbox TO channel_connector_lookup;
GRANT UPDATE (lease_owner, lease_until) ON webhook_inbox TO channel_connector_lookup;
GRANT DELETE ON webhook_inbox TO channel_connector_lookup;

GRANT CREATE ON SCHEMA public TO channel_connector_lookup;
SET ROLE channel_connector_lookup;

-- 3a. Shop Active ứng với shop_id của sàn. BR-08: tối đa một dòng, nhưng DB chưa ép nên trả danh sách.
CREATE FUNCTION find_active_shops_by_channel_id(p_marketplace text, p_channel_shop_id text)
    RETURNS TABLE (workspace_id uuid, shop_id uuid)
    LANGUAGE sql
    STABLE
    SECURITY DEFINER
    SET search_path = public, pg_temp
AS $$
    SELECT s.workspace_id, s.id
    FROM shop s
    WHERE s.marketplace = p_marketplace
      AND s.channel_shop_id = p_channel_shop_id
      AND s.status = 'Active'
$$;

-- 3b. Nhận dòng inbox tới hạn, như claim_due_syncs: chọn, khóa và ghi lease trong một câu lệnh; SKIP LOCKED để hai
-- instance không nhận cùng dòng. Trả đủ để gom theo Shop và theo đơn; phần còn lại đọc trong context Workspace.
CREATE FUNCTION claim_webhook_inbox(p_lease_owner text, p_lease_ttl interval, p_max integer)
    RETURNS TABLE (workspace_id uuid, id uuid, shop_id uuid, channel_order_id text)
    LANGUAGE sql
    VOLATILE
    SECURITY DEFINER
    SET search_path = public, pg_temp
AS $$
    WITH due AS (
        SELECT i.workspace_id, i.id
        FROM webhook_inbox i
        WHERE i.status = 'Pending'
          AND i.next_attempt_at <= now()
          AND (i.lease_until IS NULL OR i.lease_until <= now())
        ORDER BY i.next_attempt_at
        LIMIT p_max
        FOR UPDATE SKIP LOCKED
    )
    UPDATE webhook_inbox i
    SET lease_owner = p_lease_owner,
        lease_until = now() + p_lease_ttl
    FROM due
    WHERE i.workspace_id = due.workspace_id AND i.id = due.id
    RETURNING i.workspace_id, i.id, i.shop_id, i.channel_order_id
$$;

-- 3c. Xóa dòng đã xong (Done, Abandoned) cũ hơn p_older_than, tối đa p_max dòng mỗi lần để không giữ khóa lâu.
-- Dòng Pending không bao giờ bị xóa ở đây.
CREATE FUNCTION purge_webhook_inbox(p_older_than interval, p_max integer)
    RETURNS integer
    LANGUAGE sql
    VOLATILE
    SECURITY DEFINER
    SET search_path = public, pg_temp
AS $$
    WITH old AS (
        SELECT i.workspace_id, i.id
        FROM webhook_inbox i
        WHERE i.status <> 'Pending'
          AND i.received_at < now() - p_older_than
        LIMIT p_max
        FOR UPDATE SKIP LOCKED
    ), deleted AS (
        DELETE FROM webhook_inbox i
        USING old
        WHERE i.workspace_id = old.workspace_id AND i.id = old.id
        RETURNING 1
    )
    SELECT count(*)::integer FROM deleted
$$;

-- 4. Chỉ runtime được gọi.
REVOKE EXECUTE ON FUNCTION find_active_shops_by_channel_id(text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION find_active_shops_by_channel_id(text, text) TO channel_connector_app;
REVOKE EXECUTE ON FUNCTION claim_webhook_inbox(text, interval, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION claim_webhook_inbox(text, interval, integer) TO channel_connector_app;
REVOKE EXECUTE ON FUNCTION purge_webhook_inbox(interval, integer) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION purge_webhook_inbox(interval, integer) TO channel_connector_app;

-- 5. Thu quyền tạm.
SET ROLE channel_connector_owner;
REVOKE CREATE ON SCHEMA public FROM channel_connector_lookup;
