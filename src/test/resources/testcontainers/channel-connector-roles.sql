-- Bốn role và database của channel-connector cho Testcontainers (case 2), chép mẫu workspace-roles.sql.
-- Lab: gitops/infra/pg-main phải khai đúng các role, thuộc tính và CONNECTION LIMIT này khi đưa connector lên.
-- Chạy một lần bằng superuser "test" trên database "channel_connector". Mật khẩu chỉ dùng cho test.

CREATE ROLE channel_connector_owner NOLOGIN;

-- Chủ hàm SECURITY DEFINER claim_due_syncs (ADR-0015): đọc và ghi cột lease của sync_cursor ngoài context Workspace.
-- BYPASSRLS chỉ superuser cấp được; ở lab cấp qua CR.
CREATE ROLE channel_connector_lookup NOLOGIN BYPASSRLS;

CREATE ROLE channel_connector_migrator LOGIN PASSWORD 'channel_connector_migrator_test' CONNECTION LIMIT 2
    IN ROLE channel_connector_owner, channel_connector_lookup;

CREATE ROLE channel_connector_app LOGIN PASSWORD 'channel_connector_app_test' CONNECTION LIMIT 20;

-- Như order (case 1): chờ khóa tối đa 2 s rồi lỗi 55P03, thay vì chờ mãi. Đặt theo role vì đi qua PgBouncer transaction.
ALTER ROLE channel_connector_app SET lock_timeout = '2s';

ALTER DATABASE channel_connector OWNER TO channel_connector_owner;
