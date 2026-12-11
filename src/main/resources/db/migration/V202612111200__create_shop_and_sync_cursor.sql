-- Case 2 (docs/cases/02-lease-queue.md): Shop và hàng đợi việc đồng bộ (ADR-0015, F2.4a, F5.2b).
-- Khung do Claude dựng; chủ repo được thêm cột, index, constraint nếu thiết kế cần (thêm migration mới, không sửa file
-- này sau khi đã commit).
-- Chạy bằng channel_connector_migrator sau SET ROLE channel_connector_owner. Mọi bảng có workspace_id, RLS bật và FORCE
-- (ADR-0010).

-- channel_connector_app chỉ có DML trên bảng do channel_connector_owner tạo trong schema public.
ALTER DEFAULT PRIVILEGES FOR ROLE channel_connector_owner IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO channel_connector_app;
ALTER DEFAULT PRIVILEGES FOR ROLE channel_connector_owner IN SCHEMA public
    GRANT USAGE, SELECT ON SEQUENCES TO channel_connector_app;

-- Bản rút gọn cho case 2: chưa có OAuth (F2.1a), token (case 4) hay BR-08. Test tạo dòng như luồng kết nối sẽ tạo.
CREATE TABLE shop (
    -- UUIDv7 do connector sinh khi kết nối (ADR-0009).
    id                  uuid        NOT NULL,
    workspace_id        uuid        NOT NULL,
    -- 'SHOPEE' | 'TIKTOK'
    marketplace         text        NOT NULL,
    -- Mã Shop trên sàn (Shopee shop_id).
    channel_shop_id     text        NOT NULL,
    -- 'Active' | 'Disconnected' (SRS F2.2a). Chỉ Shop Active được nhận việc (ADR-0015).
    status              text        NOT NULL,
    disconnected_reason text,
    created_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id),
    -- Cho FK ghép từ bảng con (db-migration.md, mục RLS).
    UNIQUE (workspace_id, id),
    CONSTRAINT shop_marketplace_check CHECK (marketplace IN ('SHOPEE', 'TIKTOK')),
    CONSTRAINT shop_status_check CHECK (status IN ('Active', 'Disconnected'))
);
ALTER TABLE shop ENABLE ROW LEVEL SECURITY;
ALTER TABLE shop FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON shop FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);

-- Một dòng cho mỗi (Shop, loại việc). Cột và ý nghĩa theo ADR-0015.
CREATE TABLE sync_cursor (
    workspace_id uuid        NOT NULL,
    shop_id      uuid        NOT NULL,
    -- 'ORDER' | 'LISTING' | 'TOKEN'. Case 2 chỉ làm ORDER.
    kind         text        NOT NULL,
    -- ORDER: time_to của cửa sổ đã xong, theo đồng hồ connector (ADR-0015). Luồng kết nối đặt now − 30 ngày (F2.4a).
    checkpoint   timestamptz,
    -- Tới hạn chạy khi next_run_at <= now().
    next_run_at  timestamptz NOT NULL,
    -- ID instance đang giữ việc và hạn của lease. NULL: chưa ai giữ.
    lease_owner  text,
    lease_until  timestamptz,
    PRIMARY KEY (workspace_id, shop_id, kind),
    FOREIGN KEY (workspace_id, shop_id) REFERENCES shop (workspace_id, id),
    CONSTRAINT sync_cursor_kind_check CHECK (kind IN ('ORDER', 'LISTING', 'TOKEN'))
);
ALTER TABLE sync_cursor ENABLE ROW LEVEL SECURITY;
ALTER TABLE sync_cursor FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON sync_cursor FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);
