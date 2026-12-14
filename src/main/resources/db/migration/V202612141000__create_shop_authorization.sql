-- Case 4 (docs/cases/04-token-refresh.md): token sàn của Shop (F2.2a, BR-10, N11, ADR-0016, ADR-0022).
-- Một dòng cho mỗi Shop đang có ủy quyền. Shop Disconnected thì dòng bị xóa (ADR-0016).
CREATE TABLE shop_authorization (
    workspace_id       uuid        NOT NULL,
    shop_id            uuid        NOT NULL,
    -- Ciphertext Tink AEAD của CẢ CẶP access token và refresh token (ADR-0016). Associated data:
    -- workspace_id|shop_id|shop_authorization.tokens, nên chép sang dòng khác thì không giải mã được.
    tokens             bytea       NOT NULL,
    -- ID khóa primary lúc mã hóa (số không dấu 32 bit của Tink). Chỉ để đếm dòng theo khóa khi xoay khóa.
    key_id             bigint      NOT NULL,
    -- Để dạng rõ: scheduler và refresher cần so sánh chúng (ADR-0016).
    access_expires_at  timestamptz NOT NULL,
    refresh_expires_at timestamptz NOT NULL,
    -- Tăng 1 mỗi lần ghi token mới. Mọi lần ghi đều kèm WHERE token_version = <bản đã đọc> (compare-and-set).
    token_version      bigint      NOT NULL DEFAULT 0,
    -- Quyền refresh giữa các instance (ADR-0022): ai đặt được hai cột này cho token_version hiện tại thì được gọi sàn.
    -- Hết refresh_until mà chưa ghi gì (pod chết) thì instance khác nhận lại được.
    refresh_owner      text,
    refresh_until      timestamptz,
    updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, shop_id),
    FOREIGN KEY (workspace_id, shop_id) REFERENCES shop (workspace_id, id),
    CONSTRAINT shop_authorization_refresh_claim_check CHECK ((refresh_owner IS NULL) = (refresh_until IS NULL))
);
ALTER TABLE shop_authorization ENABLE ROW LEVEL SECURITY;
ALTER TABLE shop_authorization FORCE ROW LEVEL SECURITY;
CREATE POLICY workspace_isolation ON shop_authorization FOR ALL
    USING (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid)
    WITH CHECK (workspace_id = nullif(current_setting('app.workspace_id', true), '')::uuid);
