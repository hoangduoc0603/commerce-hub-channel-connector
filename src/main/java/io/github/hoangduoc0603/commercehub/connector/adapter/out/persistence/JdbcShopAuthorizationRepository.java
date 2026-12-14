package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.application.CurrentWorkspace;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopAuthorizationRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.TokenCipher;
import io.github.hoangduoc0603.commercehub.connector.domain.ShopAuthorization;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

// Mọi method @Transactional vì RLS (xem JdbcSyncQueue.complete). Mỗi method ghi là một câu lệnh có điều kiện, nên
// transaction chỉ dài bằng một câu và khóa dòng nhả ngay khi commit; điều kiện đọc và ghi nằm trong cùng câu.
// Thời gian (refresh_until) theo đồng hồ PostgreSQL, như lease của sync_cursor.
@Repository
class JdbcShopAuthorizationRepository implements ShopAuthorizationRepository {

    private final JdbcClient jdbc;
    private final TokenCipher cipher;

    JdbcShopAuthorizationRepository(JdbcClient jdbc, TokenCipher cipher) {
        this.jdbc = jdbc;
        this.cipher = cipher;
    }

    @Override
    @Transactional
    public void create(UUID shopId, TokenGrant grant) {
        UUID workspaceId = CurrentWorkspace.id();
        TokenCipher.Sealed sealed = cipher.seal(grant.tokens(), workspaceId, shopId);
        jdbc.sql("""
                        insert into shop_authorization (workspace_id, shop_id, tokens, key_id, access_expires_at,
                                                        refresh_expires_at)
                        values (:workspaceId, :shopId, :tokens, :keyId, :accessExpiresAt, :refreshExpiresAt)""")
                .param("workspaceId", workspaceId)
                .param("shopId", shopId)
                .param("tokens", sealed.ciphertext())
                .param("keyId", sealed.keyId())
                .param("accessExpiresAt", utc(grant.accessExpiresAt()))
                .param("refreshExpiresAt", utc(grant.refreshExpiresAt()))
                .update();
    }

    @Override
    @Transactional(readOnly = true)
    public Optional<ShopAuthorization> find(UUID shopId) {
        return jdbc.sql("""
                        select workspace_id, shop_id, tokens, access_expires_at, refresh_expires_at, token_version,
                               refresh_owner, refresh_until
                        from shop_authorization where workspace_id = :workspaceId and shop_id = :shopId""")
                .param("workspaceId", CurrentWorkspace.id())
                .param("shopId", shopId)
                .query((rs, n) -> {
                    UUID workspaceId = rs.getObject("workspace_id", UUID.class);
                    UUID rowShopId = rs.getObject("shop_id", UUID.class);
                    return new ShopAuthorization(
                            workspaceId, rowShopId,
                            cipher.open(rs.getBytes("tokens"), workspaceId, rowShopId),
                            instant(rs.getObject("access_expires_at", OffsetDateTime.class)),
                            instant(rs.getObject("refresh_expires_at", OffsetDateTime.class)),
                            rs.getLong("token_version"),
                            rs.getString("refresh_owner"),
                            instant(rs.getObject("refresh_until", OffsetDateTime.class)));
                })
                .optional();
    }

    // Như claim_due_syncs của case 2, nhưng trên dòng của tài nguyên thay vì dòng của việc: ai gọi refresh (việc TOKEN,
    // luồng gặp 401, nút bấm) cũng phải qua đây. Điều kiện token_version làm quyền gắn với đúng refresh token đã đọc.
    @Override
    @Transactional
    public boolean claimRefresh(UUID shopId, long tokenVersion, String owner, Duration ttl) {
        return jdbc.sql("""
                        update shop_authorization
                        set refresh_owner = :owner,
                            refresh_until = now() + make_interval(secs => :ttlSeconds)
                        where workspace_id = :workspaceId and shop_id = :shopId and token_version = :version
                          and (refresh_until is null or refresh_until <= now())""")
                .param("owner", owner)
                .param("ttlSeconds", ttl.toMillis() / 1000.0)
                .param("workspaceId", CurrentWorkspace.id())
                .param("shopId", shopId)
                .param("version", tokenVersion)
                .update() == 1;
    }

    @Override
    @Transactional
    public void releaseRefresh(UUID shopId, long tokenVersion, String owner) {
        jdbc.sql("""
                        update shop_authorization
                        set refresh_owner = null, refresh_until = null
                        where workspace_id = :workspaceId and shop_id = :shopId and token_version = :version
                          and refresh_owner = :owner""")
                .param("workspaceId", CurrentWorkspace.id())
                .param("shopId", shopId)
                .param("version", tokenVersion)
                .param("owner", owner)
                .update();
    }

    @Override
    @Transactional
    public boolean replaceTokens(UUID shopId, long expectedVersion, TokenGrant grant) {
        UUID workspaceId = CurrentWorkspace.id();
        TokenCipher.Sealed sealed = cipher.seal(grant.tokens(), workspaceId, shopId);
        return jdbc.sql("""
                        update shop_authorization
                        set tokens = :tokens,
                            key_id = :keyId,
                            access_expires_at = :accessExpiresAt,
                            refresh_expires_at = :refreshExpiresAt,
                            token_version = token_version + 1,
                            refresh_owner = null,
                            refresh_until = null,
                            updated_at = now()
                        where workspace_id = :workspaceId and shop_id = :shopId and token_version = :version""")
                .param("tokens", sealed.ciphertext())
                .param("keyId", sealed.keyId())
                .param("accessExpiresAt", utc(grant.accessExpiresAt()))
                .param("refreshExpiresAt", utc(grant.refreshExpiresAt()))
                .param("workspaceId", workspaceId)
                .param("shopId", shopId)
                .param("version", expectedVersion)
                .update() == 1;
    }

    // Hai câu trong một transaction: xóa token theo version, rồi chỉ khi xóa được mới đổi trạng thái Shop.
    @Override
    @Transactional
    public boolean disconnect(UUID shopId, long expectedVersion, String reason) {
        UUID workspaceId = CurrentWorkspace.id();
        int deleted = jdbc.sql("""
                        delete from shop_authorization
                        where workspace_id = :workspaceId and shop_id = :shopId and token_version = :version""")
                .param("workspaceId", workspaceId)
                .param("shopId", shopId)
                .param("version", expectedVersion)
                .update();
        if (deleted == 0) {
            return false;
        }
        jdbc.sql("""
                        update shop set status = 'Disconnected', disconnected_reason = :reason
                        where workspace_id = :workspaceId and id = :shopId""")
                .param("reason", reason)
                .param("workspaceId", workspaceId)
                .param("shopId", shopId)
                .update();
        return true;
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private static @Nullable Instant instant(@Nullable OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }
}
