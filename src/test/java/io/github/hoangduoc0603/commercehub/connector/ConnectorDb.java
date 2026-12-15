package io.github.hoangduoc0603.commercehub.connector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import com.fasterxml.uuid.Generators;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

// Dựng dữ liệu và đọc kết quả trực tiếp trong PostgreSQL bằng superuser (bỏ qua RLS). Chỉ cho test.
final class ConnectorDb {

    static final String APP_ROLE = "channel_connector_app";

    private final String url;
    private final String user;
    private final String password;
    private final JdbcClient jdbc;

    ConnectorDb(String url, String user, String password) {
        this.url = url;
        this.user = user;
        this.password = password;
        this.jdbc = JdbcClient.create(new DriverManagerDataSource(url, user, password));
    }

    record Cursor(@Nullable Instant checkpoint, Instant nextRunAt, @Nullable String leaseOwner,
                  @Nullable Instant leaseUntil) {
    }

    record ShopRow(UUID shopId, UUID workspaceId, String channelShopId) {
    }

    record TokenCursor(Instant nextRunAt, @Nullable String leaseOwner, int consecutiveFailures) {
    }

    record ShopStatus(String status, @Nullable String disconnectedReason) {
    }

    // Dòng shop_authorization như nằm trên đĩa (ciphertext, chưa giải mã).
    // Dòng webhook_inbox (case 6).
    record InboxRow(String channelOrderId, String channelStatus, String status, int attempts, Instant nextAttemptAt,
                    @Nullable String leaseOwner) {
    }

    record AuthorizationRow(byte[] tokens, long keyId, long tokenVersion, @Nullable String refreshOwner) {
    }

    void truncate() {
        jdbc.sql("truncate webhook_inbox, shop_authorization, sync_cursor, shop").update();
    }

    // Shop Active chưa có dòng sync_cursor nào (case 4 tự thêm dòng TOKEN khi cần).
    ShopRow shopOnly(UUID workspaceId, String channelShopId) {
        UUID shopId = Generators.timeBasedEpochGenerator().generate();
        jdbc.sql("""
                        insert into shop (id, workspace_id, marketplace, channel_shop_id, status)
                        values (?, ?, 'SHOPEE', ?, 'Active')""")
                .params(shopId, workspaceId, channelShopId)
                .update();
        return new ShopRow(shopId, workspaceId, channelShopId);
    }

    // Dòng sync_cursor TOKEN đã tới hạn, như luồng kết nối Shop sẽ tạo.
    void addDueTokenCursor(ShopRow shop) {
        jdbc.sql("""
                        insert into sync_cursor (workspace_id, shop_id, kind, next_run_at)
                        values (?, ?, 'TOKEN', now() - interval '1 second')""")
                .params(shop.workspaceId(), shop.shopId())
                .update();
    }

    TokenCursor tokenCursor(UUID shopId) {
        return jdbc.sql("""
                        select next_run_at, lease_owner, consecutive_failures
                        from sync_cursor where shop_id = ? and kind = 'TOKEN'""")
                .param(shopId)
                .query((rs, n) -> new TokenCursor(
                        instant(rs.getObject("next_run_at", OffsetDateTime.class)),
                        rs.getString("lease_owner"),
                        rs.getInt("consecutive_failures")))
                .single();
    }

    void makeTokenCursorDue(UUID shopId) {
        jdbc.sql("update sync_cursor set next_run_at = now() - interval '1 second' where shop_id = ? and kind = 'TOKEN'")
                .param(shopId)
                .update();
    }

    ShopStatus shopStatus(UUID shopId) {
        return jdbc.sql("select status, disconnected_reason from shop where id = ?")
                .param(shopId)
                .query(ShopStatus.class)
                .single();
    }

    java.util.Optional<AuthorizationRow> authorization(UUID shopId) {
        return jdbc.sql("""
                        select tokens, key_id, token_version, refresh_owner
                        from shop_authorization where shop_id = ?""")
                .param(shopId)
                .query((rs, n) -> new AuthorizationRow(rs.getBytes("tokens"), rs.getLong("key_id"),
                        rs.getLong("token_version"), rs.getString("refresh_owner")))
                .optional();
    }

    // Như một instance đã nhận quyền refresh rồi chết. untilSql: biểu thức SQL cho refresh_until.
    void setRefreshClaim(UUID shopId, String owner, String untilSql) {
        jdbc.sql("update shop_authorization set refresh_owner = ?, refresh_until = " + untilSql + " where shop_id = ?")
                .params(owner, shopId)
                .update();
    }

    // Kẻ có quyền ghi DB chép ciphertext của Shop này sang dòng của Shop khác.
    void copyTokens(UUID fromShopId, UUID toShopId) {
        jdbc.sql("""
                        update shop_authorization
                        set tokens = (select tokens from shop_authorization where shop_id = ?)
                        where shop_id = ?""")
                .params(fromShopId, toShopId)
                .update();
    }

    // Như luồng kết nối Shop (F2.1a) sẽ làm: Shop Active và dòng sync_cursor ORDER đã tới hạn (next_run_at theo đồng
    // hồ DB, lùi 1 s để chắc chắn ≤ now() của câu claim).
    ShopRow connectShop(UUID workspaceId, String channelShopId, Instant checkpoint) {
        return insertShop(workspaceId, channelShopId, "Active", checkpoint);
    }

    ShopRow disconnectedShop(UUID workspaceId, String channelShopId, Instant checkpoint) {
        return insertShop(workspaceId, channelShopId, "Disconnected", checkpoint);
    }

    private ShopRow insertShop(UUID workspaceId, String channelShopId, String status, Instant checkpoint) {
        UUID shopId = Generators.timeBasedEpochGenerator().generate();
        jdbc.sql("""
                        insert into shop (id, workspace_id, marketplace, channel_shop_id, status, disconnected_reason)
                        values (?, ?, 'SHOPEE', ?, ?, ?)""")
                .params(shopId, workspaceId, channelShopId, status,
                        status.equals("Active") ? null : "Ủy quyền hết hạn")
                .update();
        jdbc.sql("""
                        insert into sync_cursor (workspace_id, shop_id, kind, checkpoint, next_run_at)
                        values (?, ?, 'ORDER', ?, now() - interval '1 second')""")
                .params(workspaceId, shopId, utc(checkpoint))
                .update();
        return new ShopRow(shopId, workspaceId, channelShopId);
    }

    Cursor cursor(UUID shopId) {
        return jdbc.sql("""
                        select checkpoint, next_run_at, lease_owner, lease_until
                        from sync_cursor where shop_id = ? and kind = 'ORDER'""")
                .param(shopId)
                .query((rs, n) -> new Cursor(
                        instant(rs.getObject("checkpoint", OffsetDateTime.class)),
                        instant(rs.getObject("next_run_at", OffsetDateTime.class)),
                        rs.getString("lease_owner"),
                        instant(rs.getObject("lease_until", OffsetDateTime.class))))
                .single();
    }

    void setNextRunAt(UUID shopId, String sqlExpression) {
        jdbc.sql("update sync_cursor set next_run_at = " + sqlExpression + " where shop_id = ? and kind = 'ORDER'")
                .param(shopId)
                .update();
    }

    // Đưa việc về trạng thái tới hạn (như thể đã chờ xong backoff hoặc chu kỳ). Không chạm cột lease.
    void makeDue(UUID shopId) {
        setNextRunAt(shopId, "now() - interval '1 second'");
    }

    List<InboxRow> inbox(UUID shopId) {
        return jdbc.sql("""
                        select channel_order_id, channel_status, status, attempts, next_attempt_at, lease_owner
                        from webhook_inbox where shop_id = ? order by received_at, id""")
                .param(shopId)
                .query((rs, rowNum) -> new InboxRow(
                        rs.getString("channel_order_id"),
                        rs.getString("channel_status"),
                        rs.getString("status"),
                        rs.getInt("attempts"),
                        instant(rs.getObject("next_attempt_at", OffsetDateTime.class)),
                        rs.getString("lease_owner")))
                .list();
    }

    int inboxSize() {
        return jdbc.sql("select count(*) from webhook_inbox").query(Integer.class).single();
    }

    // Như thể backoff của các dòng Pending đã hết.
    void makeInboxDue(UUID shopId) {
        jdbc.sql("update webhook_inbox set next_attempt_at = now() - interval '1 second' where shop_id = ?")
                .param(shopId)
                .update();
    }

    // Đặt received_at về quá khứ để thử phần dọn dòng cũ.
    void ageInbox(UUID shopId, String interval) {
        jdbc.sql("update webhook_inbox set received_at = now() - cast(? as interval) where shop_id = ?")
                .param(interval)
                .param(shopId)
                .update();
    }

    Instant dbNow() {
        return jdbc.sql("select now()").query(OffsetDateTime.class).single().toInstant();
    }

    // Số transaction của app đang mở mà không chạy câu lệnh nào (đang chờ Java). Qua PgBouncer transaction, server
    // connection của app hiện ở pg_stat_activity với usename của app.
    int appIdleInTransaction() {
        return jdbc.sql("""
                        select count(*) from pg_stat_activity
                        where usename = ? and state like 'idle in transaction%'""")
                .param(APP_ROLE)
                .query(Integer.class)
                .single();
    }

    // true nếu dòng sync_cursor đang bị một transaction khác khóa (FOR UPDATE NOWAIT gặp 55P03).
    boolean cursorRowLocked(UUID shopId) {
        try (Connection connection = DriverManager.getConnection(url, user, password)) {
            connection.setAutoCommit(false);
            try (var statement = connection.prepareStatement(
                    "select 1 from sync_cursor where shop_id = ? for update nowait")) {
                statement.setObject(1, shopId);
                statement.executeQuery().close();
                return false;
            } catch (SQLException e) {
                if ("55P03".equals(e.getSQLState())) {
                    return true;
                }
                throw e;
            } finally {
                connection.rollback();
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // timestamptz giữ tới micro giây: làm tròn trước khi ghi để giá trị đọc lại bằng đúng giá trị đã ghi.
    static Instant micros(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MICROS);
    }

    private static @Nullable OffsetDateTime utc(@Nullable Instant instant) {
        return instant == null ? null : micros(instant).atOffset(ZoneOffset.UTC);
    }

    private static @Nullable Instant instant(@Nullable OffsetDateTime value) {
        return value == null ? null : value.toInstant();
    }
}
