package io.github.hoangduoc0603.commercehub.connector;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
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

    void truncate() {
        jdbc.sql("truncate sync_cursor, shop").update();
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
