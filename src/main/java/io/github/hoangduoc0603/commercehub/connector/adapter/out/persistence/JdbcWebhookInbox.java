package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.application.CurrentWorkspace;
import io.github.hoangduoc0603.commercehub.connector.application.WebhookProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.WebhookInbox;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

// Webhook inbox (case 6). Cùng cách giữ lease với JdbcSyncQueue: claim bằng hàm SECURITY DEFINER (chéo Workspace),
// ghi kết quả trong transaction của Workspace với điều kiện "lease còn hạn và còn là của mình" trong cùng câu UPDATE.
@Repository
class JdbcWebhookInbox implements WebhookInbox {

    private final JdbcClient jdbc;
    private final WebhookProperties properties;

    JdbcWebhookInbox(JdbcClient jdbc, WebhookProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
    }

    // ON CONFLICT DO NOTHING trên webhook_inbox_change_key: push trùng không lỗi, không ghi, và hai request trùng tới
    // cùng lúc thì một cái chờ cái kia commit rồi thấy xung đột (không có cửa sổ "kiểm rồi mới ghi").
    @Override
    @Transactional
    public boolean add(NewEntry entry) {
        return jdbc.sql("""
                        insert into webhook_inbox (workspace_id, id, shop_id, push_code, channel_order_id,
                                                   channel_status, channel_update_time, payload)
                        values (:workspaceId, :id, :shopId, :pushCode, :channelOrderId,
                                :channelStatus, :channelUpdateTime, cast(:payload as jsonb))
                        on conflict on constraint webhook_inbox_change_key do nothing""")
                .param("workspaceId", CurrentWorkspace.id())
                .param("id", entry.id())
                .param("shopId", entry.shopId())
                .param("pushCode", entry.pushCode())
                .param("channelOrderId", entry.channelOrderId())
                .param("channelStatus", entry.channelStatus())
                .param("channelUpdateTime", entry.channelUpdateTime().atOffset(ZoneOffset.UTC))
                .param("payload", entry.payload())
                .update() == 1;
    }

    // Không @Transactional: một câu lệnh, autocommit, lease commit ngay (như JdbcSyncQueue.claimDue).
    @Override
    public List<ClaimedEntry> claimDue(String instanceId, int max) {
        return jdbc.sql("""
                        select workspace_id, id, shop_id, channel_order_id
                        from claim_webhook_inbox(:owner, make_interval(secs => :ttlSeconds), :max)""")
                .param("owner", instanceId)
                .param("ttlSeconds", seconds(properties.leaseTtl()))
                .param("max", max)
                .query(ClaimedEntry.class)
                .list();
    }

    @Override
    @Transactional
    public int markDone(Collection<UUID> ids, String instanceId) {
        return jdbc.sql("""
                        update webhook_inbox
                        set status = 'Done',
                            processed_at = now(),
                            lease_owner = null,
                            lease_until = null
                        where workspace_id = :workspaceId and id in (:ids)
                          and lease_owner = :owner and lease_until > now()""")
                .param("workspaceId", CurrentWorkspace.id())
                .param("ids", ids)
                .param("owner", instanceId)
                .update();
    }

    // Backoff theo attempts của TỪNG dòng (một lô có thể trộn dòng mới và dòng đã lỗi nhiều lần): initial × 2^attempts,
    // trần max. Trả về số dòng vừa chuyển Abandoned.
    @Override
    @Transactional
    public int retryLater(Collection<UUID> ids, String instanceId) {
        return jdbc.sql("""
                        update webhook_inbox
                        set attempts = attempts + 1,
                            status = case when attempts + 1 >= :maxAttempts then 'Abandoned' else 'Pending' end,
                            next_attempt_at = now() + make_interval(secs =>
                                least(:initialSeconds * power(2, least(attempts, 20)), :maxSeconds)),
                            lease_owner = null,
                            lease_until = null
                        where workspace_id = :workspaceId and id in (:ids)
                          and lease_owner = :owner and lease_until > now()
                        returning status""")
                .param("maxAttempts", properties.maxAttempts())
                .param("initialSeconds", seconds(properties.backoff().initial()))
                .param("maxSeconds", seconds(properties.backoff().max()))
                .param("workspaceId", CurrentWorkspace.id())
                .param("ids", ids)
                .param("owner", instanceId)
                .query(String.class)
                .list()
                .stream()
                .filter("Abandoned"::equals)
                .mapToInt(status -> 1)
                .sum();
    }

    @Override
    @Transactional
    public int postpone(Collection<UUID> ids, String instanceId, Duration delay) {
        return jdbc.sql("""
                        update webhook_inbox
                        set next_attempt_at = now() + make_interval(secs => :delaySeconds),
                            lease_owner = null,
                            lease_until = null
                        where workspace_id = :workspaceId and id in (:ids)
                          and lease_owner = :owner and lease_until > now()""")
                .param("delaySeconds", seconds(delay))
                .param("workspaceId", CurrentWorkspace.id())
                .param("ids", ids)
                .param("owner", instanceId)
                .update();
    }

    @Override
    @Transactional(readOnly = true)
    public Map<String, Instant> latestPushed(UUID shopId, Collection<String> channelOrderIds) {
        Map<String, Instant> result = new HashMap<>();
        if (channelOrderIds.isEmpty()) {
            return result;
        }
        jdbc.sql("""
                        select channel_order_id, max(channel_update_time) as latest
                        from webhook_inbox
                        where workspace_id = :workspaceId and shop_id = :shopId and channel_order_id in (:ids)
                        group by channel_order_id""")
                .param("workspaceId", CurrentWorkspace.id())
                .param("shopId", shopId)
                .param("ids", channelOrderIds)
                .query((rs, rowNum) -> result.put(rs.getString("channel_order_id"),
                        rs.getObject("latest", OffsetDateTime.class).toInstant()))
                .list();
        return result;
    }

    @Override
    public int purge(Duration olderThan, int max) {
        return jdbc.sql("select purge_webhook_inbox(make_interval(secs => :olderThanSeconds), :max)")
                .param("olderThanSeconds", seconds(olderThan))
                .param("max", max)
                .query(Integer.class)
                .single();
    }

    private static double seconds(Duration duration) {
        return duration.toMillis() / 1000.0;
    }
}
