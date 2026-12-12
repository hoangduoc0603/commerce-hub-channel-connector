package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import java.util.Optional;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class JdbcShopRepository implements ShopRepository {

    private final JdbcClient jdbc;

    JdbcShopRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // RLS lọc theo Workspace hiện tại: Shop của Workspace khác trả rỗng. @Transactional vì RLS (xem
    // JdbcSyncQueue.complete).
    @Override
    @Transactional(readOnly = true)
    public Optional<Shop> find(UUID shopId) {
        return jdbc.sql("""
                        select id, workspace_id, marketplace, channel_shop_id, status
                        from shop where id = ?""")
                .param(shopId)
                .query(Shop.class)
                .optional();
    }
}
