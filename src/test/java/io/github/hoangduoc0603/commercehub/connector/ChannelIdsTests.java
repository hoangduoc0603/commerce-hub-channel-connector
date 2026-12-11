package io.github.hoangduoc0603.commercehub.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.domain.ChannelIds;
import org.junit.jupiter.api.Test;

// Cặp mẫu của ADR-0009 (mục sửa 2026-12-11). Kiểm chéo bằng uuid.uuid5 của Python khi chốt. Service nào chép
// ChannelIds (inventory với Warehouse mặc định…) dùng đúng các cặp này.
class ChannelIdsTests {

    static final UUID SHOP = UUID.fromString("019b0a5e-7c00-7000-8000-000000000001");

    @Test
    void ADR0009_orderId() {
        assertThat(ChannelIds.orderId(SHOP, "251211ABCD1234"))
                .isEqualTo(UUID.fromString("81d6d976-2f06-5f00-9dfe-2e92e9451a52"));
    }

    @Test
    void ADR0009_listingId() {
        assertThat(ChannelIds.listingId(SHOP, "100200300", "400500600"))
                .isEqualTo(UUID.fromString("b619a327-1c00-587e-9b9f-bdec7293e778"));
        assertThat(ChannelIds.listingId(SHOP, "100200301", null))
                .isEqualTo(UUID.fromString("dd7307a1-30cc-5f8d-885a-958d0f813114"));
    }

    @Test
    void ADR0009_orderLineId() {
        assertThat(ChannelIds.orderLineId(
                UUID.fromString("81d6d976-2f06-5f00-9dfe-2e92e9451a52"),
                UUID.fromString("b619a327-1c00-587e-9b9f-bdec7293e778")))
                .isEqualTo(UUID.fromString("897703a1-c371-5b94-ae7e-b9ae1e7f987e"));
    }
}
