package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders.ChannelOrder;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders.Line;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.json.JsonMapper;

// Ánh xạ get_order_detail → ChannelOrder (SRS 4.1, BR-32, BR-33). Fixture rút từ "Response Example" của tài liệu
// (v2.order.get_order_detail, tra 2026-12-14), chỉ giữ field adapter đọc, đổi giá trị cho rõ ca.
class ShopeeOrdersMappingTests {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @ParameterizedTest
    @CsvSource(nullValues = "null", value = {
            "UNPAID, PendingPayment", "PENDING, OnHold", "READY_TO_SHIP, ToProcess", "PROCESSED, ReadyToShip",
            "RETRY_SHIP, ReadyToShip", "SHIPPED, Shipping", "TO_CONFIRM_RECEIVE, Delivered", "COMPLETED, Completed",
            "CANCELLED, Cancelled", "IN_CANCEL, null", "INVOICE_PENDING, null", "TO_RETURN, null", "NEW_STATUS, null"})
    void BR32_BR33_shopeeStatusMapsToTheNormalizedStatus(String shopee, String normalized) {
        assertThat(ShopeeOrders.status(shopee)).isEqualTo(normalized);
    }

    @Test
    void F2_4a_orderDetailMapsToChannelOrder() {
        ChannelOrder order = ShopeeOrders.toChannelOrder(JSON.readTree("""
                {
                  "order_sn": "2404098R48U37H", "region": "MY", "currency": "MYR", "cod": true,
                  "total_amount": 1004.5, "order_status": "IN_CANCEL",
                  "create_time": 1607930885, "update_time": 1608134691,
                  "recipient_address": {"name": "Max", "phone": "3828203",
                    "full_address": "C-15-14 BLOK C JALAN 30/146, Asajaya, 40009, Sarawak"},
                  "item_list": [
                    {"item_id": 2600144043, "item_name": "backpack", "item_sku": "sku", "model_id": 0,
                     "model_name": "", "model_sku": "", "model_quantity_purchased": 2,
                     "model_original_price": 1000.0, "model_discounted_price": 500.25, "cancelled_qty": 1},
                    {"item_id": 2600144044, "item_name": "shirt", "item_sku": "shirt", "model_id": 31,
                     "model_name": "red", "model_sku": "shirt-red", "model_quantity_purchased": 1,
                     "model_discounted_price": 3.99}
                  ]
                }"""));

        assertThat(order.channelOrderId()).isEqualTo("2404098R48U37H");
        assertThat(order.channelStatus()).isEqualTo("IN_CANCEL");
        // IN_CANCEL giữ trạng thái trước (order giữ status cũ khi nhận null) và bật cờ yêu cầu hủy.
        assertThat(order.status()).isNull();
        assertThat(order.cancellationRequested()).isTrue();
        assertThat(order.createdAt()).isEqualTo(Instant.ofEpochSecond(1607930885));
        assertThat(order.updateTime()).isEqualTo(Instant.ofEpochSecond(1608134691));
        assertThat(order.cod()).isTrue();
        // MYR có 2 chữ số thập phân.
        assertThat(order.totalAmountMinor()).isEqualTo(100_450);
        assertThat(order.currency()).isEqualTo("MYR");
        assertThat(order.recipient()).isNotNull();
        assertThat(order.recipient().name()).isEqualTo("Max");
        assertThat(order.lines()).containsExactly(
                // model_id 0: không có biến thể; model_sku rỗng thì lấy item_sku.
                new Line("2600144043", null, "sku", "backpack", 2, 1, 100_050),
                new Line("2600144044", "31", "shirt-red", "shirt", 1, 0, 399));
    }

    // Đơn chưa thanh toán: chưa có total_amount; ON_HOLD: địa chỉ rỗng.
    @Test
    void F2_4a_unpaidOrderWithoutAmountOrAddress() {
        ChannelOrder order = ShopeeOrders.toChannelOrder(JSON.readTree("""
                {"order_sn": "A1", "currency": "VND", "cod": false, "order_status": "UNPAID",
                 "create_time": 1, "update_time": 2,
                 "recipient_address": {"name": "", "phone": "", "full_address": ""}, "item_list": []}"""));

        assertThat(order.status()).isEqualTo("PendingPayment");
        assertThat(order.totalAmountMinor()).isZero();
        assertThat(order.recipient()).isNull();
    }
}
