package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopAuthorizationRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

// Cổng MarketplaceOrders cho Shopee (F2.4a). Nguồn, tra 2026-12-14 bằng trình duyệt tích hợp:
//   https://open.shopee.com/documents/v2/v2.order.get_order_list?module=94&type=1 (Update Log mới nhất 2026-11-05)
//   https://open.shopee.com/documents/v2/v2.order.get_order_detail?module=94&type=1 (Update Log mới nhất 2026-12-11)
// Phải chạy trong CurrentWorkspace của Shop: access token đọc từ shop_authorization (RLS).
// Access token hết hạn thì sàn trả invalid_acceess_token (ShopeeApiException); đường 401 → refresh chưa làm (case 4).
@Component
class ShopeeOrders implements MarketplaceOrders {

    static final String LIST_PATH = "/api/v2/order/get_order_list";
    static final String DETAIL_PATH = "/api/v2/order/get_order_detail";
    // "The limit of page_size if between 1 and 100."
    private static final int PAGE_SIZE = 100;
    // Field không trả mặc định mà ChannelOrder cần.
    private static final String DETAIL_FIELDS = "item_list,recipient_address,total_amount";

    private final ShopeeClient client;
    private final ShopAuthorizationRepository authorizations;

    ShopeeOrders(ShopeeClient client, ShopAuthorizationRepository authorizations) {
        this.client = client;
        this.authorizations = authorizations;
    }

    @Override
    public OrderIdPage listUpdated(Shop shop, Instant from, Instant to, @Nullable String cursor) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("time_range_field", "update_time");
        // Sàn tính theo giây: làm tròn ra ngoài để cửa sổ không hẹp đi (đơn trùng ở mép đã có version guard, case 1).
        params.put("time_from", Long.toString(from.getEpochSecond()));
        params.put("time_to", Long.toString(to.getNano() == 0 ? to.getEpochSecond() : to.getEpochSecond() + 1));
        params.put("page_size", Integer.toString(PAGE_SIZE));
        // Để PENDING hiện ra thay vì bị gộp vào trạng thái cũ (SRS 4.1: PENDING → OnHold).
        params.put("request_order_status_pending", "true");
        if (cursor != null) {
            params.put("cursor", cursor);
        }
        JsonNode response = client.getShop(LIST_PATH, shopId(shop), accessToken(shop), params);
        List<String> ids = new ArrayList<>();
        for (JsonNode order : response.path("order_list")) {
            ids.add(order.path("order_sn").asString());
        }
        // "The value of next_cursor will be empty string when more is false."
        String next = response.path("more").asBoolean(false) ? response.path("next_cursor").asString("") : "";
        return new OrderIdPage(ids, next.isEmpty() ? null : next);
    }

    @Override
    public List<ChannelOrder> getDetails(Shop shop, List<String> channelOrderIds) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("order_sn_list", String.join(",", channelOrderIds));
        params.put("response_optional_fields", DETAIL_FIELDS);
        params.put("request_order_status_pending", "true");
        JsonNode response = client.getShop(DETAIL_PATH, shopId(shop), accessToken(shop), params);
        List<ChannelOrder> orders = new ArrayList<>();
        for (JsonNode order : response.path("order_list")) {
            orders.add(toChannelOrder(order));
        }
        return orders;
    }

    private String accessToken(Shop shop) {
        return authorizations.find(shop.id())
                .orElseThrow(() -> new IllegalStateException("Shop " + shop.id() + " has no authorization"))
                .tokens().accessToken();
    }

    private static long shopId(Shop shop) {
        return Long.parseLong(shop.channelShopId());
    }

    static ChannelOrder toChannelOrder(JsonNode order) {
        String channelStatus = order.path("order_status").asString();
        String currency = order.path("currency").asString();
        List<Line> lines = new ArrayList<>();
        for (JsonNode item : order.path("item_list")) {
            int quantity = item.path("model_quantity_purchased").asInt();
            // model_discounted_price là đơn giá; bundle deal trả 0 (tài liệu: dùng GetEscrowDetails). Chấp nhận ở G1.
            BigDecimal unitPrice = item.path("model_discounted_price").decimalValue(BigDecimal.ZERO);
            long modelId = item.path("model_id").asLong(0);
            String modelSku = item.path("model_sku").asString("");
            lines.add(new Line(
                    item.path("item_id").asString(),
                    // model_id 0: sản phẩm không có biến thể.
                    modelId == 0 ? null : Long.toString(modelId),
                    modelSku.isEmpty() ? item.path("item_sku").asString("") : modelSku,
                    item.path("item_name").asString(""),
                    quantity,
                    item.path("cancelled_qty").asInt(0),
                    minor(unitPrice.multiply(BigDecimal.valueOf(quantity)), currency)));
        }
        return new ChannelOrder(
                order.path("order_sn").asString(),
                channelStatus,
                status(channelStatus),
                "IN_CANCEL".equals(channelStatus),
                Instant.ofEpochSecond(order.path("create_time").asLong()),
                Instant.ofEpochSecond(order.path("update_time").asLong()),
                order.path("cod").asBoolean(false),
                // "This value will only return after the buyer has completed payment."
                minor(order.path("total_amount").decimalValue(BigDecimal.ZERO), currency),
                currency,
                recipient(order.path("recipient_address")),
                lines);
    }

    // SRS mục 4.1. IN_CANCEL giữ trạng thái chuẩn hóa trước đó (order giữ status cũ khi nhận null) và bật cờ yêu cầu
    // hủy. Trạng thái lạ (INVOICE_PENDING, TO_RETURN, mã mới của sàn) cũng là null (BR-33); metric
    // channel_status_unmapped_total chưa làm.
    static @Nullable String status(String shopeeStatus) {
        return switch (shopeeStatus) {
            case "UNPAID" -> "PendingPayment";
            case "PENDING" -> "OnHold";
            case "READY_TO_SHIP" -> "ToProcess";
            case "PROCESSED", "RETRY_SHIP" -> "ReadyToShip";
            case "SHIPPED" -> "Shipping";
            case "TO_CONFIRM_RECEIVE" -> "Delivered";
            case "COMPLETED" -> "Completed";
            case "CANCELLED" -> "Cancelled";
            default -> null;
        };
    }

    // Đơn ON_HOLD hoặc chưa thanh toán có thể trả địa chỉ rỗng.
    private static @Nullable Recipient recipient(JsonNode address) {
        String name = address.path("name").asString("");
        String phone = address.path("phone").asString("");
        String full = address.path("full_address").asString("");
        if (name.isEmpty() && phone.isEmpty() && full.isEmpty()) {
            return null;
        }
        return new Recipient(name, phone, full);
    }

    // Số tiền float của sàn → đơn vị nhỏ nhất của tiền tệ (VND: 0 chữ số thập phân, MYR: 2).
    private static long minor(BigDecimal amount, String currency) {
        int digits = Math.max(Currency.getInstance(currency).getDefaultFractionDigits(), 0);
        return amount.movePointRight(digits).setScale(0, RoundingMode.HALF_UP).longValueExact();
    }
}
