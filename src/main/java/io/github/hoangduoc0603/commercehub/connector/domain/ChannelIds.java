package io.github.hoangduoc0603.commercehub.connector.domain;

import java.util.UUID;

import com.fasterxml.uuid.Generators;

// ID tất định cho thực thể có gốc ở sàn (ADR-0009). Namespace UUIDv5 là ID của thực thể cha, nên không cần hằng số
// namespace riêng. Quy tắc nối chuỗi và cặp mẫu ghi ở ADR-0009 (mục sửa 2026-12-11); ChannelIdsTests kiểm đúng các
// cặp đó. Đổi ở đây là đổi mọi ID: không đổi.
public final class ChannelIds {

    private ChannelIds() {
    }

    // orderId = v5(shopId, mã đơn của sàn).
    public static UUID orderId(UUID shopId, String channelOrderId) {
        return v5(shopId, channelOrderId);
    }

    // listingId = v5(shopId, mã sản phẩm + "/" + mã biến thể). Không có biến thể thì mã biến thể là chuỗi rỗng.
    public static UUID listingId(UUID shopId, String channelProductId, String channelVariantId) {
        return v5(shopId, channelProductId + "/" + (channelVariantId == null ? "" : channelVariantId));
    }

    // orderLineId = v5(orderId, listingId dạng chuỗi chữ thường có gạch nối).
    public static UUID orderLineId(UUID orderId, UUID listingId) {
        return v5(orderId, listingId.toString());
    }

    // SHA-1, version 5 (RFC 9562 mục 5.5). Tên mã hóa UTF-8.
    private static UUID v5(UUID namespace, String name) {
        return Generators.nameBasedGenerator(namespace).generate(name);
    }
}
