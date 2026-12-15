package io.github.hoangduoc0603.commercehub.connector.application.port.in;

import java.time.Instant;

// Cổng vào của endpoint webhook (F5.2a, BR-30). Adapter của từng sàn đã kiểm chữ ký và đọc payload; ở đây chỉ còn
// "ghi bền": tìm Shop rồi thêm một dòng vào webhook inbox. Không gọi sàn, không xử lý nghiệp vụ.
public interface WebhookReceiver {

    // Ném exception khi chưa ghi bền được (DB lỗi): endpoint phải trả lỗi để sàn gửi lại, không được trả 2xx.
    Outcome orderChanged(OrderPush push);

    // Một thay đổi trạng thái đơn, như sàn báo. Trạng thái và update_time chỉ để chống trùng và đối soát (BR-31).
    record OrderPush(
            String marketplace,
            String channelShopId,
            int pushCode,
            String channelOrderId,
            String channelStatus,
            Instant channelUpdateTime,
            String payload) {
    }

    enum Outcome {
        // Ghi dòng mới.
        STORED,
        // Đã có dòng cho đúng thay đổi này (sàn gửi lại): không ghi gì.
        DUPLICATE,
        // Không có Shop Active nào ứng với shop_id của sàn: không ghi gì.
        UNKNOWN_SHOP
    }
}
