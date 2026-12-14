package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.net.URI;
import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

// Khóa ứng dụng Shopee (partner) và lớp chịu lỗi khi gọi sàn (case 7). SIM-01: adapter chạy với sàn thật chỉ bằng
// cách đổi base URL và khóa. Giá trị production và lý do ở application.yaml.
@ConfigurationProperties("connector.shopee")
public record ShopeeProperties(
        // Host của Open API, ví dụ https://partner.shopeemobile.com hoặc marketplace-sim.
        URI baseUrl,
        long partnerId,
        String partnerKey,
        // Mở kết nối TCP + TLS.
        Duration connectTimeout,
        // Toàn bộ request kể cả đọc hết body: JdkClientHttpRequest của Spring 7.1 đóng response khi hết giờ
        // (TimeoutHandler), không chỉ chờ tới header như HttpRequest.timeout của JDK.
        Duration readTimeout,
        // get_order_list, get_order_detail: đọc, gửi lại an toàn.
        Group orders,
        // RefreshAccessToken: KHÔNG gửi lại trong cùng lời gọi (refresh token xoay vòng, BR-10).
        Group auth) {

    // Một nhóm endpoint có breaker và retry budget riêng: nhóm này hỏng không chặn nhóm kia (N7).
    public record Group(
            // Tính cả lần đầu. 1: không thử lại.
            int maxAttempts,
            // Chờ trước lần thử lại thứ n: ngẫu nhiên trong [w/2, w] với w = retryWait × 2^(n−1).
            Duration retryWait,
            // Mỗi lời gọi gửi vào ngân sách chừng này lượt thử lại; mỗi lần thử lại tiêu 1 (retry budget).
            double retryBudgetRatio,
            // Trần của ngân sách, cũng là số lượt có sẵn lúc khởi động.
            int retryBudgetMax,
            Breaker breaker) {
    }

    // Circuit breaker (Resilience4j, count-based). Chỉ lỗi phía sàn mới được tính (MarketplaceUnavailableException).
    public record Breaker(
            int slidingWindow,
            int minimumCalls,
            float failureRatePercent,
            // Lời gọi chậm hơn mức này cũng tính là xấu: sàn chậm dần thì mở trước khi mọi lời gọi chạm timeout.
            Duration slowCall,
            float slowCallRatePercent,
            Duration openWait,
            int halfOpenCalls) {
    }

    // Partner key là bí mật: ký được request cho mọi Shop đã ủy quyền.
    @Override
    public String toString() {
        return "ShopeeProperties[baseUrl=" + baseUrl + ", partnerId=" + partnerId + ", partnerKey=redacted]";
    }
}
