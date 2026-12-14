package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Map;
import java.util.Set;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Component;
import org.springframework.util.StreamUtils;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.util.UriBuilder;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

// Một lời gọi HTTP tới Shopee Open API v2: ký, gửi, đọc phong bì {error, message, request_id, response}, phân loại lỗi.
// Không biết gì về đơn hay token; ShopeeOrders và ShopeeAuth dựng tham số và đọc response.
//
// CASE 7: lớp này CỐ Ý chưa có timeout, retry, circuit breaker hay bulkhead. RestClient.Builder là bản Spring Boot tự
// cấu hình (JDK HttpClient), và Boot không đặt connect timeout hay read timeout nếu không khai spring.http.clients.*:
// sàn không trả lời thì lời gọi chờ mãi. Chủ repo thêm phần đó (docs/cases/07-resilience.md), ở đây hoặc bọc bên ngoài.
@Component
class ShopeeClient {

    // Lỗi phía sàn, thử lại có thể thành công (bảng Business Error Codes của get_order_list và get_order_detail, tra
    // 2026-12-14). Ngoài ra mọi 5xx và 429 cũng là tạm thời.
    private static final Set<String> TRANSIENT_ERRORS = Set.of("error_server", "error_network", "error_busy");

    private final RestClient http;
    private final ShopeeProperties properties;
    private final JsonMapper json;
    private final Clock clock;

    ShopeeClient(RestClient.Builder builder, ShopeeProperties properties, JsonMapper json, Clock clock) {
        this.http = builder.baseUrl(properties.baseUrl().toString()).build();
        this.properties = properties;
        this.json = json;
        this.clock = clock;
    }

    // Shop API (GET): ký bằng partner_id + path + timestamp + access_token + shop_id. Trả field "response".
    JsonNode getShop(String path, long shopId, String accessToken, Map<String, String> params) {
        long timestamp = clock.instant().getEpochSecond();
        String sign = ShopeeSigner.signShop(properties.partnerKey(), properties.partnerId(), path, timestamp,
                accessToken, shopId);
        JsonNode body = send(path, () -> http.get().uri(uri -> {
            common(uri.path(path), timestamp, sign)
                    .queryParam("access_token", accessToken)
                    .queryParam("shop_id", shopId);
            params.forEach(uri::queryParam);
            return uri.build();
        }));
        return body.path("response");
    }

    // Public API (POST, body JSON): ký bằng partner_id + path + timestamp. Trả cả phong bì: token nằm ở cấp ngoài cùng.
    JsonNode postPublic(String path, Map<String, Object> requestBody) {
        long timestamp = clock.instant().getEpochSecond();
        String sign = ShopeeSigner.signPublic(properties.partnerKey(), properties.partnerId(), path, timestamp);
        return send(path, () -> http.post()
                .uri(uri -> common(uri.path(path), timestamp, sign).build())
                .body(requestBody));
    }

    long partnerId() {
        return properties.partnerId();
    }

    private UriBuilder common(UriBuilder uri, long timestamp, String sign) {
        return uri.queryParam("partner_id", properties.partnerId())
                .queryParam("timestamp", timestamp)
                .queryParam("sign", sign);
    }

    private interface Request {
        RestClient.RequestHeadersSpec<?> spec();
    }

    private record Raw(int status, byte[] body) {
    }

    private JsonNode send(String path, Request request) {
        Raw raw;
        try {
            // exchange: đọc thân cả khi status lỗi (Shopee để mã lỗi trong thân, AS-12).
            raw = request.spec().exchange((req, res) ->
                    new Raw(res.getStatusCode().value(), StreamUtils.copyToByteArray(res.getBody())));
        } catch (RestClientException e) {
            // Không kết nối được, mất kết nối giữa chừng, đọc thân lỗi. Có thể sàn ĐÃ nhận và xử lý request.
            throw new MarketplaceUnavailableException("Shopee %s: I/O error: %s".formatted(path, e.getMessage()), e);
        }
        HttpStatusCode status = HttpStatusCode.valueOf(raw.status());
        JsonNode body;
        try {
            body = json.readTree(raw.body());
        } catch (JacksonException e) {
            // Proxy hoặc load balancer trước sàn trả HTML (502, 504…).
            if (status.is5xxServerError() || raw.status() == 429) {
                throw unavailable(path, raw.status(), "non-JSON body");
            }
            throw new ShopeeApiException(raw.status(), "invalid_body", preview(raw.body()), "-");
        }
        String error = body.path("error").asString("");
        if (raw.status() == 429 || status.is5xxServerError() || TRANSIENT_ERRORS.contains(error)) {
            throw unavailable(path, raw.status(), error.isEmpty() ? "-" : error);
        }
        if (!error.isEmpty() || !status.is2xxSuccessful()) {
            throw new ShopeeApiException(raw.status(), error.isEmpty() ? "http_" + raw.status() : error,
                    body.path("message").asString(""), body.path("request_id").asString("-"));
        }
        return body;
    }

    private static MarketplaceUnavailableException unavailable(String path, int status, String error) {
        return new MarketplaceUnavailableException("Shopee %s: HTTP %d, error %s".formatted(path, status, error));
    }

    private static String preview(byte[] body) {
        String text = new String(body, StandardCharsets.UTF_8);
        return text.length() > 200 ? text.substring(0, 200) + "…" : text;
    }
}
