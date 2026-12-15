package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Set;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.http.client.ClientHttpRequestFactoryBuilder;
import org.springframework.boot.http.client.HttpClientSettings;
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
// Case 7: mọi lời gọi đi qua ShopeeResilience (hạn chót của việc, thử lại có ngân sách, circuit breaker theo nhóm
// endpoint), và HTTP client có connect timeout và read timeout riêng của Shopee, không dùng spring.http.clients.*.
@Component
class ShopeeClient {

    // Lỗi phía sàn, thử lại có thể thành công (bảng Business Error Codes của get_order_list và get_order_detail, tra
    // 2026-12-14). Ngoài ra mọi 5xx và 429 cũng là tạm thời.
    private static final Set<String> TRANSIENT_ERRORS = Set.of("error_server", "error_network", "error_busy");
    // Retry-After lớn hơn mức này coi như bằng mức này: header hỏng hay quá tay không được làm Shop đứng cả ngày. Hàng
    // đợi vẫn còn backoff riêng (trần 15 phút) cho lỗi kéo dài.
    private static final Duration MAX_RETRY_AFTER = Duration.ofHours(1);

    private final RestClient http;
    private final ShopeeProperties properties;
    private final ShopeeResilience resilience;
    private final JsonMapper json;
    private final Clock clock;

    ShopeeClient(RestClient.Builder builder, ShopeeProperties properties, ShopeeResilience resilience,
                 JsonMapper json, Clock clock) {
        // Request factory riêng: timeout của sàn khác timeout của mọi HTTP client khác trong service.
        this.http = builder.baseUrl(properties.baseUrl().toString())
                .requestFactory(ClientHttpRequestFactoryBuilder.jdk().build(HttpClientSettings.defaults()
                        .withConnectTimeout(properties.connectTimeout())
                        .withReadTimeout(properties.readTimeout())))
                .build();
        this.properties = properties;
        this.resilience = resilience;
        this.json = json;
        this.clock = clock;
    }

    // Shop API (GET), nhóm orders: ký bằng partner_id + path + timestamp + access_token + shop_id. Trả "response".
    // Ký lại ở mỗi lần thử: timestamp phải mới (sàn từ chối request cũ hơn 5 phút).
    // shopId là khóa của hạn mức (case 8): sàn đếm theo Shop × nhóm endpoint (SIM-16).
    JsonNode getShop(String path, long shopId, String accessToken, Map<String, String> params) {
        return resilience.orders(shopId, () -> {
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
        });
    }

    // Public API (POST, body JSON), nhóm auth: ký bằng partner_id + path + timestamp. Trả cả phong bì: token nằm ở cấp
    // ngoài cùng. shopId: Shop mà request nói tới (nằm trong body), là khóa của hạn mức.
    JsonNode postPublic(String path, long shopId, Map<String, Object> requestBody) {
        return resilience.auth(shopId, () -> {
            long timestamp = clock.instant().getEpochSecond();
            String sign = ShopeeSigner.signPublic(properties.partnerKey(), properties.partnerId(), path, timestamp);
            return send(path, () -> http.post()
                    .uri(uri -> common(uri.path(path), timestamp, sign).build())
                    .body(requestBody));
        });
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

    private record Raw(int status, byte[] body, @Nullable String retryAfter) {
    }

    private JsonNode send(String path, Request request) {
        Raw raw;
        try {
            // exchange: đọc thân cả khi status lỗi (Shopee để mã lỗi trong thân, AS-12).
            raw = request.spec().exchange((req, res) -> new Raw(res.getStatusCode().value(),
                    StreamUtils.copyToByteArray(res.getBody()), res.getHeaders().getFirst("Retry-After")));
        } catch (RestClientException e) {
            // Không kết nối được, connect timeout, read timeout, mất kết nối giữa chừng. Trừ lỗi kết nối, sàn có thể ĐÃ
            // nhận và xử lý request: vì vậy nhóm auth không thử lại.
            throw new MarketplaceUnavailableException("Shopee %s: I/O error: %s".formatted(path, e.getMessage()), e);
        }
        // 429 theo HTTP status, không theo body (AS-15: mã error chưa xác minh, và proxy trước sàn có thể trả 429 với
        // body không phải JSON). Kiểm trước mọi phân loại khác: 429 không phải lỗi tạm thời của sàn.
        if (raw.status() == 429) {
            throw new ShopeeThrottledException("Shopee %s: HTTP 429".formatted(path), retryAfter(raw.retryAfter()));
        }
        HttpStatusCode status = HttpStatusCode.valueOf(raw.status());
        JsonNode body;
        try {
            body = json.readTree(raw.body());
        } catch (JacksonException e) {
            // Proxy hoặc load balancer trước sàn trả HTML (502, 504…).
            if (status.is5xxServerError()) {
                throw unavailable(path, raw.status(), "non-JSON body");
            }
            throw new ShopeeApiException(raw.status(), "invalid_body", preview(raw.body()), "-");
        }
        String error = body.path("error").asString("");
        if (status.is5xxServerError() || TRANSIENT_ERRORS.contains(error)) {
            throw unavailable(path, raw.status(), error.isEmpty() ? "-" : error);
        }
        if (!error.isEmpty() || !status.is2xxSuccessful()) {
            throw new ShopeeApiException(raw.status(), error.isEmpty() ? "http_" + raw.status() : error,
                    body.path("message").asString(""), body.path("request_id").asString("-"));
        }
        return body;
    }

    // RFC 9110 mục 10.2.3: Retry-After là số giây, hoặc một mốc thời gian dạng HTTP-date. Không đọc được thì như không
    // có header (lớp chịu lỗi dùng giá trị mặc định).
    private @Nullable Duration retryAfter(@Nullable String header) {
        if (header == null || header.isBlank()) {
            return null;
        }
        Duration value;
        try {
            value = Duration.ofSeconds(Long.parseLong(header.trim()));
        } catch (NumberFormatException notSeconds) {
            try {
                Instant at = ZonedDateTime.parse(header.trim(), DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                value = Duration.between(clock.instant(), at);
            } catch (DateTimeParseException notDate) {
                return null;
            }
        }
        if (value.isNegative()) {
            return Duration.ZERO;
        }
        return value.compareTo(MAX_RETRY_AFTER) > 0 ? MAX_RETRY_AFTER : value;
    }

    private static MarketplaceUnavailableException unavailable(String path, int status, String error) {
        return new MarketplaceUnavailableException("Shopee %s: HTTP %d, error %s".formatted(path, status, error));
    }

    private static String preview(byte[] body) {
        String text = new String(body, StandardCharsets.UTF_8);
        return text.length() > 200 ? text.substring(0, 200) + "…" : text;
    }
}
