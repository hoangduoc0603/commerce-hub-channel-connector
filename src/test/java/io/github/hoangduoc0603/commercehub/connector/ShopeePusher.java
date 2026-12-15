package io.github.hoangduoc0603.commercehub.connector;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.jspecify.annotations.Nullable;

// Shopee gửi push (case 6), như mô tả ở developer-guide/18 và push-mechanism/1 (tra 2026-12-15): HTTP POST JSON tới
// callback URL, header Authorization = hex(HMAC-SHA256(partner_key, callback_url + "|" + body)), timeout 3 s.
// Test tự quyết định gửi trùng, gửi đảo thứ tự hay không gửi (SIM-15 thu nhỏ); sàn giả (FakeShopeeServer) giữ trạng
// thái thật của đơn mà API trả về.
final class ShopeePusher {

    // Khớp connector.shopee.push.callback-url ở src/test/resources/config/application.yaml: URL công khai, khác URL
    // test thực sự gọi tới (localhost, cổng ngẫu nhiên), như khi đứng sau Gateway.
    static final String CALLBACK_URL = "https://connector.example.test/webhooks/shopee";
    static final String PATH = "/webhooks/shopee";

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    private final URI endpoint;

    ShopeePusher(int port) {
        this.endpoint = URI.create("http://localhost:" + port + PATH);
    }

    record Response(int status, String body, Duration took) {
    }

    // order_status_push (code 3), ký đúng.
    Response orderStatus(long shopId, String orderSn, String status, Instant updateTime) {
        String body = orderStatusBody(shopId, orderSn, status, updateTime, Instant.now());
        return send(body, sign(CALLBACK_URL, body, FakeShopeeServer.PARTNER_KEY));
    }

    // Đúng định dạng mẫu "Push Contents" của order_status_push. sentAt: field timestamp ở ngoài data (lúc gửi).
    static String orderStatusBody(long shopId, String orderSn, String status, Instant updateTime, Instant sentAt) {
        return """
                {"data":{"items":[],"ordersn":"%s","status":"%s","completed_scenario":"","update_time":%d},\
                "shop_id":%d,"code":3,"timestamp":%d}""".formatted(orderSn, status, updateTime.getEpochSecond(),
                shopId, sentAt.getEpochSecond());
    }

    Response send(String body, @Nullable String authorization) {
        HttpRequest.Builder request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(3))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (authorization != null) {
            request.header("Authorization", authorization);
        }
        long start = System.nanoTime();
        try {
            HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
            return new Response(response.statusCode(), response.body(), Duration.ofNanos(System.nanoTime() - start));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    static String sign(String url, String body, String partnerKey) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(partnerKey.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal((url + "|" + body).getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
