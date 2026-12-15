package io.github.hoangduoc0603.commercehub.connector.adapter.in.shopee;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Locale;

import io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee.ShopeeProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookReceiver;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookReceiver.OrderPush;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.WebhookReceiver.Outcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

// Endpoint nhận push của Shopee (case 6, F5.2a, BR-30). Chỉ ba việc: kiểm chữ ký, ghi bền, trả lời.
//
//   sai/thiếu chữ ký              → 401, không ghi gì.
//   ghi bền xong (kể cả trùng)    → 200, body rỗng. Shopee coi push thành công khi có 2xx VÀ body rỗng trong 3 s
//                                   (developer-guide/18 "Push Mechanism Retry Logic"; push-mechanism/1, tra 2026-12-15).
//   không ghi được (DB lỗi)       → exception lên Spring → 500: Shopee gửi lại sau 300 s, 1800 s, 10800 s. Không bao
//                                   giờ trả 2xx khi chưa ghi bền.
//   chữ ký đúng nhưng không dùng được (loại push chưa xử lý, Shop không có, body hỏng) → 200 và bỏ qua. Gửi lại cũng
//                                   không khác đi, mà mỗi lần không 2xx kéo tỷ lệ thành công xuống: dưới 30% trên hơn
//                                   600 push trong 6 giờ thì Shopee TẮT subscription và push bị lỡ không gửi lại.
//                                   Đối soát (F5.2b) kéo bù các đơn này.
@RestController
class ShopeePushController {

    private static final Logger log = LoggerFactory.getLogger(ShopeePushController.class);
    static final String PATH = "/webhooks/shopee";
    static final String MARKETPLACE = "SHOPEE";
    // order_status_push. Loại khác (2: thu hồi ủy quyền, 4: mã vận đơn…) thuộc case khác.
    static final int ORDER_STATUS_PUSH = 3;

    private final ShopeePushSignature signature;
    private final WebhookReceiver receiver;
    private final JsonMapper json;
    private final MeterRegistry meters;

    ShopeePushController(ShopeeProperties shopee, ShopeePushProperties push, WebhookReceiver receiver,
                         JsonMapper json, MeterRegistry meters) {
        this.signature = new ShopeePushSignature(shopee.partnerKey(), push.callbackUrl().toString());
        this.receiver = receiver;
        this.json = json;
        this.meters = meters;
    }

    // byte[]: giữ nguyên byte sàn gửi để kiểm chữ ký. Không nhận JsonNode hay record: Spring sẽ parse trước khi kiểm.
    @PostMapping(PATH)
    ResponseEntity<Void> receive(@RequestBody(required = false) byte @Nullable [] body,
                                 @RequestHeader(name = HttpHeaders.AUTHORIZATION, required = false)
                                 @Nullable String authorization) {
        byte[] raw = body == null ? new byte[0] : body;
        if (!signature.matches(raw, authorization)) {
            count("bad_signature");
            log.warn("Rejected a Shopee push with a missing or wrong signature ({} bytes)", raw.length);
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
        }
        OrderPush push;
        try {
            JsonNode message = json.readTree(raw);
            int code = message.path("code").asInt(-1);
            if (code != ORDER_STATUS_PUSH) {
                count("ignored");
                log.debug("Ignored Shopee push code {}", code);
                return ResponseEntity.ok().build();
            }
            push = orderPush(message, new String(raw, StandardCharsets.UTF_8));
        } catch (JacksonException | IllegalArgumentException e) {
            count("invalid");
            log.warn("Ignored a signed Shopee push that could not be read: {}", e.getMessage());
            return ResponseEntity.ok().build();
        }
        Outcome outcome = receiver.orderChanged(push);
        count(outcome.name().toLowerCase(Locale.ROOT));
        if (outcome == Outcome.UNKNOWN_SHOP) {
            log.warn("Ignored a Shopee push for shop {} that is not connected", push.channelShopId());
        }
        return ResponseEntity.ok().build();
    }

    // Định dạng theo push-mechanism/1 (order_status_push, tra 2026-12-15):
    // {"data":{"ordersn":"…","status":"…","update_time":1660123127,…},"shop_id":727720655,"code":3,"timestamp":…}
    private static OrderPush orderPush(JsonNode message, String payload) {
        JsonNode data = message.path("data");
        long shopId = message.path("shop_id").asLong(0);
        String orderSn = data.path("ordersn").asString("");
        String status = data.path("status").asString("");
        long updateTime = data.path("update_time").asLong(0);
        if (shopId <= 0 || orderSn.isEmpty() || status.isEmpty() || updateTime <= 0) {
            throw new IllegalArgumentException("order_status_push without shop_id, ordersn, status or update_time");
        }
        return new OrderPush(MARKETPLACE, Long.toString(shopId), ORDER_STATUS_PUSH, orderSn, status,
                Instant.ofEpochSecond(updateTime), payload);
    }

    private void count(String outcome) {
        Counter.builder("connector.webhook.received")
                .description("Push nhận được ở endpoint webhook, theo kết quả")
                .tag("marketplace", MARKETPLACE)
                .tag("outcome", outcome)
                .register(meters)
                .increment();
    }
}
