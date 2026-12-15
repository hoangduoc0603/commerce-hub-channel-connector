package io.github.hoangduoc0603.commercehub.connector.adapter.in.shopee;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.HexFormat;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.jspecify.annotations.Nullable;

// Kiểm chữ ký push của Shopee (case 6, BR-30). Nguồn, tra 2026-12-15 bằng trình duyệt tích hợp:
//   https://open.shopee.com/developer-guide/18 mục "Push Authorization" (Last Updated 2023-01-16):
//   header Authorization = hex(HMAC-SHA256(partner_key, callback_url + "|" + body)).
// Hai điểm dễ sai:
//   - Ký trên BYTE GỐC của body, không trên JSON đã parse rồi in lại (thứ tự key, khoảng trắng, escape Unicode đổi là
//     chữ ký đổi). Tài liệu cũng dặn không dùng json.loads trước khi kiểm.
//   - So sánh thời gian hằng (MessageDigest.isEqual), không dùng String.equals: equals dừng ở byte sai đầu tiên, nên
//     thời gian trả lời lộ ra số byte đúng, và kẻ tấn công dò dần được chữ ký (timing attack).
final class ShopeePushSignature {

    private static final String ALGORITHM = "HmacSHA256";

    // null: chưa cấu hình partner key (môi trường không nối Shopee). Khi đó mọi push bị từ chối.
    private final @Nullable SecretKeySpec key;
    private final byte[] prefix;

    ShopeePushSignature(String partnerKey, String callbackUrl) {
        this.key = partnerKey.isEmpty()
                ? null
                : new SecretKeySpec(partnerKey.getBytes(StandardCharsets.UTF_8), ALGORITHM);
        this.prefix = (callbackUrl + "|").getBytes(StandardCharsets.UTF_8);
    }

    boolean matches(byte[] body, @Nullable String authorization) {
        if (key == null || authorization == null || authorization.isBlank()) {
            return false;
        }
        byte[] given;
        try {
            // Hex hoa hay thường đều được; so sánh trên byte nên không phụ thuộc cách viết.
            given = HexFormat.of().parseHex(authorization.strip());
        } catch (IllegalArgumentException e) {
            return false;
        }
        return MessageDigest.isEqual(expected(body), given);
    }

    private byte[] expected(byte[] body) {
        if (key == null) {
            throw new IllegalStateException("No Shopee partner key");
        }
        try {
            // Mac không an toàn khi dùng chung giữa các luồng: mỗi lần kiểm một instance.
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(key);
            mac.update(prefix);
            return mac.doFinal(body);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
