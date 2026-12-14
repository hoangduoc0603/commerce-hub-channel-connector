package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

// Chữ ký request của Shopee Open API v2. Nguồn: https://open.shopee.com/developer-guide/16 mục "Signature calculation"
// (tra 2026-11-29, docs/research/2026-11-shopee-auth.md):
//   Shop API:   partner_id + api path + timestamp + access_token + shop_id
//   Public API: partner_id + api path + timestamp
//   sign = hex thường của HMAC-SHA256(partner_key dạng UTF-8, base string). Không ký query khác, không ký body.
// HexFormat chứ không String.format("%032x"): demo Java của tài liệu mất số 0 đầu.
final class ShopeeSigner {

    private ShopeeSigner() {
    }

    static String signPublic(String partnerKey, long partnerId, String path, long timestamp) {
        return hmac(partnerKey, partnerId + path + timestamp);
    }

    static String signShop(String partnerKey, long partnerId, String path, long timestamp, String accessToken,
                           long shopId) {
        return hmac(partnerKey, partnerId + path + timestamp + accessToken + shopId);
    }

    private static String hmac(String key, String base) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(base.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException | IllegalArgumentException e) {
            // IllegalArgumentException: partner key rỗng (thiếu cấu hình).
            throw new IllegalStateException("Cannot sign Shopee request: check connector.shopee.partner-key", e);
        }
    }
}
