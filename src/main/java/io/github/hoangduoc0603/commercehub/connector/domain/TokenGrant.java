package io.github.hoangduoc0603.commercehub.connector.domain;

import java.time.Instant;

// Token sàn vừa cấp (lúc kết nối hoặc lúc refresh), mốc hết hạn đã đổi sang Instant. Adapter lo khác biệt giữa sàn:
// Shopee trả số giây còn lại, TikTok trả Unix timestamp (AS-07, AS-11).
public record TokenGrant(TokenPair tokens, Instant accessExpiresAt, Instant refreshExpiresAt) {
}
