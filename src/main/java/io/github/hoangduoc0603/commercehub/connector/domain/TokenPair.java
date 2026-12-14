package io.github.hoangduoc0603.commercehub.connector.domain;

// Cặp token của một Shop. Luôn đi cùng nhau: sàn cấp cả hai trong một lần, nên lưu thành một ciphertext (ADR-0016).
public record TokenPair(String accessToken, String refreshToken) {

    // Token là bí mật (N11): không ra log, kể cả khi record bị in trong exception.
    @Override
    public String toString() {
        return "TokenPair[redacted]";
    }
}
