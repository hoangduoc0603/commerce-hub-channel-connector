package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;

// Mã hóa token khi lưu (N11, ADR-0016). Ciphertext gắn với đúng (Workspace, Shop) bằng associated data.
public interface TokenCipher {

    Sealed seal(TokenPair tokens, UUID workspaceId, UUID shopId);

    // Ném IllegalStateException nếu ciphertext bị sửa, thuộc Shop hoặc Workspace khác, hoặc mã bằng khóa không còn.
    TokenPair open(byte[] ciphertext, UUID workspaceId, UUID shopId);

    // keyId: ID khóa primary lúc mã hóa, ghi vào cột key_id.
    record Sealed(byte[] ciphertext, long keyId) {
    }
}
