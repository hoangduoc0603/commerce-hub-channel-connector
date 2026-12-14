package io.github.hoangduoc0603.commercehub.connector.adapter.out.crypto;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.UUID;

import com.google.crypto.tink.Aead;
import com.google.crypto.tink.InsecureSecretKeyAccess;
import com.google.crypto.tink.KeysetHandle;
import com.google.crypto.tink.RegistryConfiguration;
import com.google.crypto.tink.TinkJsonProtoKeysetFormat;
import com.google.crypto.tink.aead.AeadConfig;
import io.github.hoangduoc0603.commercehub.connector.application.TokenProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.TokenCipher;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

// Tink AEAD AES256_GCM (ADR-0016). Tink tự sinh nonce 96 bit ngẫu nhiên cho mỗi lần mã hóa và gắn prefix 5 byte chứa
// ID khóa vào đầu ciphertext, nên giải mã tự chọn đúng khóa khi keyset có nhiều khóa (xoay khóa).
// Tink 1.24: ConfigurationV0 (không cần registry) đã deprecated, nên đăng ký AEAD vào registry toàn cục và dùng
// RegistryConfiguration như tài liệu Java HOWTO của Tink.
@Component
class TinkTokenCipher implements TokenCipher {

    private final Aead aead;
    private final long primaryKeyId;
    private final JsonMapper json;

    TinkTokenCipher(TokenProperties properties, JsonMapper json) throws GeneralSecurityException, IOException {
        // Gọi nhiều lần vô hại.
        AeadConfig.register();
        // Keyset cleartext: lệch khuyến nghị của Tink có chủ đích, lý do ở ADR-0016.
        KeysetHandle keyset = TinkJsonProtoKeysetFormat.parseKeyset(properties.keyset().getContentAsString(UTF_8),
                RegistryConfiguration.get(), InsecureSecretKeyAccess.get());
        this.aead = keyset.getPrimitive(RegistryConfiguration.get(), Aead.class);
        // ID khóa của Tink là số 32 bit không dấu; int của Java có dấu.
        this.primaryKeyId = Integer.toUnsignedLong(keyset.getPrimary().getId());
        this.json = json;
    }

    @Override
    public Sealed seal(TokenPair tokens, UUID workspaceId, UUID shopId) {
        byte[] plaintext = json.writeValueAsBytes(new Plain(tokens.accessToken(), tokens.refreshToken()));
        try {
            return new Sealed(aead.encrypt(plaintext, associatedData(workspaceId, shopId)), primaryKeyId);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Could not encrypt tokens of shop " + shopId, e);
        }
    }

    @Override
    public TokenPair open(byte[] ciphertext, UUID workspaceId, UUID shopId) {
        byte[] plaintext;
        try {
            plaintext = aead.decrypt(ciphertext, associatedData(workspaceId, shopId));
        } catch (GeneralSecurityException e) {
            // Không đính kèm ciphertext hay plaintext vào thông báo.
            throw new IllegalStateException("Could not decrypt tokens of shop " + shopId
                    + ": tampered, moved from another row, or encrypted with a removed key", e);
        }
        Plain plain = json.readValue(plaintext, Plain.class);
        return new TokenPair(plain.accessToken(), plain.refreshToken());
    }

    // Không mã hóa, nhưng phải khớp khi giải mã: ciphertext chỉ mở được ở đúng dòng của đúng Shop, đúng Workspace.
    private static byte[] associatedData(UUID workspaceId, UUID shopId) {
        return (workspaceId + "|" + shopId + "|shop_authorization.tokens").getBytes(UTF_8);
    }

    // Dạng plaintext trước khi mã hóa. JSON để thêm trường sau này (ví dụ scope) mà bản cũ vẫn đọc được.
    private record Plain(String accessToken, String refreshToken) {
    }
}
