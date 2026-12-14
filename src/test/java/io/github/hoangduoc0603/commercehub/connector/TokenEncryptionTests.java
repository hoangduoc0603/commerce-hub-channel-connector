package io.github.hoangduoc0603.commercehub.connector;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.AuthorizationRow;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

// Case 4: token mã hóa khi lưu bằng Tink AEAD (N11, ADR-0016).
class TokenEncryptionTests extends SyncTestSupport {

    // Ai đọc được DB (dump, backup, superuser) không thấy token; key_id là khóa primary của keyset.
    @Test
    void N11_tokensAreStoredEncrypted() throws IOException {
        ShopRow shop = connectWithTokens(Duration.ofHours(4));
        TokenPair tokens = stored(shop).tokens();

        AuthorizationRow row = db.authorization(shop.shopId()).orElseThrow();
        String raw = new String(row.tokens(), UTF_8);

        assertThat(raw).doesNotContain(tokens.accessToken()).doesNotContain(tokens.refreshToken());
        assertThat(row.keyId()).isEqualTo(primaryKeyIdOfTestKeyset());
    }

    // Associated data gắn ciphertext với (Workspace, Shop): chép sang dòng của Shop khác thì không giải mã được, thay vì
    // âm thầm dùng token của Shop kia.
    @Test
    void N11_tokensCopiedToAnotherShopRowCannotBeDecrypted() {
        ShopRow victim = connectWithTokens(Duration.ofHours(4));
        ShopRow other = connectWithTokens(Duration.ofHours(4));

        db.copyTokens(victim.shopId(), other.shopId());

        assertThatThrownBy(() -> stored(other))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Could not decrypt");
        assertThat(stored(victim).tokens().accessToken()).startsWith("acc-" + victim.channelShopId());
    }

    private static long primaryKeyIdOfTestKeyset() throws IOException {
        String json = new ClassPathResource("tink/test-keyset.json").getContentAsString(UTF_8);
        Matcher m = Pattern.compile("\"primaryKeyId\"\\s*:\\s*(\\d+)").matcher(json);
        assertThat(m.find()).isTrue();
        return Long.parseLong(m.group(1));
    }
}
