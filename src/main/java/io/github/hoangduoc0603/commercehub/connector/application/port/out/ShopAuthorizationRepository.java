package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import io.github.hoangduoc0603.commercehub.connector.domain.ShopAuthorization;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;

// Bảng shop_authorization, trong Workspace hiện tại (RLS). Token mã hóa và giải mã bên trong adapter.
// Mọi method ghi là MỘT câu lệnh có điều kiện (compare-and-set), commit ngay; không method nào giữ transaction trong
// lúc gọi sàn (ADR-0015, ADR-0022).
public interface ShopAuthorizationRepository {

    // Luồng kết nối Shop (F2.1a) gọi; case 4 chỉ test dùng. token_version bắt đầu từ 0.
    void create(UUID shopId, TokenGrant grant);

    Optional<ShopAuthorization> find(UUID shopId);

    // Nhận quyền refresh cho đúng tokenVersion, trong ttl. false: version đã đổi, hoặc instance khác đang giữ quyền
    // còn hạn.
    boolean claimRefresh(UUID shopId, long tokenVersion, String owner, Duration ttl);

    // Trả quyền refresh (lỗi tạm thời) để lần thử sau không phải chờ hết ttl. Không còn là của owner thì không làm gì.
    void releaseRefresh(UUID shopId, long tokenVersion, String owner);

    // Ghi token mới và tăng version, chỉ khi version vẫn là expectedVersion. Không đòi quyền refresh còn hạn: token mới
    // là token DUY NHẤT còn dùng được, mất nó là mất Shop. false: đã có bên khác ghi.
    boolean replaceTokens(UUID shopId, long expectedVersion, TokenGrant grant);

    // Xóa token và chuyển Shop sang Disconnected với lý do, trong một transaction, chỉ khi version vẫn là
    // expectedVersion. false: đã có bên khác ghi token mới, Shop vẫn dùng được.
    boolean disconnect(UUID shopId, long expectedVersion, String reason);
}
