package io.github.hoangduoc0603.commercehub.connector.application.port.in;

import java.time.Instant;
import java.util.UUID;

// Làm mới token của một Shop nếu đã tới lúc (F2.2a). Gọi trong context Workspace của Shop (CurrentWorkspace.callIn).
// BR-10: dù bao nhiêu luồng, bao nhiêu instance cùng gọi cho một Shop, sàn chỉ nhận một lời gọi refresh cho mỗi
// refresh token.
// Ném MarketplaceUnavailableException khi sàn lỗi tạm thời: token giữ nguyên, nơi gọi thử lại sau.
public interface TokenRefresh {

    Outcome refreshIfDue(UUID shopId);

    sealed interface Outcome {
    }

    // Lời gọi này (hoặc luồng khác trong cùng instance mà nó chờ chung) đã làm mới.
    record Refreshed(Instant accessExpiresAt) implements Outcome {
    }

    // Token còn đủ hạn, kể cả vì instance khác vừa làm mới xong. Không gọi sàn.
    record StillFresh(Instant accessExpiresAt) implements Outcome {
    }

    // Instance khác đang giữ quyền refresh. Không gọi sàn; hỏi lại sau.
    record BusyElsewhere() implements Outcome {
    }

    // Sàn từ chối refresh token: Shop đã chuyển Disconnected, token đã xóa.
    record Disconnected() implements Outcome {
    }

    // Shop không có ủy quyền (đã ngắt kết nối trước đó).
    record NotAuthorized() implements Outcome {
    }
}
