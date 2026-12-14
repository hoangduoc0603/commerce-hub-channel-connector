package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh;
import io.github.hoangduoc0603.commercehub.connector.domain.SyncCursor;
import org.springframework.stereotype.Component;

// Một đơn vị việc TOKEN (F2.2a, ADR-0015): làm mới nếu tới lúc, rồi hẹn lần sau ở mốc hết hạn − refreshBefore.
// Chủ động: token được đổi trước khi lời gọi API nào gặp 401. Lỗi tạm thời ném ra để SyncWorkerService lùi lịch.
@Component
class TokenSync {

    // Shop không còn ủy quyền: claim_due_syncs không nhận Shop Disconnected, nên số này chỉ để dòng có next_run_at.
    private static final Duration IDLE = Duration.ofDays(1);

    private final TokenRefresh refresher;
    private final TokenProperties properties;
    private final Clock clock;

    TokenSync(TokenRefresh refresher, TokenProperties properties, Clock clock) {
        this.refresher = refresher;
        this.properties = properties;
        this.clock = clock;
    }

    // Trả về bao lâu nữa chạy lại.
    Duration run(SyncCursor cursor) {
        return switch (refresher.refreshIfDue(cursor.shopId())) {
            case TokenRefresh.Refreshed(Instant expiresAt) -> untilDue(expiresAt);
            case TokenRefresh.StillFresh(Instant expiresAt) -> untilDue(expiresAt);
            case TokenRefresh.BusyElsewhere() -> properties.retryWhenBusy();
            case TokenRefresh.Disconnected(), TokenRefresh.NotAuthorized() -> IDLE;
        };
    }

    private Duration untilDue(Instant accessExpiresAt) {
        Duration until = Duration.between(clock.instant(), accessExpiresAt.minus(properties.refreshBefore()));
        return until.isNegative() ? Duration.ZERO : until;
    }
}
