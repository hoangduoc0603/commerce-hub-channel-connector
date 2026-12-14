package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Instant;
import java.util.Optional;

// Hạn chót của đơn vị việc đang chạy: ngân sách thời gian theo luồng (case 7, Phần C6 "Timeout").
// Timeout của từng lời gọi không đủ: một việc ORDER có thể gọi sàn hàng chục lần, và tổng các lần chậm-nhưng-chưa-hết-
// giờ vẫn vượt lease. Quá lease thì việc không ghi được kết quả và mọi lời gọi đã làm thành vô ích (ADR-0015).
// SyncWorkerService đặt hạn; adapter gọi sàn đọc hạn trước mỗi lần gửi và trước mỗi lần thử lại.
public final class CallDeadline {

    private static final ScopedValue<Instant> DEADLINE = ScopedValue.newInstance();

    private CallDeadline() {
    }

    public static <R, X extends Throwable> R callWithin(Instant deadline, ScopedValue.CallableOp<? extends R, X> work)
            throws X {
        return ScopedValue.where(DEADLINE, deadline).call(work);
    }

    // Rỗng: nơi gọi không đặt hạn (ví dụ test gọi thẳng cổng).
    public static Optional<Instant> current() {
        return DEADLINE.isBound() ? Optional.of(DEADLINE.get()) : Optional.empty();
    }
}
