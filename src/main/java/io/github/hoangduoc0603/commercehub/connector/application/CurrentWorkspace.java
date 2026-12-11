package io.github.hoangduoc0603.commercehub.connector.application;

// Chép nguyên từ order (gốc ở workspace; ADR-0018: chưa có thư viện dùng chung). Sửa ở đây thì xét sửa bên kia.

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import org.springframework.transaction.support.TransactionSynchronizationManager;

public final class CurrentWorkspace {

    private static final ScopedValue<Optional<UUID>> CURRENT = ScopedValue.newInstance();

    private CurrentWorkspace() {
    }

    // Chạy work trong một Workspace. Phải bọc NGOÀI method @Transactional: Spring mở transaction trước khi vào thân method.
    // X: kiểu exception mà work ném. Nhờ nó, IOException vẫn là IOException, và work không ném checked exception thì nơi
    // gọi không phải try/catch.
    public static <R, X extends Throwable> R callIn(UUID workspaceId, ScopedValue.CallableOp<? extends R, X> work)
            throws X {
        // null là bug của nơi gọi: báo lỗi ngay, không được hiểu nhầm thành "không thuộc Workspace".
        return call(Optional.of(Objects.requireNonNull(workspaceId, "workspaceId")), work);
    }

    // Khai báo tường minh: work không thuộc Workspace nào (ví dụ chỉ dùng bảng account). Bảng có RLS sẽ trả 0 dòng.
    public static <R, X extends Throwable> R callOutside(ScopedValue.CallableOp<? extends R, X> work) throws X {
        return call(Optional.empty(), work);
    }

    // Cho hook transaction: empty là "không thuộc Workspace"; chưa khai báo thì ném exception.
    public static Optional<UUID> declared() {
        return CURRENT.orElseThrow(() -> new IllegalStateException(
                "No Workspace declared: wrap the call in CurrentWorkspace.callIn or callOutside"));
    }

    // Cho code nghiệp vụ cần ghi rõ điều kiện workspace_id trong truy vấn (ADR-0010).
    public static UUID id() {
        return declared().orElseThrow(() -> new IllegalStateException(
                "Not inside a Workspace: CurrentWorkspace.callOutside is active"));
    }

    private static <R, X extends Throwable> R call(Optional<UUID> next, ScopedValue.CallableOp<? extends R, X> work)
            throws X {
        // app.workspace_id chỉ được đặt một lần, ở đầu transaction. Cho đổi ở giữa thì Java nghĩ đang ở B trong khi
        // PostgreSQL vẫn lọc theo A. Hook không bắt được lỗi này: method @Transactional bên trong tham gia transaction
        // có sẵn (REQUIRED) nên Spring không gọi listener.
        // Khai báo lại đúng giá trị đang có thì vô hại, nên cho phép.
        if (TransactionSynchronizationManager.isActualTransactionActive()
                && !(CURRENT.isBound() && CURRENT.get().equals(next))) {
            throw new IllegalStateException("Cannot switch Workspace while a transaction is active");
        }
        return ScopedValue.where(CURRENT, next).call(work);
    }
}
