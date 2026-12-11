package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

// Chép nguyên từ order (gốc ở workspace; ADR-0018: chưa có thư viện dùng chung). Sửa ở đây thì xét sửa bên kia.

import io.github.hoangduoc0603.commercehub.connector.application.CurrentWorkspace;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.TransactionStatus;

import java.util.UUID;

// Đưa Workspace của CurrentWorkspace vào PostgreSQL ở đầu mỗi transaction (N11, ADR-0010, ADR-0012).
// Boot tự gắn bean này vào transaction manager nó tạo. Transaction manager tự tạo bằng new thì phải gọi addListener.
// Method @Transactional tham gia transaction có sẵn (REQUIRED) không gọi lại listener; CurrentWorkspace chặn việc đổi
// Workspace giữa transaction.
@Component
class WorkspaceTransactionListener implements TransactionExecutionListener {
    private static final Logger log = LoggerFactory.getLogger(WorkspaceTransactionListener.class);

    private final JdbcClient jdbc;
    // ObjectProvider: chỉ lấy transaction manager khi cần. Nhận thẳng PlatformTransactionManager thì thành vòng: Boot cần
    // hook này để tạo transaction manager, còn hook lại cần transaction manager.
    private final ObjectProvider<PlatformTransactionManager> transactionManager;

    WorkspaceTransactionListener(JdbcClient jdbc, ObjectProvider<PlatformTransactionManager> transactionManager) {
        this.jdbc = jdbc;
        this.transactionManager = transactionManager;
    }

    // Chạy TRƯỚC khi mượn connection. Chưa khai báo thì ném exception ở đây: chưa có gì phải dọn.
    // Không kiểm ở afterBegin: exception ném ra từ đó làm Spring không trả connection về pool.
    @Override
    public void beforeBegin(TransactionExecution transaction) {
        CurrentWorkspace.declared();
    }

    // Chạy sau khi transaction đã mở và connection đã gắn với luồng.
    // beginFailure khác null: mở transaction thất bại, không có transaction để dùng.
    // callOutside thì không đặt gì: app.workspace_id là NULL hoặc '', bảng có RLS trả 0 dòng.
    @Override
    public void afterBegin(TransactionExecution transaction, @Nullable Throwable beginFailure) {
        if (beginFailure != null) {
            return;
        }
        try {
            CurrentWorkspace.declared().ifPresent(this::setWorkspace);
        } catch (RuntimeException | Error ex) {
            // Ghi log tại đây: khi có transaction ngoài (REQUIRES_NEW) hoặc method SUPPORTS bên ngoài, Spring khôi phục
            // phần bên ngoài thêm lần nữa, và lỗi của lần đó thay ex. Không có dòng này thì có thể mất lỗi gốc.
            log.error("Could not set Workspace, rolling back the new transaction", ex);
            rollback(transaction, ex);
            // Phải ném lại, không nuốt lỗi: transaction chưa có Workspace thì code nghiệp vụ không được chạy.
            throw ex;
        }
    }

    // Tự dọn, vì Spring không rollback khi afterBegin ném exception: không trả connection, không gỡ transaction khỏi luồng.
    // rollback() của transaction manager làm cả hai việc, kể cả khi lệnh ROLLBACK lỗi (mất kết nối).
    // Ép kiểu an toàn: với PlatformTransactionManager, TransactionExecution luôn là TransactionStatus (Javadoc của
    // TransactionExecutionListener).
    private void rollback(TransactionExecution transaction, Throwable cause) {
        try {
            transactionManager.getObject().rollback((TransactionStatus) transaction);
        } catch (RuntimeException | Error rollbackFailure) {
            // Giữ lỗi gốc; lỗi rollback chỉ đính kèm.
            cause.addSuppressed(rollbackFailure);
        }
    }

    // JdbcClient lấy connection qua DataSourceUtils, nên dùng đúng connection đang gắn với transaction, kể cả khi
    // transaction do JPA mở. Không gọi dataSource.getConnection(): đó là connection khác, đặt giá trị ở đó là vô ích.
    // true: giá trị chỉ sống trong transaction này, an toàn qua PgBouncer transaction.
    private void setWorkspace(UUID workspaceId) {
        jdbc.sql("select set_config('app.workspace_id', ?, true)")
                .param(workspaceId.toString())
                .query(String.class)
                .single();
    }
}
