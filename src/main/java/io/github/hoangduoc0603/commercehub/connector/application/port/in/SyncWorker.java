package io.github.hoangduoc0603.commercehub.connector.application.port.in;

// Cổng vào của hàng đợi việc (ADR-0015). Vòng lặp lịch (SyncScheduler) gọi định kỳ; test gọi thẳng, mỗi instanceId
// đóng vai một instance connector.
public interface SyncWorker {

    // Nhận các việc đã tới hạn mà instance này còn chỗ chạy, chạy chúng, và trả về khi các việc vừa nhận đã xong
    // (thành công hay lỗi). Trả về số việc đã nhận. Không có việc tới hạn thì trả 0 ngay.
    int runDueOnce(String instanceId);
}
