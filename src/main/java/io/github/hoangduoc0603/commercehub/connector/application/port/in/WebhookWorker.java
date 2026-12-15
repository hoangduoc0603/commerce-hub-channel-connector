package io.github.hoangduoc0603.commercehub.connector.application.port.in;

// Cổng vào của phần xử lý webhook inbox (F5.2a, BR-31). WebhookScheduler gọi định kỳ; test gọi thẳng, mỗi
// instanceId đóng vai một instance connector.
public interface WebhookWorker {

    // Nhận các dòng inbox tới hạn, lấy chi tiết mới nhất của các đơn từ sàn, gửi ChannelOrderSynced, và trả về khi lô
    // đã xong (thành công hay lùi lịch). Trả về số dòng đã nhận; 0 nếu không có dòng nào tới hạn.
    int processDueOnce(String instanceId);

    // Xóa dòng đã xong quá hạn giữ. Trả về số dòng đã xóa.
    int purgeOld();
}
