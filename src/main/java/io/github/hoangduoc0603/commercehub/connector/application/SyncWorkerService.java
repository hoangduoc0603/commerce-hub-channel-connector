package io.github.hoangduoc0603.commercehub.connector.application;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.SyncWorker;
import org.springframework.stereotype.Service;

// ◀── PHẦN LÕI case 2, chủ repo viết: nhận việc, chạy song song có giới hạn, việc ORDER (cửa sổ, checkpoint), nhả
// việc. Đổi cấu trúc, tách lớp, thêm phụ thuộc tùy ý; test chỉ đi qua cổng SyncWorker và SyncQueue.
// Sẵn có để dùng: SyncQueue, ShopRepository, MarketplaceOrders, ChannelOrderPublisher, ChannelOrderEvents,
// SyncProperties, Clock, CurrentWorkspace.
@Service
class SyncWorkerService implements SyncWorker {

    @Override
    public int runDueOnce(String instanceId) {
        throw new UnsupportedOperationException("case 2: not implemented yet");
    }
}
