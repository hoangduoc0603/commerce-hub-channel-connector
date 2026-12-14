package io.github.hoangduoc0603.commercehub.connector;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import com.fasterxml.uuid.Generators;
import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.application.CurrentWorkspace;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.SyncWorker;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopAuthorizationRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.SyncQueue;
import io.github.hoangduoc0603.commercehub.connector.domain.ShopAuthorization;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

// Chung cho các lớp test case 2 và case 4. Mọi lớp dùng chung một Spring context (cùng container). Các test chạy tuần tự, mỗi test
// bắt đầu với bảng rỗng: SyncWorker nhận MỌI việc tới hạn trong DB, nên dữ liệu test trước sẽ lẫn vào test sau.
@SpringBootTest
@Import({TestcontainersConfiguration.class, FakePortsConfiguration.class})
abstract class SyncTestSupport {

    // Khớp src/test/resources/config/application.yaml và application.yaml của src/main.
    static final Duration LEASE_TTL = Duration.ofSeconds(5);
    static final int MAX_CONCURRENT = 3;
    static final Duration PERIOD = Duration.ofMinutes(5);
    static final Duration JITTER = Duration.ofSeconds(30);
    static final Duration OVERLAP = Duration.ofMinutes(10);
    static final Duration CHUNK = Duration.ofDays(1);
    static final Duration BACKOFF_MAX = Duration.ofMinutes(15);
    // Đồng hồ JVM, DB (máy ảo Docker) và độ trễ giữa các lệnh: dung sai khi so mốc thời gian.
    static final Duration SLACK = Duration.ofSeconds(2);

    static final String A = "instance-a";
    static final String B = "instance-b";

    @Autowired
    SyncWorker worker;

    @Autowired
    SyncQueue queue;

    @Autowired
    FakeMarketplace marketplace;

    @Autowired
    PublishFaults publishFaults;

    @Autowired
    ConnectorDb db;

    @Autowired
    OrderTopicReader topic;

    @Autowired
    FakeMarketplaceAuth auth;

    // Bean của tiến trình (instanceId của SyncProperties).
    @Autowired
    TokenRefresh tokenRefresh;

    @Autowired
    ShopAuthorizationRepository authorizations;

    @BeforeEach
    void cleanState() {
        db.truncate();
        marketplace.reset();
        publishFaults.reset();
        auth.reset();
    }

    // Shop Active đã có token (như sau luồng kết nối F2.1a), access token còn accessExpiresIn. Chưa có dòng
    // sync_cursor nào.
    ShopRow connectWithTokens(Duration accessExpiresIn) {
        ShopRow shop = db.shopOnly(newWorkspace(), channelShopId());
        TokenGrant grant = auth.connect(shop.channelShopId(), accessExpiresIn);
        inWorkspace(shop, () -> {
            authorizations.create(shop.shopId(), grant);
            return null;
        });
        return shop;
    }

    static <R> R inWorkspace(ShopRow shop, ScopedValue.CallableOp<R, RuntimeException> work) {
        return CurrentWorkspace.callIn(shop.workspaceId(), work);
    }

    // Token đã giải mã, đọc qua repository của app (RLS, Tink).
    ShopAuthorization stored(ShopRow shop) {
        return inWorkspace(shop, () -> authorizations.find(shop.shopId()).orElseThrow());
    }

    static UUID newWorkspace() {
        return Generators.timeBasedEpochGenerator().generate();
    }

    // Mã Shop trên sàn, khác nhau giữa các test để event trên topic không lẫn.
    static String channelShopId() {
        return "shp-" + UUID.randomUUID().toString().substring(0, 8);
    }

    static Instant now() {
        return Instant.now();
    }
}
