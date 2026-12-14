package io.github.hoangduoc0603.commercehub.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletionService;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.hoangduoc0603.commercehub.connector.ConnectorDb.ShopRow;
import io.github.hoangduoc0603.commercehub.connector.FakeMarketplace.Gate;
import io.github.hoangduoc0603.commercehub.connector.application.SingleFlightTokenRefresher;
import io.github.hoangduoc0603.commercehub.connector.application.TokenProperties;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh.BusyElsewhere;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh.Disconnected;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh.Outcome;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh.Refreshed;
import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh.StillFresh;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.assertj.core.data.TemporalUnitOffset;
import org.assertj.core.data.TemporalUnitWithinOffset;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

// Case 4: làm mới token single-flight (F2.2a, BR-10, ADR-0022). Sàn giả xoay vòng refresh token như Shopee, nên mọi
// lần refresh thứ hai với cùng refresh token đều bị từ chối và làm Shop mất kết nối.
class TokenRefreshTests extends SyncTestSupport {

    static final Duration REFRESH_BEFORE = Duration.ofMinutes(30);
    static final Duration BACKOFF_INITIAL = Duration.ofSeconds(30);

    @Autowired
    ShopRepository shops;

    @Autowired
    TokenProperties tokenProperties;

    @Autowired
    Clock clock;

    // Một "instance" khác: bộ gộp trong JVM riêng, instanceId riêng, cùng DB và cùng sàn.
    private SingleFlightTokenRefresher instance(String instanceId) {
        return new SingleFlightTokenRefresher(shops, authorizations, auth, tokenProperties, instanceId, clock);
    }

    // AC của F2.2a: 3 instance cùng thấy token sắp hết hạn và cùng cố làm mới. Sàn nhận đúng 1 lời gọi, Shop vẫn
    // Active. Lời gọi của instance thắng bị giữ ở sàn tới khi hai instance kia đã trả lời: chúng không được chờ sàn, và
    // không được gọi sàn.
    @Test
    void BR10_threeInstancesRefreshingAtOnceCallTheMarketplaceOnce() throws Exception {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        Gate gate = auth.blockNextRefresh(shop.channelShopId());
        CyclicBarrier start = new CyclicBarrier(3);

        List<Outcome> outcomes = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(3)) {
            CompletionService<Outcome> done = new ExecutorCompletionService<>(pool);
            for (String id : List.of("instance-1", "instance-2", "instance-3")) {
                SingleFlightTokenRefresher refresher = instance(id);
                done.submit(() -> {
                    start.await();
                    return inWorkspace(shop, () -> refresher.refreshIfDue(shop.shopId()));
                });
            }
            gate.awaitEntered();
            outcomes.add(next(done));
            outcomes.add(next(done));
            gate.open();
            outcomes.add(next(done));
        }

        assertThat(auth.refreshCalls(shop.channelShopId())).as("số lời gọi refresh tới sàn").isEqualTo(1);
        assertThat(outcomes).filteredOn(Refreshed.class::isInstance).hasSize(1);
        assertThat(outcomes).filteredOn(BusyElsewhere.class::isInstance).hasSize(2);
        assertThat(db.shopStatus(shop.shopId()).status()).isEqualTo("Active");
        assertThat(stored(shop).tokens()).isEqualTo(auth.current(shop.channelShopId()));
        assertThat(stored(shop).tokenVersion()).isEqualTo(1);
    }

    // Trong một instance, các luồng tới sau CHỜ CHUNG lời gọi đang chạy và nhận đúng kết quả của nó (Refreshed), không
    // nhận BusyElsewhere như instance khác.
    @Test
    void BR10_threadsOfOneInstanceWaitForTheSameRefresh() throws Exception {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        Gate gate = auth.blockNextRefresh(shop.channelShopId());
        int threads = 8;
        CyclicBarrier start = new CyclicBarrier(threads);

        List<Outcome> outcomes = new ArrayList<>();
        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Outcome>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()));
                }));
            }
            gate.awaitEntered();
            Thread.sleep(300);
            assertThat(futures).as("không luồng nào trả lời trước khi sàn trả lời").noneMatch(Future::isDone);
            gate.open();
            for (Future<Outcome> future : futures) {
                outcomes.add(future.get(20, TimeUnit.SECONDS));
            }
        }

        assertThat(auth.refreshCalls(shop.channelShopId())).isEqualTo(1);
        assertThat(outcomes).allMatch(Refreshed.class::isInstance);
        assertThat(outcomes.stream().distinct()).hasSize(1);
    }

    // Luồng đầu lỗi: mọi luồng đang chờ nhận cùng lỗi, không treo. Lỗi không bị nhớ: lần sau gọi lại được.
    @Test
    void BR10_failureOfTheRunningRefreshReachesEveryWaitingThreadAndIsNotRemembered() throws Exception {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        Gate gate = auth.blockNextRefresh(shop.channelShopId());
        auth.failNextRefreshes(shop.channelShopId(), 1);
        int threads = 4;
        CyclicBarrier start = new CyclicBarrier(threads);

        try (var pool = Executors.newFixedThreadPool(threads)) {
            List<Future<Outcome>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()));
                }));
            }
            gate.awaitEntered();
            Thread.sleep(300);
            gate.open();
            for (Future<Outcome> future : futures) {
                assertThatThrownBy(() -> future.get(20, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(MarketplaceUnavailableException.class);
            }
        }

        assertThat(db.authorization(shop.shopId()).orElseThrow().refreshOwner()).as("quyền refresh đã trả").isNull();
        assertThat(inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()))).isInstanceOf(Refreshed.class);
        assertThat(auth.refreshCalls(shop.channelShopId())).isEqualTo(2);
    }

    // F2.2a: làm mới TRƯỚC khi hết hạn, qua việc TOKEN của hàng đợi. Lần sau hẹn ở mốc hết hạn mới − 30 phút.
    @Test
    void F2_2a_tokenJobRefreshesAndSchedulesTheNextRunBeforeTheNewExpiry() {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(20));
        db.addDueTokenCursor(shop);

        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        assertThat(auth.refreshCalls(shop.channelShopId())).isEqualTo(1);
        Instant newExpiry = stored(shop).accessExpiresAt();
        assertThat(newExpiry).isCloseTo(now().plus(FakeMarketplaceAuth.ACCESS_TTL), within(SLACK));
        var cursor = db.tokenCursor(shop.shopId());
        assertThat(cursor.nextRunAt()).isCloseTo(newExpiry.minus(REFRESH_BEFORE), within(SLACK));
        assertThat(cursor.leaseOwner()).isNull();
    }

    @Test
    void F2_2a_tokenThatIsStillFreshIsNotRefreshed() {
        ShopRow shop = connectWithTokens(Duration.ofHours(3));

        Outcome outcome = inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()));

        assertThat(outcome).isInstanceOf(StillFresh.class);
        assertThat(auth.refreshCalls(shop.channelShopId())).isZero();
        assertThat(stored(shop).tokenVersion()).isZero();
    }

    // F2.2a: lỗi vĩnh viễn (sàn từ chối refresh token) thì Shop Disconnected, lý do "Ủy quyền hết hạn", token bị xóa.
    @Test
    void F2_2a_rejectedRefreshTokenDisconnectsTheShopAndDeletesItsTokens() {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        auth.revoke(shop.channelShopId());

        Outcome outcome = inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()));

        assertThat(outcome).isInstanceOf(Disconnected.class);
        assertThat(db.shopStatus(shop.shopId()))
                .isEqualTo(new ConnectorDb.ShopStatus("Disconnected", "Ủy quyền hết hạn"));
        assertThat(db.authorization(shop.shopId())).isEmpty();
    }

    // F2.2a: lỗi tạm thời thì giữ nguyên token, trả quyền refresh, lùi việc TOKEN theo backoff; lần sau thành công.
    @Test
    void F2_2a_transientErrorKeepsTheTokensAndRetriesWithBackoff() {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        TokenPair original = stored(shop).tokens();
        db.addDueTokenCursor(shop);
        auth.failNextRefreshes(shop.channelShopId(), 1);

        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        assertThat(stored(shop).tokens()).isEqualTo(original);
        assertThat(stored(shop).tokenVersion()).isZero();
        assertThat(db.authorization(shop.shopId()).orElseThrow().refreshOwner()).isNull();
        var cursor = db.tokenCursor(shop.shopId());
        assertThat(cursor.consecutiveFailures()).isEqualTo(1);
        assertThat(cursor.nextRunAt()).isCloseTo(db.dbNow().plus(BACKOFF_INITIAL), within(SLACK));

        db.makeTokenCursorDue(shop.shopId());
        assertThat(worker.runDueOnce(A)).isEqualTo(1);

        assertThat(stored(shop).tokenVersion()).isEqualTo(1);
        assertThat(db.tokenCursor(shop.shopId()).consecutiveFailures()).isZero();
        assertThat(auth.refreshCalls(shop.channelShopId())).isEqualTo(2);
    }

    // Instance nhận quyền refresh rồi chết: khi quyền còn hạn, không ai gọi sàn; hết hạn thì instance khác làm được.
    @Test
    void BR10_refreshClaimOfACrashedInstanceExpires() {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));

        db.setRefreshClaim(shop.shopId(), "crashed-instance", "now() + interval '1 hour'");
        assertThat(inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()))).isInstanceOf(BusyElsewhere.class);
        assertThat(auth.refreshCalls(shop.channelShopId())).isZero();

        db.setRefreshClaim(shop.shopId(), "crashed-instance", "now() - interval '1 second'");
        assertThat(inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()))).isInstanceOf(Refreshed.class);
        assertThat(auth.refreshCalls(shop.channelShopId())).isEqualTo(1);
    }

    // Compare-and-set: bên ghi muộn (đọc version 0, trong lúc đó version đã thành 1) không ghi đè token mới hơn, và
    // không ngắt kết nối được Shop.
    @Test
    void BR10_lateWriterCannotOverwriteNewerTokensNorDisconnectTheShop() {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        long read = stored(shop).tokenVersion();
        TokenGrant first = auth.refresh(shops(shop), stored(shop).tokens().refreshToken());
        TokenGrant late = new TokenGrant(new TokenPair("acc-late", "ref-late"), first.accessExpiresAt(),
                first.refreshExpiresAt());

        assertThat(inWorkspace(shop, () -> authorizations.replaceTokens(shop.shopId(), read, first))).isTrue();
        assertThat(inWorkspace(shop, () -> authorizations.replaceTokens(shop.shopId(), read, late))).isFalse();
        assertThat(inWorkspace(shop, () -> authorizations.disconnect(shop.shopId(), read, "x"))).isFalse();

        assertThat(stored(shop).tokens()).isEqualTo(first.tokens());
        assertThat(stored(shop).tokenVersion()).isEqualTo(1);
        assertThat(db.shopStatus(shop.shopId()).status()).isEqualTo("Active");
    }

    // RỦI RO CHẤP NHẬN (ADR-0022): sàn đã xoay vòng nhưng response mất trên đường về. Connector chỉ thấy timeout, vẫn
    // cầm refresh token cũ; lần thử sau bị từ chối và Shop mất kết nối, nhà bán phải ủy quyền lại. Test chốt hành vi
    // này để thay đổi nào cũng phải là quyết định có chủ đích.
    @Test
    void BR10_responseLostAfterTheMarketplaceRotatedDisconnectsTheShop() {
        ShopRow shop = connectWithTokens(Duration.ofMinutes(10));
        auth.loseNextResponse(shop.channelShopId());

        assertThatThrownBy(() -> inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId())))
                .isInstanceOf(MarketplaceUnavailableException.class);
        Outcome retry = inWorkspace(shop, () -> tokenRefresh.refreshIfDue(shop.shopId()));

        assertThat(retry).isInstanceOf(Disconnected.class);
        assertThat(auth.refreshCalls(shop.channelShopId())).isEqualTo(2);
    }

    private Shop shops(ShopRow shop) {
        return inWorkspace(shop, () -> shops.find(shop.shopId()).orElseThrow());
    }

    private static Outcome next(CompletionService<Outcome> done) throws Exception {
        Future<Outcome> future = done.poll(20, TimeUnit.SECONDS);
        assertThat(future).as("một instance không trả lời trong 20 s").isNotNull();
        return future.get();
    }

    private static TemporalUnitOffset within(Duration slack) {
        return new TemporalUnitWithinOffset(slack.toMillis(), ChronoUnit.MILLIS);
    }
}
