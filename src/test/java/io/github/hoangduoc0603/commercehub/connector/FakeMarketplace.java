package io.github.hoangduoc0603.commercehub.connector;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceOrders;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceUnavailableException;
import io.github.hoangduoc0603.commercehub.connector.domain.Shop;
import org.jspecify.annotations.Nullable;

// Sàn giả ở cổng MarketplaceOrders. Giữ đúng giới hạn của Shopee (SIM-08): cửa sổ ≤ 15 ngày, chi tiết ≤ 50 đơn mỗi
// lần, phân trang bằng cursor. Thứ tự đơn CỐ Ý không theo update_time (sàn không hứa; ADR-0015 loại phương án "dời
// checkpoint theo trang" vì lý do này).
// Ghi lại mọi lời gọi để test kiểm cửa sổ; chặn, làm chậm, làm lỗi theo Shop để dựng kịch bản.
final class FakeMarketplace implements MarketplaceOrders {

    static final int PAGE_SIZE = 20;
    static final int MAX_DETAILS = 50;
    static final Duration MAX_WINDOW = Duration.ofDays(15);

    record ListCall(String channelShopId, Instant from, Instant to, @Nullable String cursor, String thread) {

        Duration length() {
            return Duration.between(from, to);
        }
    }

    // Lời gọi vi phạm giới hạn của sàn. Sàn thật trả lỗi tham số; test đòi danh sách này rỗng.
    final List<String> limitViolations = new CopyOnWriteArrayList<>();
    // Hai lời gọi cùng lúc cho cùng một Shop: hai instance cùng làm một việc.
    final List<String> sameShopOverlaps = new CopyOnWriteArrayList<>();
    final List<ListCall> listCalls = new CopyOnWriteArrayList<>();

    private final Map<String, Map<String, ChannelOrder>> orders = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> inFlightByShop = new ConcurrentHashMap<>();
    private final Map<String, Gate> gates = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> failuresLeft = new ConcurrentHashMap<>();
    private final AtomicInteger inFlight = new AtomicInteger();
    private final AtomicInteger peakInFlight = new AtomicInteger();
    private volatile Duration listDelay = Duration.ZERO;

    void reset() {
        limitViolations.clear();
        sameShopOverlaps.clear();
        listCalls.clear();
        orders.clear();
        inFlightByShop.clear();
        gates.values().forEach(Gate::open);
        gates.clear();
        failuresLeft.clear();
        inFlight.set(0);
        peakInFlight.set(0);
        listDelay = Duration.ZERO;
    }

    // ---- Dựng dữ liệu ----

    void add(String channelShopId, ChannelOrder order) {
        orders.computeIfAbsent(channelShopId, k -> new ConcurrentHashMap<>()).put(order.channelOrderId(), order);
    }

    // count đơn có update_time rải đều trong [from, to). Mã đơn dạng <channelShopId>-<số>.
    List<ChannelOrder> seed(String channelShopId, int count, Instant from, Instant to) {
        Duration step = Duration.between(from, to).dividedBy(count);
        List<ChannelOrder> seeded = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ChannelOrder order = order(channelShopId + "-" + i, from.plus(step.multipliedBy(i)));
            add(channelShopId, order);
            seeded.add(order);
        }
        return seeded;
    }

    static ChannelOrder order(String channelOrderId, Instant updateTime) {
        return new ChannelOrder(channelOrderId, "READY_TO_SHIP", "ReadyToShip", false,
                updateTime.minus(Duration.ofHours(1)), updateTime, false, 350_000L, "VND",
                new Recipient("Nguyen Van A", "0900000000", "1 Le Loi, Q1, HCM"),
                List.of(new Line("prod-1", "model-1", "SKU-1", "Ao thun", 2, 0, 350_000L)));
    }

    // ---- Kịch bản ----

    // Lời gọi listUpdated KẾ TIẾP của Shop này dừng ở cổng tới khi test mở. Các lời gọi sau đó không bị chặn.
    Gate blockNextList(String channelShopId) {
        Gate gate = new Gate();
        gates.put(channelShopId, gate);
        return gate;
    }

    // `times` lời gọi listUpdated kế tiếp của Shop này ném MarketplaceUnavailableException (5xx hoặc 429).
    void failNextLists(String channelShopId, int times) {
        failuresLeft.put(channelShopId, new AtomicInteger(times));
    }

    // Mỗi lời gọi listUpdated chậm thêm chừng này (để đo số việc chạy song song).
    void slowDownLists(Duration delay) {
        this.listDelay = delay;
    }

    int peakInFlight() {
        return peakInFlight.get();
    }

    List<ListCall> listCalls(String channelShopId) {
        return listCalls.stream().filter(c -> c.channelShopId().equals(channelShopId)).toList();
    }

    // Các cửa sổ khác nhau đã hỏi (mỗi cửa sổ có thể nhiều trang), theo thứ tự from.
    List<ListCall> windows(String channelShopId) {
        return listCalls(channelShopId).stream()
                .filter(c -> c.cursor() == null)
                .sorted(Comparator.comparing(ListCall::from))
                .toList();
    }

    // ---- Cổng ----

    @Override
    public OrderIdPage listUpdated(Shop shop, Instant from, Instant to, @Nullable String cursor) {
        String shopKey = shop.channelShopId();
        enter(shopKey);
        try {
            listCalls.add(new ListCall(shopKey, from, to, cursor, Thread.currentThread().getName()));
            if (!from.isBefore(to) || Duration.between(from, to).compareTo(MAX_WINDOW) > 0) {
                limitViolations.add("list window [%s, %s] for shop %s".formatted(from, to, shopKey));
                throw new IllegalArgumentException("Invalid time range (fake Shopee: from < to, at most 15 days)");
            }
            Gate gate = gates.remove(shopKey);
            if (gate != null) {
                gate.pass();
            }
            AtomicInteger left = failuresLeft.get(shopKey);
            if (left != null && left.getAndDecrement() > 0) {
                throw new MarketplaceUnavailableException("Simulated 503 (FakeMarketplace)");
            }
            sleep(listDelay);
            List<String> ids = orders.getOrDefault(shopKey, Map.of()).values().stream()
                    .filter(o -> !o.updateTime().isBefore(from) && !o.updateTime().isAfter(to))
                    .map(ChannelOrder::channelOrderId)
                    // Không theo update_time: sắp theo hash của mã đơn.
                    .sorted(Comparator.comparingInt(String::hashCode).thenComparing(Comparator.naturalOrder()))
                    .toList();
            int offset = cursor == null ? 0 : Integer.parseInt(cursor);
            int end = Math.min(offset + PAGE_SIZE, ids.size());
            return new OrderIdPage(ids.subList(offset, end), end < ids.size() ? String.valueOf(end) : null);
        } finally {
            exit(shopKey);
        }
    }

    @Override
    public List<ChannelOrder> getDetails(Shop shop, List<String> channelOrderIds) {
        if (channelOrderIds.isEmpty() || channelOrderIds.size() > MAX_DETAILS) {
            limitViolations.add("get_order_detail with %d ids".formatted(channelOrderIds.size()));
            throw new IllegalArgumentException("order_sn_list must have 1..50 items (fake Shopee)");
        }
        Map<String, ChannelOrder> shopOrders = orders.getOrDefault(shop.channelShopId(), Map.of());
        return channelOrderIds.stream().map(shopOrders::get).filter(Objects::nonNull).toList();
    }

    private void enter(String shopKey) {
        int now = inFlight.incrementAndGet();
        peakInFlight.accumulateAndGet(now, Math::max);
        if (inFlightByShop.computeIfAbsent(shopKey, k -> new AtomicInteger()).incrementAndGet() > 1) {
            sameShopOverlaps.add(shopKey);
        }
    }

    private void exit(String shopKey) {
        inFlightByShop.get(shopKey).decrementAndGet();
        inFlight.decrementAndGet();
    }

    private static void sleep(Duration delay) {
        if (delay.isZero()) {
            return;
        }
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // Cổng chặn một lời gọi: test chờ lời gọi tới cổng (entered), làm gì đó, rồi mở (open).
    static final class Gate {

        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch opened = new CountDownLatch(1);

        private void pass() {
            entered.countDown();
            try {
                if (!opened.await(60, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Gate never opened");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        void awaitEntered() throws InterruptedException {
            if (!entered.await(20, TimeUnit.SECONDS)) {
                throw new AssertionError("No listUpdated call reached the gate within 20 s");
            }
        }

        void open() {
            opened.countDown();
        }
    }
}
