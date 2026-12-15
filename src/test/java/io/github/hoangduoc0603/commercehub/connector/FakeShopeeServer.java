package io.github.hoangduoc0603.commercehub.connector;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenPair;
import org.jspecify.annotations.Nullable;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

// Sàn Shopee giả qua HTTP thật (case 7), chạy trong JVM của test trên cổng ngẫu nhiên. Ba API connector dùng:
// get_order_list, get_order_detail, auth/access_token/get. Kiểm partner_id, chữ ký và access token như sàn thật, nên
// adapter ký sai thì test đỏ. Định dạng theo tài liệu Shopee (nguồn ở ShopeeOrders, ShopeeAuth).
//
// Nút bơm lỗi (SIM-17 thu nhỏ), theo nhóm endpoint: ORDER (list + detail) và AUTH (refresh).
//   hang          — nhận request rồi không trả lời (tới khi reset). AUTH: sàn xoay vòng token XONG rồi mới treo.
//   delay         — mỗi request chậm thêm một khoảng rồi trả bình thường.
//   failAll       — sàn sập: mọi request lỗi với status và mã error cho trước.
//   failNext      — n request kế tiếp lỗi, sau đó bình thường.
//   failEvery     — cứ every request thì một request lỗi (tỷ lệ lỗi tất định).
//   failShop      — mọi request của một Shop lỗi (token Shop hỏng); Shop khác bình thường.
// Ghi lại mọi request để test đếm như bộ đếm của Simulator (N8): theo nhóm, theo Shop, và số request "khác nhau" (bỏ
// timestamp, sign, access_token: một lần retry của cùng lời gọi có cùng khóa).
//
// Rate limit (SIM-16 thu nhỏ, case 8), theo Shop × nhóm endpoint, mặc định tắt (không giới hạn):
//   quota         — token bucket của sàn: perSecond token/giây, chứa tối đa perSecond token (burst bằng 1 giây hạn
//                   mức), đầy lúc đặt. Hết token thì 429. Đổi được trong lúc chạy.
//   block         — Shop bị chặn trong một khoảng: mọi request của nó là 429 (sàn hạ hạn mức tạm thời).
//   429 có body {"error":"error_too_many_request"} và header Retry-After (giây, làm tròn lên) tới lúc có token hoặc
//   hết chặn. Tắt header bằng retryAfterHeader(false). Định dạng là giả định AS-15 (SRS chương 9), chưa xác minh.
//   Hạn chế app: quá RESTRICT_AFTER lần 429 cho cùng Shop × nhóm trong RESTRICT_WINDOW thì sàn hạn chế CẢ app (N8):
//   mọi request sau đó, của mọi Shop, nhận 403 error_permission tới khi reset. Giống Shopee, cần thao tác tay để gỡ.
final class FakeShopeeServer implements AutoCloseable {

    static final long PARTNER_ID = 2_100_001L;
    static final String PARTNER_KEY = "fake-partner-key-for-tests-only";
    static final String LIST_PATH = "/api/v2/order/get_order_list";
    static final String DETAIL_PATH = "/api/v2/order/get_order_detail";
    static final String REFRESH_PATH = "/api/v2/auth/access_token/get";
    static final Duration ACCESS_TTL = Duration.ofHours(4);
    static final Duration REFRESH_TTL = Duration.ofDays(30);
    // Request treo được giữ tối đa chừng này nếu test quên reset.
    private static final Duration MAX_HANG = Duration.ofMinutes(2);

    enum Group { ORDER, AUTH }

    record Request(Group group, String path, long shopId, String key, Instant at) {
    }

    // Một lần sàn trả 429.
    record Rejection(Group group, long shopId, Instant at, @Nullable Long retryAfterSeconds) {
    }

    // Quá chừng này lần 429 cho cùng Shop × nhóm trong RESTRICT_WINDOW thì app bị hạn chế (SIM-16: "vượt ngưỡng cấu
    // hình"). Một lời gọi bị 429 một lần là bình thường; gửi tiếp vào sàn đang chặn mới là "retry dồn dập".
    static final int RESTRICT_AFTER = 5;
    static final Duration RESTRICT_WINDOW = Duration.ofSeconds(10);

    private record QuotaKey(long shopId, Group group) {
    }

    // Token bucket của sàn cho một Shop × nhóm.
    private static final class Bucket {
        final double perSecond;
        double tokens;
        long lastNanos;

        Bucket(double perSecond) {
            this.perSecond = perSecond;
            this.tokens = capacity();
            this.lastNanos = System.nanoTime();
        }

        double capacity() {
            return Math.max(1, perSecond);
        }

        // Lấy một token nếu có; không thì trả thời gian tới lúc có token.
        @Nullable Duration take() {
            long now = System.nanoTime();
            tokens = Math.min(capacity(), tokens + (now - lastNanos) / 1e9 * perSecond);
            lastNanos = now;
            if (tokens >= 1) {
                tokens -= 1;
                return null;
            }
            return Duration.ofNanos((long) Math.ceil((1 - tokens) / perSecond * 1e9));
        }
    }

    // Kịch bản lỗi của một nhóm endpoint.
    private sealed interface Fault {
    }

    private record Hang() implements Fault {
    }

    private record Delay(Duration delay) implements Fault {
    }

    private record Fail(int status, String error, String message) implements Fault {
    }

    private record FailNext(Fail fail, AtomicInteger left) implements Fault {
    }

    private record FailEvery(Fail fail, int every, AtomicInteger counter) implements Fault {
    }

    private static final class ShopState {
        int generation;
        @Nullable String accessToken;
        @Nullable String previousAccessToken;
        @Nullable String refreshToken;
        final Map<String, Map<String, Object>> orders = new ConcurrentHashMap<>();
    }

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final HttpServer server;
    private final Map<Long, ShopState> shops = new ConcurrentHashMap<>();
    private final Map<Group, Fault> faults = new ConcurrentHashMap<>();
    private final Map<Long, Fail> shopFaults = new ConcurrentHashMap<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final Map<Group, AtomicInteger> inFlight = new ConcurrentHashMap<>();
    private final Map<Group, AtomicInteger> peakInFlight = new ConcurrentHashMap<>();
    private final AtomicReference<CountDownLatch> hangRelease = new AtomicReference<>(new CountDownLatch(1));
    private final Map<QuotaKey, Bucket> buckets = new ConcurrentHashMap<>();
    private final Map<QuotaKey, Instant> blockedUntil = new ConcurrentHashMap<>();
    private final List<Rejection> rejections = new CopyOnWriteArrayList<>();
    private volatile boolean retryAfterHeader = true;
    private volatile boolean restricted;

    FakeShopeeServer() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", this::handle);
        for (Group group : Group.values()) {
            inFlight.put(group, new AtomicInteger());
            peakInFlight.put(group, new AtomicInteger());
        }
        server.start();
    }

    URI baseUrl() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    // Về trạng thái sạch; thả mọi request đang treo (connector nhận "connection closed").
    void reset() {
        faults.clear();
        shopFaults.clear();
        hangRelease.getAndSet(new CountDownLatch(1)).countDown();
        requests.clear();
        shops.clear();
        peakInFlight.values().forEach(n -> n.set(0));
        buckets.clear();
        blockedUntil.clear();
        rejections.clear();
        retryAfterHeader = true;
        restricted = false;
    }

    @Override
    public void close() {
        hangRelease.get().countDown();
        server.stop(0);
    }

    // ---- Dựng dữ liệu ----

    // Shop vừa ủy quyền: sàn cấp cặp token đầu, access token còn accessExpiresIn.
    TokenGrant connect(long shopId, Duration accessExpiresIn) {
        ShopState state = shops.computeIfAbsent(shopId, k -> new ShopState());
        synchronized (state) {
            rotate(shopId, state);
            Instant now = Instant.now();
            return new TokenGrant(new TokenPair(state.accessToken, state.refreshToken), now.plus(accessExpiresIn),
                    now.plus(REFRESH_TTL));
        }
    }

    // count đơn READY_TO_SHIP, update_time rải đều trong [from, to). Trả mã đơn.
    List<String> seedOrders(long shopId, int count, Instant from, Instant to) {
        Duration step = Duration.between(from, to).dividedBy(Math.max(count, 1));
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String orderSn = "SN" + shopId + "X" + i;
            putOrder(shopId, order(orderSn, "READY_TO_SHIP", from.plus(step.multipliedBy(i))));
            ids.add(orderSn);
        }
        return ids;
    }

    // Đơn theo đúng tên field của get_order_detail. Test sửa map trả về rồi putOrder để dựng ca riêng.
    static Map<String, Object> order(String orderSn, String status, Instant updateTime) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("item_id", 2_600_144_043L);
        item.put("item_name", "Ao thun");
        item.put("item_sku", "AO-THUN");
        item.put("model_id", 7_001L);
        item.put("model_name", "Den, L");
        item.put("model_sku", "AO-THUN-DEN-L");
        item.put("model_quantity_purchased", 2);
        item.put("model_original_price", 200_000);
        item.put("model_discounted_price", 175_000);
        item.put("cancelled_qty", 0);
        Map<String, Object> address = new LinkedHashMap<>();
        address.put("name", "Nguyen Van A");
        address.put("phone", "0900000000");
        address.put("full_address", "1 Le Loi, Quan 1, TP HCM");
        Map<String, Object> order = new LinkedHashMap<>();
        order.put("order_sn", orderSn);
        order.put("region", "VN");
        order.put("currency", "VND");
        order.put("cod", false);
        order.put("total_amount", 350_000);
        order.put("order_status", status);
        order.put("create_time", updateTime.minus(Duration.ofHours(1)).getEpochSecond());
        order.put("update_time", updateTime.getEpochSecond());
        order.put("recipient_address", address);
        order.put("item_list", List.of(item));
        return order;
    }

    void putOrder(long shopId, Map<String, Object> order) {
        shops.get(shopId).orders.put((String) order.get("order_sn"), order);
    }

    // Nhà bán thu hồi ủy quyền: refresh token hiện tại hết dùng được.
    void revoke(long shopId) {
        ShopState state = shops.get(shopId);
        synchronized (state) {
            state.refreshToken = null;
        }
    }

    @Nullable TokenPair currentTokens(long shopId) {
        ShopState state = shops.get(shopId);
        synchronized (state) {
            return state.refreshToken == null ? null : new TokenPair(state.accessToken, state.refreshToken);
        }
    }

    // ---- Kịch bản lỗi ----

    void hang(Group group) {
        faults.put(group, new Hang());
    }

    // Mỗi request của nhóm chậm thêm chừng này rồi trả bình thường (sàn chậm nhưng chưa tới timeout).
    void delay(Group group, Duration delay) {
        faults.put(group, new Delay(delay));
    }

    void failAll(Group group, int status, String error) {
        faults.put(group, fail(status, error));
    }

    void failNext(Group group, int times, int status, String error) {
        faults.put(group, new FailNext(fail(status, error), new AtomicInteger(times)));
    }

    // Request thứ 1, 1 + every, 1 + 2 × every… của nhóm lỗi: tỷ lệ lỗi 1/every, tất định.
    void failEvery(Group group, int every, int status, String error) {
        faults.put(group, new FailEvery(fail(status, error), every, new AtomicInteger()));
    }

    void failShop(long shopId, int status, String error) {
        shopFaults.put(shopId, fail(status, error));
    }

    // Sàn hồi phục: bỏ kịch bản lỗi của nhóm, thả request đang treo.
    void recover(Group group) {
        faults.remove(group);
        hangRelease.getAndSet(new CountDownLatch(1)).countDown();
    }

    private static Fail fail(int status, String error) {
        String message = switch (error) {
            case "error_server" -> "Something wrong. Please try later.";
            case "invalid_acceess_token" -> "Invalid access_token, please have a check.";
            case "error_param" -> "Wrong parameters, detail: simulated.";
            default -> "Simulated " + error;
        };
        return new Fail(status, error, message);
    }

    // ---- Rate limit (SIM-16) ----

    // Hạn mức của Shop × nhóm: perSecond request/giây, burst perSecond. Đặt lại thì bucket đầy lại.
    void quota(long shopId, Group group, double perSecond) {
        buckets.put(new QuotaKey(shopId, group), new Bucket(perSecond));
    }

    // Sàn chặn Shop × nhóm trong khoảng này: mọi request là 429, Retry-After là thời gian còn lại.
    void block(long shopId, Group group, Duration duration) {
        blockedUntil.put(new QuotaKey(shopId, group), Instant.now().plus(duration));
    }

    void retryAfterHeader(boolean enabled) {
        retryAfterHeader = enabled;
    }

    List<Rejection> rejected(Group group) {
        return rejections.stream().filter(r -> r.group() == group).toList();
    }

    List<Rejection> rejected(Group group, long shopId) {
        return rejections.stream().filter(r -> r.group() == group && r.shopId() == shopId).toList();
    }

    // App đã bị sàn hạn chế vì gửi dồn dập vào Shop đang bị chặn (N8: phải luôn là false).
    boolean restricted() {
        return restricted;
    }

    // ---- Bộ đếm ----

    List<Request> requests(Group group) {
        return requests.stream().filter(r -> r.group() == group).toList();
    }

    List<Request> requests(Group group, long shopId) {
        return requests.stream().filter(r -> r.group() == group && r.shopId() == shopId).toList();
    }

    List<Request> requests(String path) {
        return requests.stream().filter(r -> r.path().equals(path)).toList();
    }

    // Số lời gọi khác nhau mà sàn đã thấy; requests(group).size() lớn hơn số này bao nhiêu là bấy nhiêu lần gửi lại.
    long distinctRequests(Group group) {
        return requests(group).stream().map(Request::key).distinct().count();
    }

    int peakInFlight(Group group) {
        return peakInFlight.get(group).get();
    }

    // ---- HTTP ----

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        Group group = path.startsWith("/api/v2/auth/") ? Group.AUTH : Group.ORDER;
        Map<String, String> query = query(exchange.getRequestURI().getRawQuery());
        byte[] rawBody = exchange.getRequestBody().readAllBytes();
        JsonNode body = rawBody.length == 0 ? JSON.createObjectNode() : JSON.readTree(rawBody);
        long shopId = group == Group.AUTH ? body.path("shop_id").asLong() : parseLong(query.get("shop_id"));
        // Ghi lúc nhận, không lúc trả: request đang treo cũng phải đếm được.
        requests.add(new Request(group, path, shopId, key(path, query, body), Instant.now()));
        AtomicInteger current = inFlight.get(group);
        peakInFlight.get(group).accumulateAndGet(current.incrementAndGet(), Math::max);
        try {
            Response response = respond(group, path, query, body, shopId);
            if (response.hang()) {
                awaitRelease();
                // Không trả lời: đóng kết nối như sàn chết giữa chừng.
                return;
            }
            byte[] bytes = JSON.writeValueAsBytes(response.body());
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            if (response.retryAfterSeconds() != null) {
                exchange.getResponseHeaders().set("Retry-After", Long.toString(response.retryAfterSeconds()));
            }
            exchange.sendResponseHeaders(response.status(), bytes.length);
            try (var out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        } catch (IOException e) {
            // Connector đã bỏ đi (timeout phía client): không phải lỗi của sàn giả.
        } finally {
            current.decrementAndGet();
            exchange.close();
        }
    }

    private record Response(int status, Map<String, Object> body, boolean hang, @Nullable Long retryAfterSeconds) {

        Response(int status, Map<String, Object> body, boolean hang) {
            this(status, body, hang, null);
        }

        static Response ok(Map<String, Object> body) {
            return new Response(200, body, false);
        }

        static Response error(Fail fail) {
            return new Response(fail.status(), envelope(fail.error(), fail.message()), false);
        }
    }

    private Response respond(Group group, String path, Map<String, String> query, JsonNode body, long shopId) {
        // Kiểm tham số chung trước: request ký sai thì không bao giờ tới phần nghiệp vụ, kể cả khi sàn đang lỗi.
        Fail invalid = checkCommon(group, path, query, shopId);
        if (invalid != null) {
            return Response.error(invalid);
        }
        if (restricted) {
            return Response.error(new Fail(403, "error_permission",
                    "App is restricted for sending too many requests while being rate limited."));
        }
        Response limited = rateLimit(group, shopId);
        if (limited != null) {
            return limited;
        }
        Fail shopFault = shopFaults.get(shopId);
        if (shopFault != null) {
            return Response.error(shopFault);
        }
        Fault fault = faults.get(group);
        boolean hang = false;
        switch (fault) {
            case null -> {
            }
            case Hang h -> hang = true;
            case Delay(Duration delay) -> sleep(delay);
            case Fail f -> {
                return Response.error(f);
            }
            case FailNext(Fail f, AtomicInteger left) -> {
                if (left.getAndDecrement() > 0) {
                    return Response.error(f);
                }
            }
            case FailEvery(Fail f, int every, AtomicInteger counter) -> {
                if (counter.getAndIncrement() % every == 0) {
                    return Response.error(f);
                }
            }
        }
        Response response = switch (path) {
            case LIST_PATH -> list(shopId, query);
            case DETAIL_PATH -> detail(shopId, query);
            case REFRESH_PATH -> refresh(shopId, body);
            default -> Response.error(fail(404, "error_param"));
        };
        // AUTH treo SAU khi đã xoay vòng: đúng ca "sàn đã đổi token nhưng response không về".
        return hang ? new Response(response.status(), response.body(), true) : response;
    }

    // Chặn trước, rồi token bucket. Request bị 429 không tiêu token.
    private @Nullable Response rateLimit(Group group, long shopId) {
        QuotaKey key = new QuotaKey(shopId, group);
        Instant now = Instant.now();
        Duration wait = null;
        Instant until = blockedUntil.get(key);
        if (until != null && now.isBefore(until)) {
            wait = Duration.between(now, until);
        } else {
            Bucket bucket = buckets.get(key);
            if (bucket != null) {
                synchronized (bucket) {
                    wait = bucket.take();
                }
            }
        }
        if (wait == null) {
            return null;
        }
        long seconds = Math.max(1, (wait.toNanos() + 999_999_999L) / 1_000_000_000L);
        Long header = retryAfterHeader ? seconds : null;
        rejections.add(new Rejection(group, shopId, now, header));
        Instant windowStart = now.minus(RESTRICT_WINDOW);
        long recent = rejections.stream()
                .filter(r -> r.group() == group && r.shopId() == shopId && r.at().isAfter(windowStart))
                .count();
        if (recent > RESTRICT_AFTER) {
            restricted = true;
        }
        return new Response(429, envelope("error_too_many_request", "Too many requests, please try later."), false,
                header);
    }

    private @Nullable Fail checkCommon(Group group, String path, Map<String, String> query, long shopId) {
        if (parseLong(query.get("partner_id")) != PARTNER_ID) {
            return fail(403, "error_auth");
        }
        long timestamp = parseLong(query.get("timestamp"));
        if (Math.abs(Instant.now().getEpochSecond() - timestamp) > 300) {
            return fail(400, "error_param");
        }
        String base = group == Group.AUTH
                ? PARTNER_ID + path + timestamp
                : PARTNER_ID + path + timestamp + query.get("access_token") + shopId;
        if (!hmac(base).equals(query.get("sign"))) {
            return new Fail(403, "error_sign", "Wrong sign.");
        }
        if (group == Group.ORDER) {
            ShopState state = shops.get(shopId);
            String token = query.get("access_token");
            if (state == null || token == null
                    || !(token.equals(state.accessToken) || token.equals(state.previousAccessToken))) {
                return fail(403, "invalid_acceess_token");
            }
        }
        return null;
    }

    private Response list(long shopId, Map<String, String> query) {
        long from = parseLong(query.get("time_from"));
        long to = parseLong(query.get("time_to"));
        if (!"update_time".equals(query.get("time_range_field")) || from >= to || to - from > 15 * 86_400) {
            return Response.error(new Fail(400, "order.order_list_invalid_time",
                    "Start time must be earlier than end time and diff in 15days."));
        }
        int pageSize = (int) parseLong(query.get("page_size"));
        if (pageSize < 1 || pageSize > 100) {
            return Response.error(fail(400, "error_param"));
        }
        List<String> ids = shops.get(shopId).orders.values().stream()
                .filter(o -> {
                    long updated = ((Number) o.get("update_time")).longValue();
                    return updated >= from && updated <= to;
                })
                .map(o -> (String) o.get("order_sn"))
                // Sàn không hứa thứ tự theo update_time.
                .sorted(Comparator.comparingInt(String::hashCode).thenComparing(Comparator.naturalOrder()))
                .toList();
        String cursor = query.get("cursor");
        int offset = cursor == null || cursor.isEmpty() ? 0 : Integer.parseInt(cursor);
        int end = Math.min(offset + pageSize, ids.size());
        boolean more = end < ids.size();
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("more", more);
        response.put("next_cursor", more ? String.valueOf(end) : "");
        response.put("order_list", ids.subList(offset, end).stream().map(id -> Map.of("order_sn", id)).toList());
        Map<String, Object> envelope = envelope("", "");
        envelope.put("response", response);
        return Response.ok(envelope);
    }

    private Response detail(long shopId, Map<String, String> query) {
        String list = query.getOrDefault("order_sn_list", "");
        List<String> ids = list.isEmpty() ? List.of() : List.of(list.split(","));
        if (ids.isEmpty() || ids.size() > 50) {
            return Response.error(fail(400, "error_param"));
        }
        Map<String, Map<String, Object>> orders = shops.get(shopId).orders;
        Map<String, Object> envelope = envelope("", "");
        envelope.put("response", Map.of("order_list", ids.stream().map(orders::get).filter(Objects::nonNull).toList()));
        return Response.ok(envelope);
    }

    private Response refresh(long shopId, JsonNode body) {
        ShopState state = shops.get(shopId);
        if (state == null || body.path("partner_id").asLong() != PARTNER_ID) {
            return Response.error(fail(400, "error_param"));
        }
        synchronized (state) {
            if (state.refreshToken == null || !state.refreshToken.equals(body.path("refresh_token").asString())) {
                return Response.error(new Fail(403, "error_auth", "Invalid refresh_token."));
            }
            rotate(shopId, state);
            Map<String, Object> envelope = envelope("", "");
            envelope.put("partner_id", PARTNER_ID);
            envelope.put("shop_id", shopId);
            envelope.put("access_token", state.accessToken);
            envelope.put("refresh_token", state.refreshToken);
            envelope.put("expire_in", ACCESS_TTL.toSeconds());
            return Response.ok(envelope);
        }
    }

    private static void rotate(long shopId, ShopState state) {
        state.generation++;
        state.previousAccessToken = state.accessToken;
        state.accessToken = "acc-" + shopId + "-" + state.generation;
        state.refreshToken = "ref-" + shopId + "-" + state.generation + "-" + UUID.randomUUID();
    }

    private static void sleep(Duration delay) {
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void awaitRelease() {
        try {
            hangRelease.get().await(MAX_HANG.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Map<String, Object> envelope(String error, String message) {
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("request_id", UUID.randomUUID().toString().replace("-", ""));
        envelope.put("error", error);
        envelope.put("message", message);
        return envelope;
    }

    // Khóa của một lời gọi: bỏ phần đổi theo lần gửi (timestamp, sign) và token.
    private static String key(String path, Map<String, String> query, JsonNode body) {
        Map<String, String> stable = new TreeMap<>(query);
        stable.remove("timestamp");
        stable.remove("sign");
        stable.remove("access_token");
        return path + stable + body.path("refresh_token").asString("");
    }

    private static Map<String, String> query(@Nullable String raw) {
        Map<String, String> result = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) {
            return result;
        }
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            String name = URLDecoder.decode(eq < 0 ? pair : pair.substring(0, eq), StandardCharsets.UTF_8);
            String value = eq < 0 ? "" : URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
            result.put(name, value);
        }
        return result;
    }

    private static long parseLong(@Nullable String value) {
        try {
            return value == null ? -1 : Long.parseLong(value);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static String hmac(String base) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(PARTNER_KEY.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(base.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
