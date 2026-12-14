package io.github.hoangduoc0603.commercehub.connector.application;

import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.github.hoangduoc0603.commercehub.connector.application.port.in.TokenRefresh;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.MarketplaceAuth;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.RefreshTokenRejectedException;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopAuthorizationRepository;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.ShopRepository;
import io.github.hoangduoc0603.commercehub.connector.domain.ShopAuthorization;
import io.github.hoangduoc0603.commercehub.connector.domain.TokenGrant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// Lõi case 4 (BR-10, ADR-0022). Hai tầng:
//   1. Trong một JVM: mọi luồng cùng hỏi một Shop chờ chung MỘT CompletableFuture (JCIP 5.6, Memoizer). Tầng này chỉ
//      để gộp: luồng tới sau nhận đúng kết quả của luồng đầu, không phải tự đọc DB rồi nhận "BusyElsewhere".
//   2. Giữa các instance: quyền refresh nằm trên chính dòng shop_authorization, nhận bằng một câu UPDATE có điều kiện
//      theo token_version, commit ngay. Tầng này mới bảo đảm BR-10; bỏ tầng 1 vẫn đúng, chỉ kém hơn.
// Token mới ghi bằng compare-and-set theo token_version; lỗi vĩnh viễn ngắt kết nối cũng bằng compare-and-set.
// Không giữ transaction trong lúc gọi sàn (ADR-0015).
// Không phải @Component: TokenConfiguration tạo bean với instanceId của tiến trình; test tạo thêm bản với instanceId
// khác để đóng vai instance khác.
public class SingleFlightTokenRefresher implements TokenRefresh {

    static final String DISCONNECT_REASON = "Ủy quyền hết hạn";

    // Bù đồng hồ JVM và DB lệch nhau: việc TOKEN tới hạn theo đồng hồ DB ở mốc hết hạn − refreshBefore. Không có phần bù
    // thì JVM chạy chậm vài giây sẽ thấy "chưa tới lúc", đặt lịch lại ngay, rồi lặp.
    private static final Duration CLOCK_SLACK = Duration.ofMinutes(2);

    private static final Logger log = LoggerFactory.getLogger(SingleFlightTokenRefresher.class);

    private final ConcurrentHashMap<UUID, CompletableFuture<Outcome>> inFlight = new ConcurrentHashMap<>();

    private final ShopRepository shops;
    private final ShopAuthorizationRepository authorizations;
    private final MarketplaceAuth marketplace;
    private final TokenProperties properties;
    private final String instanceId;
    private final Clock clock;

    public SingleFlightTokenRefresher(ShopRepository shops, ShopAuthorizationRepository authorizations,
                                      MarketplaceAuth marketplace, TokenProperties properties, String instanceId,
                                      Clock clock) {
        this.shops = shops;
        this.authorizations = authorizations;
        this.marketplace = marketplace;
        this.properties = properties;
        this.instanceId = instanceId;
        this.clock = clock;
    }

    @Override
    public Outcome refreshIfDue(UUID shopId) {
        var mine = new CompletableFuture<Outcome>();
        // putIfAbsent là kiểm-và-đặt nguyên tử. get rồi put thì hai luồng cùng thấy trống và cùng làm.
        var running = inFlight.putIfAbsent(shopId, mine);
        if (running != null) {
            return await(running);
        }
        try {
            Outcome outcome = refreshOnce(shopId);
            mine.complete(outcome);
            return outcome;
        } catch (RuntimeException | Error e) {
            // Không có dòng này thì các luồng đang chờ treo tới hết timeout.
            mine.completeExceptionally(e);
            throw e;
        } finally {
            // remove(key, value): chỉ gỡ đúng future của mình. Không gỡ thì lỗi lần này bị nhớ mãi, lần sau không ai
            // được thử lại.
            inFlight.remove(shopId, mine);
        }
    }

    // Luồng tới sau chờ luồng đầu, tối đa bằng hạn của quyền refresh: quá hạn đó thì luồng đầu chắc chắn đã kẹt.
    private Outcome await(CompletableFuture<Outcome> running) {
        try {
            return running.get(properties.refreshClaimTtl().toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException(e.getCause());
        } catch (TimeoutException e) {
            return new BusyElsewhere();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private Outcome refreshOnce(UUID shopId) {
        Optional<ShopAuthorization> found = authorizations.find(shopId);
        if (found.isEmpty()) {
            return new NotAuthorized();
        }
        ShopAuthorization current = found.get();
        if (!isDue(current)) {
            return new StillFresh(current.accessExpiresAt());
        }
        long version = current.tokenVersion();
        if (!authorizations.claimRefresh(shopId, version, instanceId, properties.refreshClaimTtl())) {
            // Hoặc instance khác đang refresh, hoặc vừa refresh xong giữa lúc mình đọc và lúc mình nhận quyền.
            return reread(shopId, new BusyElsewhere());
        }

        TokenGrant grant;
        try {
            var shop = shops.find(shopId).orElseThrow();
            grant = marketplace.refresh(shop, current.tokens().refreshToken());
        } catch (RefreshTokenRejectedException e) {
            if (authorizations.disconnect(shopId, version, DISCONNECT_REASON)) {
                log.warn("Marketplace rejected the refresh token of shop {}; shop disconnected: {}", shopId,
                        e.getMessage());
                return new Disconnected();
            }
            // Version đã đổi: quyền của mình hết hạn giữa chừng và instance khác đã ghi token mới. Lời từ chối là do
            // refresh token cũ, Shop vẫn dùng được.
            return reread(shopId, new BusyElsewhere());
        } catch (RuntimeException e) {
            // Lỗi tạm thời: trả quyền để lần thử sau (của mình hay instance khác) không phải chờ hết ttl.
            releaseQuietly(shopId, version);
            throw e;
        }

        if (!authorizations.replaceTokens(shopId, version, grant)) {
            // Chỉ xảy ra khi quyền đã hết hạn giữa chừng (pause dài hơn refreshClaimTtl) và instance khác đã ghi hoặc
            // đã ngắt kết nối. Token vừa nhận có thể là token duy nhất còn dùng được, nhưng ghi đè thì sai bản.
            log.error("Lost the token race for shop {}: version {} changed while refreshing", shopId, version);
            return reread(shopId, new BusyElsewhere());
        }
        return new Refreshed(grant.accessExpiresAt());
    }

    private boolean isDue(ShopAuthorization authorization) {
        return authorization.accessExpiresAt()
                .isBefore(clock.instant().plus(properties.refreshBefore()).plus(CLOCK_SLACK));
    }

    private Outcome reread(UUID shopId, Outcome otherwise) {
        Optional<ShopAuthorization> latest = authorizations.find(shopId);
        if (latest.isEmpty()) {
            return new NotAuthorized();
        }
        return isDue(latest.get()) ? otherwise : new StillFresh(latest.get().accessExpiresAt());
    }

    private void releaseQuietly(UUID shopId, long version) {
        try {
            authorizations.releaseRefresh(shopId, version, instanceId);
        } catch (RuntimeException e) {
            log.warn("Could not release the refresh claim of shop {}; it expires on its own", shopId, e);
        }
    }
}
