package io.github.hoangduoc0603.commercehub.connector.domain;

import java.time.Duration;
import java.time.Instant;

// Cửa sổ [from, to] của một đơn vị việc ORDER (F2.4a, F5.2b, ADR-0015). to là checkpoint mới khi cửa sổ xong.
// caughtUp: cửa sổ này chạm tới hiện tại, sau nó Shop không còn tụt lại.
public record SyncWindow(Instant from, Instant to, boolean caughtUp) {

    // overlap: lùi lại so với checkpoint, bù đồng hồ lệch và đơn mà sàn ghi update_time trễ.
    // chunk: quãng tiến tối đa mỗi lần, nên cửa sổ dài tối đa chunk + overlap.
    // Đồng hồ pod chạy chậm hơn pod trước thì now < checkpoint và checkpoint lùi một chút: kéo lại vài đơn, không sót.
    public static SyncWindow next(Instant checkpoint, Instant now, Duration overlap, Duration chunk) {
        Instant chunkEnd = checkpoint.plus(chunk);
        boolean caughtUp = !chunkEnd.isBefore(now);
        return new SyncWindow(checkpoint.minus(overlap), caughtUp ? now : chunkEnd, caughtUp);
    }
}
