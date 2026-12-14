package io.github.hoangduoc0603.commercehub.connector.adapter.out.shopee;

// Retry budget kiểu token bucket (SRE book chương 22; gRPC retry throttling cũng cùng ý). Thử lại theo từng lời gọi
// ("tối đa 2 lần") chặn được một lời gọi, không chặn được tổng: sàn lỗi 50% thì mọi lời gọi đều thử lại và sàn nhận
// gấp rưỡi tải đúng lúc yếu nhất. Ngân sách giới hạn TỔNG số lần thử lại theo tỷ lệ với số lời gọi:
//   - mỗi lời gọi mới gửi vào `ratio` (0,1 = cho phép thử lại tối đa khoảng 10% số lời gọi);
//   - mỗi lần thử lại tiêu 1; hết thì lỗi trả thẳng lên trên (việc lùi lịch theo backoff của hàng đợi);
//   - trần `max` cũng là số có sẵn lúc đầu: lỗi lẻ tẻ khi sàn khỏe luôn được thử lại.
// Chỉ trong một JVM: 3 replica là 3 ngân sách, tổng vẫn tỷ lệ với tổng số lời gọi.
final class RetryBudget {

    private final double ratio;
    private final double max;
    private double tokens;

    RetryBudget(double ratio, int max) {
        this.ratio = ratio;
        this.max = max;
        this.tokens = max;
    }

    synchronized void onCall() {
        tokens = Math.min(max, tokens + ratio);
    }

    synchronized boolean tryRetry() {
        if (tokens < 1) {
            return false;
        }
        tokens -= 1;
        return true;
    }

    synchronized void reset() {
        tokens = max;
    }
}
