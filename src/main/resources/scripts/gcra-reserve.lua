-- GCRA có giữ chỗ (case 8). Một khóa cho mỗi Shop × nhóm endpoint. Giá trị là TAT (theoretical arrival time): mốc,
-- tính bằng micro giây, mà nếu mọi request đều đi đúng nhịp thì request kế tiếp "lẽ ra" tới. Chỉ một số, không có
-- tiến trình nạp token nào chạy nền: "token còn lại" suy ra từ khoảng cách giữa TAT và bây giờ.
--
-- KEYS[1]  khóa của Shop × nhóm.
-- ARGV[1]  khoảng cách giữa hai request ở nhịp đều (µs) = 1 / hạn mức.
-- ARGV[2]  burst: số request được đi liền nhau khi Shop đã nghỉ đủ lâu.
-- ARGV[3]  thời gian chờ tối đa nơi gọi chấp nhận (µs).
--
-- Trả về {1, chờ}: đã giữ chỗ, nơi gọi ngủ `chờ` µs rồi gửi. {0, chờ}: phải chờ lâu hơn mức chấp nhận, KHÔNG giữ chỗ.
--
-- Cả script chạy nguyên tử trong Redis (một luồng thực thi lệnh): đọc TAT, tính, ghi TAT là một bước, không instance
-- nào chen vào giữa. Đó là lý do không dùng GET rồi SET từ Java.
-- Giờ lấy bằng TIME của Redis, không nhận từ instance: mọi instance cùng một đồng hồ, lệch giờ giữa các pod không làm
-- sai. Redis 7 sao chép script sang replica bằng hiệu ứng (lệnh SET đã tính xong), nên lệnh không tất định như TIME
-- được phép.

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000000 + tonumber(time[2])
local interval = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local max_wait = tonumber(ARGV[3])

-- Khóa không có (Shop nghỉ lâu, khóa đã hết hạn) nghĩa là TAT đã ở quá khứ: coi như bây giờ.
local tat = tonumber(redis.call('GET', KEYS[1])) or now
if tat < now then
  tat = now
end

-- Request này chiếm khe [tat, tat + interval). Được đi sớm hơn khe của nó tối đa (burst − 1) khe: đó là burst.
local new_tat = tat + interval
local wait = new_tat - burst * interval - now
if wait < 0 then
  wait = 0
end
if wait > max_wait then
  return {0, wait}
end

-- %.0f: số µs từ 1970 cỡ 1,8e15; tostring của Lua 5.1 in dạng 1.8e+15 và mất chữ số.
-- Khóa tự hết hạn khi TAT đã qua (cộng 1 s dư): khóa vắng mặt và TAT ở quá khứ là như nhau, nên Redis không giữ khóa
-- của Shop đã nghỉ.
redis.call('SET', KEYS[1], string.format('%.0f', new_tat), 'PX', math.ceil((new_tat - now) / 1000) + 1000)
return {1, wait}
