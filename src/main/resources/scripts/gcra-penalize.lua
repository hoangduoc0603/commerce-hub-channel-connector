-- Sàn vừa trả 429 cho Shop × nhóm này (case 8). Đẩy TAT tới mức request kế tiếp sớm nhất là lúc hết Retry-After, và
-- sau đó Shop bắt đầu lại với bucket rỗng (từng request một theo nhịp), không phải cả burst ập vào sàn vừa gỡ chặn.
-- Không bao giờ kéo TAT lùi lại: một 429 cũ hơn hoặc ngắn hơn không xóa một lệnh chặn dài hơn.
--
-- KEYS[1]  khóa của Shop × nhóm (cùng khóa với gcra-reserve.lua).
-- ARGV[1]  khoảng cách giữa hai request (µs).
-- ARGV[2]  burst.
-- ARGV[3]  Retry-After (µs).
--
-- Trả về thời gian còn bị chặn (µs) sau khi ghi.

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000000 + tonumber(time[2])
local interval = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local retry_after = tonumber(ARGV[3])

-- gcra-reserve cho đi khi now ≥ tat + interval − burst × interval. Muốn request kế tiếp sớm nhất ở now + retry_after
-- thì tat = now + retry_after + (burst − 1) × interval.
local blocked = now + retry_after + (burst - 1) * interval
local tat = tonumber(redis.call('GET', KEYS[1])) or now
if blocked > tat then
  redis.call('SET', KEYS[1], string.format('%.0f', blocked), 'PX', math.ceil((blocked - now) / 1000) + 1000)
  tat = blocked
end
return tat - (burst - 1) * interval - now
