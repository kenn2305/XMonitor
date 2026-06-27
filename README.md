# X Monitor — public X post monitor

Tool CLI theo dõi tài khoản X công khai và ping khi thấy bài mới. Project ưu
tiên ba điểm: chạy treo ổn định, đo timing rõ ràng, và tự pace theo quota thực
tế. Không coi polling/proxy là SLA dưới 1 giây.

- Không hỏi username/password/cookie của tài khoản X.
- Tự tạo guest token và đọc rate-limit header để tự điều chỉnh nhịp.
- Tự chờ `x-rate-limit-reset`, retry với exponential backoff và jitter.
- Có thể fallback sang `sessions/default_cookies.json` nếu timeline công khai
  bị X ẩn khỏi guest response.
- Tự tải ảnh của bài đăng mới vào `downloads/<username>/`.
- Tải ảnh chạy nền sau khi ping để vòng quét không bị kẹt bởi download.
- Sau khi tải ảnh, quét QR ở góc dưới bên phải trước; nếu thấy QR thì ping
  riêng đường link lấy được.

```powershell
py -m pip install -r requirements.txt
```

## CLI

```powershell
# Chạy 24/7 bền vững/quota-aware
py cli.py elonmusk --24x7

# 24/7 với token pool lớn hơn.
# Lưu ý: không tạo SLA, tool vẫn pace theo header thực tế.
py cli.py elonmusk --24x7 --tokens 15

# 24/7 ẩn heartbeat
py cli.py elonmusk --24x7 --quiet

# Chạy 24/7 VỚI WATCHDOG — tự restart nếu crash
py watchdog.py elonmusk

# Watchdog + custom token count
py watchdog.py elonmusk --tokens 15

# Polling đơn giản (không sentinel)
py cli.py elonmusk --interval 3

# Burst mode (cực nhanh, hết quota nhanh)
py cli.py elonmusk --turbo

# Ping bài mới nhất ngay khi khởi động
py cli.py elonmusk --24x7 --process-existing
```

## Token/quota — Cách hoạt động

X trả về rate-limit theo từng endpoint/cửa sổ. Tool đọc header thực tế và tự
giãn nhịp để tránh cạn quota. Bảng dưới chỉ là ước tính khi endpoint thật sự
cho phép quota tương ứng; không phải cam kết tốc độ.

| Tokens | Profile quota tổng | Poll interval bền vững | Detection latency |
|:------:|:---------:|:--------:|:--------:|
| 1      | phụ thuộc header | thường vài giây+ | best-effort |
| 5      | phụ thuộc header | nhanh hơn nếu quota tách biệt | best-effort |
| 10     | phụ thuộc header | nhanh hơn nếu quota tách biệt | best-effort |
| 15     | phụ thuộc header | nhanh hơn nếu quota tách biệt | best-effort |

Mặc định là **10 token**. Có thể đổi bằng `--tokens N` hoặc env
`TOKEN_POOL_SIZE=N`, nhưng tăng token không đảm bảo quota mới nếu X gom giới
hạn theo IP/session/fingerprint.

## Chế độ 24/7

`--24x7` kết hợp:
1. **Profile Sentinel**: check `statuses_count` bằng quota profile riêng
2. **Adaptive Pacing**: tự tính interval = `time_left / quota_left`
3. **Timeline on change**: chỉ đọc timeline khi `statuses_count` đổi
4. **Heartbeat**: in trạng thái pool mỗi 5 phút

Khi sentinel phát hiện `statuses_count` tăng → đọc timeline 1 lần duy nhất.
Timeline quota gần như không bao giờ cạn vì chỉ gọi khi có bài mới.

Heartbeat hiện in thêm:
- poll gần nhất mất bao nhiêu ms;
- vòng tiếp theo sẽ nghỉ bao lâu;
- latency cuối cùng khi phát hiện bài.
- tổng số link QR đã quét được.

## QR scanner

Vì ảnh của tài khoản test đặt QR ở góc dưới bên phải, tool scan theo thứ tự:
1. crop góc dưới phải nhỏ;
2. crop góc dưới phải lớn hơn;
3. fallback toàn ảnh nếu chưa thấy.

Scanner chạy ngay trên bytes ảnh vừa tải bằng OpenCV trước; nếu ảnh QR có logo
ở giữa làm OpenCV miss, tool fallback sang ZXing. QR được callback/ping ngay
khi ảnh đầu tiên scan ra link, không chờ tải xong toàn bộ ảnh trong tweet.

Mặc định tool tải ảnh X ở `name=medium` để giảm bytes. Nếu QR quá nhỏ/mờ, đổi:

```env
TWIMG_IMAGE_NAME=large
```

## Về SLA dưới 1 giây

Không có SLA dưới 1 giây với polling public/free. Độ trễ còn phụ thuộc X có cập
nhật profile/timeline ngay không, rate-limit, mạng, DNS/TLS, và nếu ping qua
Telegram thì còn thêm độ trễ Telegram. Chế độ `--turbo` có thể nhanh trong
burst ngắn, còn `--24x7` ưu tiên không cạn quota.

## Watchdog

`watchdog.py` là wrapper tự restart monitor khi crash:
- Adaptive backoff: crash liên tục → chờ lâu hơn, chạy ổn → reset backoff
- Rate limit: max 10 restart/giờ → tránh spam
- Ctrl+C dừng cả watchdog

```powershell
# Cách dùng đơn giản nhất:
py watchdog.py <username>
```

## Cấu trúc thư mục

```
ToolSanQRCode/
├── cli.py             ← CLI entry point (dùng cái này)
├── watchdog.py        ← Auto-restart wrapper cho 24/7
├── guest_main.py      ← Interactive entry point (đơn giản)
├── guest_client.py    ← Guest Token Pool + GraphQL client
├── guest_monitor.py   ← Polling/sentinel monitor
├── downloader.py      ← Async image downloader
├── config.py          ← Tất cả cấu hình + pool config
├── logger.py          ← Rich terminal + file logging
├── requirements.txt
├── .env.example       ← Copy thành .env để tùy chỉnh
├── sessions/          ← Cookie lưu tại đây (nếu có)
└── downloads/
    └── <username>/    ← Ảnh lưu theo từng tài khoản
```

## Error Recovery

| Lỗi | Xử lý |
|-----|-------|
| Token hết quota | Round-robin sang token khác, mark exhausted |
| Token hết hạn | Auto-refresh trong background |
| Toàn bộ pool cạn | Sleep đến reset time, tự hồi phục |
| Mất mạng | Exponential backoff, tự retry |
| Rate limit 429 | Đọc reset header, chờ đúng thời gian |
| Monitor crash | Watchdog tự restart với backoff |

## Tùy chỉnh `.env`

```env
DOWNLOAD_DIR=downloads      # thư mục lưu ảnh
POLL_INTERVAL=3             # poll mỗi 3 giây (mode thường)
TOKEN_POOL_SIZE=10          # số guest token trong pool
SENTINEL_INTERVAL_MIN=0.8   # pace tối thiểu sentinel
HEARTBEAT_INTERVAL=300      # heartbeat mỗi 5 phút (0=tắt)
MAX_BACKOFF=120             # backoff tối đa 2 phút
```

> Các file `monitor_v2.py`, `monitor_v3.py`, `session_manager.py` là thử nghiệm cũ
> dùng account cookie và không còn nằm trong luồng mặc định.
