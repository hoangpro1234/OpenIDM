# Changelog

Tất cả các thay đổi quan trọng của **OpenIDM** được ghi nhận tại đây theo từng phiên bản.

## [v0.1.7] - 2026-12-31

### Sửa lỗi / Fixed
- **Lỗi tải từ các trang dùng link tạm / token một lần (như `font2s.com`):** Trước đó khi bấm *Start Download*, `add_download` gọi `probe_url` lại lần thứ 2 khiến server thu hồi token tạm và redirect về trang `.html`, rồi `probe_url` lại ghi đè `final_url` bằng trang `.html` đó. Nay `probe_url` không bao giờ ghi đè `final_url` khi phản hồi là `text/html`, đồng thời lưu cache kết quả probe hợp lệ trong 30 giây (`probe_cache`) để `add_download` dùng lại ngay mà không gửi thêm request dư thừa.

## [v0.1.6] - 2026-12-25

### Sửa lỗi / Fixed
- **Tự bật cửa sổ *Add Download* mỗi khi copy link:** Đổi mặc định `clipboard_monitor` sang `false` và cập nhật nhãn rõ ràng trong **Options**, giúp việc copy link thông thường không còn tự bật popup ngoài ý muốn (khi bấm **Add URL** app vẫn tự điền sẵn link từ clipboard).
- **Lỗi `accounts.google.com` / `cookies sent: 0` trên Gmail, Google Drive & ChatGPT:** Lọc riêng từng cặp cookie không hợp lệ (`sanitize_cookie_header`) thay vì bỏ cả header `Cookie`, thu thập thêm Partitioned Cookies (`partitionKey: {}`) trong extension, và không ghi đè `final_url` khi `HEAD` redirect sang trang đăng nhập `text/html`.
- **Trình duyệt bắn lại các lượt tải lịch sử cũ khi khởi động:** Extension chỉ bắt các lượt tải đang diễn ra (`item.state === "in_progress"`) trong vòng 15 giây gần nhất.

### Tính năng mới & Cải tiến / Added & Improved
- **Cảnh báo phiên bản Extension cũ & trang HTML/đăng nhập:** Extension gửi kèm `extensionVersion` và `hasCookiesPermission` để app tự hiện thanh cảnh báo khi trình duyệt còn chạy cache extension cũ, đồng thời báo rõ trong popup *Add Download* khi server trả về trang HTML/đăng nhập.
- **Log chẩn đoán an toàn tại `debug.log`:** Ghi nhận `host`, `cookie_pairs`, `has_referer`, `status` và `title` (không bao giờ lưu giá trị cookie hay mật khẩu) để chẩn đoán nhanh lỗi xác thực.

## [v0.1.5] - 2026-12-19

### Sửa lỗi / Fixed
- **Lỗi `Google Drive - Quota exceeded` dù trình duyệt đã đăng nhập:** Extension Chrome/Edge trước đó chưa gửi kèm `Cookie` và `Referer` của phiên đăng nhập sang OpenIDM, khiến OpenIDM tải ẩn danh và dễ dính giới hạn quota của Google Drive (hoặc lỗi tải từ các trang cần đăng nhập).
- **Cắt cụt dữ liệu POST lớn từ Extension (`127.0.0.1:47392`):** Thay thế lệnh đọc đơn `16 KiB` bằng hàm `read_http_request_head_and_body` đọc đúng theo `Content-Length` xuyên qua nhiều gói TCP (hỗ trợ tối đa `256 KiB`), tránh làm hỏng chuỗi Cookie dài.

### Tính năng mới & Cải tiến / Added & Improved
- **Chuyển tiếp `Cookie`, `Referer` & `User-Agent` chỉ lưu trên RAM:** Extension Chrome/Edge bổ sung quyền `cookies` để gửi header phiên tải về OpenIDM (dùng `item.finalUrl || item.url` và hỗ trợ cả cửa sổ ẩn danh). Header chỉ được giữ tạm trong RAM (TTL 15 phút, không bao giờ ghi xuống SQLite) và tự động xóa sạch ngay khi tải xong hoặc xóa mục tải.
- **Thông báo hướng dẫn rõ ràng khi gặp Quota exceeded:** Bổ sung gợi ý tải lại extension (*Reload*) hoặc tạo bản sao vào Google Drive cá nhân khi gặp giới hạn lượt tải 24h của Google.

## [v0.1.4] - 2026-12-19

### Sửa lỗi / Fixed
- **Lỗi tải file dung lượng lớn từ Google Drive (chỉ tải về ~2 KB trang HTML rồi báo Completed):** Sửa lỗi `probe_url` lưu nhầm `Content-Length: 0` từ phản hồi `HEAD` của Google Drive `UploadServer`, khiến nó bỏ qua dung lượng thật trong header `Content-Range` của phản hồi `206 Partial Content` và rơi về chế độ tải 1 luồng không có `Range`.
- **Chặn lưu nhầm trang lỗi HTML (Quota exceeded / Login page):** Khi server trả về `HTTP 200 OK` với `Content-Type: text/html` cho một file không phải `.html`, OpenIDM nay báo lỗi rõ ràng kèm tiêu đề trang (ví dụ *Google Drive - Quota exceeded*) thay vì lưu file HTML và đánh dấu hoàn tất.

### Tính năng mới & Cải tiến / Added & Improved
- **Tự động chuẩn hóa & xác nhận link Google Drive:** Tự động chuyển đổi các link `drive.google.com/file/d/...`, `/open?id=...`, `/uc?id=...` sang `drive.usercontent.google.com/download?...&export=download&confirm=t`, giữ nguyên `resourcekey`/`authuser`, và tự đọc `<form id="download-form">` nếu gặp trang cảnh báo dung lượng lớn (*Virus scan warning*).
- **Luôn ưu tiên header chuẩn từ phản hồi `206`:** Luôn cập nhật lại `total_size` (`> 0`), `Content-Disposition` và `Content-Type` từ `GET Range: bytes=0-0` khi `HEAD` trả về `0`, thiếu `Accept-Ranges` hoặc `text/html`.

## [v0.1.3] - 2026-12-19

### Sửa lỗi / Fixed
- **Không tự bắt link CDN có chữ ký & mô hình AI từ Clipboard:** Sửa bộ lọc `looks_like_downloadable_url` để nhận diện chính xác các đường dẫn hiện đại không có đuôi file trực tiếp ở phần path (như HuggingFace Xet/LFS, AWS S3, CloudFront, GitHub Releases/`objects.githubusercontent.com`, Civitai, Google Drive) dựa vào endpoint tải trực tiếp và tham số `response-content-disposition` / `content-disposition` / `filename` / `download=1`.
- **Nút *Add URL* và *Tasks* không tự điền link sẵn có:** Khi mở hộp thoại thêm link, OpenIDM nay tự đọc và điền sẵn mọi URL `http://`/`https://` đang có trong clipboard giống IDM.
- **Không cập nhật URL khi copy link mới lúc cửa sổ đang mở:** Sửa `AddDownloadModal` để đồng bộ lại ô nhập URL, tên file, thư mục và ép kiểm tra (`probe`) ngay khi nhận link mới từ clipboard hoặc extension.
- **Copy lại cùng 1 link hoặc khóa clipboard thoáng qua trên Windows:** Chuyển sang theo dõi thay đổi clipboard bằng Win32 `GetClipboardSequenceNumber()` (chu kỳ 300ms, chỉ mở clipboard khi thực sự có thay đổi và tự thử lại khi bị khóa tạm).

### Tính năng mới & Cải tiến / Added & Improved
- **Mở rộng danh sách định dạng tải tự động:** Bổ sung đầy đủ các đuôi file AI/ML và dữ liệu/ứng dụng phổ biến (`.safetensors`, `.gguf`, `.ggml`, `.ckpt`, `.pt`, `.pth`, `.onnx`, `.pkl`, `.whl`, `.zst`, `.lz4`, `.tgz`, `.img`, `.vhd`, `.vhdx`, `.msixbundle`, `.xapk`, `.torrent`, `.parquet`, `.blend`, `.glb`, v.v.).

## [v0.1.2] - 2026-12-18

### Sửa lỗi / Fixed
- **Tải file chậm trên các server hỗ trợ HTTP/2 (Telegram, GitHub, CDN):** Sửa lỗi `reqwest` gộp chung toàn bộ 8–32 luồng vào một kết nối TCP HTTP/2 duy nhất gây nghẽn băng thông và đói luồng. Nay mỗi luồng tải dùng kết nối HTTP/1.1 TCP độc lập (`chunk_client`) kèm keep-alive để đạt tốc độ đa luồng thực thụ.
- **Kẹt tốc độ ở đoạn cuối (Straggler chunks):** Sửa tình trạng các luồng tải xong sớm phải dừng chờ các luồng còn lại bò chậm ở cuối file; sửa luôn lỗi đóng stream sớm âm thầm (`Premature EOF`) và kết nối treo vô thời hạn khi mất gói tin.

### Tính năng mới & Cải tiến / Added & Improved
- **Chia đoạn động chuẩn IDM (Dynamic Work-Stealing):** Khi một luồng hoàn thành xong phân đoạn của mình, nó sẽ tự động chia đôi phần dung lượng lớn nhất còn lại từ luồng đang tải chậm để phụ tải song song (ngưỡng chia tối thiểu 512 KiB).
- **Chống treo & phục hồi lỗi mạng thông minh:** Bổ sung timeout kết nối/đọc luồng (15s/12s), tự thử lại từ đúng byte offset đã tải (lên đến 8 lần), tự giảm nhẹ số kết nối khi server trả về `429`/`503`, và dùng `User-Agent` chuẩn trình duyệt.
- **Thanh tiến trình & tốc độ mượt hơn:** Tính tốc độ bằng cửa sổ trượt 2 giây, ghi đệm định kỳ mỗi 300ms khi tải chậm, và hiển thị từng phân đoạn động trong cửa sổ *Download Progress* theo đúng tỷ lệ dung lượng.

## [v0.1.1] - 2026-12-18

### Tính năng mới / Added
- **Tự động phân loại thư mục lưu file giống IDM:** Khi tải file mới, OpenIDM tự động sắp xếp vào các thư mục con `Video`, `Programs`, `Compressed`, `Documents`, `Music` bên trong thư mục tải mặc định (hiển thị trước ngay trong popup *Add Download* và có nút bật/tắt trong **Options**).
- **Quản lý phiên bản & Changelog tự động:** Hiển thị động phiên bản hiện tại trong cửa sổ *About OpenIDM & Updates* và tự động trích xuất ghi chú phát hành từ `CHANGELOG.md` khi tạo GitHub Release.

### Sửa lỗi / Fixed
- **Không tự tạo thư mục con theo loại file:** Sửa luồng `add_download` và `add_media_download` để tự định tuyến đúng thư mục phân loại mà không bị lồng lặp thư mục hoặc ghi đè thư mục tùy chỉnh của người dùng.

### Cải tiến / Changed
- **Hiển thị trước thư mục phân loại ngay trên giao diện:** Khi chọn chất lượng `Audio Only - MP3` hoặc dán link `.exe`/`.zip`/video, ô *Save To Folder* tự cập nhật tương ứng (`...\Music`, `...\Programs`, `...\Compressed`, `...\Video`).

## [v0.1.0] - 2026-12-18

### Tính năng mới / Added
- **Engine tải đa luồng bằng Rust (`openidm-core`):** Chia tối đa 32 kết nối HTTP `Range`, ghi offset trực tiếp, lưu tiến trình chunk xuống SQLite (`WAL` mode) hỗ trợ Pause/Resume và kiểm tra SHA-256.
- **Tải video YouTube / Media 16 luồng:** Chọn đúng luồng video/audio theo độ phân giải thực tế của video gốc kèm dung lượng ước tính, tải đa luồng trực tiếp + ghép nhanh bằng `ffmpeg` (tự động tải `yt-dlp` và `ffmpeg` ở lần đầu nếu máy chưa có).
- **Giao diện kép 1-click:** Chuyển đổi tức thì giữa **Classic IDM**, **Modern Light**, và **Modern Dark**.
- **Tích hợp Windows & Khay hệ thống:** Tự khởi động cùng Windows ở chế độ thu nhỏ, bấm `X` thu nhỏ xuống khay hệ thống, thoát hẳn qua menu khay hoặc nút *Exit OpenIDM*, và đánh thức cửa sổ đang chạy ẩn.
- **Tự kiểm tra cập nhật từ GitHub Releases:** Tự kiểm tra bản phát hành mới từ `hoangpro1234/OpenIDM` kèm thông báo và nút tải trực tiếp trong app.
- **Extension Chrome/Edge:** Bắt link tải xuống, menu chuột phải *Download with OpenIDM*, và nút pill tối mờ ẩn ở góc khung video.
