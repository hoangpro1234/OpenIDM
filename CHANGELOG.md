# Changelog

Tất cả các thay đổi quan trọng của **OpenIDM** được ghi nhận tại đây theo từng phiên bản.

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
