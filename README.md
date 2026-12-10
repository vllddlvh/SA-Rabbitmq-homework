# Bài tập RabbitMQ về đăng ký môn học

Sinh viên **Đào Lê Long Vũ**, mã số **23021750**.

Khi sinh viên đăng ký môn, RabbitMQ chuyển thông báo cho Email, Học phí và Thời khóa biểu. Đơn giá trong bài là 500.000 đồng/tín chỉ.

[Bài nộp PDF](Bai-nop-RabbitMQ.pdf) có phần trả lời và ảnh chụp khi chạy đủ năm câu.

## Bài làm

### Câu 1. Đăng ký một môn

Có. Khi thử cho SV001 đăng ký CT101, cả Email, Học phí và Thời khóa biểu đều nhận cùng một mã thông báo. Email in dòng xác nhận, Học phí cộng 1.500.000 đồng và Thời khóa biểu thêm CT101. Ba chương trình cùng nhận được vì exchange `fanout` chuyển thông báo vào hàng đợi riêng của từng chương trình.

![Câu 1. Cả ba chương trình nhận cùng một mã thông báo](evidence/cau-1.png)

### Câu 2. Ba chương trình đọc chung một hàng đợi

Ba chương trình sẽ chia nhau nhận tin. Khi gửi 6 thông báo vào hàng đợi chung, mỗi mã chỉ xuất hiện trong kết quả của một chương trình. RabbitMQ giao từng tin cho một chương trình đang đọc hàng đợi. Muốn cả ba xử lý mọi lượt đăng ký thì mỗi chương trình cần có hàng đợi riêng.

![Câu 2. Sáu thông báo được chia cho ba chương trình đọc chung hàng đợi](evidence/cau-2.png)

### Câu 3. Tắt Học phí rồi đăng ký năm môn

Bật lại Học phí thì nhận đủ 5 thông báo, tổng là 7.000.000 đồng cho 14 tín chỉ. Cả 5 tin vẫn chờ vì hàng đợi đã được tạo và gắn với exchange trước khi gửi. Nếu thiếu hàng đợi hoặc chưa gắn, cần tạo và gắn trước rồi gửi lại tin đã lưu. Để giữ tin khi RabbitMQ khởi động lại, dùng hàng đợi `durable`, gửi tin `persistent` có xác nhận và chỉ ACK sau khi lưu kết quả.

![Câu 3. Học phí nhận đủ năm thông báo sau khi bật lại](evidence/cau-3.png)

### Câu 4. Thêm chương trình Thống kê sĩ số

Không cần sửa chương trình Đăng ký. Thống kê tự tạo hàng đợi riêng rồi gắn vào cùng exchange `fanout`. Vẫn dùng lệnh đăng ký như cũ. Khi SV001 và SV002 lần lượt đăng ký CT101, sĩ số in ra tăng từ 1 lên 2.

![Câu 4. Thống kê báo sĩ số CT101 tăng từ một lên hai](evidence/cau-4.png)

### Câu 5. Gửi lại cùng một thông báo

Có nếu Học phí cứ nhận được tin là cộng. Khi gửi lại thông báo CT101, tổng tăng từ 1.500.000 lên 3.000.000 đồng. Cách sửa là để mỗi mã thông báo chỉ được ghi một khoản thu trong SQLite, rồi mới ACK. Khi khởi động lại Học phí và gửi lại mã cũ, chương trình bỏ qua khoản trùng và tổng vẫn là 1.500.000 đồng.

![Câu 5. So sánh học phí khi gửi lại tin với và không có chống trùng](evidence/cau-5.png)

## Chạy thử

Cần Python 3.12 và Docker Compose. Từ thư mục bài làm, chạy các lệnh sau.

```sh
docker compose up -d --wait
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python src/demo.py all
```

Thay `all` bằng số câu muốn chạy, ví dụ `python src/demo.py 3`. Mỗi lần chạy thử dùng hàng đợi và dữ liệu riêng. Nếu đã có RabbitMQ, đặt `AMQP_URL` trỏ đến broker đó và bỏ qua bước `docker compose up`. Trên Windows PowerShell, tạo môi trường bằng `py -3.12 -m venv .venv` và kích hoạt bằng `.venv\Scripts\Activate.ps1`.

## Chạy từng chương trình

Tạo ba hàng đợi bằng `python src/rabbit.py setup`. Sau đó mở ba terminal, kích hoạt `.venv` trong mỗi terminal và chạy mỗi lệnh ở một cửa sổ.

```sh
python src/email_worker.py
python src/tuition.py
python src/timetable.py
```

Ở terminal khác, đăng ký môn `CT101` (3 tín chỉ) cho sinh viên `SV001`.

```sh
python src/register.py add SV001 CT101 3
```

Lấy mã sau `id=` trong kết quả để chạy `python src/register.py resend MA_THONG_BAO`. Dùng `python src/rabbit.py status` để xem số thông báo đang chờ. Muốn thử Thống kê, chạy `python src/statistics_worker.py` trước khi đăng ký môn tiếp theo.

Đăng ký lưu thông báo trong SQLite để gửi lại được sau khi tắt chương trình. Học phí cũng lưu mã thông báo đã tính để tránh cộng trùng. Dữ liệu mặc định nằm trong `.data/`.

Dùng `Ctrl+C` để dừng từng chương trình và `docker compose down` để dừng RabbitMQ nếu khởi động bằng Docker. Có thể xem các hàng đợi trên [trang quản lý RabbitMQ](http://localhost:15672).
