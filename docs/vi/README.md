# Tài liệu kỹ thuật Croc Ver2

Bộ tài liệu này ghi lại các thay đổi của fork `nloq09/croc_ver2` từ [croc gốc `f4cfdc17`](https://github.com/nloq09/croc_ver2/commit/f4cfdc17e06ac8a5834e146666798170138c3391) đến [bản phòng nhóm `c33dc11d`](https://github.com/nloq09/croc_ver2/commit/c33dc11dd7d302046618479f3c34a331d81d8a79). Trong khoảng đó có **218 file thay đổi**, gồm **192 file mới** và **26 file sửa**. Các file tài liệu trong bộ này nằm ngoài mốc đối chiếu.

1. [Chức năng và lịch sử thay đổi](01-chuc-nang-va-thay-doi.md) giải thích fork có thêm gì, tính năng nào được sửa và hành vi của từng lệnh.
2. [Cơ chế hoạt động](02-co-che-hoat-dong.md) lần theo các bước từ mã mời đến xác minh file, bao gồm cách cấp quyền vào room, chia chunk, chọn nguồn, resume và xử lý mất kết nối.
3. [Bản đồ mã nguồn](03-ban-do-ma-nguon.md) chỉ đến từng đoạn theo tên hàm và số dòng, kèm trách nhiệm của đoạn đó.
4. [Danh mục file thay đổi](04-danh-muc-file.md) liệt kê đầy đủ đường dẫn theo Git và tách riêng các file trong commit gom một room.
5. [Kiểm thử và vận hành](05-kiem-thu-va-van-hanh.md) ghi cách chạy, triển khai relay và cách đọc bằng chứng kiểm thử.

Nếu cần sửa chức năng cụ thể, bắt đầu ở bản đồ mã nguồn. Nếu cần đọc thay đổi theo commit, dùng [so sánh hai mốc trên GitHub](https://github.com/nloq09/croc_ver2/compare/f4cfdc17...c33dc11d).

**Bản đang dùng.** `mesh-transfer`, `mesh-control` và `auto-transfer` dùng
một phòng nhóm. Để nhận người mới giữa phiên, chọn `mesh-transfer`. Để chốt
danh sách và tự chọn nguồn tải, chọn `auto-transfer`. Lệnh `croc send` phục vụ
gửi một-một. Các mô tả và số liệu ở mốc `c33dc11d` ghi lại lịch sử trước khi
đường gửi nhóm nhiều room được gỡ.
