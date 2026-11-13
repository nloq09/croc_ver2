# Chức năng và lịch sử thay đổi

[Trang đầu](README.md) · [Cơ chế hoạt động](02-co-che-hoat-dong.md) · [Bản đồ mã nguồn](03-ban-do-ma-nguon.md)

## Các chức năng trong bản hiện tại

### Điều khiển mesh và trao đổi chunk

- `mesh-control` dùng mã `m2-…` để xác thực người tham gia, phát hiện peer, trao đổi metadata và heartbeat. `mesh-transfer` dùng `m3-…` cho chế độ cơ bản hoặc `m4-…` khi bật `--scalable`. Bản m3 hỗ trợ một file tới 32 MiB và tối đa 10 receiver. Bản m4 hỗ trợ một file tới 2 GiB, tối đa 20 receiver và độ kết nối mục tiêu tối đa bốn peer mỗi receiver.
- Receiver bật `--seed` chỉ phục vụ chunk đã kiểm tra hash. Sender cấp quyền có thời hạn cho các cặp peer. Receiver có thể dùng `--resume` để băm lại phần tải dở sau khi được xác thực lại.
- `--continue-peers` cho receiver tiếp tục trên liên kết đã được cấp quyền sau khi sender mất kết nối, trong thời hạn ticket và khi còn đủ các chunk cần thiết. Người mới cần sender đang hoạt động để được nhận vào nhóm. [Tài liệu mesh](../mesh/README.md)

### Chọn chế độ bằng `auto-transfer`

Sender phát mã `a1-…`, chờ đủ số người theo `--receivers` rồi chốt nhóm. Bộ chọn xét kích thước file, số receiver, số người đồng ý seed và giới hạn upload sender. Cả hai kết quả dùng cùng cơ chế chunk trong một phòng. Kết quả `native` chỉ tải từ sender. Kết quả `mesh` cho phép dùng cả sender và các receiver được cấp quyền seed. [Tài liệu auto-transfer](../mesh/auto-transfer.md)

## Những thay đổi quan trọng

- **Khởi động receiver sớm hơn.** Sender gửi kế hoạch cho từng receiver và chờ xác nhận đã bắt đầu. Các máy có thể tải và chia sẻ ngay khi có chunk hợp lệ. [`06ea3906`](https://github.com/nloq09/croc_ver2/commit/06ea3906)
- **Phân tán chunk ban đầu.** Auto mesh đặt điểm bắt đầu khác nhau theo thứ tự vào phiên. Với 64 chunk và bốn receiver, các điểm bắt đầu là 0, 16, 32 và 48. Mỗi receiver vẫn tải đủ cả file. [`a91bcfee`](https://github.com/nloq09/croc_ver2/commit/a91bcfee)
- **Chọn nguồn theo phản hồi thực tế.** Client cập nhật thời gian phục vụ từ chunk đã xác minh, tính cả số request đang chờ và lịch sử lỗi. Khi nguồn chậm hoặc rời, client cấp lại chunk thiếu cho nguồn phù hợp, kể cả sender. [`e95d05a8`](https://github.com/nloq09/croc_ver2/commit/e95d05a8)
- **Bỏ preload cả file và bỏ các lượt probe riêng.** Bản hiện tại chọn chế độ một lần trước khi truyền, sau đó học tốc độ từ request chunk của file thật. Tính hash để dựng manifest và xác minh file vẫn là các bước của phiên. [`7dd6cc24`](https://github.com/nloq09/croc_ver2/commit/7dd6cc24)
- **Gom điều khiển và dữ liệu vào một room.** Mesh và auto chuyển từ nhiều phòng hai đầu sang giao thức phòng nhóm `@group-v1/`. Relay định tuyến theo ID máy. Client giữ phiên mã hóa theo từng luồng và điều phối chunk. Auto chạy engine trong cùng tiến trình để dùng lại socket đã vào phòng. [`c33dc11d`](https://github.com/nloq09/croc_ver2/commit/c33dc11dd7d302046618479f3c34a331d81d8a79)
- **Bổ sung giới hạn vận hành.** Relay có giới hạn socket, room, lượt vào, thời gian xác thực và bộ đệm. Các script kiểm tra relay, truyền thật, resume, churn và benchmark phục vụ việc triển khai và đo. [Hướng dẫn relay](../self-hosted-relay.md)
- **CLI hiện dùng lệnh thông thường.** Giao diện chat từng được thử trong quá trình làm và đã được gỡ. Danh mục file trong bộ tài liệu lấy theo diff Git cuối cùng.

## Các mốc trong Git

- **Native multi.** `9a200077` thêm phiên nhiều receiver, `b297db14` thêm vòng đời và tiến độ, `3137cb99` thêm resume, `a8969781` thêm scheduler upload, `627bc2e3` thêm transport riêng theo receiver. `c696c472` và `2db89ffa` sửa cấu hình thời hạn phòng và cách kiểm tra mật khẩu từ file.
- **Nền tảng mesh.** `24b333af` thêm manifest và chunk đã xác minh, `518a60ce` thêm discovery có quyền, `6d026898` thêm trao đổi chunk, `761f2f9a` thêm resume và xử lý peer rời, `5280278b` thêm m4 và kiểm thử quy mô. Các commit `51aa89d6`, `9840aa78`, `329fe294`, `8ce6059f` và `61c863c8` điều chỉnh kiểm thử, runner hoặc đóng gói.
- **Auto-transfer.** `889ad8a1` thêm bộ chọn ban đầu có probe, sau đó `06ea3906`, `a91bcfee`, `e95d05a8` và `7dd6cc24` thay đổi cách khởi động, phân tán chunk, đo nguồn và bỏ probe.
- **Relay.** `00094236` chuyển điều phối sang các phòng croc nguyên bản. `c33dc11d` đưa mesh và auto vào một phòng trên relay nâng cấp. Sau mốc đó, fork gỡ `send --multi`, `send --mesh` và các đường admission nhiều room. Mã `m1-` cũ cần thay bằng mã của một phiên nhóm mới.
