# Cơ chế hoạt động

[Trang đầu](README.md) · [Chức năng](01-chuc-nang-va-thay-doi.md) · [Đoạn mã thực hiện](03-ban-do-ma-nguon.md)

## Phòng nhóm trên relay

```mermaid
flowchart LR
    S["Sender"] <-->|"1 TCP"| R["Relay · 1 room nhóm"]
    A["Receiver A"] <-->|"1 TCP"| R
    B["Receiver B"] <-->|"1 TCP"| R
    C["Receiver C"] <-->|"1 TCP"| R
```

1. Sender tạo room và đặt số receiver tối đa. Mỗi receiver dùng cùng mã mời để suy ra ID room và mở một kết nối TCP. Relay xác thực mật khẩu relay, kiểm tra hạn mức rồi cấp ID thành viên. Sender là thành viên số 1.
2. Client ghép điều khiển và dữ liệu từ sender cùng các luồng trao đổi peer trên một kết nối. Header định tuyến có loại khung, ID thành viên, mục đích luồng và token luồng. Relay lấy ID nguồn từ socket thật khi chuyển tiếp.
3. Sender dùng PAKE để xác thực quyền của receiver theo mã mời. Sender cấp quyền cho relay chuyển tiếp trực tiếp giữa các ID receiver. Các cặp peer vẫn xác thực ticket có chữ ký và bắt tay riêng trước khi trao đổi dữ liệu mã hóa.
4. Relay có hàng đợi 64 khung cho mỗi thành viên. Client giới hạn số luồng và dùng ACK để cấp lại lượt gửi cho từng luồng. Giới hạn này giúp một luồng bị nghẽn nhường chỗ cho luồng khác. Khi hàng đợi của một thành viên bị đầy, relay đóng socket của thành viên đó.
5. Relay dọn slot khi socket rời, đóng kết nối chưa được sender duyệt sau 25 giây và giữ room tối đa 30 phút. Room nhận tối đa 20 receiver đồng thời và có ngân sách tối đa 100 lượt vào của receiver trong đời room. Hạn mức theo IP và theo room của relay vẫn áp dụng. [Server phòng nhóm](../../src/tcp/group.go) · [Ghép luồng phía client](../../src/tcp/group_client.go#L270)

Một nhóm gồm sender và 20 receiver có 21 kết nối TCP trong lần vào đầu tiên. Luồng A gửi chunk cho B vẫn đi theo đường A → relay → B và dùng lại hai kết nối đã có. Relay thấy metadata định tuyến, kích thước và thời điểm gói. Nội dung file và kế hoạch truyền dùng các phiên mã hóa ở hai đầu.

## Mesh từ lúc vào room đến lúc có file

1. Sender đọc file theo chunk 32 KiB, dựng manifest có tên, kích thước, SHA-256 toàn file và hash từng chunk. Sender ký manifest bằng Ed25519. Receiver chỉ tin manifest sau khi xác thực kênh sender và kiểm tra chữ ký.
2. Mỗi receiver đăng ký chia sẻ chunk khi vào. Sender cấp grant gắn với phiên đã xác thực, rồi cấp ticket có hạn cho các cặp đủ điều kiện. Ở m4, sender chọn các cặp theo topology có giới hạn để nhóm 20 máy tránh mở luồng tới tất cả cặp.
3. Mỗi nguồn quảng bá chunk hiện có bằng `BITFIELD` và `HAVE`. Receiver dùng `REQUEST` để xin chunk, đối chiếu `DATA` với ID request, file, offset, kích thước và hash. Sau khi ghi thành công, receiver có thể quảng bá chunk đã xác minh và gửi nó cho peer.
4. Scheduler giới hạn số request đang chờ, ưu tiên chunk hiếm và xét chi phí của nguồn. Chi phí ước tính dựa trên phản hồi đã xác minh, hàng đợi và lỗi. Phản hồi mới có trọng số 25% trong trung bình trượt. Nguồn chưa có mẫu hoặc đã rảnh có thể được giao một chunk thật để cập nhật. Chunk đến muộn hoặc sai hash không dùng để học tốc độ.
5. Khi request hết hạn, scheduler hủy hoặc bỏ request cũ, cho nguồn lỗi thời gian nghỉ và phân công lại. Cuối file có thể thử tối đa hai nguồn cho cùng chunk khi đủ điều kiện. Khi có bản hợp lệ, request còn lại bị hủy. Store kiểm tra toàn file trước khi công bố.
6. Với `--resume`, receiver đọc checkpoint mã hóa, xác thực lại với sender, kiểm tra lại từng chunk trên đĩa và tải phần thiếu. `--continue-peers` cho phép tiếp tục qua liên kết còn ticket hợp lệ nếu sender rời. File thiếu chunk mà không có nguồn hợp lệ sẽ báo lỗi. [Giao thức chunk](../../src/meshexchange/protocol.go#L52) · [Scheduler theo tốc độ](../../src/meshexchange/scheduler_speed.go#L19) · [Store nhận file](../../src/meshexchange/store.go#L185)

Một receiver mới có thể vào giữa phiên `mesh-transfer` nếu sender còn hoạt động và các hạn mức còn chỗ. Nó nhận manifest và tải các chunk còn thiếu từ sender hoặc peer được phép seed. Người đang tải giữ phần đã xác minh. Nếu cấu hình lại cặp peer, sender thu hồi ticket cũ rồi cấp ticket mới theo danh sách hiện tại.
