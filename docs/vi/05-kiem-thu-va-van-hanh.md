# Kiểm thử và vận hành

[Trang đầu](README.md) · [Cơ chế hoạt động](02-co-che-hoat-dong.md) · [Danh mục file](04-danh-muc-file.md)

## Chạy thử bản phòng nhóm

Bản build này mặc định dùng VPS `54.252.249.132:19009` cho `auto-transfer`,
`mesh-transfer`, `mesh-control` và `relay-check`. Đặt `CROC_PASS` theo mật khẩu
của relay. Khi thử cục bộ như bên dưới, dùng `--relay 127.0.0.1:9009` để đổi
địa chỉ. Biến `CROC_RELAY` cũng có thể đặt relay khác.

Dùng sender, receiver và relay build từ mã nguồn hiện tại. Mở PowerShell ở thư mục repo để build. Đặt cùng `CROC_PASS` ở cả relay, sender và receiver nếu dùng mật khẩu riêng.

```powershell
go build -o bin/croc.exe .
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010
```

Ở cửa sổ sender, chọn file thật từ 1 MiB nếu muốn thử nhánh mesh. Lệnh sau đợi đúng ba receiver.

```powershell
Remove-Item Env:CROC_SECRET -ErrorAction SilentlyContinue
.\bin\croc.exe --relay 127.0.0.1:9009 auto-transfer --listen file.zip --receivers 3
```

Mỗi receiver dùng mã `a1-…` do sender in, một cửa sổ và một thư mục đích riêng. Thay `received-1` bằng `received-2` và `received-3` cho hai máy còn lại. Bật `--seed` trên ít nhất hai receiver để ca này đủ điều kiện chọn mesh.

```powershell
$env:CROC_SECRET = 'a1-MA_MOI_TU_SENDER'
.\bin\croc.exe --relay 127.0.0.1:9009 auto-transfer --out received-1 --seed
```

Khi chạy trên các máy khác nhau, thay `127.0.0.1` bằng địa chỉ relay mà mọi máy truy cập được. Để nhận người mới giữa phiên, dùng `mesh-transfer` và `--max-peers`. [Lệnh mesh độc lập](../mesh/README.md#commands-and-versions)

## Đưa relay lên VPS Ubuntu

- Build cho `GOOS=linux`, đặt `GOARCH=amd64` nếu `uname -m` là `x86_64` hoặc `GOARCH=arm64` nếu là `aarch64`. Có thể build từ máy phát triển với `CGO_ENABLED=0` rồi chép binary lên VPS.
- Chạy binary trên VPS với `relay --host 0.0.0.0 --ports 9009,9010`. Đặt `CROC_PASS` bằng file cấu hình riêng khi dùng systemd. CLI yêu cầu khai báo ít nhất hai cổng. Cho phép TCP 9009 và 9010 ở firewall VPS và firewall nhà cung cấp nếu có.
- Client dùng `--relay IP_VPS:9009` và cùng mật khẩu. Relay giữ trạng thái room trong bộ nhớ. Khi khởi động lại relay, sender cần mở phiên mới.
- Nếu dùng Compose, [compose.mesh.yml](../../compose.mesh.yml) kế thừa cấu hình [compose.multi.yml](../../compose.multi.yml) vốn chỉ công bố cổng lên loopback. Để máy bên ngoài kết nối, đặt host binding và firewall phù hợp. `CROC_RELAY_PASSWORD_FILE` chỉ đến file bí mật trên host, được đưa vào entrypoint thông qua Compose secret. [Tài liệu triển khai](../self-hosted-relay.md)

## Tái hiện kiểm thử

```powershell
go test -race -timeout 150s ./src/tcp ./src/meshcontrol ./src/autotransfer
go test -race -timeout 90s ./src/cli -run 'Test(Auto|MeshControlFlag|MeshTransferFlag|ClientRelay|MultiFlag)'

go build -o bin/croc.exe .
python -B scripts/auto_transfer_e2e.py --binary bin/croc.exe --output tmp/group-relay-e2e.json
python -B scripts/mesh_control_e2e.py --binary bin/croc.exe --output tmp/group-mesh-control.json
python -B scripts/mesh_resilience_e2e.py --binary bin/croc.exe --output tmp/group-mesh-resilience.json
python -B scripts/stock_relay_e2e.py --binary bin/croc.exe --output tmp/group-stock-compatibility.json
```

- [auto_transfer_e2e.py](../../scripts/auto_transfer_e2e.py) chạy sáu ca auto với lựa chọn native/mesh, đối chiếu SHA-256 và xác nhận kết thúc. Relay loopback chỉ cấp tổng cộng `N + 1` lượt vào cho N receiver và một sender, giúp phát hiện các đường vô tình mở thêm phòng hoặc kết nối.
- [mesh_control_e2e.py](../../scripts/mesh_control_e2e.py) kiểm tra kết nạp, liên kết peer, metadata, heartbeat, mã mời sai và thu hồi seed.
- [mesh_exchange_e2e.py](../../scripts/mesh_exchange_e2e.py) kiểm tra truyền chunk giữa receiver và đối chiếu tải từ sender. [mesh_resilience_e2e.py](../../scripts/mesh_resilience_e2e.py) mô phỏng receiver rời, tải lại sau lỗi và sender mất kết nối.
- [stock_relay_e2e.py](../../scripts/stock_relay_e2e.py) build relay croc gốc từ commit cố định, kiểm tra `auto-transfer` báo cần relay nhóm, rồi chạy gửi một-một. Script cần lịch sử Git chứa commit gốc và Python hỗ trợ `tarfile.extractall(filter='data')`.
- [mesh_benchmark.py](../../scripts/mesh_benchmark.py) đối chiếu tải từ sender và chia sẻ chunk trong phòng nhóm.

## Bằng chứng ở mốc phòng nhóm

- Sáu ca auto cục bộ qua hết, với **18 file đích khớp SHA-256**. Bốn ca chọn native và ghi nhận 0 byte upload từ receiver. Hai ca chọn mesh và ghi nhận dữ liệu từ peer.
- Một ca mesh riêng với **20 receiver** nhận đủ file 1 MiB, giới hạn tổng lượt vào room là **21**, gồm sender. Ca này xác nhận quy mô và cách dùng phòng, không phải phép đo tốc độ Internet.
- Trong ca 4 receiver nhận file 2 MiB với giới hạn sender 128 KiB/s, bộ đếm ghi **2.654.208 byte sender** và **6.062.080 byte peer**. Các số là payload gửi thực tế và có thể gồm dữ liệu gửi trùng. Tốc độ qua Internet còn phụ thuộc relay, đường truyền và nguồn chunk.
- Race test relay, mesh control, auto control và các test CLI liên quan đã qua. Ca churn/resume, sender offline, thiếu nguồn và từ chối client mesh lịch sử cũng đã qua trong môi trường cục bộ.
- Workflow Automatic distribution của commit này không khởi chạy job do vấn đề thanh toán hoặc giới hạn chi tiêu GitHub. [Lần chạy GitHub Actions](https://github.com/nloq09/croc_ver2/actions/runs/42988052534)

Các báo cáo [native multi](../benchmarks/) và [mesh](../mesh/benchmarks/) được ghi theo từng giai đoạn. Kết quả `stock-relay` trước commit `c33dc11d` mô tả cơ chế nhiều phòng cũ. Giữ đúng mốc, file, mạng và giới hạn upload khi so sánh các kết quả.

## Đọc lỗi khi chạy

- **Relay chỉ hỗ trợ pairwise hoặc báo group protocol unavailable.** Xác nhận tiến trình đang chạy từ binary mới. Cùng số phiên bản croc có thể xuất hiện ở hai binary khác commit, nên thử một phiên auto thật để kiểm tra giao thức nhóm.
- **Group full hoặc relay admission rate limited.** Kiểm tra `--max-peers`, số kết nối và hạn mức theo IP/room. Với auto, `--receivers` là số người sender sẽ chờ và chốt từ đầu.
- **Receiver thiếu chunk khi sender rời.** `--continue-peers` phụ thuộc ticket còn hạn và nguồn chunk đã xác minh. Kiểm tra xem seeder còn hoạt động và còn đủ dữ liệu.
- **File đích đã tồn tại.** Auto và mesh dùng cơ chế công bố không ghi đè. Chọn một thư mục đích khác hoặc tự kiểm tra file hiện có.
- **Relay ở VPS không truy cập được.** Kiểm tra listener và log bằng `sudo ss -lntp` và `sudo journalctl -u croc-group-relay -n 30 --no-pager` nếu đã đặt tên unit là `croc-group-relay`. Đối chiếu cổng với firewall và địa chỉ `--relay`.
