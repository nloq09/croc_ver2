# Bản đồ mã nguồn

[Trang đầu](README.md) · [Cơ chế hoạt động](02-co-che-hoat-dong.md) · [Danh mục file](04-danh-muc-file.md)

Tài liệu này bao phủ **58 file Go vận hành trong `src/`** thay đổi từ `f4cfdc17` đến `c33dc11d`. Mỗi mục mô tả trách nhiệm của file. Các liên kết đến **171 điểm trong mã** chỉ tới dòng khai báo hàm hoặc kiểu tại mốc `c33dc11d`. Với file nền như `cli.go` và `croc.go`, các điểm được chọn là phần liên quan đến fork. Test, script, cấu hình và benchmark nằm trong danh mục và trang kiểm thử.

Các liên kết trong phần lịch sử mở snapshot cố định để giữ đúng số dòng và cho phép tra cứu cả mã nhiều room đã gỡ.

## Điểm vào ở bản hiện tại

- [Relay và định tuyến phòng nhóm](../../src/tcp/group.go) xử lý tạo phòng, cấp ID và chuyển tiếp. [Ghép luồng trên một kết nối](../../src/tcp/group_client.go) cung cấp các luồng logic cho từng cặp.
- [Kiểm tra relay](../../src/tcp/group_health.go) xác thực mật khẩu và thử mở một room nhóm. [Phân luồng tại relay](../../src/tcp/tcp.go) từ chối đường admission nhiều room cũ.
- [Lệnh mesh-transfer](../../src/cli/mesh_transfer.go) khởi tạo sender và receiver, bật chia sẻ cho mỗi receiver và giữ phiên sau khi xác minh xong file. [Điều phối phía sender](../../src/meshcontrol/coordinator.go) và [receiver](../../src/meshcontrol/peer.go) mở luồng trên Group.

## Bản đồ lịch sử tại `c33dc11d`

## CLI và auto-transfer

### src/cli/cli.go

Nối các lệnh mới vào CLI chính và giữ đường vào riêng cho gửi một-một.

- [`newApp`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/cli.go#L55) Đăng ký lệnh, flags, kiểm tra relay và cấu hình relay.
- [`send`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/cli.go#L642) Đọc flags multi, mesh, resume, transport và giới hạn. Tạo cấu hình phiên, callback tiến độ và chuyển vào engine tương ứng.
- [`receive`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/cli.go#L1135) Nhận dạng mã m1, chuẩn bị relay/thư mục đích và đi vào native multi. Chỉ người dùng có đúng loại mã mới đến lệnh phù hợp.
- [`relay`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/cli.go#L1349) Kiểm tra cổng, TTL và giới hạn. Khởi động các listener cùng cấu hình.

### src/cli/client_relay.go

Chốt một địa chỉ relay từ mã mời khi người dùng chưa đặt relay.

- [`resolveClientRelay`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/client_relay.go#L13) Lấy relay theo chỉ số suy từ mã mời. Giữ địa chỉ mà người dùng đã chỉ định.

### src/cli/auto_transfer.go

Điều phối phiên auto phía sender và receiver.

- [`runAutoTransfer`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L47) Kiểm tra flag, mã mời, seed và định tuyến, rồi chạy theo vai trò.
- [`autoSend`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L129) Băm nguồn, tạo nhóm, chờ đủ người, khóa danh sách và chọn chế độ.
- [`autoRunPeers`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L248) Gửi kế hoạch RUN, gán điểm bắt đầu phân tán ở mesh và đợi các xác nhận STARTED rồi DONE.
- [`autoRound`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L266) Khởi động engine m4 trong phòng chung, thu tiến độ và điều phối việc dừng.
- [`autoRunValid`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L327) Kiểm tra phiên bản kế hoạch, round, tên file, hash, kích thước, số người và chỉ số bắt đầu.
- [`autoReceive`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L351) Xác thực, nhận kế hoạch qua kênh điều khiển và xử lý FINISH/ABORT.
- [`autoReceiveRound`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L418) Tải vào thư mục tạm, bật seed nếu mode và đồng ý cho phép, kiểm tra SHA-256 và gửi xác nhận.
- [`autoPublish`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_transfer.go#L479) Sao chép sang file tạm trong thư mục đích, băm lại, sync và công bố theo cơ chế không ghi đè.

### src/cli/auto_child.go

Bộ nối auto với engine file trong cùng tiến trình.

- [`startAutoEngine`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_child.go#L67) Chạy mesh-transfer qua CLI nội bộ, truyền lại đối tượng Group của phiên auto.
- [`autoLog.Write`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_child.go#L23) Thu các mốc engine sẵn sàng, receiver đã vào, file đã xác minh và số liệu gửi.
- [`autoEngine.wait`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/auto_child.go#L83) Đợi tín hiệu của engine hoặc trả lỗi khi engine thoát hay hết hạn.

### src/autotransfer/control.go

Quy định mã a1, bản tin lập kế hoạch và kênh điều khiển đã xác thực.

- [`material`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/autotransfer/control.go#L58) Dẫn xuất khóa và binding cho lần xác thực dựa trên mã mời và nonce.
- [`Listen`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/autotransfer/control.go#L100) Tạo room và nhận các luồng điều khiển auto đến.
- [`Listener.admit`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/autotransfer/control.go#L141) PAKE, kiểm tra HELLO và seed, chặn trùng thành viên, trả ADMITTED.
- [`Listener.Seal`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/autotransfer/control.go#L178) Dừng nhận người mới cho kế hoạch hiện tại và giữ các kết nối đã tham gia.
- [`Join`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/autotransfer/control.go#L201) Vào room, mở luồng GroupAuto, xác thực và nhận ADMITTED.

### src/autotransfer/policy.go

Bộ chọn chế độ trước khi truyền.

- [`Select`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/autotransfer/policy.go#L25) Xét kích thước, số receiver, số seeder và cận dưới theo upload cap. Trả mode và lý do.

### src/cli/mesh_control.go

Lệnh m2 để thử điều phối mesh.

- [`runMeshControl`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/mesh_control.go#L29) Dựng authority hoặc tham gia với tư cách node, theo dõi peer/heartbeat và xử lý thu hồi seed.

### src/cli/mesh_transfer.go

Lệnh truyền file mesh dùng mã m3/m4.

- [`runMeshTransferWithGroup`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/cli/mesh_transfer.go#L51) Kiểm tra giới hạn, dựng ngân sách upload và manifest, chạy endpoint gửi/nhận. Dùng Group sẵn có nếu được auto gọi.

## Native multi, phục hồi và đường truyền

### src/croc/multi.go

Phiên cha nhận người và mở các phiên con độc lập.

- [`GenerateMultiCode`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi.go#L27) Tạo mã m1 ngẫu nhiên.
- [`multiChildCode`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi.go#L49) Dẫn xuất mã phiên con từ mã mời và nonce.
- [`sendMultiManaged`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi.go#L105) Chuẩn bị metadata, giữ phiên cha, khởi chạy các child, thu kết quả, trả slot và áp dụng completion target.
- [`ReceiveMulti`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi.go#L563) Chuẩn bị checkpoint, quản lý các lần thử của receiver.
- [`receiveMultiAttempt`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi.go#L637) Xin nonce, tạo client phiên con và gắn luồng tiến độ/khôi phục.

### src/croc/multi_progress.go

Theo dõi từng receiver và số byte đã gửi hoặc đã xác minh.

- [`receiverTracker.transition`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_progress.go#L119) Đổi trạng thái theo chuyển tiếp hợp lệ và ghi nguyên nhân.
- [`receiverTracker.recovered`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_progress.go#L93) Cộng payload đã khôi phục khi đối chiếu các block.
- [`receiverTracker.verified`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_progress.go#L164) Cập nhật trạng thái lượng byte đã được receiver xác minh.

### src/croc/multi_checkpoint.go

Checkpoint native resume, bảo vệ dữ liệu phiên và quyền ghi file.

- [`openResumeCheckpoint`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_checkpoint.go#L62) Mở checkpoint dưới thư mục đích và xác thực dữ liệu mã hóa.
- [`resumeCheckpoint.flush`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_checkpoint.go#L202) Ghi lại checkpoint theo giới hạn thời gian và trạng thái thay đổi.
- [`resumeCheckpoint.plan`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_checkpoint.go#L313) Đọc và băm lại các block 1 MiB để tạo dải cần tải.
- [`resumeCheckpoint.claimWrite`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_checkpoint.go#L385) Kiểm tra dải ghi tương ứng với request và chặn ghi lặp hoặc ngoài phạm vi.

### src/croc/multi_recovery.go

Cấp và kiểm tra quyền khôi phục một phiên con.

- [`recoveryRegistry.acquireCredential`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_recovery.go#L59) Kiểm tra token hoặc lookup, hạn dùng, trạng thái hoàn tất và xung đột lần thử.
- [`recoveryMAC`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_recovery.go#L150) Ràng buộc HMAC với vai trò, kênh, manifest và nonce hai đầu.
- [`prepareResumeManifest`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_recovery.go#L239) Chuẩn bị hash toàn file, hash block và ID manifest dùng khi resume.
- [`Client.processRecovery`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_recovery.go#L422) Xử lý bản tin request, challenge, proof, grant và lỗi khôi phục.

### src/croc/multi_scheduler.go

Scheduler upload theo vòng giữa receiver, giới hạn chờ và in-flight.

- [`ParseMultiUploadRate`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_scheduler.go#L20) Đọc mức upload theo các đơn vị tốc độ được hỗ trợ.
- [`uploadLane.acquire`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_scheduler.go#L133) Xin quyền gửi payload trong ngân sách chung và ngân sách riêng của lane.
- [`uploadScheduler.grant`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_scheduler.go#L218) Chọn lane đủ điều kiện và phát permit theo vòng.
- [`uploadPermit.finishWrite`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_scheduler.go#L194) Hoàn tất permit và ghi payload/byte trên dây theo kết quả ghi.

### src/croc/multi_transport.go

Điểm tích hợp Tailcat với resume theo receiver.

- [`Client.activateMultiRecoveryTransport`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_transport.go#L28) Chọn lại transport trong lần thử khôi phục.
- [`Client.updateMultiTailcatRoute`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_transport.go#L41) Ghi route direct, DERP, relay hoặc đang kết nối vào tiến độ receiver.

### src/croc/multi_verify.go

Tính và so sánh SHA-256 cho xác nhận hoàn thành native.

- [`prepareMultiVerification`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_verify.go#L34) Chuẩn bị hash payload cần thiết trước khi mở phiên.
- [`Client.verifyMultiFiles`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/multi_verify.go#L56) Đối chiếu file đích đã nhận trước khi báo xác minh thành công.

### src/croc/croc.go

Engine truyền croc nền được nối thêm chế độ multi, resume và mesh foundation.

- [`Client.processSenderInfo`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/croc.go#L2608) Kiểm tra metadata và tính năng thương lượng, nối manifest và resume vào bước chuẩn bị nhận.
- [`Client.processMessagePake`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/croc.go#L2823) Nối trao đổi PAKE với các tính năng multi được hỗ trợ.
- [`Client.processMessagePakeConfirm`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/croc.go#L2970) Chuyển sang bước đã xác thực và xử lý tiếp transport hoặc khôi phục.
- [`Client.processMessage`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/croc.go#L3162) Điều phối bản tin hủy, resume, manifest và xác nhận truyền.
- [`Client.receiveData`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/croc.go#L3827) Kiểm tra dải nhận, ghi dữ liệu, cập nhật xác minh chunk hoặc block.
- [`Client.sendData`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/croc.go#L4036) Xin permit upload, gửi dữ liệu và cập nhật số byte/tiến độ phiên con.

### src/croc/bundle.go

Tích hợp cờ tính năng và tiến độ multi vào đường gửi bundle.

- [`Client.senderManifestFeatures`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/bundle.go#L239) Quảng bá resume và xác minh theo cấu hình phiên con.
- [`Client.bundleTransferEligible`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/bundle.go#L285) Giữ đường gửi theo block riêng cho peer đang dùng multi-resume.
- [`Client.newBundleProgress`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/bundle.go#L811) Quy đổi tiến độ bundle về byte logic của các file.

### src/croc/ctx.go

Hủy phiên con có ngữ cảnh và báo lỗi đúng giai đoạn.

- [`NewCtx`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/ctx.go#L62) Gắn cleanup theo context, hạn chế hiển thị riêng của child và đợi xác thực trước thông báo lỗi.
- [`Client.SendError`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/ctx.go#L135) Báo lý do child bị hủy hoặc lỗi qua kênh điều khiển đã có khóa.

### src/croc/receive_preflight.go

Chuẩn bị file đích và quyết định xin dữ liệu khi có checkpoint.

- [`Client.preflightReceiveFile`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/receive_preflight.go#L19) Kiểm tra file đích, áp kế hoạch resume vào quyết định bỏ qua hoặc tải lại.

### src/croc/staged_transport.go

Tích hợp đường relay đã chuẩn bị trước vào chọn transport.

- [`Client.stagedRelayDelay`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/staged_transport.go#L41) Chọn thời gian chờ phù hợp cho native multi hybrid.
- [`Client.commitStagedRelaySender`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/staged_transport.go#L296) Chốt đường relay phía sender khi dùng phương án relay.
- [`Client.commitStagedRelayReceiver`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/staged_transport.go#L358) Chốt đường relay phía receiver và cập nhật trạng thái.

### src/croc/tailcat_negotiation.go

Thương lượng khả năng Tailcat trên kênh croc.

- [`Client.pakeFeatures`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/tailcat_negotiation.go#L214) Quảng bá các cờ tính năng của phiên xác thực.
- [`Client.autoTailcatEligible`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/tailcat_negotiation.go#L255) Kiểm tra phiên có đủ điều kiện chọn Tailcat tự động.
- [`Client.installTailcatBundle`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/tailcat_negotiation.go#L365) Lắp kênh dữ liệu Tailcat đã chuẩn bị và cập nhật đường truyền.

### src/tailcattransport/config.go

Nạp và kiểm tra cấu hình bootstrap DERP riêng.

- [`LoadRegionFile`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tailcattransport/config.go#L55) Đọc cấu hình region từ file JSON.
- [`ValidateRegion`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tailcattransport/config.go#L83) Kiểm tra tham số region trước khi sử dụng.

### src/tailcattransport/endpoint_supported.go

Nối region cấu hình vào đường dữ liệu Tailcat trên nền tảng hỗ trợ.

- [`Prepare`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tailcattransport/endpoint_supported.go#L43) Chuẩn bị transport dựa trên cấu hình đã xác thực.
- [`Dial`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tailcattransport/endpoint_supported.go#L203) Mở kết nối Tailcat từ offer và cấu hình bootstrap tương ứng.

### src/tailcattransport/identity_offer_supported.go

Xác thực offer Tailcat thuộc về đầu gửi đã xác định.

- [`validateOfferForSender`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tailcattransport/identity_offer_supported.go#L74) Kiểm tra offer và ràng buộc danh tính của node phía sender.

### src/croc/terminal_display.go

Điều chỉnh thanh tiến độ của đường truyền nền khi nhiều child chạy.

- [`Client.newDataUnitProgressBar`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/terminal_display.go#L68) Áp quy tắc hiển thị riêng theo vai trò của client multi.
- [`Client.startSendProgress`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/terminal_display.go#L183) Để sender multi hiển thị tiến độ tập trung thay cho từng thanh riêng của child.

### src/croc/transfer_progress.go

Tích hợp đường hiển thị tiến độ truyền nền với multi.

- [`Client.ensureProgressDisplay`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/transfer_progress.go#L51) Chọn việc khởi tạo hiển thị theo loại phiên truyền.

### src/termui/multi.go

Bảng tiến độ CLI theo từng receiver.

- [`MultiRenderer.Update`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/termui/multi.go#L38) Cập nhật dòng của receiver hoặc in dòng trạng thái khi đầu ra không phải TTY.
- [`MultiRenderer.Summary`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/termui/multi.go#L28) Hiển thị tổng upload và các số liệu phiên.
- [`MultiRenderer.Remove`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/termui/multi.go#L105) Bỏ dòng của receiver không còn trong lịch sử cần hiển thị.

### src/codephrase/codephrase.go

Nhận dạng mã phiên con và tránh dùng nhầm loại mã ở lệnh nhận một-một.

- [`Parse`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/codephrase/codephrase.go#L194) Phân tích mc1 thành room và passphrase PAKE. Báo lệnh tương ứng khi gặp mã a1/m2/m3/m4.

### src/comm/comm.go

Cung cấp khung I/O cho đường truyền.

- [`Comm.writeWithLimit`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/comm/comm.go#L204) Giữ số byte thực sự ghi được ngay cả khi thao tác ghi trả lỗi.

### src/message/message.go

Thêm bản tin mesh manifest, khôi phục và hủy cho engine native.

- [`Type`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/message/message.go#L30) Các loại bản tin điều khiển gồm multi-recovery, multi-cancel và mesh-manifest.
- [`encodeWithLimit`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/message/message.go#L106) Đóng gói theo giới hạn kích thước của loại bản tin.
- [`DecodeWithLimit`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/message/message.go#L136) Giải mã có giới hạn tương ứng với bản tin đã nhận.

### src/pakekey/pakekey.go

Phân miền xác thực theo mục đích để khóa giữa các loại phiên có binding riêng.

- [`Identities`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/pakekey/pakekey.go#L54) Tạo danh tính PAKE theo purpose và room, gồm purpose cho admission và peer mesh.

## Manifest, điều phối mesh và trao đổi chunk

### src/croc/mesh.go

Ghép nền tảng manifest vào native send --mesh.

- [`prepareMeshManifest`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/mesh.go#L30) Dựng manifest đã ký từ danh sách file native.
- [`Client.processMeshManifest`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/mesh.go#L106) Nhận, xác thực và ghim manifest vào phiên nhận.
- [`Client.validateMeshMetadata`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/mesh.go#L133) Đối chiếu metadata truyền native với manifest đã xác thực.
- [`Client.acceptMeshChunk`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/mesh.go#L184) Kiểm tra và ghi chunk nhận từ sender theo manifest.

### src/croc/mesh_budget.go

Cầu nối từ mesh sang scheduler upload dùng chung của croc.

- [`MeshUploadBudget.Acquire`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/mesh_budget.go#L28) Cấp quyền gửi một payload cho một liên kết mesh.
- [`MeshUploadBudget.ReleaseLink`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/croc/mesh_budget.go#L50) Thu hồi lane upload khi liên kết đóng.

### src/mesh/manifest.go

Định dạng manifest, danh tính file, hash và chữ ký.

- [`Build`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/manifest.go#L166) Chuẩn hóa danh sách file, đọc nguồn và lập metadata với hash theo chunk.
- [`hashSource`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/manifest.go#L201) Tính hash toàn file, hash từng chunk và kiểm tra điều kiện của file nguồn.
- [`Sign`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/manifest.go#L249) Ký manifest bằng khóa Ed25519 của sender.
- [`Authenticate`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/manifest.go#L293) Kiểm tra cấu trúc, digest và chữ ký rồi trả bản manifest tin cậy.

### src/mesh/chunks.go

Theo dõi tập chunk đã xác minh theo manifest tin cậy.

- [`VerifiedChunkSet.Accept`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/chunks.go#L69) Kiểm tra ID, offset, kích thước và hash, ghi vào store rồi mới đánh dấu hợp lệ.
- [`VerifiedChunkSet.VerifyFile`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/chunks.go#L114) Đọc lại file và kiểm tra toàn bộ theo manifest.

### src/mesh/provider.go

Cung cấp snapshot manifest cho thành phần yêu cầu đúng swarm.

- [`SnapshotProvider.Manifest`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/provider.go#L30) Trả bản manifest tương ứng với swarm được hỏi.

### src/mesh/state.go

Mô hình trạng thái peer của nền tảng mesh.

- [`SwarmState.Register`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/state.go#L36) Đăng ký peer vào trạng thái swarm.
- [`SwarmState.SetStatus`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/mesh/state.go#L51) Cập nhật trạng thái của peer đã biết.

### src/meshcontrol/coordinator.go

Authority ở sender quyết định ai được tham gia và cặp nào được trao đổi.

- [`Listen`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L197) Dựng authority, cấu hình room hoặc nhận Group do auto cung cấp, khởi động nhận người vào.
- [`Coordinator.acceptLoop`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L310) Nhận luồng admission và áp hạn mức số lần thử hoặc số bắt tay chờ.
- [`Coordinator.issue`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L362) Phát grant có chữ ký và gắn với kênh, danh tính, quyền seed và hạn dùng.
- [`Coordinator.activate`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L416) Kiểm tra xác nhận grant trước khi chuyển peer sang danh sách đang hoạt động.
- [`Coordinator.planLocked`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L466) Tính các cặp được phép, thu hồi liên kết cũ và cấp ticket kèm bí mật cặp.
- [`Coordinator.serve`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L547) Thực hiện xác thực receiver, cấp quyền định tuyến, gửi manifest và xử lý control/data theo phiên.
- [`Coordinator.cleanupLoop`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/coordinator.go#L708) Dọn trạng thái và quyền hết hạn.

### src/meshcontrol/peer.go

Vai trò receiver và quản lý các luồng peer được cấp quyền.

- [`Join`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/peer.go#L63) Mở admission trong room, xác thực authority, kiểm tra grant và nhận manifest.
- [`Node.readControl`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/peer.go#L290) Nhận cập nhật danh sách, offer và yêu cầu thu hồi từ sender.
- [`verifyOffer`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/peer.go#L367) Kiểm tra chữ ký, swarm, manifest, danh tính và hạn dùng của ticket.
- [`Node.runLink`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/peer.go#L437) Mở luồng peer logic hoặc đường tương thích, bắt tay PAKE cặp rồi chạy giao thức chunk.
- [`Node.sourceLost`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/peer.go#L199) Đóng hoặc giữ các liên kết đã có theo tùy chọn continue-peers.
- [`Node.RevokeSeed`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/peer.go#L261) Gửi yêu cầu thu hồi quyền seed.

### src/meshcontrol/session.go

Kênh xác thực và mã hóa đầu cuối cho control và peer.

- [`Handshake`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/session.go#L132) PAKE, xác nhận khóa và tạo binding cho phiên cùng khóa truyền theo chiều.
- [`Session.Send`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/session.go#L264) Đóng gói và mã hóa bản tin với bộ đếm phiên.
- [`Session.Receive`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/session.go#L304) Đọc bản tin có giới hạn, xác thực và kiểm tra thứ tự.

### src/meshcontrol/chunks.go

Giao diện nối control với engine chunk và thương lượng khả năng m3/m4.

- [`ChunkHandler`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/chunks.go#L21) Định nghĩa cách endpoint nhận manifest và phục vụ một liên kết.
- [`validChunkInvitation`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/chunks.go#L62) Ràng buộc loại mã mời với khả năng chunk được cấu hình.
- [`Session.enableChunkPacketsFor`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshcontrol/chunks.go#L74) Chuyển kênh sang cấu hình payload và khóa phù hợp với chế độ chunk.

### src/meshexchange/endpoint.go

Engine trao đổi chunk của sender và receiver.

- [`Endpoint.Bootstrap`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/endpoint.go#L230) Truyền và kiểm tra manifest trước khi khởi động store và scheduler receiver.
- [`Endpoint.loop`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/endpoint.go#L371) Đánh thức scheduler, xử lý timeout và gửi request, hoàn tất khi đủ chunk hợp lệ.
- [`Endpoint.Run`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/endpoint.go#L435) Gắn một liên kết sender/peer với hàng đợi, scheduler và worker.
- [`Endpoint.serve`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/endpoint.go#L591) Phục vụ request từ store nếu có quyền và có chunk hợp lệ.
- [`Endpoint.handle`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/endpoint.go#L627) Xử lý BITFIELD/HAVE/REQUEST/DATA/CANCEL. Xác minh DATA rồi mới ghi nhận kết quả.

### src/meshexchange/protocol.go

Định dạng bản tin và ràng buộc dữ liệu.

- [`decodeFrame`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/protocol.go#L52) Kiểm tra phiên bản, swarm, file, request, offset, độ dài và dữ liệu tương ứng với loại bản tin.
- [`encodeFrame`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/protocol.go#L106) Mã hóa cấu trúc ra JSON và áp giới hạn khung.

### src/meshexchange/scheduler.go

Giữ trạng thái chunk, nguồn khả dụng, request đang chờ và request đã loại.

- [`ChunkScheduler.setStart`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler.go#L77) Đặt điểm bắt đầu vòng duyệt của receiver.
- [`ChunkScheduler.Pick`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler.go#L228) Lập request cho chunk còn thiếu theo mức ưu tiên và giới hạn in-flight.
- [`ChunkScheduler.Expire`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler.go#L183) Loại request hết hạn để có thể xin lại ở nguồn khác.
- [`ChunkScheduler.Finish`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler.go#L317) Chốt chunk đã xác minh và hủy các request trùng còn lại.

### src/meshexchange/scheduler_large.go

Đường lập lịch cho manifest nhiều chunk.

- [`ChunkScheduler.pickLarge`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler_large.go#L11) Duyệt trong cửa sổ xoay có giới hạn thay vì quét toàn bộ mỗi lần.

### src/meshexchange/scheduler_speed.go

Đo chi phí thực tế của nguồn bằng chunk thật.

- [`ChunkScheduler.eligibleSource`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler_speed.go#L19) Bỏ nguồn không có chunk, quá hạn, bị cấm hoặc đang trong thời gian nghỉ.
- [`ChunkScheduler.sourceETA`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler_speed.go#L31) Ước tính chi phí từ thời gian phục vụ, hàng chờ và lỗi.
- [`ChunkScheduler.chooseSource`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler_speed.go#L42) Chọn nguồn khả dụng theo chi phí và cơ hội cập nhật mẫu bằng chunk cần tải.
- [`ChunkScheduler.recordVerified`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/scheduler_speed.go#L104) Cập nhật trung bình trượt sau phản hồi thắng đã qua xác minh.

### src/meshexchange/store.go

Đọc nguồn, ghi file tạm và công bố file đã xác minh.

- [`Store.Accept`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/store.go#L135) Kiểm tra chunk và ghi đúng offset trước khi quảng bá trạng thái.
- [`Store.Read`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/store.go#L146) Đọc dữ liệu hợp lệ để phục vụ một request.
- [`Store.Finalize`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/store.go#L185) Kiểm tra SHA-256 toàn file rồi công bố file đích.

### src/meshexchange/checkpoint.go

Lưu trạng thái mesh resume đã mã hóa.

- [`newPersistentStore`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/checkpoint.go#L42) Mở checkpoint, kiểm tra danh tính manifest và băm lại dữ liệu tải dở.
- [`Store.flushLocked`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/checkpoint.go#L158) Ghi trạng thái checkpoint từ tập chunk đã xác minh.

### src/meshexchange/resilience.go

Khôi phục scheduler từ phần tải dở và xử lý nguồn mất kết nối.

- [`Endpoint.SourceOffline`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/resilience.go#L14) Báo nguồn sender đã mất và cập nhật đường còn khả dụng.
- [`ChunkScheduler.Restore`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/resilience.go#L22) Đánh dấu lại các chunk đã xác minh trên đĩa.
- [`ChunkScheduler.Available`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/meshexchange/resilience.go#L39) Kiểm tra các nguồn còn có thể cung cấp phần dữ liệu cần thiết.

## Relay và tương thích

### src/tcp/tcp.go

Điểm vào relay nhận socket, xác thực và tách các kiểu room.

- [`server.serve`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/tcp.go#L274) Nhận kết nối, áp giới hạn và điều phối xử lý sau khi bắt tay.
- [`server.clientHandshake`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/tcp.go#L453) Thực hiện giao thức xác thực relay và nhận ID room.
- [`server.clientCommunication`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/tcp.go#L615) Áp giới hạn vào room rồi chuyển đến xử lý phòng hai đầu, legacy multi hoặc phòng nhóm.
- [`HandshakeTCPServerCapability`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/tcp.go#L1005) Đọc kết quả xác thực/nhập room phía client và giữ lỗi tương ứng với giao thức nhóm.

### src/tcp/group.go

Xử lý một room nhóm trên server.

- [`parseGroupRoom`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group.go#L37) Tách yêu cầu tạo/tham gia và xác thực cú pháp ID room.
- [`server.serveGroup`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group.go#L71) Quản lý thành viên, quyền định tuyến, hàng đợi, giới hạn, thời hạn và dọn kết nối.
- [`makeGroupFrame`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group.go#L201) Tạo header định tuyến và payload cho luồng logic.
- [`parseGroupFrame`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group.go#L211) Kiểm tra loại khung, ID, token, kích thước và hình dạng payload.

### src/tcp/group_client.go

Ghép nhiều luồng logic lên một socket thành viên.

- [`connectGroup`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group_client.go#L85) Kết nối relay, đọc lời chào nhóm và phân biệt relay cũ.
- [`Group.Dial`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group_client.go#L132) Tạo luồng logic đến ID đích theo mục đích và token.
- [`Group.Accept`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group_client.go#L152) Đợi luồng logic khớp với yêu cầu nhận.
- [`Group.read`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group_client.go#L214) Tách frame từ socket thật và đưa vào luồng nhận tương ứng.
- [`Group.newStream`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group_client.go#L270) Khởi tạo pipe, giới hạn luồng, cấp credit ban đầu và ACK sau khi giao dữ liệu.
- [`Group.pump`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/group_client.go#L326) Đọc dữ liệu từ pipe, đợi credit và gửi frame, phát tín hiệu đóng khi kết thúc.

### src/relayrooms/rooms.go

Điều phối nhiều receiver bằng phòng hai đầu trên relay nguyên bản, dùng cho native multi mặc định.

- [`Listen`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/relayrooms/rooms.go#L76) Mở các phòng chờ phía sender.
- [`Listener.serve`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/relayrooms/rooms.go#L127) Nhận hello, cấp nonce và xác nhận phía receiver đã nhận.
- [`Listener.Activate`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/relayrooms/rooms.go#L208) Đánh dấu nonce hợp lệ đang được phiên con sử dụng.
- [`Listener.Release`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/relayrooms/rooms.go#L219) Giải phóng nonce và slot của phiên con.
- [`Join`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/relayrooms/rooms.go#L228) Vào phòng chờ, nhận và xác nhận nonce, thử lại trong thời hạn.

### src/tcp/multi.go

Giao thức điều phối multi mở rộng của các giai đoạn trước và đường tương thích.

- [`server.serveMulti`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/multi.go#L53) Tạo hoặc vào phiên cha theo giao thức legacy.
- [`server.runMultiOwner`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/multi.go#L156) Quản lý thông báo cấp slot và lệnh activate/release từ owner.
- [`JoinMulti`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/multi.go#L343) Tham gia parent qua cơ chế multi mở rộng.

### src/tcp/multi_health.go

Kiểm tra một relay cài riêng qua CLI relay-check.

- [`CheckMultiReadiness`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/multi_health.go#L16) Kiểm tra các cổng, xác thực và khả năng multi tương ứng. Chưa thay thế ca truyền phòng nhóm thật.

### src/tcp/connection_limits.go

Theo dõi socket sống theo listener.

- [`server.trackConnection`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/connection_limits.go#L9) Giữ chỗ cho socket mới trong giới hạn kết nối.
- [`server.closeTrackedConnection`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/connection_limits.go#L22) Đóng và gỡ socket khỏi bộ theo dõi.

### src/tcp/options.go

Các tùy chọn cấu hình relay.

- [`WithMaxConnections`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/options.go#L25) Áp trần socket đồng thời được cấu hình.
- [`WithRoomTTL`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/options.go#L172) Đặt TTL của room thông thường.

### src/tcp/traffic.go

Bộ đếm lưu lượng relay theo socket thật.

- [`TrafficCounters.Snapshot`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/traffic.go#L19) Đọc byte vào/ra và số socket đang hoạt động hoặc mức cao nhất.
- [`countedConn.Read`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/traffic.go#L29) Cộng byte thực đọc được.
- [`countedConn.Write`](https://github.com/nloq09/croc_ver2/blob/c33dc11dd7d302046618479f3c34a331d81d8a79/src/tcp/traffic.go#L34) Cộng byte thực ghi được.
