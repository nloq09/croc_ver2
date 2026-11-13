# Tài liệu chức năng nâng cấp Croc

## 1. Giới thiệu ngắn

Croc giúp gửi file giữa các máy bằng mã mời. Một máy chạy lệnh gửi, các máy nhận nhập mã để kết nối. Croc Ver2 bổ sung cách gửi một file cho nhiều máy trong một phòng. Các máy nhận có thể chia sẻ từng phần file cho nhau trong lúc phiên còn chạy.

**Mốc so sánh** Croc gốc `v11.6.4` ở commit `f4cfdc17` và bản dự án ở `73f91179`. Git xác nhận bản gốc là tổ tiên của bản dự án. Các đoạn Go dưới đây được lấy từ bản dự án. [Diff hai mốc](https://github.com/nloq09/croc_ver2/compare/f4cfdc17...73f91179)

**Các chức năng đã xác minh**

1. **Gửi cho nhiều người trong một phòng.** Một người mở phiên gửi file và đưa cùng một mã mời cho nhiều người.
2. **Dùng relay nhóm và ghép nhiều luồng trên một kết nối.** Mỗi máy mở một kết nối TCP, tức đường truyền byte có thứ tự, tới relay là máy trung gian chuyển dữ liệu.
3. **Kiểm tra relay và giới hạn số kết nối.** `relay-check` giúp kiểm tra cổng, mật khẩu và khả năng mở phòng trước khi gửi.
4. **Xác thực máy nhận và nối các máy nhận với nhau.** Người gửi kiểm tra máy nhận biết mã mời trước khi cấp quyền.
5. **Chia file, kiểm từng phần và ghép file đích.** File được chia thành các phần nhỏ gọi là chunk, thông thường 32 KiB.
6. **Máy nhận tự chia sẻ phần đã có.** Máy nhận có thể phục vụ các chunk đã xác minh cho máy khác ngay trong lúc tải.
7. **Tự chọn nguồn tải và đổi nguồn khi chậm.** Máy nhận chọn nguồn cho từng chunk dựa trên phần dữ liệu mỗi máy có và thời gian phục vụ quan sát được.
8. **Tải tiếp sau khi máy nhận bị ngắt.** `--resume` lưu checkpoint, tức bản ghi để tìm lại file tạm và phiên đang tải.
9. **Tiếp tục qua peer khi người gửi rời.** `--continue-peers` giữ các liên kết đã được cấp tới peer, tức các máy nhận có thể chia sẻ dữ liệu.
10. **Mở nhóm lớn hơn và giới hạn tải lên.** Chế độ m4 hỗ trợ tối đa 20 máy nhận và một file tới 2 GiB theo giới hạn mã.
11. **Kiểm tra kết nối giữa các máy bằng mesh-control.** Lệnh `mesh-control` kiểm tra các máy có tìm thấy nhau và trao đổi thông tin điều khiển được hay không.
12. **Thử lại bước kết nối Tailcat khi vừa khởi động.** Thư viện Tailcat thử lại bước đăng ký khi gặp timeout ngắn.

Gửi một-một bằng `croc send`, phát hiện LAN của luồng một-một và Tailcat cơ bản đã có ở mốc gốc. `auto-transfer` và `send --multi` thuộc các bản lịch sử, đã được gỡ. Chưa thấy mã triển khai mesh trực tiếp giữa hai receiver, Delta Transfer giữa các phiên bản file hoặc TierDrop trong phần đã kiểm tra. [Lệnh nhóm và gửi một-một](../src/cli/cli.go#L88) · [Phát hiện LAN gốc](../src/croc/croc.go#L1969) · [Giới hạn mesh relay](../src/cli/mesh_transfer.go#L69)

## 2. Luồng hoạt động tổng quát

`Người gửi chọn file → chuẩn bị bản mô tả → mở phòng relay → máy nhận vào bằng mã mời → tải từ các nguồn có dữ liệu → kiểm file → tiếp tục chia sẻ`

1. **Chọn file.** Người gửi chạy `mesh-transfer --listen`. Chương trình đọc file và tạo manifest, tức bản mô tả chứa kích thước và các giá trị để kiểm dữ liệu.
2. **Mở phòng.** Người gửi nối tới relay và tạo phòng có sức chứa tối đa. Relay là máy trung gian chuyển dữ liệu giữa các máy. Sau khi phòng mở, lệnh in mã mời.
3. **Vào phòng.** Máy nhận chạy cùng lệnh với mã trong `CROC_SECRET`. Relay cấp ID trong phòng. Người gửi xác thực máy nhận và đưa bản mô tả file.
4. **Tải từng phần.** Máy nhận xin các phần còn thiếu từ người gửi hoặc máy nhận khác đã có phần hợp lệ. Cách tải nhiều nguồn và phòng nhiều người là phần dự án bổ sung.
5. **Công bố file.** Máy nhận kiểm SHA-256, tức giá trị kiểm tra nội dung, cho toàn bộ file trước khi đưa file ra tên đích.
6. **Chia sẻ tiếp.** Máy nhận đã xong vẫn phục vụ các máy khác trong lúc còn kết nối. Việc tải lên dừng khi máy đó rời phòng, hết hạn hoặc mất phiên.

`croc send` là đường gửi một-một có sẵn. Phần còn lại của tài liệu tập trung vào chức năng được thêm hoặc thay đổi.

## 3. Giải thích từng chức năng

### 3.1. Gửi cho nhiều người trong một phòng

**Chức năng này làm gì?**

Một người mở phiên gửi file và đưa cùng một mã mời cho nhiều người. Số chỗ là giới hạn tối đa. Mỗi người có thể bắt đầu tải ngay khi vào và xác thực thành công.

**Ví dụ dễ hình dung**

Ví dụ giả định, An mở phòng 5 chỗ. Bình vào trước và tải ngay. Chi đến sau vẫn dùng cùng mã nếu An còn chạy và phòng còn chỗ.

**Luồng chạy từng bước**

1. An gọi `mesh-transfer --listen` với file cần gửi. Chương trình lập bản mô tả file và mở phòng trong `runMeshTransfer`.
2. Máy nhận dùng `CROC_SECRET` để xin vào phòng. Relay, tức máy trung gian chuyển dữ liệu, kiểm tra phòng còn chỗ trong `serveGroup`.
3. Người gửi xác thực máy nhận rồi gửi bản mô tả file. Máy nhận bắt đầu xin các phần còn thiếu.
4. Phòng tiếp tục nhận người mới trong thời hạn phiên. Nếu đã đầy, relay từ chối lượt vào đó.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Mở phòng và báo mã mời**

[`src/cli/mesh_transfer.go` · `runMeshTransfer` · dòng 170–187](../src/cli/mesh_transfer.go#L170-L187)

```go
		endpoint, err := meshexchange.NewSource(ctx, envelope, c.String("listen"), config)
		if err != nil {
			return err
		}
		defer endpoint.Close()
		defer printStats("sender", endpoint)
		options.Chunks = endpoint
		authority, err := meshcontrol.Listen(ctx, options, trusted)
		if err != nil {
			return err
		}
		defer authority.Close()
		fmt.Println("Mesh transfer ready:", code)
		for {
			select {
			case <-ticker.C:
				printStats("sender", endpoint)
			case <-ctx.Done():
```

- **Dùng để** đưa file nguồn vào phiên nhóm.
- **Nhận vào** file, thời hạn và cấu hình phòng đã kiểm tra.
- **Cách chạy** `NewSource` mở nguồn file. `options.Chunks` gắn nguồn đó với bộ điều phối. `Listen` mở phòng. Khi mở xong, lệnh mới in mã và vào vòng chờ.
- **Kết quả** phòng sẵn sàng cho lượt vào đầu tiên.
- **Tiếp theo** `acceptLoop` nhận từng máy trong lúc lệnh còn chạy.
- **Khi có lỗi** lỗi nguồn file hoặc mở phòng được trả trước khi in mã.

**Đoạn 2 — Kiểm tra chỗ và cấp ID**

[`src/tcp/group.go` · `server.serveGroup` · dòng 78–101](../src/tcp/group.go#L78-L101)

```go
	r := g.rooms[id]
	var rejected string
	switch {
	case limit != 0 && r != nil:
		rejected = "group already exists"
	case limit != 0 && len(g.rooms) >= s.maxRoomsOpen:
		rejected = "group unavailable"
	case limit != 0:
		r = &groupRoom{peers: make(map[uint32]*groupMember), limit: limit, expires: time.Now().Add(groupLifetime)}
		g.rooms[id] = r
	case r == nil || r.peers[GroupOwner] == nil:
		rejected = "group unavailable"
	case len(r.peers) >= r.limit+1 || r.next >= 101:
		rejected = "group full"
	}
	if rejected != "" {
		g.Unlock()
		return confirm(rejected)
	}
	r.next++
	self := r.next
	m := &groupMember{wire: c, out: make(chan []byte, 64), approved: self == GroupOwner}
	r.peers[self] = m
	g.Unlock()
```

- **Dùng để** quyết định tạo phòng hay cho máy mới vào.
- **Nhận vào** ID phòng và `limit`. Giá trị khác 0 là yêu cầu tạo phòng.
- **Cách chạy** `switch` kiểm phòng đã có, giới hạn số phòng và sự hiện diện của người gửi. `len(r.peers)` tính cả người gửi nên so với `r.limit+1`. Sau đó relay cấp ID và lưu kết nối dưới khóa.
- **Kết quả** máy mới có ID trong phòng. Máy nhận vẫn cần được người gửi duyệt.
- **Tiếp theo** `meshcontrol.Join` bắt tay với người gửi để được nhận vào phiên.
- **Khi có lỗi** relay trả `group full`, `group unavailable` hoặc lỗi tạo trùng tùy nhánh.

**Nối các đoạn code lại với nhau**

`runMeshTransfer` mở phòng → `serveGroup` giữ sức chứa và cấp ID → `Join` xác thực từng lượt vào. Vòng nhận người chạy cùng lúc với vòng giữ phiên của người gửi.

**So với trước khi nâng cấp**

- **Trước** Croc gốc có `croc send` cho phiên một-một. Một bản `auto-transfer` trong lịch sử fork từng chờ đủ danh sách.
- **Sau** `mesh-transfer` là lệnh gửi nhóm duy nhất. Nó dùng một phòng có số chỗ tối đa.
- **Khác biệt dễ thấy** người đầu tải ngay, người đến sau có thể vào cùng phiên. [Thay đổi bỏ chờ đủ nhóm](https://github.com/nloq09/croc_ver2/commit/73f911797a781021651219bf38d68e56a190a056)

**Tóm tắt để giải thích lại cho người khác**

Người gửi mở phòng và đưa mã cho mọi người. Số 5 nghĩa là phòng chứa được tối đa 5 máy nhận. Máy đầu tiên vào được thì bắt đầu tải. Phòng còn chỗ và người gửi còn chạy thì người đến sau dùng lại mã đó.

### 3.2. Dùng relay nhóm và ghép nhiều luồng trên một kết nối

**Chức năng này làm gì?**

Mỗi máy trong nhóm mở một kết nối TCP tới relay. Chương trình đặt nhiều luồng logic bên trong kết nối đó để gửi dữ liệu giữa các cặp máy. Relay nhóm mặc định được đặt sẵn trong client.

**Ví dụ dễ hình dung**

Ví dụ giả định, An gửi cho Bình và Chi. Relay có ba kết nối của ba máy. Khi Bình gửi một phần file cho Chi, relay chuyển tiếp trên các kết nối đã mở.

**Luồng chạy từng bước**

1. `groupRelayAddress` lấy địa chỉ từ `--relay`, `CROC_RELAY` hoặc giá trị mặc định.
2. `connectGroup` xác thực mật khẩu với relay và đọc ID thành viên.
3. `Group.Dial` tạo luồng theo ID máy đích và báo mở luồng qua kết nối đang có.
4. Relay đọc khung, tìm máy đích và chuyển tiếp nếu các bên đủ quyền.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Chọn địa chỉ relay**

[`src/cli/client_relay.go` · `groupRelayAddress` · dòng 5–14](../src/cli/client_relay.go#L5-L14)

```go
const defaultGroupRelay = "54.252.249.132:19009"

// Group commands default to a relay that supports group rooms. The global
// relay flag and CROC_RELAY both count as explicit overrides.
func groupRelayAddress(c *cli.Context) string {
	if c.IsSet("relay") {
		return c.String("relay")
	}
	return defaultGroupRelay
}
```

- **Dùng để** chọn máy trung gian cho lệnh nhóm.
- **Nhận vào** cấu hình CLI đã đọc biến môi trường.
- **Cách chạy** `IsSet` kiểm địa chỉ được chỉ định. Nếu có, dùng giá trị `relay`. Nếu không, dùng địa chỉ mặc định.
- **Kết quả** chuỗi `host:port` cho lệnh nhóm.
- **Tiếp theo** `CreateGroup` hoặc `JoinGroup` sử dụng địa chỉ này.

**Đoạn 2 — Mở luồng tới thành viên khác**

[`src/tcp/group_client.go` · `Group.Dial` · dòng 132–148](../src/tcp/group_client.go#L132-L148)

```go
func (g *Group) Dial(ctx context.Context, member uint32, purpose GroupPurpose, token [32]byte) (*comm.Comm, error) {
	if member == 0 || member == g.id || purpose == 0 {
		return nil, ErrGroupProtocol
	}
	addr := groupAddress{member, groupStreamKey{byte(purpose), token}}
	g.mu.Lock()
	s := g.newStream(addr, false)
	g.mu.Unlock()
	if s == nil {
		return nil, ErrGroupProtocol
	}
	if err := g.send(ctx, makeGroupFrame(groupOpen, member, addr.key, nil)); err != nil {
		s.cancel()
		return nil, err
	}
	return comm.New(groupConn{s.app, s.drained}), nil
}
```

- **Dùng để** tạo một luồng logic để nói chuyện với một thành viên.
- **Nhận vào** ID đích, loại luồng và token nhận diện luồng.
- **Cách chạy** hàm chặn ID không hợp lệ, giữ khóa khi đăng ký luồng rồi gửi khung `groupOpen` trên kết nối hiện có.
- **Kết quả** một đối tượng `Comm` để đọc và ghi luồng.
- **Tiếp theo** bên kia nhận luồng bằng `Group.Accept` rồi xác thực.
- **Khi có lỗi** nếu gửi khung mở lỗi, hàm hủy luồng vừa tạo.

**Nối các đoạn code lại với nhau**

Địa chỉ relay → kết nối có ID → `Group.Dial` gắn luồng với ID đích. `groupAck` trả lượt gửi cho luồng sau khi phía nhận tiêu thụ khung.

**So với trước khi nâng cấp**

- **Trước** Relay gốc có phòng ghép hai đầu. Một số bản thử nghiệm của fork dùng nhiều phòng cho cùng nhóm.
- **Sau** Phòng nhóm dùng một kết nối trên mỗi máy và ghép các luồng bên trong.
- **Khác biệt dễ thấy** người dùng có thể dùng relay nhóm đã đặt sẵn, còn `--relay` dùng để đổi địa chỉ. [Chuyển sang một phòng](https://github.com/nloq09/croc_ver2/commit/c33dc11d) · [Đặt relay nhóm](https://github.com/nloq09/croc_ver2/commit/18acec12)

**Tóm tắt để giải thích lại cho người khác**

Relay là máy trung gian. Mỗi máy kết nối tới relay một lần cho phiên nhóm. Chương trình đánh dấu từng luồng bằng ID người nhận và loại luồng. Relay nhìn các dấu đó để chuyển khung tới đúng máy.

### 3.3. Kiểm tra relay và giới hạn số kết nối

**Chức năng này làm gì?**

`relay-check` giúp kiểm tra cổng, mật khẩu và khả năng mở phòng trước khi gửi. Relay cũng đếm các kết nối mạng đang mở để từ chối thêm khi đã đến ngưỡng.

**Ví dụ dễ hình dung**

Ví dụ, log VPS của dự án báo `relay ready` sau khi kiểm hai cổng 19009 và 19010 và mở được một phòng thử.

**Luồng chạy từng bước**

1. Người vận hành chạy `relay-check` với địa chỉ relay và danh sách cổng.
2. `CheckGroupReadiness` ping từng cổng theo giao thức croc.
3. Hàm tạo một phòng thử bằng mật khẩu relay rồi đóng phòng.
4. Trong quá trình chạy relay, `trackConnection` quản lý số kết nối đang giữ tài nguyên.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Thử cổng và tạo phòng**

[`src/tcp/group_health.go` · `CheckGroupReadiness` · dòng 29–47](../src/tcp/group_health.go#L29-L47)

```go
		if err != nil || n < 1 || n > 65535 || seen[port] {
			return errors.New("invalid or duplicate readiness port")
		}
		seen[port] = true
		if _, err := MeasureServerLatencyContext(ctx, net.JoinHostPort(host, port), time.Second); err != nil {
			return errors.New("relay protocol readiness failed on a configured port")
		}
	}
	var id [32]byte
	if _, err = rand.Read(id[:]); err != nil {
		return err
	}
	group, err := CreateGroup(ctx, address, password, hex.EncodeToString(id[:]), 1)
	if err != nil {
		return errors.New("group readiness authentication or room capability failed; check relay password and build")
	}
	group.Close()
	return nil
}
```

- **Dùng để** kiểm relay có thể nhận phiên nhóm.
- **Nhận vào** host, danh sách cổng và mật khẩu.
- **Cách chạy** kiểm cổng hợp lệ và không trùng, ping từng cổng, sinh ID ngẫu nhiên rồi gọi `CreateGroup` với sức chứa 1.
- **Kết quả** phòng thử được đóng và hàm trả thành công.
- **Tiếp theo** CLI in `relay ready`.
- **Khi có lỗi** ping lỗi hoặc tạo phòng lỗi thì hàm trả thông báo theo bước.

**Đoạn 2 — Giữ chỗ cho một kết nối mạng**

[`src/tcp/connection_limits.go` · `server.trackConnection` · dòng 9–20](../src/tcp/connection_limits.go#L9-L20)

```go
func (s *server) trackConnection(c net.Conn) bool {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if len(s.connections) >= s.maxConnections {
		return false
	}
	if s.connections == nil {
		s.connections = make(map[net.Conn]struct{})
	}
	s.connections[c] = struct{}{}
	return true
}
```

- **Dùng để** giới hạn số kết nối relay giữ cùng lúc.
- **Nhận vào** một kết nối mạng vừa nhận.
- **Cách chạy** khóa bảng kết nối, so số phần tử với giới hạn và thêm kết nối nếu còn chỗ.
- **Kết quả** giá trị `true` khi đã giữ chỗ.
- **Tiếp theo** `closeTrackedConnection` trả lại chỗ sau khi đóng.
- **Khi có lỗi** khi đủ giới hạn, trả `false` để phía gọi từ chối kết nối.

**Nối các đoạn code lại với nhau**

Lượt kiểm tra ping → mở rồi đóng phòng thử. Trên relay, từng kết nối đi qua bước giữ chỗ và được dọn khi đóng.

**So với trước khi nâng cấp**

- **Trước** Croc gốc có kiểm tra kết nối relay cho giao thức cặp.
- **Sau** Fork thêm phép thử phòng nhóm và mức tối đa cho số kết nối relay.
- **Khác biệt dễ thấy** có thể kiểm tra relay trước khi chạy sender và receiver thật. [Kiểm readiness](../src/tcp/group_health.go#L15) · [Giới hạn kết nối](../src/tcp/options.go)

**Tóm tắt để giải thích lại cho người khác**

`relay-check` thử nói đúng giao thức croc ở các cổng. Sau đó nó dùng mật khẩu để mở một phòng nhỏ rồi đóng. Log thành công cho biết relay đáp ứng các bước đó. Muốn biết việc truyền file có chạy hay không thì vẫn cần gửi và nhận thử.

### 3.4. Xác thực máy nhận và nối các máy nhận với nhau

**Chức năng này làm gì?**

Người gửi kiểm tra máy nhận biết mã mời trước khi cấp quyền. Sau đó nó chọn cặp máy nhận có thể trao đổi và cấp vé có hạn. Máy nhận dùng vé để mở luồng đã xác thực qua relay.

**Ví dụ dễ hình dung**

Ví dụ giả định, Bình và Chi đã vào phòng. Người gửi cấp vé cho cặp Bình–Chi để hai máy bắt tay và xin các phần file của nhau.

**Luồng chạy từng bước**

1. `Join` bắt tay bằng mã mời qua luồng tới người gửi. PAKE là cách hai đầu chứng minh cùng biết bí mật để lập khóa.
2. Người gửi cấp grant, tức giấy vào phiên gắn với kết nối và bản mô tả file.
3. Máy nhận kiểm chữ ký và gửi `PEER_ACCEPT` để xác nhận.
4. `planLocked` chọn cặp và gửi vé. Hai máy kiểm vé rồi bắt tay riêng cho luồng peer.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Kiểm giấy vào phiên và chấp nhận**

[`src/meshcontrol/peer.go` · `Join` · dòng 114–138](../src/meshcontrol/peer.go#L114-L138)

```go
	if s.Send(Control{Kind: "HELLO", Version: Version, Seed: seed, Expires: time.Now().Add(cfg.HandshakeTimeout).UnixMilli(), Capability: chunkCapability(o.Chunks)}) != nil {
		return fail()
	}
	var welcome Control
	if s.Receive(&welcome, time.Now().Add(cfg.HandshakeTimeout)) != nil || welcome.Kind != "HELLO" || welcome.Version != Version || !hexID(string(welcome.Swarm), 32) || !hexID(welcome.Digest, 32) || len(welcome.PublicKey) != ed25519.PublicKeySize || welcome.Grant == nil {
		return fail()
	}
	g := *welcome.Grant
	if g.Peer.Route != o.Group.ID() {
		return fail()
	}
	if g.Capability != chunkCapability(o.Chunks) {
		return fail()
	}
	stage = "signed grant"
	now := time.Now().UnixMilli()
	if g.Version != Version || g.Swarm != welcome.Swarm || g.Digest != welcome.Digest || g.Peer.ID != welcome.PeerID || !hexID(g.Peer.ID, 16) || g.Peer.Seed != seed || g.Channel != s.ChannelID() || !hexID(g.Token, 32) || g.Expires <= now || g.Expires > time.Now().Add(30*time.Second).UnixMilli() || g.Peer.Expires <= now || g.Peer.Expires > time.Now().Add(maxLease(o.Chunks)).UnixMilli() || !ed25519.Verify(welcome.PublicKey, grantBytes(g), g.Signature) {
		return fail()
	}
	if s.Send(Control{Kind: "PEER_ACCEPT", Version: Version, Swarm: g.Swarm, PeerID: g.Peer.ID, Expires: g.Expires, Grant: &g}) != nil {
		return fail()
	}
	stage = "grant acceptance"
	var accepted Control
	if s.Receive(&accepted, time.UnixMilli(g.Expires)) != nil || accepted.Kind != "HELLO" || accepted.Version != Version || accepted.Swarm != g.Swarm || accepted.PeerID != g.Peer.ID || accepted.Member == nil || *accepted.Member != g.Peer {
```

- **Dùng để** gắn quyền của máy nhận với đúng kết nối.
- **Nhận vào** lời chào của người gửi, ID relay, mã định danh kênh và chế độ yêu cầu.
- **Cách chạy** gửi `HELLO`, đọc phản hồi, so route và chế độ. Điều kiện dài kiểm các ID, thời hạn và chữ ký. Khi hợp lệ, gửi lại grant qua cùng kênh.
- **Kết quả** người gửi nhận được yêu cầu chấp nhận grant.
- **Tiếp theo** máy nhận đợi xác nhận rồi đọc bản mô tả file.
- **Khi có lỗi** mã, chữ ký, hạn hoặc kênh sai làm bước kết nạp thất bại.

**Đoạn 2 — Tạo vé cho hai máy nhận**

[`src/meshcontrol/coordinator.go` · `Coordinator.planLocked` · dòng 482–494](../src/meshcontrol/coordinator.go#L482-L494)

```go
			expires := min(a.now().Add(a.config.OfferTTL).UnixMilli(), p.Expires, q.Expires)
			if expires <= a.now().UnixMilli() {
				continue
			}
			t := Ticket{Version: Version, Swarm: a.swarm, Digest: a.manifestDigest, Session: id, A: p, B: q, Expires: expires, Capability: chunkCapability(a.options.Chunks)}
			offer := Offer{t, ed25519.Sign(a.private, ticketBytes(t)), secret}
			a.pairs[key] = pairRecord{offer}
			// Independently owned copies avoid mutable aliases across channel writers.
			for _, peer := range []*controlPeer{a.peers[p.ID], a.peers[q.ID]} {
				own := offer
				own.Secret = append([]byte(nil), secret...)
				a.enqueueLocked(peer, Control{Kind: "PEER_OFFER", Offer: &own})
			}
```

- **Dùng để** cấp quyền nối cho một cặp đã được chọn.
- **Nhận vào** hai thành viên, thời hạn, ID phiên và bí mật cặp.
- **Cách chạy** lấy hạn ngắn nhất, tạo `Ticket` có ID phiên và thông tin file rồi ký. Tạo bản sao bí mật cho hai thông điệp `PEER_OFFER`.
- **Kết quả** mỗi đầu có thông tin để kiểm vé và bắt tay riêng.
- **Tiếp theo** `acceptOffer` kiểm vé rồi mở hoặc nhận `GroupPeer`.
- **Khi có lỗi** vé đã hết hạn bị bỏ qua.

**Nối các đoạn code lại với nhau**

Mã mời → kênh xác thực với người gửi → grant vào phiên → vé cho từng cặp → kênh peer. Mật khẩu relay dùng để truy cập relay, còn mã mời và vé dùng để cấp quyền ở lớp truyền file.

**So với trước khi nâng cấp**

- **Trước** Croc gốc có xác thực phiên một-một.
- **Sau** Mesh thêm quyền vào phòng và quyền riêng cho cặp máy nhận.
- **Khác biệt dễ thấy** máy đến muộn được xác thực riêng trước khi trao đổi file. [Thêm khám phá và bảo mật peer](https://github.com/nloq09/croc_ver2/commit/518a60ce)

**Tóm tắt để giải thích lại cho người khác**

Máy nhận phải chứng minh biết mã mời với người gửi. Người gửi cấp giấy vào phiên cho đúng kết nối đó. Khi hai máy nhận được ghép cặp, mỗi máy nhận cùng thông tin vé và bí mật cặp. Hai máy bắt tay riêng rồi mới xin dữ liệu của nhau.

### 3.5. Chia file, kiểm từng phần và ghép file đích

**Chức năng này làm gì?**

File được chia thành các phần nhỏ gọi là chunk, thông thường 32 KiB. Mỗi chunk có hash, tức giá trị dùng để so xem bytes nhận được có khớp bytes ban đầu. Bản mô tả có chữ ký lưu hash từng chunk và toàn file.

**Ví dụ dễ hình dung**

Ví dụ giả định, file dài 70 KiB có ba chunk gồm 32, 32 và 6 KiB. Máy nhận có thể ghi chunk cuối trước vào đúng vị trí.

**Luồng chạy từng bước**

1. `hashSource` đọc file theo từng chunk và tính hash.
2. `Sign` ký bản mô tả file. Máy nhận đối chiếu bản mô tả với thông tin đã xác thực.
3. `VerifiedChunkSet.Accept` kiểm ID, kích thước và hash rồi ghi đúng vị trí trong file tạm.
4. `Store.Finalize` kiểm toàn file, đồng bộ dữ liệu xuống đĩa rồi công bố file đích.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Tính hash từng phần và toàn file**

[`src/mesh/manifest.go` · `hashSource` · dòng 216–236](../src/mesh/manifest.go#L216-L236)

```go
		return File{}, ErrManifest
	}
	f := File{Path: source.Path, Size: before.Size(), ChunkSize: ChunkSize, Chunks: []string{}}
	h := sha256.New()
	buf := make([]byte, ChunkSize)
	for offset := int64(0); offset < f.Size; {
		if err := ctx.Err(); err != nil {
			return File{}, err
		}
		n := int(min(int64(ChunkSize), f.Size-offset))
		if _, err := io.ReadFull(r, buf[:n]); err != nil {
			return File{}, errors.New("mesh source changed during hashing")
		}
		h.Write(buf[:n])
		sum := sha256.Sum256(buf[:n])
		f.Chunks = append(f.Chunks, hex.EncodeToString(sum[:]))
		offset += int64(n)
		if afterChunk != nil {
			afterChunk()
		}
	}
```

- **Dùng để** tạo thông tin để bên nhận biết dữ liệu đúng.
- **Nhận vào** file đã mở và kích thước ban đầu.
- **Cách chạy** cấp lại cùng buffer mỗi vòng. `ReadFull` lấy đủ số byte của chunk hiện tại. Hasher `h` nhận mọi chunk theo thứ tự, còn `sha256.Sum256` tính riêng từng chunk.
- **Kết quả** danh sách hash theo thứ tự file và trạng thái hash toàn file.
- **Tiếp theo** `hashSource` kiểm file nguồn còn nguyên, rồi `Sign` ký bản mô tả.
- **Khi có lỗi** đọc thiếu trả lỗi file thay đổi khi đang băm.

**Đoạn 2 — Chỉ đánh dấu chunk sau khi ghi thành công**

[`src/mesh/chunks.go` · `VerifiedChunkSet.Accept` · dòng 74–105](../src/mesh/chunks.go#L74-L105)

```go
	if !ok || id.Index < 0 {
		return ErrChunk
	}
	f := &v.trusted.manifest.Files[i]
	if id.Index >= f.ChunkCount {
		return ErrChunk
	}
	offset := int64(id.Index) * ChunkSize
	if int64(len(data)) != min(int64(ChunkSize), f.Size-offset) {
		return ErrChunk
	}
	h := sha256.Sum256(data)
	if hex.EncodeToString(h[:]) != f.Chunks[id.Index] {
		return ErrChunk
	}
	if store == nil {
		return ErrChunk
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if v.bits[id.File][id.Index/8]&(1<<uint(id.Index%8)) != 0 {
		return ErrDuplicate
	}
	if err := store.WriteChunk(ctx, id, offset, data); err != nil {
		return err
	}
	v.bits[id.File][id.Index/8] |= 1 << uint(id.Index%8)
	v.count++
	return nil
```

- **Dùng để** kiểm và ghi một chunk theo vị trí.
- **Nhận vào** ID file, chỉ số chunk, bytes và nơi ghi.
- **Cách chạy** tra file, tính offset, so kích thước rồi so hash. Khóa tập chunk để hai xử lý không ghi trùng. `WriteChunk` thành công mới đặt bit verified.
- **Kết quả** chunk được ghi và có thể dùng để chia sẻ.
- **Tiếp theo** endpoint gửi `ACK` và có thể quảng bá `HAVE`.
- **Khi có lỗi** chunk sai trả `ErrChunk`. Bản đã có trả `ErrDuplicate`.

**Đoạn 3 — Công bố file đã nhận đủ**

[`src/meshexchange/store.go` · `Store.Finalize` · dòng 185–204](../src/meshexchange/store.go#L185-L204)

```go
func (s *Store) Finalize(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.published {
		return nil
	}
	if s.file == nil || !s.verified.Complete() {
		return ErrStore
	}
	if e := s.verified.VerifyFile(ctx, s.entry.ID, s.file); e != nil {
		return e
	}
	if e := s.file.Sync(); e != nil {
		return e
	}
	if e := s.root.PublishNew(s.staged, s.entry.Path); e != nil {
		return e
	}
	s.staged = ""
	s.published = true
```

- **Dùng để** đưa file đã kiểm tra ra tên đích.
- **Nhận vào** file tạm và tập các chunk đã xác minh.
- **Cách chạy** giữ khóa, kiểm đã đủ chunk, gọi `VerifyFile`, `Sync` rồi `PublishNew`. File đã công bố được nhận diện bằng `published`.
- **Kết quả** file hoàn tất hiện trong thư mục đích.
- **Tiếp theo** endpoint báo `Done`, CLI in dòng kiểm tra SHA-256 thành công.
- **Khi có lỗi** hash sai, lỗi ghi đĩa hoặc đích bị chiếm làm bước công bố trả lỗi.

**Nối các đoạn code lại với nhau**

`hashSource` chuẩn bị hash → `Accept` dùng hash để ghi từng phần → `Finalize` kiểm toàn file. Chunk đến khác thứ tự vẫn ghi đúng chỗ nhờ chỉ số.

**So với trước khi nâng cấp**

- **Trước** Croc gốc có chia dữ liệu và kiểm file trong luồng một-một.
- **Sau** Mesh có bản mô tả ký gắn hash với từng vị trí, dùng chung cho mọi nguồn.
- **Khác biệt dễ thấy** máy nhận có thể ghép file từ nhiều máy mà vẫn kiểm được từng phần. [Nền tảng manifest](https://github.com/nloq09/croc_ver2/commit/24b333af) · [Trao đổi chunk](https://github.com/nloq09/croc_ver2/commit/6d026898)

**Tóm tắt để giải thích lại cho người khác**

Người gửi ghi lại hash của các phần trước khi gửi. Máy nhận có thể lấy từng phần theo thứ tự khác nhau. Nó so hash trước khi ghi và chỉ công bố file khi kiểm cả file thành công. File đích đang có được bảo vệ khỏi ghi đè.

### 3.6. Máy nhận tự chia sẻ phần đã có

**Chức năng này làm gì?**

Máy nhận có thể phục vụ các chunk đã xác minh cho máy khác ngay trong lúc tải. Sau khi file hoàn tất, tiến trình giữ kết nối và tiếp tục phục vụ cho đến khi rời phiên.

**Ví dụ dễ hình dung**

Ví dụ giả định, Bình tải xong trước. Chi vào cùng phòng và có thể lấy các phần đã xác minh từ Bình nếu Bình còn chạy.

**Luồng chạy từng bước**

1. `runMeshTransfer` vào phòng bằng `Join(..., true)` để đăng ký chia sẻ.
2. Khi ghi một chunk mới thành công, `Endpoint.handle` gọi `announce` để báo cho các peer đủ quyền.
3. Peer gửi `REQUEST`. Worker phục vụ gọi `Store.Read` để kiểm lại hash và trả `DATA`.
4. Khi nhận đủ file, CLI in hoàn tất rồi vẫn giữ vòng chờ. Ctrl+C, hết hạn hoặc mất phiên sẽ đóng tiến trình.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Đăng ký chia sẻ và giữ vòng nhận**

[`src/cli/mesh_transfer.go` · `runMeshTransfer` · dòng 207–229](../src/cli/mesh_transfer.go#L207-L229)

```go
	defer endpoint.Close()
	defer printStats("receiver", endpoint)
	options.Chunks = endpoint
	node, err := meshcontrol.Join(ctx, options, true)
	if err != nil {
		return err
	}
	defer node.Leave()
	fmt.Println("Mesh transfer admitted; sender-authenticated manifest pinned")
	done := endpoint.Done()
	complete := false
	for {
		select {
		case <-ticker.C:
			printStats("receiver", endpoint)
		case <-done:
			if err = endpoint.Err(); err != nil {
				return err
			}
			complete = true
			done = nil
			printStats("receiver", endpoint)
			fmt.Println("Mesh file verified and published (SHA256 matched); sharing verified chunks while connected")
```

- **Dùng để** bật quyền chia sẻ và giữ máy nhận sau khi xong file.
- **Nhận vào** endpoint, mã mời và cấu hình phiên.
- **Cách chạy** gắn endpoint vào `options`, gọi `Join` với `true` và hoãn `Leave` tới lúc hàm thoát. Khi `Done` báo xong, kiểm lỗi rồi đặt `done = nil`. Trong `select`, nhánh đọc kênh nil không chạy nữa.
- **Kết quả** thông báo hoàn tất chỉ hiện một lần, còn kết nối tiếp tục phục vụ.
- **Tiếp theo** các nhánh khác tiếp tục nhận sự kiện của phiên.
- **Khi có lỗi** `Join` hoặc endpoint lỗi thì trả về và dọn tài nguyên.

**Đoạn 2 — Đọc lại một phần trước khi phục vụ**

[`src/meshexchange/store.go` · `Store.Read` · dòng 146–169](../src/meshexchange/store.go#L146-L169)

```go
func (s *Store) Read(ctx context.Context, index int) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || !s.verified.Has(mesh.ChunkID{File: s.entry.ID, Index: index}) {
		return nil, ErrStore
	}
	offset, size, e := bounds(s.entry, index)
	if e != nil {
		return nil, e
	}
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	data := make([]byte, size)
	n, e := s.file.ReadAt(data, offset)
	if e != nil || n != size {
		return nil, ErrStore
	}
	hash := sha256.Sum256(data)
	if hex.EncodeToString(hash[:]) != s.entry.Chunks[index] {
		s.bad[index] = true
		return nil, mesh.ErrChunk
	}
	return data, nil
```

- **Dùng để** lấy bytes an toàn từ file đang có.
- **Nhận vào** chỉ số chunk mà peer yêu cầu.
- **Cách chạy** khóa store, kiểm chunk có trong tập đã xác minh, đọc đúng vùng file rồi tính lại SHA-256. Nếu dữ liệu đổi, đánh dấu `bad`.
- **Kết quả** trả đúng bytes đã khớp bản mô tả.
- **Tiếp theo** worker gửi `DATA` nếu quyền chia sẻ còn hiệu lực.
- **Khi có lỗi** không đủ dữ liệu hoặc hash sai làm worker báo không có chunk.

**Nối các đoạn code lại với nhau**

`Join(..., true)` cấp điều kiện chia sẻ → `HAVE` báo phần đã có → `REQUEST` dẫn đến `Store.Read` → `DATA` qua relay. Tải và phục vụ chạy cùng lúc qua các luồng đã mở.

**So với trước khi nâng cấp**

- **Trước** Mesh trước commit cuối yêu cầu `--seed` mới bật chia sẻ. Máy không seed thoát khi tải xong.
- **Sau** Mọi receiver `mesh-transfer` đăng ký chia sẻ, kể cả sau khi file đã hoàn tất.
- **Khác biệt dễ thấy** người nhận không phải thêm cờ chia sẻ và có thể giúp người vào sau. [Bật chia sẻ mặc định](https://github.com/nloq09/croc_ver2/commit/73f911797a781021651219bf38d68e56a190a056)

**Tóm tắt để giải thích lại cho người khác**

Máy nhận báo những phần đã kiểm tra xong. Máy khác có thể xin các phần đó. Trước khi trả, chương trình đọc và kiểm lại dữ liệu. Tải xong thì máy vẫn chia sẻ cho đến khi rời phiên.

### 3.7. Tự chọn nguồn tải và đổi nguồn khi chậm

**Chức năng này làm gì?**

Máy nhận chọn nguồn cho từng chunk dựa trên phần dữ liệu mỗi máy có và thời gian phục vụ quan sát được. Người gửi vẫn có thể cung cấp chunk thiếu. Máy nhận học từ dữ liệu của chính file đang tải.

**Ví dụ dễ hình dung**

Ví dụ giả định, Chi thấy Bình có chunk 17 và thường trả nhanh. Chi có thể xin Bình chunk 17 rồi xin An chunk Bình chưa có.

**Luồng chạy từng bước**

1. `Endpoint.Bootstrap` đặt thứ tự tải ban đầu dựa trên ID kênh.
2. `chooseSource` xét máy có chunk và còn chỗ nhận yêu cầu.
3. Mẫu đo được cập nhật khi chunk đã qua kiểm tra và được chấp nhận.
4. `Endpoint.loop` hủy request hết hạn và để scheduler cấp lại phần thiếu.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Lọc nguồn và ước lượng thời gian**

[`src/meshexchange/scheduler_speed.go` · `eligibleSource và sourceETA` · dòng 19–36](../src/meshexchange/scheduler_speed.go#L19-L36)

```go
func (s *ChunkScheduler) eligibleSource(id string, p *peerAvailability, index int, now time.Time) bool {
	if p.banned || !now.Before(p.expires) || now.Before(p.coolUntil) || !p.have[index] || p.origin && now.Sub(s.started) < s.grace {
		return false
	}
	for _, r := range s.chunks[index].owners {
		if r.Peer == id {
			return false
		}
	}
	return true
}

func (s *ChunkScheduler) sourceETA(p *peerAvailability) time.Duration {
	service := p.service
	if p.samples == 0 {
		service = min(s.timeout/2, 250*time.Millisecond)
	}
	return service * time.Duration(p.inflight+1) * time.Duration(1+min(p.failures, 4))
```

- **Dùng để** bỏ nguồn chưa dùng được và tính chi phí của nguồn còn lại.
- **Nhận vào** trạng thái nguồn, chỉ số chunk và thời điểm hiện tại.
- **Cách chạy** bỏ nguồn bị cấm, hết hạn, đang nghỉ hoặc thiếu chunk. Bỏ nguồn đã nhận yêu cầu cho chính chunk đó. Dùng thời gian mẫu, số yêu cầu chờ và lỗi để tính ETA.
- **Kết quả** mỗi nguồn hợp lệ có một thời gian ước lượng.
- **Tiếp theo** `chooseSource` cân nhắc ETA và cửa sổ request.

**Đoạn 2 — Chọn máy trả chunk**

[`src/meshexchange/scheduler_speed.go` · `chooseSource` · dòng 43–63](../src/meshexchange/scheduler_speed.go#L43-L63)

```go
	best := sourceChoice{}
	soonest := time.Duration(1<<63 - 1)
	for id, p := range s.peers {
		if !s.eligibleSource(id, p, index, now) {
			continue
		}
		eta := s.sourceETA(p)
		soonest = min(soonest, eta)
		if p.inflight >= s.window {
			continue
		}
		probe := p.inflight == 0 && (p.lastPick.IsZero() || now.Sub(p.lastPick) >= speedRecheck)
		candidate := sourceChoice{id, eta, probe, p.origin}
		if best.id == "" || probe && !best.probe || probe == best.probe && (eta < best.eta || eta == best.eta && (best.origin && !p.origin || p.origin == best.origin && id < best.id)) {
			best = candidate
		}
	}
	if best.id != "" && !best.probe && best.eta > soonest+soonest/4 {
		return sourceChoice{}
	}
	return best
```

- **Dùng để** chọn một nguồn có thể phục vụ request tiếp theo.
- **Nhận vào** chỉ số chunk và danh sách nguồn đã biết.
- **Cách chạy** duyệt nguồn, loại nguồn không đủ điều kiện hoặc đã kín cửa sổ. Thử nguồn mới hoặc đã rảnh bằng một chunk thật. Khi các giá trị bằng nhau có thể ưu tiên peer. Nếu nguồn đang rảnh quá chậm, hàm có thể đợi nguồn nhanh hơn.
- **Kết quả** một nguồn được chọn hoặc lựa chọn rỗng.
- **Tiếp theo** scheduler phát `REQUEST` khi có nguồn.

**Nối các đoạn code lại với nhau**

Thông tin phần đã có → tính ETA và chọn nguồn → `REQUEST` → dữ liệu hợp lệ cập nhật mẫu. Request quá hạn được xử lý lại, kể cả từ người gửi. [Vòng timeout](../src/meshexchange/endpoint.go#L409) · [Ghi mẫu đã xác minh](../src/meshexchange/scheduler_speed.go#L104)

**So với trước khi nâng cấp**

- **Trước** Croc gốc có một người gửi làm nguồn. Mesh giai đoạn đầu đã lập lịch chunk nhưng chưa có cách chọn nguồn theo mẫu phản hồi hiện tại.
- **Sau** Bản này học thời gian phục vụ và xét nhiều nguồn. Các máy có thể bắt đầu ở vị trí khác nhau.
- **Khác biệt dễ thấy** khi có peer tốt hơn, máy nhận có thể lấy từ peer và chuyển lại khi tình hình thay đổi. [Thay đổi chọn nguồn](https://github.com/nloq09/croc_ver2/commit/e95d05a8) · [Thứ tự bắt đầu](../src/meshexchange/endpoint.go#L295)

**Tóm tắt để giải thích lại cho người khác**

Máy nhận biết máy nào có từng phần file. Nó cân nhắc thời gian trả dữ liệu, số yêu cầu còn chờ và lỗi. Phần gửi chậm quá có thể được xin lại ở nguồn khác. Việc đo dùng chunk thật của file.

### 3.8. Tải tiếp sau khi máy nhận bị ngắt

**Chức năng này làm gì?**

`--resume` lưu checkpoint, tức bản ghi để tìm lại file tạm và phiên đang tải. Khi chạy lại, chương trình xác thực với người gửi và kiểm tra lại bytes cũ trước khi dùng chúng.

**Ví dụ dễ hình dung**

Ví dụ giả định, Bình tắt chương trình ở giữa phiên. Bình mở lại với cùng mã, cùng thư mục và `--resume` khi An còn chạy. Những chunk còn nguyên có thể được dùng lại.

**Luồng chạy từng bước**

1. Bật `--resume` để endpoint có bí mật dùng mở và lưu checkpoint.
2. `flushLocked` đồng bộ file tạm rồi mã hóa và ghi checkpoint.
3. Sau khi chạy lại, `newPersistentStore` kiểm checkpoint theo manifest và đọc lại từng vị trí.
4. `Restore` báo các chunk còn tốt cho scheduler. Máy nhận xin phần thiếu rồi kiểm toàn file.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Lưu trạng thái tải dở**

[`src/meshexchange/checkpoint.go` · `Store.flushLocked` · dòng 158–185](../src/meshexchange/checkpoint.go#L158-L185)

```go
func (s *Store) flushLocked(force bool) error {
	p := s.persistence
	if p == nil || s.published || !force && time.Since(p.flushed) < 250*time.Millisecond {
		return nil
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	m := s.trusted.Snapshot()
	cp := checkpoint{Version: 1, Swarm: m.Swarm, Digest: m.Digest, File: s.entry.ID, Path: s.entry.Path, Staged: s.staged, Size: s.entry.Size, ChunkSize: mesh.ChunkSize, Chunks: s.entry.ChunkCount, Created: p.created, Updated: time.Now(), Verified: make([]byte, (s.entry.ChunkCount+7)/8)}
	for i := range s.entry.ChunkCount {
		if s.verified.Has(mesh.ChunkID{File: s.entry.ID, Index: i}) && !s.bad[i] {
			cp.Verified[i/8] |= 1 << uint(i%8)
		}
	}
	plain, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	wire, err := crypt.Encrypt(plain, p.key[:])
	clear(plain)
	if err != nil {
		return err
	}
	if err = s.root.WriteFileAtomic(p.name, wire, 0600); err != nil {
		return err
	}
	p.flushed = time.Now()
```

- **Dùng để** ghi metadata giúp mở lại file đang tải.
- **Nhận vào** file tạm, tập chunk đã kiểm và khóa checkpoint.
- **Cách chạy** bỏ qua khi đã publish hoặc mới lưu gần đây. Đồng bộ file, lập bitmap, mã hóa JSON rồi ghi bản ghi bằng thao tác nguyên tử.
- **Kết quả** checkpoint mới trỏ đến file tạm hiện tại.
- **Tiếp theo** lần chạy lại mở checkpoint sau khi xác thực phiên.
- **Khi có lỗi** lỗi sync, mã hóa hoặc ghi được trả về.

**Đoạn 2 — Đọc lại dữ liệu cũ**

[`src/meshexchange/checkpoint.go` · `newPersistentStore` · dòng 119–144](../src/meshexchange/checkpoint.go#L119-L144)

```go
		// Copy verified data to an exclusively owned new stage. Concurrent attempts
		// never share a mutable file descriptor or overwrite one another's chunks.
		buffer := make([]byte, mesh.ChunkSize)
		for i := range s.entry.ChunkCount {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			offset, size, _ := bounds(s.entry, i)
			if n, e := old.ReadAt(buffer[:size], offset); e != nil || n != size {
				return nil, ErrCheckpoint
			}
			err = s.verified.Accept(ctx, mesh.ChunkID{File: s.entry.ID, Index: i}, buffer[:size], fileSink{s.file})
			if err == nil {
				s.recovered += int64(size)
			} else if !errors.Is(err, mesh.ErrChunk) {
				return nil, err
			}
		}
		p.created = cp.Created
		// Publish the new durable mapping before retiring the old stage.
		s.persistence = p
		if err = s.flushLocked(true); err != nil {
			s.persistence = nil
			return nil, err
		}
		old.Close()
```

- **Dùng để** chỉ dùng lại chunk khớp nội dung đã xác thực.
- **Nhận vào** file tạm cũ hợp lệ và bản mô tả của phiên đang chạy.
- **Cách chạy** đọc mỗi vùng, gọi `Accept` để băm và ghi vào file tạm mới. Tăng `recovered` cho dữ liệu tốt. Flush ánh xạ mới trước khi dọn file cũ.
- **Kết quả** tập verified mới phản ánh dữ liệu thật.
- **Tiếp theo** `Restore` khôi phục các vị trí có sẵn trong scheduler.
- **Khi có lỗi** chunk sai hash được tải lại. Lỗi đọc hoặc lỗi store khác dừng khôi phục.

**Nối các đoạn code lại với nhau**

File tạm và checkpoint → vào lại cùng phiên → kiểm hash trên đĩa → phục hồi scheduler. Checkpoint có hạn năm phút tính từ lúc tạo.

**So với trước khi nâng cấp**

- **Trước** Croc gốc có resume riêng cho gửi một-một.
- **Sau** Mesh lưu checkpoint gắn với mã mời và manifest, rồi băm lại file tạm sau khi xác thực mới.
- **Khác biệt dễ thấy** máy nhận có thể tận dụng dữ liệu đang có khi quay lại đúng phiên. [Thêm mesh resume](https://github.com/nloq09/croc_ver2/commit/761f2f9a) · [Kiểm hạn](../src/meshexchange/checkpoint.go#L87-L118)

**Tóm tắt để giải thích lại cho người khác**

Khi đang tải, chương trình lưu dấu để tìm file tạm. Lúc chạy lại, nó xin vào phiên bằng mã cũ. Nó kiểm dữ liệu trên đĩa trước khi dùng lại. Những phần thiếu hoặc hỏng được tải tiếp.

### 3.9. Tiếp tục qua peer khi người gửi rời

**Chức năng này làm gì?**

`--continue-peers` giúp máy đang tải tiếp tục dùng những liên kết peer đã được cấp. Tùy chọn có tác dụng khi các kết nối qua relay còn sống và các máy đó còn đủ phần dữ liệu.

**Ví dụ dễ hình dung**

Ví dụ giả định, An rời giữa lúc Chi tải. Bình đang giữ đủ chunk và vé liên kết vẫn còn hạn. Chi có thể lấy phần thiếu từ Bình.

**Luồng chạy từng bước**

1. Máy nhận bật `--continue-peers` lúc vào phiên.
2. Khi kênh sender mất, `sourceLost` xử lý sự kiện một lần.
3. Vòng endpoint tiếp tục xin các chunk có nguồn. Sau khoảng hai giây từ lúc ghi nhận mất nguồn, nó có thể báo lỗi nếu còn chunk thiếu nguồn.
4. Nếu đủ dữ liệu, máy nhận công bố file theo quy trình SHA-256 thông thường.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Đóng kênh sender và quyết định giữ node**

[`src/meshcontrol/peer.go` · `Node.sourceLost` · dòng 180–192](../src/meshcontrol/peer.go#L180-L192)

```go
func (n *Node) sourceLost() {
	n.sourceOnce.Do(func() {
		n.sourceCancel()
		n.session.Close()
		if !n.options.ContinuePeers {
			n.cancel()
			return
		}
		if h, ok := n.options.Chunks.(interface{ SourceOffline() }); ok {
			h.SourceOffline()
		}
	})
}
```

- **Dùng để** xử lý việc mất đường tới người gửi.
- **Nhận vào** trạng thái node và lựa chọn `ContinuePeers`.
- **Cách chạy** `sourceOnce` tránh xử lý hai lần. Hủy và đóng phiên sender. Nếu không bật tùy chọn thì hủy node. Nếu bật, báo cho endpoint biết thời điểm mất nguồn.
- **Kết quả** các link peer đang có thể tiếp tục theo hạn vé.
- **Tiếp theo** endpoint kiểm dữ liệu còn thiếu.

**Đoạn 2 — Báo thiếu nguồn và xử lý request quá hạn**

[`src/meshexchange/endpoint.go` · `Endpoint.loop` · dòng 400–418](../src/meshexchange/endpoint.go#L400-L418)

```go
			continue
		}
		e.mu.Lock()
		offline := e.sourceOffline
		e.mu.Unlock()
		if !offline.IsZero() && now.Sub(offline) >= 2*time.Second && !e.scheduler.Available(now) {
			e.complete(ErrInsufficientAvailability)
			e.cancel()
			return
		}
		for _, r := range e.scheduler.Expire(now) {
			if l := e.lookup(r.Peer); l != nil {
				e.queue(l, e.frame("CANCEL", r.Index, r.ID))
				e.mu.Lock()
				e.stats.Cancels++
				e.mu.Unlock()
			}
		}
		requests, err := e.scheduler.Pick(now)
```

- **Dùng để** giúp máy nhận kết thúc rõ ràng khi không còn đủ chunk.
- **Nhận vào** thời điểm mất sender, các nguồn còn hạn và các request đang chờ.
- **Cách chạy** đọc `sourceOffline` dưới khóa. Nếu đã qua ngưỡng và scheduler thấy thiếu nguồn, báo lỗi. Nếu tiếp tục được, tìm request hết hạn và gửi `CANCEL` khi còn link.
- **Kết quả** có thể tiếp tục chọn nguồn hoặc trả `ErrInsufficientAvailability`.
- **Tiếp theo** scheduler chọn request tiếp theo.

**Nối các đoạn code lại với nhau**

Mất kênh sender → giữ link peer đã có nếu được yêu cầu → kiểm phần thiếu → tải tiếp hoặc báo thiếu. Việc mở phòng và cấp vé mới vẫn phụ thuộc người gửi.

**So với trước khi nâng cấp**

- **Trước** Luồng gửi một-một chỉ có người gửi làm nguồn.
- **Sau** Máy đang nhận trong mesh có thể dùng các liên kết peer còn hợp lệ sau khi người gửi rời.
- **Khác biệt dễ thấy** ca còn đủ chunk có thể hoàn tất dù mất nguồn gốc giữa chừng. [Thêm xử lý mất nguồn](https://github.com/nloq09/croc_ver2/commit/761f2f9a)

**Tóm tắt để giải thích lại cho người khác**

Khi người gửi mất kết nối, chương trình đóng kênh đó. Nếu bật tùy chọn, các kênh peer còn quyền vẫn chạy. Máy nhận lấy phần thiếu từ những kênh ấy. Thiếu dữ liệu thì chương trình báo lỗi.

### 3.10. Mở nhóm lớn hơn và giới hạn tải lên

**Chức năng này làm gì?**

Chế độ m4 hỗ trợ tối đa 20 máy nhận và một file tới 2 GiB theo giới hạn mã. Nó giới hạn số hàng xóm peer mỗi máy. Máy gửi và máy nhận đều có thể giới hạn lượng dữ liệu tải lên.

**Ví dụ dễ hình dung**

Ví dụ giả định, một lớp dùng `--scalable --max-peers 20`. Mỗi máy có tối đa bốn láng giềng peer trong chế độ này. Giới hạn upload chia cho các liên kết mà máy đó đang phục vụ.

**Luồng chạy từng bước**

1. `runMeshTransfer` nhận `--scalable` hoặc mã m4 và chọn giới hạn phù hợp.
2. `planLocked` sắp máy nhận theo ID rồi nối các máy gần nhau trên vòng.
3. Scheduler lớn quét một vùng chỉ số chunk rồi dịch vùng quét khi chọn tiếp.
4. Khi gửi `DATA`, `MeshUploadBudget.Acquire` lấy lượt gửi từ ngân sách của tiến trình.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Giới hạn cặp peer theo vòng**

[`src/meshcontrol/coordinator.go` · `Coordinator.planLocked` · dòng 429–449](../src/meshcontrol/coordinator.go#L429-L449)

```go
func (a *Coordinator) planLocked() {
	peers := a.snapshotLocked()
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
	wanted := map[string]bool{}
	for i, p := range peers {
		for j, q := range peers {
			if i >= j {
				continue
			}
			if chunkCapability(a.options.Chunks) == ScaleFeature && !p.Seed && !q.Seed {
				continue
			}
			if a.config.PeerDegree > 0 {
				distance := min(j-i, len(peers)-(j-i))
				if distance > (a.config.PeerDegree+1)/2 {
					continue
				}
			}
			wanted[p.ID+q.ID] = true
		}
	}
```

- **Dùng để** giảm số liên kết khi phòng có nhiều máy.
- **Nhận vào** danh sách thành viên và `PeerDegree`.
- **Cách chạy** sắp theo ID, xét mỗi cặp một lần. Tính khoảng cách theo hướng ngắn hơn. Với `PeerDegree = 4`, giữ cặp có khoảng cách tối đa 2.
- **Kết quả** danh sách cặp cần cấp hoặc giữ vé.
- **Tiếp theo** coordinator cấp vé cho cặp mới và thu hồi liên kết không còn trong danh sách.

**Đoạn 2 — Giữ lượt gửi theo máy đích**

[`src/croc/mesh_budget.go` · `MeshUploadBudget.Acquire` · dòng 28–46](../src/croc/mesh_budget.go#L28-L46)

```go
func (b *MeshUploadBudget) Acquire(ctx context.Context, peer string, n int) (func(int64), error) {
	// Mesh chunks and native uploadQuantum are both 32768 bytes.
	b.mu.Lock()
	l := b.lanes[peer]
	if l == nil {
		var err error
		l, err = b.scheduler.add(10 * time.Second)
		if err != nil {
			b.mu.Unlock()
			return nil, err
		}
		b.lanes[peer] = l
	}
	b.mu.Unlock()
	p, err := l.acquire(ctx, n)
	if err != nil {
		return nil, err
	}
	return func(payload int64) { p.finishWrite(payload, 0, payload > 0) }, nil
```

- **Dùng để** điều tiết tải lên từ nhiều liên kết chung một tiến trình.
- **Nhận vào** ID peer, số byte và context.
- **Cách chạy** tìm hoặc tạo hàng chờ riêng của peer dưới khóa. Bỏ khóa trước khi đợi lượt gửi. Hàm trả về callback để ghi nhận lượng payload đã gửi.
- **Kết quả** worker có quyền gửi phần dữ liệu trong giới hạn hiện tại.
- **Tiếp theo** endpoint ghi `DATA`, gọi callback rồi trả lượt.
- **Khi có lỗi** context hủy hoặc scheduler không cấp được lane thì trả lỗi.

**Nối các đoạn code lại với nhau**

Mã m4 → chọn số chỗ và bậc peer → scheduler tải theo cửa sổ chunk → từng lần phục vụ xin lượt upload. [Khai báo giới hạn](../src/cli/mesh_transfer.go#L59) · [Cửa sổ 512 mục](../src/meshexchange/scheduler_large.go#L11) · [Cấp lượt gửi](../src/croc/multi_scheduler.go#L218)

**So với trước khi nâng cấp**

- **Trước** Mesh m3 có trần 10 máy nhận và 32 MiB. Lịch upload chung bắt đầu từ giai đoạn native multi.
- **Sau** Mesh m4 tăng giới hạn, giới hạn bậc peer và dùng ngân sách upload của mesh cho mỗi tiến trình.
- **Khác biệt dễ thấy** người gửi có thể tạo phòng lớn hơn và chủ động đặt cap upload. [Thêm m4](https://github.com/nloq09/croc_ver2/commit/5280278b) · [Lịch upload](https://github.com/nloq09/croc_ver2/commit/a8969781)

**Tóm tắt để giải thích lại cho người khác**

M4 cho phép phòng có nhiều máy hơn và nhận file lớn hơn. Người gửi nối mỗi máy với một số hàng xóm để giới hạn liên kết. Mỗi máy chia giới hạn tải lên cho các kết nối đang phục vụ. Các con số là giới hạn hỗ trợ trong mã.

### 3.11. Kiểm tra kết nối giữa các máy bằng mesh-control

**Chức năng này làm gì?**

`mesh-control` là lệnh chẩn đoán. Nó cho biết các máy đã tìm thấy nhau, mở liên kết và nhận thông điệp kiểm tra. Lệnh chỉ trao đổi thông tin điều khiển.

**Ví dụ dễ hình dung**

Ví dụ giả định, ba máy nhận cùng vào một phiên m2. Có thể đặt `--expect-peers 2` để mỗi máy chờ bằng chứng về hai liên kết.

**Luồng chạy từng bước**

1. Người gửi chạy `mesh-control --listen` và chia mã m2.
2. Máy nhận vào phòng. `Join` xác thực giống lớp điều khiển của mesh.
3. Ticker lấy thống kê mỗi giây, gồm số link, heartbeat và metadata đã xác thực.
4. Khi hết hạn, lệnh kiểm đã đạt điều kiện `--expect-peers` hay chưa.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Gia nhập và kiểm số liên kết quan sát được**

[`src/cli/mesh_control.go` · `runMeshControl` · dòng 107–127](../src/cli/mesh_control.go#L107-L127)

```go
	node, e := meshcontrol.Join(ctx, o, c.Bool("seed"))
	if e != nil {
		return e
	}
	defer node.Leave()
	fmt.Fprintln(os.Stdout, "Mesh control admitted (relay-only; metadata only)")
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var revoke <-chan time.Time
	var revokeTimer *time.Timer
	if stopSeed > 0 {
		revokeTimer = time.NewTimer(stopSeed)
		defer revokeTimer.Stop()
		revoke = revokeTimer.C
	}
	proved := expect == 0
	observe := func() {
		s := node.Snapshot()
		fmt.Fprintf(os.Stdout, "mesh_control peers=%d links=%d pings=%d metadata=%d seed=%t failures=%d\n", s.Peers, s.ConnectedLinks, s.AuthenticatedPings, s.AuthenticatedMetadata, s.Seed, s.LinkFailures)
		if s.ConnectedLinks >= expect && s.AuthenticatedPings >= uint64(expect) && s.AuthenticatedMetadata >= uint64(expect) {
			proved = true
```

- **Dùng để** ghi nhận bằng chứng rằng máy đã liên lạc với peer.
- **Nhận vào** mã m2, cờ `--seed`, số peer kỳ vọng và tùy chọn thu hồi.
- **Cách chạy** gọi `Join`, hẹn rời phòng khi kết thúc và tạo ticker. Nếu yêu cầu thu hồi, tạo timer riêng. Hàm `observe` lấy snapshot và đặt `proved` khi đủ link, ping và metadata.
- **Kết quả** tiến trình in trạng thái và ghi nhớ điều kiện đã đạt.
- **Tiếp theo** vòng `select` gọi `observe`, xử lý timer và kiểm kết quả khi hết hạn.
- **Khi có lỗi** lỗi vào phòng trả ngay. Phiên hết hạn khi chưa đủ bằng chứng trả lỗi.

**Nối các đoạn code lại với nhau**

Mã m2 → `Join` → liên kết peer → snapshot → kiểm mức mong đợi. Heartbeat là thông điệp nhỏ báo kênh còn hoạt động. [Vòng kết thúc](../src/cli/mesh_control.go#L128-L159)

**So với trước khi nâng cấp**

- **Trước** Croc gốc chưa có lệnh kiểm tra lớp điều phối mesh.
- **Sau** Fork có lệnh riêng để quan sát và thử thu hồi quyền chia sẻ.
- **Khác biệt dễ thấy** có thể kiểm phần tìm peer và kết nối trước khi gửi dữ liệu file. [Thêm lệnh điều khiển](https://github.com/nloq09/croc_ver2/commit/518a60ce)

**Tóm tắt để giải thích lại cho người khác**

Lệnh này dùng mã m2 để vào phòng kiểm tra. Nó đếm các liên kết và thông điệp đã xác thực. Có thể yêu cầu đủ số peer trước khi báo thành công. Để gửi file thì dùng `mesh-transfer`.

### 3.12. Thử lại bước kết nối Tailcat khi vừa khởi động

**Chức năng này làm gì?**

Tailcat là phần giao vận có sẵn trong Croc cho luồng riêng. Fork bổ sung cấu hình vùng chuyển tiếp DERP ở thư viện và thử lại bước đăng ký khi ping hết thời gian. Mesh gửi nhóm tiếp tục dùng relay TCP của nhóm.

**Ví dụ dễ hình dung**

Ví dụ giả định, kết nối DERP vừa đổi khi client khởi động, khiến ping đầu bị timeout. Thư viện thử lại nếu phiên cha còn thời gian.

**Luồng chạy từng bước**

1. Phần gọi thư viện cung cấp cấu hình vùng nếu có. `LoadRegionFile` đọc và xác minh JSON khi được gọi.
2. `Prepare` hoặc `listen` lấy cấu hình vùng đã cung cấp.
3. `Dial` thử `client.Ping` trong một thời gian ngắn.
4. Nếu lỗi chỉ là timeout và phiên cha còn sống, vòng lặp thử lại. Lỗi cuối đóng client.

**Các đoạn code làm nên chức năng này**

**Đoạn 1 — Đọc cấu hình vùng có giới hạn**

[`src/tailcattransport/config.go` · `LoadRegionFile` · dòng 55–77](../src/tailcattransport/config.go#L55-L77)

```go
func LoadRegionFile(filename string) (*tailcfg.DERPRegion, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil {
		return nil, err
	}
	if len(b) > 65536 {
		return nil, errors.New("Tailcat region exceeds 64 KiB")
	}
	var region tailcfg.DERPRegion
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if err = d.Decode(&region); err != nil {
		return nil, errors.New("invalid Tailcat region JSON")
	}
	if err = d.Decode(new(any)); err != io.EOF {
		return nil, errors.New("trailing Tailcat region JSON")
	}
	if err = ValidateRegion(&region); err != nil {
```

- **Dùng để** nạp cấu hình vùng DERP vào thư viện.
- **Nhận vào** đường dẫn một file JSON.
- **Cách chạy** mở file và giới hạn 64 KiB. Decoder từ chối trường lạ. Lần decode tiếp theo phải gặp cuối file. Hàm kiểm vùng hợp lệ trước khi trả.
- **Kết quả** cấu hình vùng đã kiểm hoặc lỗi.
- **Tiếp theo** cấu hình có thể đưa vào `Config.BootstrapRegion`.
- **Khi có lỗi** file quá lớn, JSON sai hoặc cấu hình không hợp lệ thì trả lỗi.

**Đoạn 2 — Thử lại ping đăng ký**

[`src/tailcattransport/endpoint_supported.go` · `Dial` · dòng 225–240](../src/tailcattransport/endpoint_supported.go#L225-L240)

```go
	var bootstrapErr error
	for range 16 {
		probeCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, bootstrapErr = client.Ping(probeCtx)
		cancel()
		if bootstrapErr == nil {
			break
		}
		if ctx.Err() != nil || !errors.Is(bootstrapErr, context.DeadlineExceeded) {
			break
		}
	}
	if bootstrapErr != nil {
		_ = owner.Close()
		return nil, fmt.Errorf("register Tailcat peer: %w", bootstrapErr)
	}
```

- **Dùng để** chịu được timeout ngắn trong lúc kết nối đang ổn định.
- **Nhận vào** client đã khởi tạo và context của phiên.
- **Cách chạy** tối đa 16 lượt. Mỗi ping có deadline 500 ms. Thành công thoát vòng. Context cha hủy hoặc lỗi khác timeout thì dừng.
- **Kết quả** client tiếp tục mở luồng khi đăng ký thành công.
- **Tiếp theo** phần còn lại của `Dial` mở kết nối dữ liệu.
- **Khi có lỗi** nếu vẫn lỗi thì đóng owner và trả lỗi đăng ký.

**Nối các đoạn code lại với nhau**

Vùng đã kiểm → client Tailcat → ping đăng ký → mở luồng dữ liệu. Đường đọc file vùng được xác minh ở cấp thư viện. CLI mesh hiện dùng đường khác.

**So với trước khi nâng cấp**

- **Trước** Baseline đã có Tailcat.
- **Sau** Fork thêm kiểm cấu hình vùng do caller cung cấp và retry bootstrap trong thư viện.
- **Khác biệt dễ thấy** đường Tailcat có thể phục hồi qua một số lần ping timeout khi khởi động. [Thay đổi giao vận](https://github.com/nloq09/croc_ver2/commit/627bc2e3) · [Kiểm vùng và TLS](../src/tailcattransport/config.go#L83)

**Tóm tắt để giải thích lại cho người khác**

Tailcat là đường truyền riêng của Croc. Thư viện có thể nhận cấu hình vùng đã kiểm. Nếu ping đăng ký hết thời gian, nó thử lại trong giới hạn phiên. Mesh gửi nhóm vẫn đi qua relay nhóm.

## 4. Bảng tra cứu nhanh các hàm quan trọng

| Chức năng | File và hàm | Nhiệm vụ nói đơn giản | Được gọi ở bước nào? |
|---|---|---|---|
| 1. Gửi cho nhiều người trong một phòng | [`src/cli/mesh_transfer.go` · `runMeshTransfer`](../src/cli/mesh_transfer.go#L170) | đưa file nguồn vào phiên nhóm. | Mở phòng và báo mã mời |
| 1. Gửi cho nhiều người trong một phòng | [`src/tcp/group.go` · `server.serveGroup`](../src/tcp/group.go#L78) | quyết định tạo phòng hay cho máy mới vào. | Kiểm tra chỗ và cấp ID |
| 2. Dùng relay nhóm và ghép nhiều luồng trên một kết nối | [`src/cli/client_relay.go` · `groupRelayAddress`](../src/cli/client_relay.go#L5) | chọn máy trung gian cho lệnh nhóm. | Chọn địa chỉ relay |
| 2. Dùng relay nhóm và ghép nhiều luồng trên một kết nối | [`src/tcp/group_client.go` · `Group.Dial`](../src/tcp/group_client.go#L132) | tạo một luồng logic để nói chuyện với một thành viên. | Mở luồng tới thành viên khác |
| 3. Kiểm tra relay và giới hạn số kết nối | [`src/tcp/group_health.go` · `CheckGroupReadiness`](../src/tcp/group_health.go#L29) | kiểm relay có thể nhận phiên nhóm. | Thử cổng và tạo phòng |
| 3. Kiểm tra relay và giới hạn số kết nối | [`src/tcp/connection_limits.go` · `server.trackConnection`](../src/tcp/connection_limits.go#L9) | giới hạn số kết nối relay giữ cùng lúc. | Giữ chỗ cho một kết nối mạng |
| 4. Xác thực máy nhận và nối các máy nhận với nhau | [`src/meshcontrol/peer.go` · `Join`](../src/meshcontrol/peer.go#L114) | gắn quyền của máy nhận với đúng kết nối. | Kiểm giấy vào phiên và chấp nhận |
| 4. Xác thực máy nhận và nối các máy nhận với nhau | [`src/meshcontrol/coordinator.go` · `Coordinator.planLocked`](../src/meshcontrol/coordinator.go#L482) | cấp quyền nối cho một cặp đã được chọn. | Tạo vé cho hai máy nhận |
| 5. Chia file, kiểm từng phần và ghép file đích | [`src/mesh/manifest.go` · `hashSource`](../src/mesh/manifest.go#L216) | tạo thông tin để bên nhận biết dữ liệu đúng. | Tính hash từng phần và toàn file |
| 5. Chia file, kiểm từng phần và ghép file đích | [`src/mesh/chunks.go` · `VerifiedChunkSet.Accept`](../src/mesh/chunks.go#L74) | kiểm và ghi một chunk theo vị trí. | Chỉ đánh dấu chunk sau khi ghi thành công |
| 5. Chia file, kiểm từng phần và ghép file đích | [`src/meshexchange/store.go` · `Store.Finalize`](../src/meshexchange/store.go#L185) | đưa file đã kiểm tra ra tên đích. | Công bố file đã nhận đủ |
| 6. Máy nhận tự chia sẻ phần đã có | [`src/cli/mesh_transfer.go` · `runMeshTransfer`](../src/cli/mesh_transfer.go#L207) | bật quyền chia sẻ và giữ máy nhận sau khi xong file. | Đăng ký chia sẻ và giữ vòng nhận |
| 6. Máy nhận tự chia sẻ phần đã có | [`src/meshexchange/store.go` · `Store.Read`](../src/meshexchange/store.go#L146) | lấy bytes an toàn từ file đang có. | Đọc lại một phần trước khi phục vụ |
| 7. Tự chọn nguồn tải và đổi nguồn khi chậm | [`src/meshexchange/scheduler_speed.go` · `eligibleSource và sourceETA`](../src/meshexchange/scheduler_speed.go#L19) | bỏ nguồn chưa dùng được và tính chi phí của nguồn còn lại. | Lọc nguồn và ước lượng thời gian |
| 7. Tự chọn nguồn tải và đổi nguồn khi chậm | [`src/meshexchange/scheduler_speed.go` · `chooseSource`](../src/meshexchange/scheduler_speed.go#L43) | chọn một nguồn có thể phục vụ request tiếp theo. | Chọn máy trả chunk |
| 8. Tải tiếp sau khi máy nhận bị ngắt | [`src/meshexchange/checkpoint.go` · `Store.flushLocked`](../src/meshexchange/checkpoint.go#L158) | ghi metadata giúp mở lại file đang tải. | Lưu trạng thái tải dở |
| 8. Tải tiếp sau khi máy nhận bị ngắt | [`src/meshexchange/checkpoint.go` · `newPersistentStore`](../src/meshexchange/checkpoint.go#L119) | chỉ dùng lại chunk khớp nội dung đã xác thực. | Đọc lại dữ liệu cũ |
| 9. Tiếp tục qua peer khi người gửi rời | [`src/meshcontrol/peer.go` · `Node.sourceLost`](../src/meshcontrol/peer.go#L180) | xử lý việc mất đường tới người gửi. | Đóng kênh sender và quyết định giữ node |
| 9. Tiếp tục qua peer khi người gửi rời | [`src/meshexchange/endpoint.go` · `Endpoint.loop`](../src/meshexchange/endpoint.go#L400) | giúp máy nhận kết thúc rõ ràng khi không còn đủ chunk. | Báo thiếu nguồn và xử lý request quá hạn |
| 10. Mở nhóm lớn hơn và giới hạn tải lên | [`src/meshcontrol/coordinator.go` · `Coordinator.planLocked`](../src/meshcontrol/coordinator.go#L429) | giảm số liên kết khi phòng có nhiều máy. | Giới hạn cặp peer theo vòng |
| 10. Mở nhóm lớn hơn và giới hạn tải lên | [`src/croc/mesh_budget.go` · `MeshUploadBudget.Acquire`](../src/croc/mesh_budget.go#L28) | điều tiết tải lên từ nhiều liên kết chung một tiến trình. | Giữ lượt gửi theo máy đích |
| 11. Kiểm tra kết nối giữa các máy bằng mesh-control | [`src/cli/mesh_control.go` · `runMeshControl`](../src/cli/mesh_control.go#L107) | ghi nhận bằng chứng rằng máy đã liên lạc với peer. | Gia nhập và kiểm số liên kết quan sát được |
| 12. Thử lại bước kết nối Tailcat khi vừa khởi động | [`src/tailcattransport/config.go` · `LoadRegionFile`](../src/tailcattransport/config.go#L55) | nạp cấu hình vùng DERP vào thư viện. | Đọc cấu hình vùng có giới hạn |
| 12. Thử lại bước kết nối Tailcat khi vừa khởi động | [`src/tailcattransport/endpoint_supported.go` · `Dial`](../src/tailcattransport/endpoint_supported.go#L225) | chịu được timeout ngắn trong lúc kết nối đang ổn định. | Thử lại ping đăng ký |

## 5. Ôn lại theo kiểu hỏi – đáp

### 5.1. Gửi cho nhiều người trong một phòng

- **Phòng 5 chỗ có cần đủ 5 máy mới tải được?** Chỉ cần một máy vào và xác thực thành công.
- **Máy tải xong có trả chỗ ngay không?** Máy đó giữ chỗ trong lúc còn kết nối để chia sẻ.
- **Lệnh gửi một-một là gì?** `croc send`.

### 5.2. Dùng relay nhóm và ghép nhiều luồng trên một kết nối

- **Bình gửi cho Chi có cần mở thêm socket tới relay không?** Luồng peer đi trên kết nối relay đang có của hai máy.
- **Có đổi VPS được không?** Có, dùng `--relay` hoặc `CROC_RELAY`.
- **Relay gốc chạy gửi nhóm được không?** Gửi nhóm cần relay có hỗ trợ phòng `@group-v1/`.

### 5.3. Kiểm tra relay và giới hạn số kết nối

- **`relay ready` chứng minh điều gì?** Các cổng trả lời đúng giao thức và mở được phòng thử.
- **Nó đo tốc độ mesh không?** Nó kiểm khả năng sẵn sàng của relay.
- **Giới hạn kết nối có giống sức chứa phòng không?** Một cái áp dụng cho relay, cái kia áp dụng cho một phòng.

### 5.4. Xác thực máy nhận và nối các máy nhận với nhau

- **Ai quyết định hai máy có được trao đổi?** Người gửi cấp vé cho cặp.
- **Chỉ biết mật khẩu relay có đủ vào phiên không?** Cần mã mời để vượt qua bước xác thực với người gửi.
- **Vé hết hạn thì sao?** Luồng đó hết quyền. Người gửi còn chạy có thể cấp vé mới cho cặp vẫn được chọn.

### 5.5. Chia file, kiểm từng phần và ghép file đích

- **Vì sao nhận không đúng thứ tự vẫn ghép được?** Mỗi chunk có chỉ số để tính vị trí ghi.
- **Chunk sai hash có được giữ để chia sẻ không?** Chỉ chunk qua kiểm tra và ghi thành công mới được đánh dấu verified.
- **Khi nào file xuất hiện dưới tên đích?** Sau khi đủ chunk, SHA-256 khớp và `PublishNew` thành công.

### 5.6. Máy nhận tự chia sẻ phần đã có

- **Có cần `--seed` không?** `mesh-transfer` bật chia sẻ sẵn.
- **Đang tải dở có chia sẻ được không?** Có, với các chunk đã xác minh.
- **Chia sẻ sau khi xong dừng lúc nào?** Khi rời phòng, hết hạn hoặc mất phiên.

### 5.7. Tự chọn nguồn tải và đổi nguồn khi chậm

- **Peer luôn được chọn trước sender?** Scheduler xét nguồn hợp lệ và chi phí ước lượng của từng request.
- **Có gửi một file riêng để đo tốc độ không?** Mẫu lấy từ request chunk thật.
- **Nếu peer mất kết nối?** Chunk còn thiếu có thể được xin lại từ nguồn còn hợp lệ.

### 5.8. Tải tiếp sau khi máy nhận bị ngắt

- **Chương trình có tin bitmap cũ ngay không?** Nó đọc và băm lại dữ liệu trên đĩa.
- **Đổi thư mục nhận có dùng lại checkpoint cũ không?** Checkpoint và file tạm được tìm trong thư mục nhận đã dùng.
- **Người gửi khởi động lại có resume cùng phiên được không?** Cơ chế hiện tại cần phiên và manifest cũ còn có thể xác thực.

### 5.9. Tiếp tục qua peer khi người gửi rời

- **Người mới có vào khi sender đã rời?** Lượt vào mới cần sender cấp quyền và manifest.
- **Mất luôn relay thì sao?** Các luồng dùng chung TCP tới relay cũng mất.
- **Khi nào nhận lỗi thiếu nguồn?** Khi đã mất sender và scheduler xác định còn phần thiếu mà không có nguồn hợp lệ.

### 5.10. Mở nhóm lớn hơn và giới hạn tải lên

- **M4 có tối đa bao nhiêu máy nhận?** 20 máy nhận.
- **Mỗi máy nối với tất cả các máy khác không?** Topology m4 giới hạn tối đa bốn láng giềng peer.
- **Cap upload mặc định là bao nhiêu?** 1 MiB/s payload cho mỗi tiến trình mesh.

### 5.11. Kiểm tra kết nối giữa các máy bằng mesh-control

- **`mesh-control` truyền dữ liệu file không?** Lệnh chỉ trao đổi thông tin điều khiển.
- **`--expect-peers` kiểm gì?** Kiểm số link, ping và metadata đã xác thực quan sát được.
- **Có thể thử bỏ quyền chia sẻ không?** Lệnh có `--seed` và `--stop-seed-after` để thử thu hồi.

### 5.12. Thử lại bước kết nối Tailcat khi vừa khởi động

- **Đây có phải đường tải chunk mesh không?** Mesh dùng phòng relay TCP.
- **Mỗi lần ping chờ bao lâu?** Tối đa 500 ms và còn phụ thuộc context cha.
- **`LoadRegionFile` có cờ CLI tương ứng không?** Chưa tìm thấy cờ dùng loader này trong CLI hiện tại.

### Bằng chứng chạy thử

Trong lần kiểm thử Windows ở commit `73f91179`, ca phòng 5 chỗ với hai máy nhận đã qua. Máy đến sau lấy 1.638.400 byte payload đã xác minh từ máy nhận trước, và file đích khớp SHA-256. Các ca resume, sender rời, thiếu nguồn và gửi một-một 13 file qua relay croc gốc cũng đã qua. Log `relay-check` của VPS xác nhận kiểm cổng và mở phòng thử. Các ca truyền file nêu trên chạy qua relay cục bộ. [Kiểm thử phòng nhóm](../scripts/mesh_exchange_e2e.py) · [Kiểm thử resume](../scripts/mesh_resilience_e2e.py) · [Kiểm thử relay gốc](../scripts/stock_relay_e2e.py)
