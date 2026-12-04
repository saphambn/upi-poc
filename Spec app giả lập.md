# Spec app giả lập giao dịch

## Tổng quan và phạm vi

Tài liệu này là đặc tả để một coding agent xây dựng bộ app giả lập giao dịch cho PoC KeyDB multi-DC (xem tab Kế hoạch triển khai). App mô phỏng luồng thanh toán kiểu UPI ở mức đủ để đo **tính đúng** của Net Debit, Txn ID và in-flight state khi KeyDB replicate qua WAN, và **chi phí latency** của từng lựa chọn thiết kế.

**Trong phạm vi**

- Processing unit (PU) xử lý giao dịch với ba chế độ ghi để so sánh (`multi-writer`, `single-writer`, `single-writer-wait`).
- Bank simulator có sổ cái riêng cho từng ngân hàng, dùng làm nguồn đối chiếu.
- Load generator, lag probe, verifier kiểm tra bất biến, URCS giả lập (consumer `txn.completed`).
- Cơ chế ownership và fencing theo epoch dùng ZooKeeper.
- Metrics Prometheus, trace OpenTelemetry, API chèn lỗi.

**Ngoài phạm vi**

- Giao thức UPI thật (XML, chữ ký số, HSM), xác thực PSP, PIN, VPA resolution.
- Giao diện người dùng.
- Bảo mật production: chỉ cần auth đơn giản giữa các thành phần và không lộ secret.

**Ràng buộc chung**

- Toàn bộ dữ liệu là giả lập: mã ngân hàng `BANK01`…`BANK12`, tài khoản và số tiền sinh ngẫu nhiên. Không có dữ liệu khách hàng thật.
- Không hardcode mật khẩu, key, connection string. Mọi thông tin kết nối đọc từ biến môi trường; secret do hạ tầng cấp (Vault hoặc Secrets Manager).
- Mọi thành phần phải chạy được bằng docker-compose trên một máy (dev) và trên VM theo từng site (PoC).

## Thành phần và công nghệ

Toàn bộ bộ app viết bằng **Go** (bản stable mới nhất), một monorepo, một Go module, mỗi thành phần một binary.

| Thành phần | Chạy ở đâu (hồ sơ 6 VM) | Thư viện đề xuất | Trách nhiệm |
| --- | --- | --- | --- |
| `pu-service` | 1 instance trên VM `app` mỗi site | HTTP: `net/http` (hoặc chi); KeyDB: go-redis v9 (hỗ trợ `EVALSHA`, `WAIT`); Kafka: franz-go (thuần Go, producer idempotent); Cassandra: gocql; ZooKeeper: go-zookeeper/zk; metrics: prometheus/client\_golang; tracing: OpenTelemetry Go SDK | Nhận ReqPay, chạy state machine giao dịch, gọi bank-sim, ghi KeyDB/Kafka/Cassandra, relay outbox, áp credit event, phục hồi giao dịch treo, quản lý ownership |
| `bank-sim` | VM `app` mỗi site, phục vụ các ngân hàng có home ở site đó | `net/http`, pgx (PostgreSQL cục bộ cho sổ cái) | Mô phỏng API debit/credit/reverse/status của ngân hàng, idempotent theo Txn ID, độ trễ và lỗi cấu hình được |
| `loadgen-agent` | VM `app` mỗi site | `net/http` với connection pool cấu hình được, HdrHistogram-go | Sinh tải tới HAProxy cùng site theo kịch bản; ghi latency phía client |
| `ctl` | Máy quản trị hoặc `app-sg` | CLI (cobra) + HTTP client | Điều phối lượt chạy: đặt chế độ, gọi các agent, chạy verifier, đóng gói hồ sơ kết quả |
| `lag-probe` | VM `app` mỗi site | go-redis, franz-go | Đo replication lag KeyDB và MM2 giữa từng cặp site |
| `urcs-sim` | `app-sg` | franz-go, pgx | Consume `txn.completed` (đã gom về DC-SG bằng MM2), lưu để verifier kiểm tra exactly-once |
| `verifier` | Gọi từ `ctl` (có thể là subcommand của `ctl`) | go-redis, gocql, pgx, franz-go | Kiểm tra bất biến I1–I6, xuất báo cáo JSON và metric |

Các thành phần trên VM `app` dùng chung tài nguyên: đặt `GOMEMLIMIT` cho từng tiến trình (PU 1 GB; bank-sim, loadgen, lag-probe, urcs-sim 256–512 MB) và `GOMAXPROCS` phù hợp số vCPU. Ưu tiên thư viện thuần Go, không dùng cgo, để build tĩnh và image nhỏ.

Các thành phần trên VM `app` dùng chung tài nguyên, nên mỗi tiến trình phải chạy được với bộ nhớ nhỏ (bank-sim, loadgen, lag-probe, urcs-sim dưới 512 MB mỗi cái) và có giới hạn cấu hình được.

Repo đề xuất (monorepo):

```text
upi-poc-sim/
  go.mod
  cmd/
    pu-service/
    bank-sim/
    loadgen-agent/
    lag-probe/
    urcs-sim/
    ctl/               # gồm subcommand verify
  internal/
    txn/               # state machine, recovery
    keydb/             # nạp và gọi Lua script
      lua/             # reserve.lua, transition.lua, release.lua, apply_credit.lua (go:embed)
    ownership/         # lease, epoch, fencing trên ZooKeeper
    outbox/            # relay KeyDB stream → Kafka, Cassandra
    credit/            # credit applier
    bankclient/
    metrics/
    config/
  deploy/
    compose/           # docker-compose cho dev: 3 "site" giả trên một máy
    config/            # home_dc_map.yaml, scenarios/*.yaml
    grafana/
  docs/
```

## API

Tất cả API dùng HTTP/1.1 + JSON (cho phép HTTP/2 nội bộ). Số tiền luôn là số nguyên theo đơn vị nhỏ nhất (`amountMinor`, kiểu long), không dùng số thực.

### pu-service

| Method, path | Gọi bởi | Mô tả |
| --- | --- | --- |
| `POST /v1/pay` | Client qua HAProxy/Envoy | Tạo giao dịch; trả kết quả cuối hoặc `PENDING` khi quá `PAY_SYNC_TIMEOUT_MS` (mặc định 5.000) |
| `GET /v1/txn/{txnId}` | Client, verifier | Trạng thái hiện tại của giao dịch |
| `POST /internal/v1/pay` | Envoy của site khác (chuyển về home DC) | Giống `/v1/pay`; bắt buộc header `x-forwarded-dc`; không chuyển tiếp thêm lần nào nữa |
| `GET /admin/v1/ownership` | ctl | Danh sách ngân hàng, site sở hữu, epoch |
| `POST /admin/v1/ownership/{bank}/takeover` | ctl | Site này nhận quyền ghi ngân hàng (tăng epoch) |
| `PUT /admin/v1/limits/{bank}` | ctl | Đặt hạn mức `capMinor` |
| `PUT /admin/v1/mode` | ctl | Đổi chế độ ghi; chỉ khi không có tải |
| `POST /admin/v1/fault` | ctl | Chèn lỗi (xem mục Metrics, tracing, fault injection) |
| `GET /actuator/health`, `/actuator/prometheus` | HAProxy, Prometheus | Health check và metrics |

API admin yêu cầu header `Authorization: Bearer <token>`, token đọc từ biến môi trường `ADMIN_TOKEN`.

Header do hạ tầng gắn: `x-ingress-dc` (HAProxy site nhận request), `x-remitter-bank` (client gắn, Envoy dùng để route), `x-forwarded-dc` (Envoy gắn khi chuyển sang site khác).

```json
// POST /v1/pay — request
{
  "txnId": "PSP01-20261215-000000123",
  "pspId": "PSP01",
  "remitterBank": "BANK05",
  "remitterAccount": "ACC-5-000731",
  "beneficiaryBank": "BANK10",
  "beneficiaryAccount": "ACC-10-004812",
  "amountMinor": 250000,
  "currency": "VND",
  "deviceId": "DEV-000918",
  "createdAt": "2026-12-15T09:00:00.123Z",
  "runId": "T4-L1-single-writer-1500tps-20261215-01"
}

// response
{
  "txnId": "PSP01-20261215-000000123",
  "status": "SUCCESS",
  "code": "OK",
  "ingressDc": "dc-hl",
  "ownerDc": "dc-han",
  "epoch": 7,
  "timings": { "forwardMs": 21.4, "reserveMs": 0.6, "debitMs": 38.0, "creditMs": 61.2, "finalizeMs": 0.7, "totalMs": 124.9 }
}
```

| `status` | `code` có thể có |
| --- | --- |
| `SUCCESS` | `OK` |
| `DECLINED` | `LIMIT_EXCEEDED`, `DEBIT_DECLINED`, `INVALID_REQUEST` |
| `FAILED` | `CREDIT_FAILED_REVERSED`, `FENCED`, `NOT_OWNER`, `INTERNAL_ERROR` |
| `PENDING` | `IN_PROGRESS`, `DEBIT_UNCERTAIN`, `CREDIT_UNCERTAIN` |

Retry cùng `txnId` không bao giờ tạo giao dịch mới: trả trạng thái hiện tại (`IN_PROGRESS` nếu đang xử lý, kết quả cũ nếu đã xong).

### bank-sim

| Method, path | Mô tả |
| --- | --- |
| `POST /bank/{bank}/debit` | Body `{txnId, account, amountMinor}` → `{result: APPROVED \| DECLINED, bankRef}` |
| `POST /bank/{bank}/credit` | Như debit |
| `POST /bank/{bank}/reverse` | Body `{txnId}`; hoàn lại debit đã APPROVED |
| `GET /bank/{bank}/status/{txnId}?op=debit\|credit\|reverse` | `APPLIED`, `NOT_FOUND` |
| `PUT /admin/behavior/{bank}` | Đặt hành vi: `latencyP50Ms`, `latencyP99Ms`, `declineRate`, `timeoutRate`, `errorRate` |
| `GET /admin/ledger/{bank}/summary` | Tổng debit, credit, reverse đã áp, số giao dịch; verifier dùng |

Yêu cầu với bank-sim:

- **Idempotent** theo cặp `(txnId, op)`: gọi lại trả đúng kết quả lần đầu, không áp hai lần.
- `timeoutRate`: với tỷ lệ này, bank-sim **vẫn áp** giao dịch vào sổ cái nhưng giữ phản hồi lâu hơn timeout của PU. Đây là tình huống "timeout nhưng đã trừ tiền" mà PU phải xử lý bằng status check.
- Sổ cái ghi trong PostgreSQL cục bộ, một transaction cho mỗi lần áp, để verifier đối chiếu chính xác.

## Mô hình dữ liệu, key KeyDB, Lua script

### Key KeyDB

Mỗi site có 1 node KeyDB standalone tham gia mesh active-replica liên site (không cluster, không Sentinel), nên không cần hash tag. Mọi thay đổi trạng thái giao dịch và Net Debit **chỉ** đi qua Lua script để đảm bảo nguyên tử.

| Key | Kiểu | Nội dung | TTL |
| --- | --- | --- | --- |
| `nd:{bank}` | integer | Net Debit hiện tại (đã giữ + đã chốt), đơn vị nhỏ nhất; có thể âm (ngân hàng nhận ròng) | không |
| `cap:{bank}` | integer | Hạn mức Net Debit | không |
| `epoch:{bank}` | integer | Epoch quyền ghi hiện hành của ngân hàng | không |
| `seq:{bank}` | integer | Số thứ tự tăng dần của sự kiện hoàn tất theo ngân hàng | không |
| `txn:{txnId}` | hash | `state`, `remitter`, `beneficiary`, `amt`, `ownerDc`, `epoch`, `ingressDc`, `createdAt`, `updatedAt`, `released` (0/1) | 48 giờ |
| `applied:{txnId}` | string | Đánh dấu đã áp credit tại home DC của bên nhận | 48 giờ |
| `outbox:{dc}` | stream | Sự kiện chờ relay sang Kafka (`txn.completed`, `credit.events`) | cắt bằng `XTRIM` sau khi relay |
| `probe:{srcDc}:{seq}` | string | Dùng cho lag probe | 10 phút |

### Lua script

Mọi script đều nhận `myEpoch` và trả `FENCED` ngay nếu `epoch:{bank}` khác `myEpoch`.

| Script | Việc làm (nguyên tử) | Trả về |
| --- | --- | --- |
| `reserve.lua` | Kiểm tra epoch → nếu `txn:{id}` đã tồn tại trả trạng thái hiện tại → kiểm tra `nd + amt <= cap` → `INCRBY nd` → tạo `txn:{id}` với `state=RESERVED` | `OK`, `FENCED`, `DUPLICATE:<state>`, `LIMIT_EXCEEDED` |
| `transition.lua` | Kiểm tra epoch → CAS `state` từ tập trạng thái cho phép sang trạng thái mới; khi sang `SUCCESS`: `INCR seq:{remitter}` và `XADD outbox:{dc}` hai sự kiện `txn.completed` và `credit.events` | `OK`, `FENCED`, `BAD_STATE:<state>` |
| `release.lua` | Kiểm tra epoch → chỉ khi `state` thuộc tập cho phép và `released=0`: `DECRBY nd amt`, đặt `released=1`, đổi `state` | `OK`, `FENCED`, `ALREADY_RELEASED`, `BAD_STATE:<state>` |
| `apply_credit.lua` | Kiểm tra `epoch:{beneficiary}` → `SET applied:{id} NX EX` → nếu đặt được thì `DECRBY nd:{beneficiary} amt` | `APPLIED`, `DUPLICATE`, `FENCED` |

Mẫu `reserve.lua` (agent hoàn thiện, có unit test):

```lua
-- KEYS[1]=epoch:{bank} KEYS[2]=txn:{id} KEYS[3]=nd:{bank} KEYS[4]=cap:{bank}
-- ARGV[1]=myEpoch ARGV[2]=amt ARGV[3]=ttlSec ARGV[4]=nowMs ARGV[5]=ownerDc
-- ARGV[6]=beneficiary ARGV[7]=ingressDc ARGV[8]=remitter
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return {'FENCED'} end
local st = redis.call('HGET', KEYS[2], 'state')
if st then return {'DUPLICATE', st} end
local amt = tonumber(ARGV[2])
local used = tonumber(redis.call('GET', KEYS[3]) or '0')
local cap = tonumber(redis.call('GET', KEYS[4]) or '0')
if used + amt > cap then return {'LIMIT_EXCEEDED'} end
redis.call('INCRBY', KEYS[3], amt)
redis.call('HSET', KEYS[2], 'state', 'RESERVED', 'amt', amt, 'remitter', ARGV[8],
  'beneficiary', ARGV[6], 'ownerDc', ARGV[5], 'epoch', ARGV[1], 'ingressDc', ARGV[7],
  'createdAt', ARGV[4], 'updatedAt', ARGV[4], 'released', 0)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
return {'OK'}
```

Ở chế độ `multi-writer`, các script vẫn chạy nhưng **bỏ qua** kiểm tra epoch và được gọi tại site nhận request (không chuyển về home DC). Đây là chế độ cố ý để lộ lost update.

### Cassandra (keyspace `upi_poc`)

```sql
CREATE TABLE completed_txn (
  txn_id text PRIMARY KEY,
  remitter_bank text, beneficiary_bank text, amount_minor bigint,
  status text, owner_dc text, ingress_dc text, epoch int, seq bigint,
  created_at timestamp, completed_at timestamp, run_id text
) WITH compaction = {'class': 'TimeWindowCompactionStrategy'} AND default_time_to_live = 604800;

CREATE TABLE device_fingerprint (
  device_id text PRIMARY KEY,
  last_seen timestamp, last_dc text, last_txn_id text
);
```

`completed_txn` chỉ được ghi bởi relay của site sở hữu (insert-only). `device_fingerprint` được upsert từ mọi site có giao dịch của thiết bị đó, cố ý để quan sát LWW của Cassandra (T11). Consistency level đọc và ghi cấu hình qua biến môi trường.

### Message Kafka (JSON, key như trong kế hoạch)

- `txn.completed`: `txnId`, `remitterBank`, `beneficiaryBank`, `amountMinor`, `status`, `ownerDc`, `epoch`, `seq`, `completedAt`, `runId`.
- `credit.events`: `txnId`, `beneficiaryBank`, `amountMinor`, `sourceDc`, `epoch`, `seq`, `runId`.

## Ownership, fencing và chế độ chạy

### Chế độ ghi

| Chế độ | Định tuyến | Kiểm tra epoch | Áp credit cho bên nhận | Mục đích |
| --- | --- | --- | --- | --- |
| `multi-writer` | Xử lý ngay tại site nhận request | Không | `DECRBY nd:{beneficiary}` trực tiếp tại site nhận | Lộ lost update khi nhiều site ghi cùng key (T3, T8) |
| `single-writer` | Envoy chuyển về home DC của remitter | Có | Qua `credit.events` → MM2 → home DC của bên nhận chạy `apply_credit.lua` | Thiết kế an toàn cần chứng minh (T4–T12) |
| `single-writer-wait` | Như `single-writer` | Có | Như `single-writer` | Thêm `WAIT 1 <WAIT_TIMEOUT_MS>` sau `reserve` và `transition` để chờ replica trong site; đo chi phí và hiệu quả (T6) |

Ngoài ra PU luôn tự kiểm tra: nếu nhận giao dịch của ngân hàng mà site mình không sở hữu (ở chế độ single-writer), trả `NOT_OWNER` kèm `ownerDc`, không tự xử lý.

### Ownership trong ZooKeeper

- Znode bền `/upi/owners/{bank}` chứa `{"dc": "dc-han", "epoch": 7}`. Mọi thay đổi dùng compare-and-set theo version của znode (`Set` với version đọc được trước đó).
- Mỗi site bầu một PU làm **ownership manager** bằng công thức leader election chuẩn của ZooKeeper (znode ephemeral sequential dưới `/upi/election/{dc}`, node nhỏ nhất là leader; go-zookeeper/zk không có sẵn recipe như Curator nên tự cài, có unit test). Manager giữ znode tạm (ephemeral) `/upi/leases/{bank}` cho mọi ngân hàng site đang sở hữu. Nếu chạy nhiều PU trong site, các PU còn lại theo dõi qua watch và giữ cache cục bộ.
- Khởi tạo: ctl ghi bảng sở hữu ban đầu từ `home_dc_map.yaml`, đặt `epoch:{bank}` và `cap:{bank}` trong KeyDB.
- Ánh xạ trạng thái kết nối: sự kiện `StateDisconnected` của go-zookeeper tương ứng `SUSPENDED`, `StateExpired` tương ứng `LOST` trong mục tự fencing bên dưới.

### Tự fencing khi mất kết nối ZooKeeper

Fencing ở tầng KeyDB (`epoch:{bank}`) **không đủ** khi site cũ bị cô lập: KeyDB của site đó không nhận được epoch mới qua replication. Vì vậy PU phải tự dừng:

- Khi kết nối ZooKeeper chuyển `SUSPENDED`, PU ngừng nhận giao dịch mới cho mọi ngân hàng mình sở hữu (trả `FAILED/FENCED`), giao dịch đang chạy được phép đi tiếp tới bước gọi ngân hàng nhưng không giữ thêm hạn mức.
- Khi `LOST` (phiên hết hạn), PU bỏ toàn bộ quyền sở hữu khỏi cache.
- Site mới chỉ được nhận quyền sau khi lease cũ đã hết hạn **và** thêm `LEASE_GRACE_MS` (mặc định bằng session timeout). Nhờ vậy tại mọi thời điểm chỉ có tối đa một site ghi.

### Quy trình takeover (`POST /admin/v1/ownership/{bank}/takeover`)

1. Xác nhận `/upi/leases/{bank}` không còn, hoặc đã chờ đủ `LEASE_GRACE_MS`.
2. CAS `/upi/owners/{bank}` sang `{dc: <site này>, epoch: e+1}`.
3. `SET epoch:{bank} e+1` trên KeyDB cục bộ (sẽ replicate sang các site khác khi kết nối phục hồi).
4. Bật **hạn mức tạm**: dùng `cap - SAFETY_MARGIN_MINOR` cho ngân hàng này cho đến khi ctl gọi reconcile xong.
5. Chạy recovery cho mọi `txn:*` của ngân hàng đang ở trạng thái chưa kết thúc (thấy được trong bản replicate cục bộ): gọi status ở bank-sim, rồi chốt hoặc nhả hạn mức theo kết quả.
6. Tạo lease mới, bắt đầu nhận giao dịch.

Takeover tự động (`AUTO_TAKEOVER=true`, site dự phòng khai báo trong `home_dc_map.yaml`) là tùy chọn; mặc định ctl gọi thủ công để kiểm soát thời điểm trong kịch bản T7.

Mọi bản ghi gửi đi (Kafka, Cassandra) mang `epoch`. Verifier coi bản ghi có epoch cũ nhưng `completedAt` sau thời điểm takeover là vi phạm I5.

## Luồng giao dịch và state machine

### Luồng chuẩn (chế độ single-writer)

1. Envoy chuyển request về home DC của `remitterBank`; PU kiểm tra mình là owner.
2. `reserve.lua` → `RESERVED` (giữ hạn mức). Đồng thời upsert `device_fingerprint` bất đồng bộ, không chặn luồng.
3. `transition` → `DEBIT_SENT`, gọi `bank-sim` debit của remitter.
4. `transition` → `DEBITED`, rồi `CREDIT_SENT`, gọi credit tới bank-sim của beneficiary (có thể ở site khác, đi qua WAN).
5. `transition` → `SUCCESS`; script tăng `seq` và ghi 2 sự kiện vào `outbox:{dc}`.
6. Trả kết quả cho client (hoặc `PENDING` nếu quá `PAY_SYNC_TIMEOUT_MS`; luồng vẫn chạy tiếp).
7. **Outbox relay** (`XREADGROUP`) đẩy `txn.completed` và `credit.events` sang Kafka (producer idempotent), ghi `completed_txn` vào Cassandra, rồi `XACK`. At-least-once; phía nhận chống trùng theo `txnId`.
8. **Credit applier** ở mỗi site consume `credit.events` (topic cục bộ và topic do MM2 mirror về), chỉ xử lý sự kiện của ngân hàng site mình đang sở hữu, chạy `apply_credit.lua`, commit offset sau khi áp.

### Sequence diagram: chuyển tiền BANK05 → BANK10

Giả định: BANK05 (bên trả) có home tại DC-HAN, BANK10 (bên nhận) có home tại DC-HL. Request đi vào ở DC-SG, tức site không phải home của ngân hàng nào, để thấy đủ các bước nhảy WAN.

```mermaid
sequenceDiagram
    autonumber
    participant C as loadgen (DC-SG)
    participant GS as HAProxy + Envoy (DC-SG)
    participant PA as PU DC-HAN (owner BANK05)
    participant KA as KeyDB DC-HAN
    participant BA as bank-sim BANK05 (DC-HAN)
    participant BB as bank-sim BANK10 (DC-HL)
    participant KF as Outbox relay + Kafka DC-HAN
    participant PB as PU DC-HL (owner BANK10)
    participant KB as KeyDB DC-HL

    C->>GS: POST /v1/pay (x-remitter-bank: BANK05)
    GS->>PA: POST /internal/v1/pay qua WAN (x-forwarded-dc: dc-sg)
    PA->>PA: Kiểm tra owner BANK05, epoch 7 (cache từ ZooKeeper)
    PA->>KA: reserve.lua (epoch 7, amt)
    KA-->>PA: OK: RESERVED, nd:BANK05 += amt
    Note over KA: Replicate bất đồng bộ sang KeyDB DC-SG và DC-HL
    PA->>KA: transition.lua RESERVED → DEBIT_SENT
    PA->>BA: POST /bank/BANK05/debit
    BA-->>PA: APPROVED
    PA->>KA: transition.lua → DEBITED → CREDIT_SENT
    PA->>BB: POST /bank/BANK10/credit (qua WAN)
    BB-->>PA: APPROVED
    PA->>KA: transition.lua → SUCCESS (seq++, XADD outbox)
    PA-->>GS: SUCCESS
    GS-->>C: SUCCESS

    Note over PA,KB: Bất đồng bộ, sau khi đã trả kết quả cho client
    KF->>KA: XREADGROUP outbox:dc-han
    KF->>KF: Gửi txn.completed và credit.events lên Kafka DC-HAN, ghi completed_txn vào Cassandra, XACK
    KF->>PB: MirrorMaker 2 mirror credit.events sang Kafka DC-HL, credit applier consume
    PB->>KB: apply_credit.lua (epoch BANK10, SET applied:{txnId} NX)
    KB-->>PB: APPLIED: nd:BANK10 -= amt
```

Điểm cần đọc từ sơ đồ:

- Chỉ có hai bước đi qua WAN trong luồng đồng bộ: bước 2 (chuyển request về home DC của BANK05) và bước 11 (gọi credit tới BANK10). Net Debit của BANK05 được kiểm tra và giữ hoàn toàn trong KeyDB cục bộ của DC-HAN.
- Net Debit của BANK10 chỉ được giảm ở bước cuối, bất đồng bộ, tại home DC của chính BANK10. Cập nhật chậm làm hạn mức của BANK10 trông "đã dùng nhiều hơn thực tế", tức sai theo hướng an toàn; `applied:{txnId}` chống áp trùng khi MM2 gửi lại.
- DC-HL bị cô lập không làm giao dịch thất bại nếu bank-sim BANK10 vẫn gọi được (trong PoC bank-sim BANK10 nằm ở DC-HL nên sẽ thành `CREDIT_UNCERTAIN`); sự kiện credit chờ trong Kafka DC-HAN và được mirror khi kết nối phục hồi.
- Các nhánh lỗi (debit bị từ chối, timeout, reverse) đi theo bảng chuyển trạng thái bên dưới.

### Bảng chuyển trạng thái

| Từ | Sự kiện | Sang | Thao tác hạn mức |
| --- | --- | --- | --- |
| (mới) | `reserve` thành công | `RESERVED` | `INCRBY nd:{remitter}` |
| (mới) | vượt hạn mức | không tạo bản ghi, trả `LIMIT_EXCEEDED` | không |
| `RESERVED` | gửi debit | `DEBIT_SENT` | không |
| `DEBIT_SENT` | APPROVED | `DEBITED` | không |
| `DEBIT_SENT` | DECLINED | `DEBIT_DECLINED` (kết thúc) | nhả: `DECRBY` |
| `DEBIT_SENT` | timeout hoặc lỗi | `DEBIT_UNCERTAIN` | giữ nguyên |
| `DEBIT_UNCERTAIN` | status = APPLIED / NOT\_FOUND | `DEBITED` / `DEBIT_DECLINED` | không / nhả |
| `DEBITED` | gửi credit | `CREDIT_SENT` | không |
| `CREDIT_SENT` | APPROVED | `SUCCESS` (kết thúc) | không (hạn mức đã giữ thành chính thức) |
| `CREDIT_SENT` | DECLINED | `REVERSE_SENT` | giữ nguyên |
| `CREDIT_SENT` | timeout hoặc lỗi | `CREDIT_UNCERTAIN` | giữ nguyên |
| `CREDIT_UNCERTAIN` | status = APPLIED / NOT\_FOUND | `SUCCESS` / `REVERSE_SENT` | không / giữ |
| `REVERSE_SENT` | reverse thành công | `REVERSED` (kết thúc) | nhả: `DECRBY` |
| `REVERSE_SENT` | timeout hoặc lỗi | `REVERSE_SENT` (retry có backoff, reverse idempotent) | giữ nguyên |

Nguyên tắc bắt buộc: **khi chưa chắc thì giữ hạn mức, chỉ nhả khi có xác nhận từ bank-sim.** Không có đường nào nhả hạn mức chỉ vì timeout.

### Recovery và replay

- Script cập nhật thêm sorted set `inflight:{bank}` (score = `updatedAt`): `ZADD` khi tạo, `ZREM` khi tới trạng thái kết thúc. Recovery worker của owner quét các mục cũ hơn `STUCK_AFTER_MS` (mặc định 10.000) và đẩy tiếp theo bảng trên bằng status check.
- Khi takeover, credit applier của site mới lùi offset `credit.events` về thời điểm takeover trừ `REPLAY_WINDOW_MS` (mặc định 10 phút) và replay; `applied:{txnId}` chống áp trùng.

### Tham số timeout (biến môi trường)

`BANK_TIMEOUT_MS` (3.000), `STATUS_CHECK_BACKOFF_MS` (500, tăng dần tới 10.000), `PAY_SYNC_TIMEOUT_MS` (5.000), `WAIT_TIMEOUT_MS` (50), `TXN_TTL_SEC` (172.800).

## Bank simulator, load generator, lag probe

### bank-sim

API ở mục API. Bổ sung:

- Độ trễ phản hồi lấy mẫu từ phân phối log-normal khớp `latencyP50Ms` và `latencyP99Ms` (mặc định 30 và 120 ms).
- `declineRate` (mặc định 0,02), `timeoutRate` (0,005), `errorRate` (0,002) áp riêng cho từng ngân hàng, đổi được lúc đang chạy.
- Mỗi ngân hàng một bảng sổ cái `ledger(txn_id, op, amount_minor, applied_at)` với khóa chính `(txn_id, op)` để bảo đảm idempotent ở tầng DB.

### loadgen-agent

Nhận kịch bản từ ctl dưới dạng YAML, gửi request tới HAProxy cùng site:

```yaml
scenario: T4
runId: T4-L1-single-writer-1500tps-20261215-01
tpsPerAgent: 500          # 3 agent → 1.500 TPS tổng
rampSeconds: 60
durationSeconds: 600
banks:
  distribution: zipf      # uniform | zipf
  zipfS: 1.1
  hotBank: BANK05         # tùy chọn: ép một ngân hàng nóng
  hotShare: 0.40
crossHomeRatio: 0.70      # tỷ lệ remitter và beneficiary khác home DC
duplicateRetryRatio: 0.05 # gửi lại cùng txnId sau duplicateDelayMs
duplicateDelayMs: 200
amountMinor: { min: 10000, max: 5000000 }
requestTimeoutMs: 6000
maxInFlight: 2000
```

Yêu cầu:

- Open-loop: giữ đúng tốc độ gửi kể cả khi hệ thống chậm (không để latency làm giảm tải), ghi nhận cả request bị bỏ do vượt `maxInFlight`.
- `txnId` duy nhất toàn cục: tiền tố PSP + mã agent + số tăng dần.
- Ghi HdrHistogram theo `(ingressDc, ownerDc, status, code)`; xuất metrics Prometheus khi chạy và file tổng kết JSON khi kết thúc.
- Ghi nhật ký từng giao dịch (`txnId`, thời điểm gửi, `status`, `code`, latency) ra file nén để verifier đối chiếu.

### lag-probe

Mỗi site một instance, đo lag giữa KeyDB `kdb-1` của site mình với hai site còn lại bằng **hai phương pháp song song**:

| Phương pháp | Cách làm | Ưu, nhược |
| --- | --- | --- |
| Một chiều theo đồng hồ | Site A ghi `probe:A:{seq}` = thời gian hiện tại mỗi 100 ms; probe ở site B đọc liên tục (chu kỳ 1 ms), khi thấy key thì lag = giờ B − giá trị − offset đồng hồ ước lượng | Cho lag từng chiều; phụ thuộc độ lệch đồng hồ |
| Vòng không phụ thuộc đồng hồ | Probe B thấy `probe:A:{seq}` thì ghi `ack:B:A:{seq}`; probe A đo thời gian từ lúc ghi tới lúc thấy ack | Không phụ thuộc đồng hồ; chỉ cho tổng hai chiều |

Xuất metric `keydb_repl_lag_ms{src, dst, method}` dạng histogram. Áp dụng cùng cơ chế cho topic Kafka `probe.lag` (đo lag MM2) với metric `kafka_mm2_lag_ms{src, dst}`.

## Verifier và các bất biến

Sổ cái của bank-sim là **nguồn sự thật** về tiền đã thực sự chuyển; verifier so mọi thứ khác với nó. Chạy hai kiểu:

- **Định kỳ** (mỗi 1 phút trong lúc chạy): chỉ kiểm tra I3 và I5, xuất metric.
- **Cuối lượt**: ctl dừng tải, chờ xả hết (`inflight:*` rỗng, `outbox:*` rỗng, lag MM2 bằng 0, tối đa 10 phút), rồi kiểm tra đủ I1–I6.

| ID | Bất biến | Cách kiểm tra |
| --- | --- | --- |
| I1 | Net Debit đúng | Với mỗi ngân hàng: `nd:{bank}` tại site sở hữu = Σ debit − Σ reverse (ngân hàng là bên trả) − Σ credit (ngân hàng là bên nhận), theo sổ cái. Báo thêm độ lệch giữa `nd:{bank}` ở 3 site sau khi replication hội tụ |
| I2 | Không mất tiền, không trừ trùng | Không có `txnId` nào bị debit hai lần; mọi giao dịch đã debit thì hoặc đã credit, hoặc đã reverse; không có giao dịch vừa `SUCCESS` vừa `REVERSED` |
| I3 | Không vượt hạn mức | Dựng lại vị thế của từng ngân hàng theo thời gian từ sổ cái (sắp theo `applied_at`), kiểm tra không lúc nào vượt `cap` hiện hành (có tính hạn mức tạm khi takeover) |
| I4 | Downstream đúng một lần | Mỗi giao dịch `SUCCESS` xuất hiện đúng một lần trong `urcs-sim` (sau dedup) và trong `completed_txn`; không có bản ghi thừa |
| I5 | Fencing hiệu quả | Không có bản ghi nào (cập nhật `txn:*`, sự kiện Kafka, dòng Cassandra) mang epoch cũ nhưng thời điểm ghi sau takeover + `LEASE_GRACE_MS` |
| I6 | Client và server khớp nhau | `SUCCESS` phía loadgen ⇒ `SUCCESS` phía server; mọi `PENDING` phía client đã có kết quả cuối phía server |

Đầu ra:

```json
{
  "runId": "T4-L1-single-writer-1500tps-20261215-01",
  "checkedAt": "2026-12-15T09:12:40Z",
  "drained": true,
  "invariants": [
    { "id": "I1", "pass": true, "violations": 0, "samples": [] },
    { "id": "I3", "pass": false, "violations": 2, "samples": ["BANK05@2026-12-15T09:05:11.402Z"] }
  ],
  "perBank": [ { "bank": "BANK05", "ndOwner": 123450000, "ndExpected": 123450000, "ndBySite": { "dc-sg": 123450000, "dc-han": 123450000, "dc-hl": 123200000 } } ]
}
```

Mỗi bất biến vi phạm kèm tối đa 20 mẫu (`txnId` hoặc thời điểm) để điều tra. Xuất thêm metric `verifier_violations_total{invariant}`.

## Metrics, tracing, fault injection

### Metrics bắt buộc của pu-service (Prometheus)

| Metric | Loại | Nhãn |
| --- | --- | --- |
| `upi_txn_total` | counter | `ingress_dc`, `owner_dc`, `status`, `code`, `mode` |
| `upi_txn_latency_seconds` | histogram | `ingress_dc`, `owner_dc`, `status` |
| `upi_stage_latency_seconds` | histogram | `stage` = `forward`, `reserve`, `debit`, `credit`, `finalize`, `wait` |
| `upi_keydb_script_total` | counter | `script`, `result` (`OK`, `FENCED`, `LIMIT_EXCEEDED`, `DUPLICATE`…) |
| `upi_wait_acks` | histogram | số replica xác nhận trong `WAIT` |
| `upi_inflight` | gauge | `bank`, `state` |
| `upi_net_debit_minor` | gauge | `bank`, `site` (đọc định kỳ từ KeyDB cục bộ) |
| `upi_ownership_epoch` | gauge | `bank`, `owner_dc` |
| `upi_fenced_total` | counter | `bank`, `reason` (`epoch`, `zk_suspended`, `not_owner`) |
| `upi_outbox_lag` | gauge | độ dài `outbox:{dc}` chưa relay |
| `upi_credit_apply_lag_seconds` | histogram | từ `completedAt` tới lúc áp credit ở home DC bên nhận |
| `upi_recovery_actions_total` | counter | `from_state`, `to_state` |

### Tracing

OpenTelemetry, xuất OTLP tới Tempo tại DC-SG. Một trace mỗi giao dịch, `traceparent` truyền qua Envoy và qua lần chuyển về home DC. Span: `gateway.forward`, `keydb.reserve`, `bank.debit`, `bank.credit`, `keydb.finalize`, `outbox.relay`, `credit.apply`. Thuộc tính span: `txn.id`, `bank.remitter`, `bank.beneficiary`, `owner.dc`, `epoch`, `run.id`. Lấy mẫu 100 % ở tải thấp, cấu hình được (ví dụ 5 %) khi đo hiệu năng.

### Fault injection (`POST /admin/v1/fault`)

| `type` | Tham số | Hành vi |
| --- | --- | --- |
| `pause` | `durationMs` | Dừng mọi luồng xử lý của PU (mô phỏng GC pause dài), không trả lời health check |
| `slow_keydb` | `delayMs`, `durationMs` | Chèn trễ trước mỗi lệnh KeyDB |
| `drop_bank_calls` | `bank`, `op`, `durationMs` | Không gửi hoặc bỏ phản hồi cuộc gọi tới bank-sim (tạo trạng thái `UNCERTAIN`) |
| `crash_after_stage` | `stage`, `count` | Thoát tiến trình ngay sau một bước (ví dụ sau `bank.debit` trước `transition`) để kiểm tra recovery |
| `zk_disconnect` | `durationMs` | Cắt kết nối ZooKeeper của instance để kiểm tra tự fencing |

Fault ở tầng hạ tầng (cắt mạng giữa site, kill node KeyDB, đổi hồ sơ độ trễ) do Ansible/ctl thực hiện, không nằm trong app.

## Đóng gói, cấu hình, tiêu chí nghiệm thu

### Đóng gói

- Mỗi thành phần một image container (base image tối giản, chạy user không phải root), tag theo commit.
- `deploy/compose/` có docker-compose dựng **3 site giả trên một máy**: mỗi site 1 KeyDB (mesh active-replica giữa 3 site), 1 Kafka, 1 Cassandra, 1 ZooKeeper chung 3 node, PU, bank-sim, kèm container `tc` để chèn trễ giữa các mạng Docker. Dùng cho dev và CI.
- Trên VM PoC, Ansible chạy image bằng systemd + Podman hoặc Docker; app không giả định Kubernetes.

### Cấu hình (biến môi trường, không có giá trị mặc định cho secret)

| Biến | Ví dụ | Ghi chú |
| --- | --- | --- |
| `DC_ID` | `dc-han` | Site của instance |
| `MODE` | `single-writer` | `multi-writer` \| `single-writer` \| `single-writer-wait` |
| `HOME_DC_MAP_FILE` | `/etc/upi/home_dc_map.yaml` | Ngân hàng → home DC, site dự phòng, `capMinor` ban đầu |
| `KEYDB_URL` | `redis://10.99.2.20:6379` | KeyDB cục bộ của site (mật khẩu truyền riêng) |
| `KEYDB_PASSWORD` | (từ secret store) |  |
| `KAFKA_BOOTSTRAP` | `10.99.2.20:9092` |  |
| `CASSANDRA_CONTACT_POINTS`, `CASSANDRA_LOCAL_DC` | `10.99.2.20` / `dc_han` |  |
| `CASSANDRA_WRITE_CL`, `CASSANDRA_READ_CL` | `LOCAL_QUORUM` | Đổi trong T11 |
| `ZK_CONNECT`, `ZK_SESSION_TIMEOUT_MS`, `LEASE_GRACE_MS` | `10.99.1.20:2181,10.99.2.20:2181,10.99.3.20:2181` / `10000` / `10000` |  |
| `SAFETY_MARGIN_MINOR` | `500000000` | Biên trừ vào hạn mức khi takeover |
| `BANK_SIM_URLS` | `BANK05=http://10.99.2.10:8081,…` | Mỗi ngân hàng trỏ về bank-sim tại home site của nó |
| `ADMIN_TOKEN` | (từ secret store) |  |
| `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER_ARG` | `http://10.99.1.10:4317` / `1.0` |  |

### Tiêu chí nghiệm thu cho agent

1. Unit test cho cả 4 Lua script trên KeyDB 6.3.4 thật (Testcontainers): đủ các nhánh `OK`, `FENCED`, `DUPLICATE`, `LIMIT_EXCEEDED`, `ALREADY_RELEASED`, `BAD_STATE`.
2. Unit test state machine: mọi dòng trong bảng chuyển trạng thái, đặc biệt các nhánh `UNCERTAIN` không bao giờ nhả hạn mức khi chưa có xác nhận.
3. Trên docker-compose 3 site, trễ 25 ms giữa các mạng, 300 TPS trong 10 phút:
   - Chế độ `single-writer`: verifier báo 0 vi phạm I1–I6.
   - Chế độ `multi-writer`: verifier phát hiện được vi phạm I1 (chứng minh verifier hoạt động).
4. Kịch bản crash: `crash_after_stage=bank.debit` lặp 50 lần trong lúc chạy tải; sau khi xả, I1–I2 vẫn đúng.
5. Kịch bản takeover: cô lập site sở hữu một ngân hàng, takeover sang site khác, mở lại site cũ; verifier báo 0 vi phạm I5.
6. Dashboard JSON Grafana mẫu cho các metric ở trên, đặt trong `deploy/grafana/`.
7. README: cách build, chạy compose, chạy một kịch bản bằng `ctl`, đọc kết quả verifier.
8. Không có secret, mật khẩu, connection string nào trong code, config mẫu hay lịch sử git (kiểm tra bằng gitleaks trong CI).
