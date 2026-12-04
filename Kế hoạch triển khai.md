# PoC KeyDB multi-DC (mô phỏng UPI HLD)

Dec 4, 2026 · @Sa Pham Dang

## Mục tiêu và câu hỏi PoC cần trả lời

PoC dựng lại đủ các lớp trong HLD của UPI switch (load balancer, API gateway, processing unit, KeyDB, Kafka, Cassandra) trên 6 VM trong môi trường SJC, chia thành 3 site giả lập; độ trễ WAN giữa các site được tạo bằng `tc netem`, để đo bằng số liệu thực những điểm đã nêu khi review thiết kế. Trọng tâm là KeyDB giữ Net Debit, Txn ID và in-flight state khi replication phải đi qua đường WAN 20–40 ms. Kết quả dùng để so sánh với PSS hiện tại và làm cơ sở cho quyết định có áp dụng mô hình active-active cho hệ thống của MDP hay không.

Câu hỏi PoC phải trả lời bằng số đo:

1. **Replication lag** của KeyDB active-replica giữa từng cặp site là bao nhiêu (p50/p99/max) ở các mức tải và độ trễ mạng khác nhau?
2. **Multi-writer có mất cập nhật không?** Khi nhiều site cùng `INCRBY` một key Net Debit, tỷ lệ lost update là bao nhiêu?
3. **Single-writer theo home DC** có loại bỏ hoàn toàn lost update và vượt hạn mức không, và tốn thêm bao nhiêu latency do bước chuyển request về home DC?
4. **Khi mất trọn một site**, RPO thực tế (số lần giữ hạn mức, Txn ID bị mất) và RTO là bao nhiêu? Cơ chế fencing theo epoch có chặn được writer cũ không?
5. **Khi đứt link giữa hai site** (split-brain), KeyDB multi-master hành xử thế nào và hợp nhất lại ra sao?
6. Kafka MirrorMaker 2 và Cassandra multi-DC (LOCAL\_QUORUM, EACH\_QUORUM, LWT) tăng latency và lag bao nhiêu trên cùng đường WAN?
7. Throughput tối đa của một writer (một ngân hàng nóng) trước khi latency vượt ngưỡng?

Ngoài phạm vi: bảo mật production (HSM, mTLS với ngân hàng thật), tích hợp ngân hàng thật, tối ưu chi phí, HA của tầng quan sát.

## Kết quả nghiên cứu ảnh hưởng tới thiết kế PoC

| # | Phát hiện | Hệ quả cho PoC |
| --- | --- | --- |
| F1 | Toàn bộ 6 VM nằm trong SJC, RTT nền giữa các VM dưới 1 ms. | Mọi độ trễ liên site đều do netem tạo ra, nên đặt **chính xác** được hồ sơ giống UPI (20/25/30 ms) cho cả 3 cặp; không có bất đối xứng tự nhiên. Đổi lại, PoC không đo được đặc tính của WAN thật (băng thông, mất gói tự nhiên, định tuyến); báo cáo ghi rõ "độ trễ giả lập". |
| F2 | netem chỉ tác động lên chiều gửi của interface, hàng đợi mặc định 1.000 gói; jitter làm đảo thứ tự gói. | Đặt netem trên interface WireGuard của **cả hai đầu**, mỗi chiều RTT/2; `limit 100000` để không drop gói giả tạo ở tải cao; ghi chú tác động của đảo thứ tự gói khi đọc kết quả L3. |
| F3 | Muốn cộng trễ theo cặp site mà không ảnh hưởng lưu lượng trong site và lưu lượng quản trị. | Mesh WireGuard: mỗi VM một interface `wg-<site>` cho mỗi site đầu xa, IP overlay trên dummy `ovl0`; VM cùng site đi thẳng underlay. SSH, Ansible, Prometheus đi underlay nên không bị trễ hoặc chặn khi phân vùng. |
| F4 | KeyDB bản phát hành cuối là 6.3.4; cộng đồng ghi nhận không còn commit từ 2024 và có ý kiến coi dự án đã bị bỏ. KeyDB thừa hưởng CVE-2025-21605 từ Redis (client không đọc output làm phình bộ nhớ). | Dùng 6.3.4, đặt `client-output-buffer-limit` cho client thường, bật `requirepass`. Thêm **Valkey** làm baseline so sánh, vì đây là lựa chọn thay thế thực tế nếu kết luận bất lợi cho KeyDB. |
| F5 | KeyDB active-replica cho phép ghi ở mọi node; khi đứt kết nối các master vẫn nhận ghi, mỗi lần ghi gắn timestamp và bản mới nhất thắng khi nối lại. Multi-master cho mỗi node làm replica của tất cả node còn lại. Có báo cáo thực tế về lỗi khi tăng giá trị (increment) ở chế độ này. | Đây chính là giả thuyết cần đo ở câu hỏi 2 và 5: LWW làm mất cập nhật bộ đếm. PoC phải có chế độ multi-writer để chứng minh, và chế độ single-writer để so sánh. |
| F6 | Kafka 4.x chỉ chạy KRaft (bỏ ZooKeeper); bản mới nhất 4.4.0 (10/2026). | Kafka 4.3.x hoặc 4.4.0, KRaft combined mode. ZooKeeper vẫn được dựng riêng để giữ lease/epoch như tech bundle của UPI. |
| F7 | Cassandra 5.0 là bản GA mới nhất (phát hành gần nhất 04/2026). | Một cluster Cassandra 5.0 trải 3 DC, `NetworkTopologyStrategy`. |

## Kiến trúc tổng thể và topology 3 DC

Ba site đóng vai ba DC của UPI. Tên trung lập để không gắn với site Ấn Độ cụ thể:

| Site PoC | Hạ tầng | Vai trò trong PoC |
| --- | --- | --- |
| DC-SG | SJC: `app-sg`, `data-sg` (compute host riêng) | Đặt load generator, verifier và tầng quan sát |
| DC-HAN | SJC: `app-han`, `data-han` (compute host riêng) | Site thứ hai |
| DC-HL | SJC: `app-hl`, `data-hl` (compute host riêng) | Site thứ ba |

Ba site đặt trên ba compute host khác nhau (anti-affinity) để kịch bản mất site không kéo theo site khác và các site không tranh CPU với nhau. Tên site giữ như bản kế hoạch trước để dễ đối chiếu, không phản ánh vị trí địa lý thật.

&#91;embedded content: topology PoC · 3 site, 7 lớp mỗi site\]

Mỗi site chạy đủ các lớp; KeyDB là đối tượng chính được đo. Ngân hàng được gán home DC theo bảng cấu hình (ví dụ BANK01–BANK04 home DC-SG, BANK05–BANK08 home DC-HAN, BANK09–BANK12 home DC-HL). Request vào bất kỳ site nào, gateway chuyển về home DC của ngân hàng trả tiền qua mesh WireGuard. Toàn bộ dữ liệu test là giả lập, không dùng dữ liệu khách hàng thật.

## Mạng liên DC và giả lập độ trễ

### Đường kết nối

WireGuard chạy trực tiếp trên cả 6 VM, không có VM gateway riêng. Trên mỗi VM có **một interface cho mỗi site đầu xa** (ví dụ trên `app-sg` và `data-sg` có `wg-han` và `wg-hl`), mỗi interface có 2 peer là `app` và `data` của site đó. Nhờ vậy netem áp theo từng cặp site mà không cần bộ lọc theo địa chỉ.

- Underlay: IP nội bộ SJC của 6 VM. Interface hướng tới site R lắng nghe UDP `51820 + index(R)` (SG=1, HAN=2, HL=3), nên chỉ cần mở UDP 51821–51823 giữa 6 VM.
- Overlay (đổi theo quy hoạch IP của MDP, tránh trùng dải của PSS): DC-SG `10.99.1.0/24`, DC-HAN `10.99.2.0/24`, DC-HL `10.99.3.0/24`; `app` là `.10`, `data` là `.20`. IP overlay gắn trên dummy interface `ovl0`; route tới site xa đi qua `wg-<site>` với `src` là IP overlay; route tới VM cùng site đi thẳng qua underlay (không bị netem).
- Mọi kết nối của ứng dụng (KeyDB mesh, MM2, Cassandra, ZooKeeper, Envoy chuyển về home DC) **bind và quảng bá IP overlay**. Kết nối nào đi bằng IP underlay sẽ không bị cộng trễ và làm sai số đo.
- WireGuard MTU 1420. Private key sinh trên từng VM (`/etc/wireguard/private.key`, quyền 0600) bởi Ansible, không rời VM, không nằm trong repo.

Triển khai bằng `ansible/wireguard.yml` (xem `ansible/README.md`).

### Hồ sơ độ trễ

Trong SJC, RTT nền dưới 1 ms nên mọi hồ sơ đều đạt được chính xác bằng netem.

| Hồ sơ | Cấu hình | Mục đích |
| --- | --- | --- |
| L0 nền | Không netem (RTT < 1 ms) | Baseline hành vi khi không có WAN |
| L1 giống UPI | RTT SG–HAN 25 ms, SG–HL 30 ms, HAN–HL 20 ms | Mô phỏng 3 DC cách nhau vài trăm km |
| L2 cận trên | Cả 3 cặp 40 ms | Cận trên dải 20–40 ms của UPI; xem lag và latency co giãn theo RTT thế nào |
| L3 suy giảm | L1 + jitter ±5 ms, mất gói 0,5 %, xen các đợt tăng RTT 100 ms trong 30 giây | Kiểm tra replication backlog, full resync, timeout |
| L4 phân vùng | iptables DROP gói WireGuard giữa hai site (đi kèm L0–L3) | Split-brain, failover |

Phase A (1 VM, docker-compose 3 site giả) không còn bắt buộc vì 6 VM trên SJC đã cho số liệu sạch. Có thể giữ làm môi trường thử nhanh cho app và verifier trong P2.

### Cách áp netem

Áp netem trên interface WireGuard ở **cả hai đầu**, mỗi chiều bằng một nửa RTT mục tiêu, `limit 100000`. Đóng gói trong Ansible role `latency_profile` (thư mục `ansible/`), cài lên mỗi VM công cụ `latency-profile`:

```bash
# Chuyển hồ sơ cho cả 6 VM bằng một lệnh, ghi thời điểm vào runs/latency-events.log và annotation Grafana
ansible-playbook latency.yml -e latency_profile=L1
ansible-playbook check_latency.yml -e latency_profile=L1                    # kiểm chứng RTT ±3 ms

ansible-playbook latency.yml -e latency_profile=L1 -e partition_site=han      # L4, T7: cô lập DC-HAN
ansible-playbook latency.yml -e latency_profile=L1 -e partition_pairs=sg-han  # L4, T8: chỉ cắt SG<->HAN
ansible-playbook latency_spike.yml -e spike_pair=sg-hl -e spike_ms=100 -e spike_seconds=30   # đợt tăng của L3

# Trên một VM (ví dụ app-sg), lệnh tương đương mà công cụ chạy:
tc qdisc replace dev wg-han root netem delay 12.5ms limit 100000
tc qdisc replace dev wg-hl  root netem delay 15ms   limit 100000
```

### Đo và đồng bộ thời gian

- RTT liên tục mỗi cặp site: blackbox exporter (ICMP và TCP tới cổng KeyDB), vẽ cùng dashboard với lag.
- Băng thông: `iperf3` qua overlay mỗi cặp trước khi test tải, đảm bảo WireGuard và mạng SJC không nghẽn làm sai số đo.
- Thời gian: cả 6 VM dùng chrony trỏ cùng NTP nội bộ SJC; giám sát offset. Độ lệch đồng hồ ảnh hưởng trực tiếp tới LWW của KeyDB và tới phép đo lag một chiều; trong cùng SJC độ lệch nhỏ hơn nhiều so với 3 site thật. Khi cần, có thể cố ý lệch đồng hồ một site để quan sát ảnh hưởng tới LWW.

## Cấu hình từng lớp

Hệ điều hành: Ubuntu 24.04 LTS cho cả 6 VM. Toàn bộ cài đặt bằng Ansible (`ansible/site.yml`); mỗi thành phần chạy bằng Docker Compose với host network (bind IP overlay), image và port khai báo ở `ansible/inventory/group_vars/all.yml`. Mật khẩu (KeyDB, Grafana, `ADMIN_TOKEN`) sinh ngẫu nhiên trên VM `data-sg` và chép sang `/etc/poc/secrets/` của mọi VM; không ghi vào inventory hay repo.

| Lớp | Phần mềm | VM | Cấu hình chính |
| --- | --- | --- | --- |
| Load balancer | HAProxy | `app` | Cổng 8080 cho client, cổng nội bộ 9443 cho request chuyển từ site khác; health check PU mỗi 1 s |
| API gateway | Envoy | `app` | Route theo header `x-remitter-bank` → PU cục bộ hoặc HAProxy nội bộ của home DC (qua overlay); bảng route sinh từ `home_dc_map` bằng Ansible template; header `x-forwarded-dc` chặn chuyển tiếp vòng; chế độ "không route" cho kịch bản multi-writer |
| Processing unit | App giả lập (tab Spec) | `app`, 1 instance | Go (tab Spec); lắng nghe port 8090 (HAProxy 9443 và Envoy trỏ tới) |
| Bank simulator | App giả lập + PostgreSQL | `app` | Mỗi ngân hàng chạy tại home site của nó |
| KeyDB | KeyDB 6.3.4 | `data`, 1 node trong mesh | Xem cấu hình bên dưới |
| Kafka | Kafka 4.4.0, KRaft combined | `data`, 1 broker | RF=1 trong site; producer `acks=all` + idempotence; MirrorMaker 2 chạy trên `data` của site đích |
| Cassandra | Cassandra 5.0.6, JDK 17 | `data`, 1 node | `GossipingPropertyFileSnitch`, DC `dc_sg`/`dc_han`/`dc_hl`, RF 1 mỗi DC |
| ZooKeeper | ZooKeeper 3.9.4 | `data`, 1 node | Ensemble 3 node trải 3 site, chịu mất 1 site; `tickTime` 2 s, `initLimit` 20, `syncLimit` 10; metrics Prometheus port 7070 (7000 là storage port của Cassandra) |

### KeyDB

```conf
# kdb-1 tại DC-SG: master của mesh, peer với kdb-1 của hai site còn lại
active-replica yes
multi-master yes
bind 10.99.1.20 127.0.0.1     # IP overlay, để replication đi qua wg-* và chịu netem
replicaof 10.99.2.20 6379     # kdb-1 DC-HAN (overlay)
replicaof 10.99.3.20 6379     # kdb-1 DC-HL (overlay)
server-threads 4
appendonly yes
appendfsync everysec          # so sánh với "always" trong kịch bản RPO
repl-backlog-size 1gb         # đủ lớn để đứt WAN vài phút không phải full sync
repl-timeout 60
client-output-buffer-limit replica 1gb 512mb 60
client-output-buffer-limit normal 256mb 128mb 60   # giảm thiểu CVE-2025-21605
requirepass ${KEYDB_PASSWORD}
masterauth ${KEYDB_PASSWORD}
```

Mỗi site chỉ có 1 node KeyDB trong mesh. Cho kịch bản T6 rút gọn, chạy thêm một process KeyDB thứ hai trên cùng VM `data` (cổng 6380) làm replica của 6379; kill 6379, promote 6380 bằng `REPLICAOF NO ONE`, đo dữ liệu mất và xem node mới có tham gia lại mesh liên site không.

**Nhánh so sánh với Valkey (tùy chọn):** chạy luân phiên trên cùng VM `data` (dừng KeyDB khi chạy Valkey). Mỗi site một Valkey, **không** replicate liên site; trạng thái liên site đi qua Kafka. So sánh với KeyDB mesh về độ đúng, độ phức tạp vận hành và RPO khi failover.

### Kafka và MirrorMaker 2

| Topic | Partition, key | Luồng MM2 |
| --- | --- | --- |
| `txn.completed` | 12, key = remitter bank | Mọi site → DC-SG (nơi chạy URCS giả lập và verifier) |
| `credit.events` | 12, key = beneficiary bank | Mọi site → mọi site; consumer ở home DC chỉ áp sự kiện của ngân hàng mình sở hữu |
| `probe.lag` | 3 | Mọi site → mọi site; đo lag MM2 |

### Cassandra

Keyspace `upi_poc` với `{'dc_sg': 1, 'dc_han': 1, 'dc_hl': 1}`. Với RF 1 mỗi DC, `LOCAL_QUORUM` tương đương ghi 1 node cục bộ, còn `EACH_QUORUM` vẫn phải chờ cả 3 DC, nên vẫn đo được chi phí latency WAN của từng consistency level (T11). Bảng `completed_txn` dùng TWCS và TTL 7 ngày cho dữ liệu test.

## Sizing và danh sách VM

Hồ sơ được chọn: **6 VM, mỗi site 2 VM** (`app` và `data`). Mục tiêu tải hạ về mức PSS: 500–750 TPS tổng. PoC đo tính đúng và replication lag, nên không cần HA trong từng site.

| VM | Vai trò | Flavor SJC (tương đương) | vCPU / RAM | Đĩa |
| --- | --- | --- | --- | --- |
| `app-sg` | HAProxy, Envoy, PU, bank-sim, loadgen-agent, lag-probe, WireGuard; thêm Prometheus, Grafana, Tempo, urcs-sim | 4 vCPU / 16 GiB | 4 / 16 GiB | 100 GB SSD |
| `app-han`, `app-hl` | HAProxy, Envoy, PU, bank-sim, loadgen-agent, lag-probe, WireGuard, Prometheus agent | 4 vCPU / 8 GiB | 4 / 8 GiB | 50 GB SSD |
| `data-sg`, `data-han`, `data-hl` | KeyDB, Kafka (KRaft combined), Cassandra, ZooKeeper, MirrorMaker 2, WireGuard | 8 vCPU / 32 GiB | 8 / 32 GiB | 2 volume SSD 100 GB, tối thiểu 3.000 IOPS: một cho Kafka, một cho Cassandra (tránh tranh IO) |

`ctl` và verifier chạy trên máy quản trị (hoặc trên `app-sg`), không cần VM riêng.

### Phân bổ bộ nhớ trên VM `data` (32 GiB)

| Thành phần | Bộ nhớ | Ghi chú |
| --- | --- | --- |
| Cassandra | heap 6 GB + khoảng 2 GB off-heap |  |
| Kafka | heap 2 GB | Phần còn lại dùng page cache |
| KeyDB | `maxmemory 4gb` | Chừa thêm khoảng 4 GB cho fork khi rewrite AOF |
| ZooKeeper | heap 1 GB |  |
| Hệ điều hành và page cache | phần còn lại (khoảng 12 GB) |  |

Dùng systemd giới hạn tài nguyên để KeyDB không bị Cassandra hoặc Kafka chiếm CPU: `CPUWeight` cao cho KeyDB, `CPUQuota` cho Cassandra và Kafka. Theo dõi CPU steal và load trên dashboard.

### Yêu cầu với môi trường SJC

SJC là Rackspace OpenStack Flex, region SJC3. 6 VM, mạng, security group và volume được dựng bằng Terraform (`terraform/`, xem `terraform/README.md`): Ubuntu 24.04, `app-sg` gp.0.4.16, `app-han`/`app-hl` gp.0.4.8, `data-*` gp.0.8.32 kèm 2 volume 100 GB loại Performance. Không gán floating IP; Ansible đi qua `deployer` (ProxyJump).

- 6 VM theo bảng trên, mỗi site một compute host riêng (anti-affinity); tránh over-commit CPU trên host chứa VM `data`.
- Quyền root trên VM; kernel có `sch_netem` (Rocky 9: gói `kernel-modules-extra`), `iptables`, WireGuard.
- Mở UDP 51821–51823 giữa 6 VM; SSH từ máy chạy Ansible.
- Môi trường tách khỏi production; chỉ dữ liệu giả lập. Nếu SJC dùng chung hạ tầng với hệ thống thanh toán thật, cần Security/Compliance xác nhận trước khi dựng.

### Giới hạn của hồ sơ 6 VM

- Các thành phần chia CPU trên cùng VM, nên latency tuyệt đối có nhiễu. Dùng kết quả latency để **so sánh tương đối** giữa các chế độ và hồ sơ độ trễ, không dùng làm con số năng lực.
- KeyDB, Kafka, Cassandra không có HA trong site; T6 chỉ chạy bản rút gọn (xem mục Kịch bản kiểm thử).
- Độ trễ là giả lập: kết quả phản ánh hành vi của KeyDB, Kafka, Cassandra dưới RTT đã đặt, không phản ánh đặc tính đường WAN thật. Nếu sau này cần số đo WAN thật, dùng lại cùng bộ Ansible trên 3 site địa lý (bản kế hoạch `Kế hoạch triển khai.v1-aws-vnpt.md`).

## Kịch bản kiểm thử và tiêu chí đạt

Mỗi kịch bản chạy ở chế độ app tương ứng (tab Spec: chế độ `multi-writer`, `single-writer`, `single-writer-wait`) và hồ sơ độ trễ ghi rõ. Mỗi lần chạy kết thúc bằng verifier kiểm tra các bất biến I1–I5 (tab Spec, mục Verifier).

| ID | Kịch bản | Cách làm | Số đo chính | Kỳ vọng hoặc tiêu chí |
| --- | --- | --- | --- | --- |
| T1 | Kiểm chứng mạng giả lập | `check_latency.yml` ở L0, L1, L2; `iperf3` qua overlay từng cặp; ping liên tục 1 giờ ở L1 | RTT p50/p99 so với mục tiêu, băng thông tunnel | RTT lệch không quá 3 ms so với hồ sơ; băng thông đủ cho tải T10 |
| T2 | Replication lag KeyDB | Lag probe ở 0 / 500 / 1.500 / 3.000 TPS × L0, L1, L2 (L2 = 40 ms đều) | Lag p50/p99/max từng cặp | Lag gần RTT/2 ở tải thấp; ghi nhận ngưỡng tải làm lag tăng đột biến |
| T3 | Multi-writer cùng key | Chế độ `multi-writer`, cả 3 site cùng giữ hạn mức trên cùng các ngân hàng trong 10 phút | Tỷ lệ lost update (I1), số lần vượt hạn mức (I3) | Kỳ vọng **có** lost update; chứng minh bằng số cho rủi ro đã nêu khi review |
| T4 | Single-writer theo home DC | Chế độ `single-writer`, cùng tải T3 | I1–I5, latency thêm do chuyển request về home DC | 0 vi phạm I1–I5; latency thêm khoảng 1 RTT với request vào sai site |
| T5 | Chuyển tiền khác home DC | Tỷ lệ 70 % giao dịch có remitter và beneficiary khác home DC | Lag áp credit qua MM2, Net Debit cuối so với sổ cái | Sau khi xả hết hàng đợi, I1 đúng cho cả bên nhận |
| T6 | Mất node KeyDB trong một site | Kill `kdb-1` ở home site khi đang tải; Sentinel promote `kdb-2`; chạy với và không với `WAIT 1` | Số bản ghi mất, thời gian promote, node mới có vào lại mesh không | Với `WAIT 1`: 0 Txn ID bị mất |
| T7 | Mất trọn một site | L4 cô lập DC-HAN khi đang tải; DC-SG nhận quyền ghi BANK05–08 (tăng epoch); sau đó mở lại DC-HAN mà không dừng PU của nó | RPO (số lần giữ hạn mức mất), RTO, số lệnh ghi bị chặn `FENCED` | Không có lệnh ghi nào của DC-HAN được chấp nhận sau khi đổi epoch; không vượt hạn mức khi bật hạn mức tạm |
| T8 | Split-brain hai site | Chặn riêng SG ↔ HAN trong 5 phút, cả hai vẫn thấy HL; chạy cả hai chế độ | Dữ liệu phân kỳ, kết quả hợp nhất sau khi nối lại | Mô tả được hành vi LWW thực tế; single-writer không phân kỳ |
| T9 | Mạng suy giảm | L3 trong 30 phút ở 1.500 TPS | Lag, `sync_full`, timeout, lỗi giao dịch | Không có full resync với `repl-backlog-size` 1 GB |
| T10 | Ngân hàng nóng | Phân bố Zipf, một ngân hàng chiếm 40 % tải; tăng TPS đến khi p99 > 200 ms hoặc có lỗi | TPS tối đa của một writer | Có con số trần cho một writer |
| T11 | Kafka và Cassandra trên WAN | Đổi consistency level (`LOCAL_QUORUM`, `EACH_QUORUM`, `SERIAL`, `LOCAL_SERIAL`); đo lag MM2 | Latency ghi theo CL, lag MM2 | Bảng chi phí latency của từng lựa chọn |
| T12 | Soak | 24 giờ ở 60 % TPS tối đa của T10, hồ sơ L1 | Bộ nhớ, lag, I1–I5 | 0 vi phạm; không rò bộ nhớ |
| T13 | Nhánh Valkey (tùy chọn) | Lặp T4, T7 với nhánh Valkey | Như T4, T7 | So sánh để chốt khuyến nghị công nghệ |

Giới hạn với hồ sơ 6 VM: **T6** chạy bản rút gọn (2 process KeyDB trên cùng VM). **T10** chỉ cho kết quả so sánh tương đối giữa các chế độ, vì các thành phần chia CPU. Các kịch bản còn lại giữ nguyên giá trị.

**Kết luận PoC** được coi là đủ khi trả lời được 7 câu hỏi ở đầu tài liệu bằng số đo từ T2–T12, kèm khuyến nghị cho PSS.

## Observability và thu thập số liệu

Prometheus và Grafana chạy trên `app-sg`, scrape mọi VM qua **underlay**: phân vùng WireGuard (L4) không làm mất số liệu, nên không cần Prometheus agent ở hai site còn lại. RTT từng cặp site đo bằng blackbox exporter đặt trên `app` mỗi site, probe IP overlay (chịu netem). Tempo (trace) dựng khi app sẵn sàng. Metric JMX của Cassandra chưa thu; latency theo CL lấy từ metric phía app.

| Nguồn | Công cụ | Số liệu then chốt |
| --- | --- | --- |
| Host | node\_exporter | CPU, steal time, mạng, đĩa |
| Mạng | blackbox\_exporter | RTT ICMP/TCP từng cặp site, mất gói |
| KeyDB | redis\_exporter | `master_repl_offset` từng peer, `sync_full`, `sync_partial_ok`, bộ nhớ, client bị chặn |
| Kafka | JMX exporter + MM2 metrics | Under-replicated partitions, request latency, `replication-latency-ms` của MM2 |
| Cassandra | JMX exporter | Write/read latency theo CL, hints tồn đọng, dropped mutations |
| ZooKeeper | metrics provider có sẵn | Độ trễ, số lần bầu leader, phiên hết hạn |
| App | Micrometer + OpenTelemetry | Các metric định nghĩa ở tab Spec; trace mỗi giao dịch, span mỗi bước |

Dashboard Grafana cần dựng trước khi chạy test:

1. **WAN**: RTT và mất gói từng cặp, kèm annotation mỗi lần đổi hồ sơ độ trễ.
2. **Replication**: lag KeyDB từng cặp (từ lag probe), chênh lệch `master_repl_offset`, lag MM2.
3. **Giao dịch**: TPS, latency p50/p99/p999 theo site vào và theo home DC, phân loại kết quả.
4. **Bất biến**: số vi phạm I1–I5 theo thời gian (verifier chạy định kỳ 1 phút và lúc kết thúc).
5. **Failover**: epoch hiện tại từng ngân hàng, số lệnh bị `FENCED`, số giao dịch đang ở trạng thái chưa rõ.

Mỗi lượt test lưu một bộ hồ sơ: commit ID của app và Ansible, hồ sơ độ trễ, chế độ app, cấu hình tải, snapshot dashboard và kết quả verifier (JSON). Tên lượt chạy theo dạng `T4-L1-single-writer-1500tps-20261215-01`.

## Lộ trình triển khai

Tổng khoảng 7–8 tuần; phần app (P2) do agent khác viết, chạy song song từ tuần đầu.

| Phase | Thời lượng | Việc chính | Đầu ra và điều kiện qua phase |
| --- | --- | --- | --- |
| P0 Chuẩn bị | 3–5 ngày | `terraform apply` 6 VM trên SJC3 (server group anti-affinity), mở UDP 51821–51823, chốt quy hoạch IP overlay; tạo repo IaC; dựng kho secret; xác nhận cách ly với production | 6 VM truy cập được bằng Ansible |
| P1 Hạ tầng và mạng | 1 tuần | Chạy `wireguard.yml`, `latency.yml`, `check_latency.yml` (T1); song song viết Ansible roles: `keydb`, `kafka`, `cassandra`, `zookeeper`, `haproxy_envoy`, `monitoring` | Mesh chạy, RTT L1/L2 kiểm chứng bằng `check_latency.yml`; dashboard WAN có số liệu |
| P2 App giả lập | 2–3 tuần (song song) | Viết theo tab Spec; unit test Lua script, integration test bằng Testcontainers | Image container và tài liệu chạy; qua tiêu chí nghiệm thu trong Spec |
| P3 Chạy thử | 1 tuần | Cài app lên 6 VM; T2–T8 trên hồ sơ L1; sửa script, verifier, dashboard | Verifier bắt được lost update ở T3 và báo 0 vi phạm ở T4: **điều kiện bắt buộc** trước khi sang P4 |
| P4 Đo đầy đủ | 2 tuần | T2–T12 (và T13 nếu làm nhánh Valkey) trên L0–L4 | Bộ hồ sơ kết quả cho từng lượt chạy |
| P5 Báo cáo | 0,5–1 tuần | Tổng hợp, so sánh với PSS, khuyến nghị; trả VM | Báo cáo PoC; trình bày cho team Cloud Infra |

## Rủi ro và giả định cần xác minh

| Rủi ro hoặc giả định | Ảnh hưởng | Cách xử lý |
| --- | --- | --- |
| Độ trễ giả lập khác WAN thật (không có nghẽn, định tuyến, mất gói tự nhiên) | Kết quả lạc quan hơn thực tế ở các kịch bản suy giảm | Hồ sơ L3 có jitter, mất gói, spike; báo cáo ghi rõ giới hạn; nếu cần, lặp lại các kịch bản chính trên 3 site địa lý |
| Ứng dụng kết nối liên site bằng IP underlay thay vì overlay | Lưu lượng đó không bị cộng trễ, số đo sai | Cấu hình bind và advertise theo IP overlay; `check_latency.yml` và dashboard so sánh RTT KeyDB (blackbox TCP qua overlay) với hồ sơ |
| VM các site dùng chung compute host hoặc host bị over-commit | Mất site không độc lập, latency nhiễu do tranh CPU | Anti-affinity theo site; theo dõi CPU steal trên dashboard |
| KeyDB không còn được bảo trì, có CVE chưa vá | Kết quả chỉ có giá trị tham khảo cho lựa chọn công nghệ | Giới hạn mạng truy cập, đặt output buffer limit; chạy nhánh Valkey để có phương án thay thế |
| Lệch đồng hồ giữa các VM | Sai số đo lag một chiều, ảnh hưởng kết quả LWW | Chrony cùng NTP nội bộ, giám sát offset; lag probe dùng thêm phép đo vòng (không phụ thuộc đồng hồ) |
| netem `limit` quá nhỏ hoặc băng thông tunnel không đủ | Drop gói giả tạo, lag tăng không do KeyDB | `limit 100000`; `iperf3` trước mỗi lượt; theo dõi drop của qdisc (`tc -s qdisc`) và băng thông tunnel trên dashboard |
| netem trên host ảnh hưởng CPU ở tải cao | Sai lệch latency | So sánh latency có và không có netem ở cặp nội bộ; dùng instance đủ lớn cho node tải nặng |
| Lẫn dữ liệu thật vào môi trường test | Vi phạm chính sách bảo mật | Chỉ dùng mã ngân hàng, tài khoản, số tiền giả lập; không kết nối hệ thống production |

## Nguồn tham khảo

- [Linux `tc-netem(8)`](https://man7.org/linux/man-pages/man8/tc-netem.8.html)
- [WireGuard: wg-quick(8)](https://man7.org/linux/man-pages/man8/wg-quick.8.html)
- [KeyDB: Active Replication](https://github.com/Snapchat/KeyDB/wiki/Active-Replication)
- [KeyDB: Multi-master](https://docs.keydb.dev/docs/multi-master)
- [KeyDB releases](https://github-redirect.dependabot.com/Snapchat/KeyDB/releases)
- [KeyDB issue: CVE-2025-21605](https://github.com/Snapchat/KeyDB/issues/961)
- [Palark: kinh nghiệm KeyDB multi-master và active replica](https://palark.com/blog/keydb-multi-master-and-active-replica/)
- [Apache Kafka 4.4.0 release](https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/)
- [Apache Cassandra downloads](https://cassandra.staged.apache.org/download/)
