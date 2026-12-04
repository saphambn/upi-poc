# PoC KeyDB multi-DC (mô phỏng UPI HLD)

Dec 4, 2026 · @Sa Pham Dang

## Mục tiêu và câu hỏi PoC cần trả lời

PoC dựng lại đủ các lớp trong HLD của UPI switch (load balancer, API gateway, processing unit, KeyDB, Kafka, Cassandra) trên 3 site cách xa nhau, để đo bằng số liệu thực những điểm đã nêu khi review thiết kế. Trọng tâm là KeyDB giữ Net Debit, Txn ID và in-flight state khi replication phải đi qua đường WAN 20–40 ms. Kết quả dùng để so sánh với PSS hiện tại và làm cơ sở cho quyết định có áp dụng mô hình active-active cho hệ thống của MDP hay không.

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
| F1 | AWS Local Zone Hanoi (`ap-southeast-1-han-1a`) GA từ 19/06/2026, region cha là Singapore. Có EC2 C7i/M7i/R7i, EBS gp3/gp2/io1/st1/sc1 kèm local snapshot, S3 One Zone-IA. Thông báo ra mắt không liệt kê ELB. AWS Direct Connect đã có ở Hà Nội. | Chọn instance trong 3 họ C7i/M7i/R7i. Dùng HAProxy trên EC2 làm load balancer ở cả 3 site cho đồng nhất (kiểm tra lại danh sách dịch vụ trong console khi opt-in). |
| F2 | Local Zone Hanoi và VNPT Hòa Lạc cùng vùng Hà Nội (cách nhau khoảng 30 km), còn Singapore cách Hà Nội trên 2.000 km. | Độ trễ tự nhiên **bất đối xứng**: hai chặng dài (SG–HAN, SG–HL) có thể 30–45 ms, một chặng ngắn (HAN–HL) chỉ vài ms. Số thực phải đo ở Phase 0. Chặng ngắn cần netem để đạt mục tiêu 20–30 ms; chặng dài không giảm được. |
| F3 | Kết nối VPN do AWS quản lý gắn với VPC ở region cha. | Lưu lượng VNPT → Local Zone qua AWS VPN có thể đi vòng qua Singapore. Dùng **WireGuard tự quản** giữa các gateway VM có IP public để kiểm soát đường đi (cần xác minh Local Zone Hanoi có internet egress tại chỗ). |
| F4 | KeyDB bản phát hành cuối là 6.3.4; cộng đồng ghi nhận không còn commit từ 2024 và có ý kiến coi dự án đã bị bỏ. KeyDB thừa hưởng CVE-2025-21605 từ Redis (client không đọc output làm phình bộ nhớ). | Dùng 6.3.4, đặt `client-output-buffer-limit` cho client thường, bật `requirepass`. Thêm **Valkey** làm baseline so sánh, vì đây là lựa chọn thay thế thực tế nếu kết luận bất lợi cho KeyDB. |
| F5 | KeyDB active-replica cho phép ghi ở mọi node; khi đứt kết nối các master vẫn nhận ghi, mỗi lần ghi gắn timestamp và bản mới nhất thắng khi nối lại. Multi-master cho mỗi node làm replica của tất cả node còn lại. Có báo cáo thực tế về lỗi khi tăng giá trị (increment) ở chế độ này. | Đây chính là giả thuyết cần đo ở câu hỏi 2 và 5: LWW làm mất cập nhật bộ đếm. PoC phải có chế độ multi-writer để chứng minh, và chế độ single-writer để so sánh. |
| F6 | Kafka 4.x chỉ chạy KRaft (bỏ ZooKeeper); bản mới nhất 4.4.0 (10/2026). | Kafka 4.3.x hoặc 4.4.0, KRaft combined mode. ZooKeeper vẫn được dựng riêng để giữ lease/epoch như tech bundle của UPI. |
| F7 | Cassandra 5.0 là bản GA mới nhất (phát hành gần nhất 04/2026). | Một cluster Cassandra 5.0 trải 3 DC, `NetworkTopologyStrategy`. |

## Kiến trúc tổng thể và topology 3 DC

Ba site đóng vai ba DC của UPI. Tên trung lập để không gắn với site Ấn Độ cụ thể:

| Site PoC | Hạ tầng | Vai trò trong PoC |
| --- | --- | --- |
| DC-SG | AWS ap-southeast-1 (Singapore), một AZ | Site xa nhất; đặt load generator, verifier và tầng quan sát |
| DC-HAN | AWS Local Zone Hanoi (`ap-southeast-1-han-1a`), subnet mở rộng từ VPC Singapore | Site thứ hai; có độ trễ tự nhiên ngắn tới DC-HL |
| DC-HL | VNPT Hòa Lạc (VM trên hạ tầng VNPT) | Site thứ ba; kiểm tra khả năng chạy trên hạ tầng ngoài AWS |

&#91;embedded content: topology PoC · 3 site, 7 lớp mỗi site\]

Mỗi site chạy đủ các lớp; KeyDB là đối tượng chính được đo. Ngân hàng được gán home DC theo bảng cấu hình (ví dụ BANK01–BANK04 home DC-SG, BANK05–BANK08 home DC-HAN, BANK09–BANK12 home DC-HL). Request vào bất kỳ site nào, gateway chuyển về home DC của ngân hàng trả tiền qua mesh WireGuard. Toàn bộ dữ liệu test là giả lập, không dùng dữ liệu khách hàng thật.

## Mạng liên DC và giả lập độ trễ

### Đường kết nối

WireGuard chạy trực tiếp trên cả 6 VM, không có VM gateway riêng. Trên mỗi VM có **một interface cho mỗi site đầu xa** (ví dụ trên `app-sg` và `data-sg` có `wg-han` và `wg-hl`), mỗi interface có 2 peer là `app` và `data` của site đó. Nhờ vậy netem áp theo từng cặp site mà không cần bộ lọc theo địa chỉ.

| Cặp site | Endpoint underlay | Ghi chú |
| --- | --- | --- |
| DC-SG ↔ DC-HAN | IP private trong cùng VPC (subnet Local Zone thuộc VPC Singapore) | Đi backbone AWS, không ra Internet |
| DC-SG ↔ DC-HL | IP public của VM AWS ↔ IP public của VM VNPT | Security group chỉ mở UDP 51820 cho IP của peer |
| DC-HAN ↔ DC-HL | IP public của VM trong Local Zone ↔ IP public của VM VNPT | Cần xác nhận ở P0 rằng Local Zone cấp được IP public và egress tại chỗ |

Địa chỉ overlay (đổi theo quy hoạch IP của MDP, tránh trùng dải của PSS): DC-SG `10.99.1.0/24`, DC-HAN `10.99.2.0/24`, DC-HL `10.99.3.0/24`; `app` là `.10`, `data` là `.20`. Mọi kết nối liên site của ứng dụng (KeyDB mesh, MM2, Cassandra, ZooKeeper, Envoy chuyển về home DC) dùng địa chỉ overlay; trong cùng site, hai VM nói chuyện qua mạng nội bộ. WireGuard MTU 1420; private key lưu trong Secrets Manager hoặc Vault, không đặt trong repo.

### Hồ sơ độ trễ

netem chỉ **cộng thêm** độ trễ, không giảm được. Vì vậy cần đo độ trễ tự nhiên trước (L0), rồi mới đặt các hồ sơ còn lại.

| Hồ sơ | Cấu hình | Mục đích |
| --- | --- | --- |
| L0 tự nhiên | Không netem | Biết RTT thật từng cặp, làm sàn cho các hồ sơ khác |
| L1 giống UPI | RTT mục tiêu SG–HAN 25 ms, SG–HL 30 ms, HAN–HL 20 ms | Mô phỏng 3 DC cách nhau vài trăm km. Chỉ đạt được ở cặp có RTT tự nhiên thấp hơn mục tiêu |
| L2 cân bằng | Cả 3 cặp bằng RTT tự nhiên lớn nhất + 5 ms | Loại bỏ bất đối xứng để so sánh công bằng giữa các site |
| L3 suy giảm | L1 hoặc L2 + jitter ±5 ms, mất gói 0,5 %, xen các đợt tăng 100 ms trong 30 giây | Kiểm tra replication backlog, full resync, timeout |
| L4 phân vùng | `iptables` chặn toàn bộ lưu lượng giữa hai site | Split-brain, failover |

**Phase A chạy trên 1 VM:** bản docker-compose 3 site giả, `tc` chèn chính xác 20/25/30 ms giữa các mạng Docker. Cách này cho số liệu sạch về hành vi KeyDB, không lẫn nhiễu Internet, và kiểm thử toàn bộ script, verifier trước khi dựng 6 VM thật (Phase B).

### Cách áp netem

Áp netem trên interface WireGuard của site đầu xa, mỗi chiều một nửa RTT mục tiêu trừ đi nửa RTT tự nhiên:

```bash
# Trên app-sg và data-sg: thêm 10 ms một chiều tới DC-HL
tc qdisc add dev wg-hl root netem delay 10ms 1ms distribution normal

# Chuyển sang hồ sơ L3 (thêm jitter và mất gói)
tc qdisc change dev wg-hl root netem delay 10ms 5ms distribution normal loss 0.5%

# L4: cắt hẳn liên lạc với DC-HL
ip link set wg-hl down
```

Đóng gói thành Ansible role `latency_profile` nhận tham số hồ sơ (L0–L4), để chuyển hồ sơ bằng một lệnh và ghi lại thời điểm chuyển làm annotation trên Grafana.

### Đo và đồng bộ thời gian

- RTT liên tục mỗi cặp site: blackbox exporter (ICMP và TCP tới cổng KeyDB), vẽ cùng dashboard với lag.
- Băng thông: `iperf3` mỗi cặp trước khi test tải, đảm bảo không nghẽn link làm sai số đo.
- Thời gian: chrony trỏ Amazon Time Sync (`169.254.169.123`) ở hai site AWS và NTP nội bộ ở VNPT; giám sát offset. Độ lệch đồng hồ ảnh hưởng trực tiếp tới LWW của KeyDB và tới phép đo lag một chiều.

## Cấu hình từng lớp

Hệ điều hành: chọn một bản cho cả 3 site (Rocky Linux 9 hoặc Ubuntu 24.04 LTS), tránh CentOS đã hết hỗ trợ. Toàn bộ cài đặt bằng Ansible; mật khẩu và key lấy từ Secrets Manager hoặc Vault qua biến môi trường, không ghi vào inventory hay repo.

| Lớp | Phần mềm | VM | Cấu hình chính |
| --- | --- | --- | --- |
| Load balancer | HAProxy | `app` | Cổng 8080 cho client, cổng nội bộ 9443 cho request chuyển từ site khác; health check PU mỗi 1 s |
| API gateway | Envoy | `app` | Route theo header `x-remitter-bank` → PU cục bộ hoặc HAProxy nội bộ của home DC (qua overlay); bảng route sinh từ `home_dc_map` bằng Ansible template; header `x-forwarded-dc` chặn chuyển tiếp vòng; chế độ "không route" cho kịch bản multi-writer |
| Processing unit | App giả lập (tab Spec) | `app`, 1 instance | Java 21; heap tối đa 2 GB |
| Bank simulator | App giả lập + PostgreSQL | `app` | Mỗi ngân hàng chạy tại home site của nó |
| KeyDB | KeyDB 6.3.4 | `data`, 1 node trong mesh | Xem cấu hình bên dưới |
| Kafka | Kafka 4.3.x hoặc 4.4.0, KRaft combined | `data`, 1 broker | RF=1 trong site; producer `acks=all` + idempotence; MirrorMaker 2 chạy trên `data` của site đích |
| Cassandra | Cassandra 5.0, JDK 17 | `data`, 1 node | `GossipingPropertyFileSnitch`, DC `dc_sg`/`dc_han`/`dc_hl`, RF 1 mỗi DC |
| ZooKeeper | ZooKeeper 3.9.x | `data`, 1 node | Ensemble 3 node trải 3 site, chịu mất 1 site; tăng `initLimit`, `syncLimit` cho RTT WAN |

### KeyDB

```conf
# kdb-1 tại DC-SG: master của mesh, peer với kdb-1 của hai site còn lại
active-replica yes
multi-master yes
replicaof 10.10.101.11 6379   # kdb-1 DC-HAN
replicaof 10.30.1.11 6379     # kdb-1 DC-HL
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

| VM | Vai trò | Loại AWS | vCPU / RAM | Đĩa |
| --- | --- | --- | --- | --- |
| `app-sg` | HAProxy, Envoy, PU, bank-sim, loadgen-agent, lag-probe, WireGuard; thêm Prometheus, Grafana, Tempo, urcs-sim | m7i.xlarge | 4 / 16 GiB | gp3 100 GB |
| `app-han`, `app-hl` | HAProxy, Envoy, PU, bank-sim, loadgen-agent, lag-probe, WireGuard, Prometheus agent | c7i.xlarge (VNPT: tương đương) | 4 / 8 GiB | gp3 50 GB |
| `data-sg`, `data-han`, `data-hl` | KeyDB, Kafka (KRaft combined), Cassandra, ZooKeeper, MirrorMaker 2, WireGuard | m7i.2xlarge (VNPT: tương đương) | 8 / 32 GiB | 2 volume gp3 100 GB, 3.000 IOPS: một cho Kafka, một cho Cassandra (tránh tranh IO) |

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

### Phase A: 1 VM

Một VM 16 vCPU / 64 GiB (ví dụ m7i.4xlarge, hoặc VM trên OpenStack nội bộ nếu còn tài nguyên) chạy bản docker-compose 3 site giả của app (xem tab Spec), chèn trễ bằng `tc` giữa các mạng Docker. Hủy sau khi xong Phase A.

### Giới hạn của hồ sơ 6 VM

- Các thành phần chia CPU trên cùng VM, nên latency tuyệt đối có nhiễu. Dùng kết quả latency để **so sánh tương đối** giữa các chế độ và hồ sơ độ trễ, không dùng làm con số năng lực.
- KeyDB, Kafka, Cassandra không có HA trong site; T6 chỉ chạy bản rút gọn (xem mục Kịch bản kiểm thử).
- Kiểm soát chi phí: dựng và hủy bằng Terraform theo từng đợt test, tắt VM ngoài giờ chạy, theo dõi phí truyền dữ liệu giữa Local Zone với region và phí egress Internet.

## Kịch bản kiểm thử và tiêu chí đạt

Mỗi kịch bản chạy ở chế độ app tương ứng (tab Spec: chế độ `multi-writer`, `single-writer`, `single-writer-wait`) và hồ sơ độ trễ ghi rõ. Mỗi lần chạy kết thúc bằng verifier kiểm tra các bất biến I1–I5 (tab Spec, mục Verifier).

| ID | Kịch bản | Cách làm | Số đo chính | Kỳ vọng hoặc tiêu chí |
| --- | --- | --- | --- | --- |
| T1 | Baseline mạng | L0; ping, TCP RTT, `iperf3` từng cặp trong 24 giờ | RTT p50/p99, jitter, băng thông | Có bảng RTT thật, quyết định tham số L1/L2 |
| T2 | Replication lag KeyDB | Lag probe ở 0 / 500 / 1.500 / 3.000 TPS × L0, L1, L2 | Lag p50/p99/max từng cặp | Lag gần RTT/2 ở tải thấp; ghi nhận ngưỡng tải làm lag tăng đột biến |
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

Prometheus, Grafana và Tempo chạy trên `app-sg` (hoặc remote write về Grafana sẵn có của team). `app` ở hai site còn lại chạy Prometheus agent remote write về trung tâm, giữ số liệu khi đứt WAN và đẩy bù khi nối lại.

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

Tổng khoảng 8–9 tuần; phần app (P2) do agent khác viết, chạy song song từ tuần đầu.

| Phase | Thời lượng | Việc chính | Đầu ra và điều kiện qua phase |
| --- | --- | --- | --- |
| P0 Chuẩn bị | 1 tuần | Opt-in Local Zone Hanoi, kiểm tra quota; xin 2 VM và IP public tại VNPT Hòa Lạc, mở UDP 51820; chốt quy hoạch IP; tạo repo IaC; dựng kho secret; ping thử giữa 3 site | Bảng RTT sơ bộ; xác nhận Local Zone có IP public và egress tại chỗ |
| P1 Lab 1 VM | 1 tuần | Dựng VM Phase A; chạy compose 3 site giả khi app sẵn sàng; song song viết Ansible roles: `keydb`, `kafka`, `cassandra`, `zookeeper`, `haproxy_envoy`, `wireguard`, `latency_profile`, `monitoring` | Lab chạy đủ các lớp, trễ 20/25/30 ms kiểm chứng bằng ping |
| P2 App giả lập | 2–3 tuần (song song) | Viết theo tab Spec; unit test Lua script, integration test bằng Testcontainers | Image container và tài liệu chạy; qua tiêu chí nghiệm thu trong Spec |
| P3 Chạy thử trên lab | 1 tuần | T2–T8 trên hồ sơ L1 chính xác; sửa script, verifier, dashboard | Verifier bắt được lost update ở T3 và báo 0 vi phạm ở T4: **điều kiện bắt buộc** trước khi sang P4 |
| P4 Triển khai 6 VM | 1 tuần | Terraform 4 VM AWS (DC-SG, DC-HAN); 2 VM tại VNPT; Ansible cài đặt; WireGuard mesh; chạy T1 trong 24 giờ | RTT thật từng cặp; chốt tham số L1/L2 |
| P5 Đo trên địa lý thật | 2 tuần | T2–T12 (và T13 nếu làm nhánh Valkey) | Bộ hồ sơ kết quả cho từng lượt chạy |
| P6 Báo cáo | 0,5–1 tuần | Tổng hợp, so sánh với PSS, khuyến nghị; hủy hạ tầng | Báo cáo PoC; trình bày cho team Cloud Infra |

## Rủi ro và giả định cần xác minh

| Rủi ro hoặc giả định | Ảnh hưởng | Cách xử lý |
| --- | --- | --- |
| RTT tự nhiên SG–Hà Nội cao hơn mục tiêu 20–30 ms | Không tái tạo được đúng độ trễ của UPI trên hai chặng dài | Dùng số của Phase A (lab) cho hồ sơ giống UPI; Phase B báo cáo theo RTT thật và hồ sơ L2 |
| Local Zone Hanoi không có internet egress tại chỗ hoặc không cấp IP public | Tunnel HAN–HL phải đi vòng qua Singapore | Kiểm tra ở P0; nếu không được, cân nhắc Direct Connect tại Hà Nội hoặc chấp nhận và ghi rõ trong báo cáo |
| Quota hoặc năng lực C7i/M7i/R7i ở Local Zone hạn chế | Không dựng đủ hồ sơ đầy đủ | Xin tăng quota ở P0; dự phòng hồ sơ thu gọn cho DC-HAN |
| KeyDB không còn được bảo trì, có CVE chưa vá | Kết quả chỉ có giá trị tham khảo cho lựa chọn công nghệ | Giới hạn mạng truy cập, đặt output buffer limit; chạy nhánh Valkey để có phương án thay thế |
| Lệch đồng hồ giữa các site | Sai số đo lag một chiều, ảnh hưởng kết quả LWW | Chrony, giám sát offset; lag probe dùng thêm phép đo vòng (không phụ thuộc đồng hồ) |
| Băng thông WAN của VNPT hoặc tunnel không đủ | Lag tăng do nghẽn, không phải do KeyDB | `iperf3` trước mỗi lượt; theo dõi băng thông tunnel trên dashboard |
| netem trên host ảnh hưởng CPU ở tải cao | Sai lệch latency | So sánh latency có và không có netem ở cặp nội bộ; dùng instance đủ lớn cho node tải nặng |
| Lẫn dữ liệu thật vào môi trường test | Vi phạm chính sách bảo mật | Chỉ dùng mã ngân hàng, tài khoản, số tiền giả lập; không kết nối hệ thống production |

## Nguồn tham khảo

- [AWS: Local Zone Hanoi GA](https://aws.amazon.com/about-aws/whats-new/2026/06/aws-local-zones-hanoi-vietnam/)
- [About Amazon: Local Zone Hanoi, Direct Connect tại Hà Nội](https://www.aboutamazon.sg/news/aws/amazon-web-services-launches-local-zone-in-hanoi-vietnam)
- [AWS Local Zones FAQs](https://aws.amazon.com/about-aws/global-infrastructure/localzones/faqs)
- [KeyDB: Active Replication](https://github.com/Snapchat/KeyDB/wiki/Active-Replication)
- [KeyDB: Multi-master](https://docs.keydb.dev/docs/multi-master)
- [KeyDB releases](https://github-redirect.dependabot.com/Snapchat/KeyDB/releases)
- [KeyDB issue: CVE-2025-21605](https://github.com/Snapchat/KeyDB/issues/961)
- [Palark: kinh nghiệm KeyDB multi-master và active replica](https://palark.com/blog/keydb-multi-master-and-active-replica/)
- [Apache Kafka 4.4.0 release](https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/)
- [Apache Cassandra downloads](https://cassandra.staged.apache.org/download/)
