# Ansible: PoC multi-DC trên SJC3

## Playbook

| Playbook | Việc |
|---|---|
| `site.yml` | Chạy tất cả theo thứ tự dưới đây |
| `base.yml` | Docker (Ubuntu archive), chrony, sysctl, tắt THP, format + mount volume `/data/kafka`, `/data/cassandra` trên VM data |
| `wireguard.yml` | Mesh WireGuard + IP overlay |
| `data.yml` | Secret; KeyDB mesh (active-replica, multi-master); ZooKeeper 3 node; Kafka KRaft 1 broker mỗi site + MirrorMaker 2; Cassandra 3 DC (bootstrap tuần tự) + schema `upi_poc`. Tag: `keydb`, `zookeeper`, `kafka`, `cassandra` |
| `app.yml` | HAProxy + Envoy trên VM app; exporter trên mọi VM; Prometheus + Grafana trên `app-sg`. Tag: `gateway`, `monitoring` |
| `upi.yml` | PostgreSQL trên VM app; app `upi-poc-sim`: đồng bộ source, build image trên từng VM app, `ctl init` (một lần), chạy PU, bank-sim, lag-probe, loadgen-agent, urcs-sim. Tag: `postgres`, `build`, `deploy`, `init` |
| `reset_net_debit.yml` | Đưa net debit mọi ngân hàng về 0 giữa các lượt test (chỉ khi không còn giao dịch đang xử lý) |
| `latency.yml`, `latency_spike.yml`, `check_latency.yml` | Hồ sơ độ trễ (bên dưới) |

Mọi thành phần chạy bằng Docker Compose, `network_mode: host`, cấu hình tại `/opt/poc/<thành phần>/` trên VM. Image và port khai báo trong `inventory/group_vars/all.yml`.

### Port chính

| VM | Port | Thành phần |
|---|---|---|
| data | 6379 (overlay) | KeyDB |
| data | 2181 / 2888 / 3888, metrics 7070 | ZooKeeper |
| data | 9092 (overlay) | Kafka; MM2 chạy ở site đích |
| data | 9042, 7000 (overlay) | Cassandra (DC `dc_sg`, `dc_han`, `dc_hl`) |
| app | 8080 | HAProxy cho client (gắn `x-ingress-dc`) → Envoy 127.0.0.1:10000 |
| app | 9443 (overlay) | HAProxy nội bộ: request do Envoy site khác chuyển về → PU, bắt buộc `x-forwarded-dc` |
| app | 8090 | PU: `/v1/pay`, `/internal/v1/pay`, `/actuator/health`, `/actuator/prometheus`, `/admin/v1/*` (Bearer `admin_token`) |
| app | 8081 | bank-sim (ngân hàng có home tại site này) |
| app | 8083 / 8085 | lag-probe / loadgen-agent |
| app | 5432 (127.0.0.1, overlay) | PostgreSQL: `bank_<site>`; trên app-sg thêm `urcs` |
| app-sg | 8084 | urcs-sim |
| app-sg | 9090 / 3000 (underlay) | Prometheus / Grafana |

Envoy route theo `x-remitter-bank` và `home_dc_map`: ngân hàng có home DC khác thì `/v1/pay` được chuyển (rewrite thành `/internal/v1/pay`, gắn `x-forwarded-dc`) tới HAProxy 9443 của home DC qua WireGuard. Đổi sang chế độ multi-writer (xử lý tại chỗ): `ansible-playbook app.yml -t gateway -e envoy_routing_mode=local`.

### Secret

`keydb_password`, `grafana_admin_password`, `admin_token`, `postgres_password` được sinh trên `data-sg` lần đầu chạy và chép sang mọi VM tại `/etc/poc/secrets/` (0600, root). Không nằm trong repo, không ghi ra máy điều khiển. App đọc từ đó (biến `KEYDB_PASSWORD`, `ADMIN_TOKEN`).

### App upi-poc-sim

Source lấy từ `../upi-poc-sim`. Mỗi lần chạy, Ansible đóng gói source (tar tất định) trên máy điều khiển; tag image là `src-<sha256 12 ký tự>` của gói. Gói được chép tới 3 VM app (`/opt/poc/app/src`), mỗi VM build image `upi-poc/app:<tag>` bằng BuildKit (`roles/upi_app/files/Dockerfile`, một image chứa cả 6 binary). Source không đổi thì không build lại. Trước khi build, VM app đầu tiên chạy `go vet` và `go test -short` (tắt bằng `-e upi_run_tests=false`).

```bash
ansible-playbook upi.yml                      # lần đầu: PostgreSQL + build + init + chạy
ansible-playbook upi.yml -t build,deploy      # sau khi sửa code: build lại, khởi động lại container đổi image
ansible-playbook upi.yml -t deploy -e '{"upi_pu_env_extra": {"PAY_SYNC_TIMEOUT_MS": 3000}}'   # đổi biến môi trường PU
```

- Cấu hình chạy: `/opt/poc/app/compose.yml`, biến môi trường từng dịch vụ ở `/opt/poc/app/env/*.env` (0600, chứa secret), `home_dc_map.yaml` và `scenarios/` ở `/opt/poc/app/config` (container: `/etc/upi`).
- `ctl init` (owner ZooKeeper, epoch và cap KeyDB, schema Cassandra, topic Kafka) chỉ chạy lần đầu; file đánh dấu `/opt/poc/app/.cluster-initialized` trên app-sg. Chạy lại bằng `-e upi_force_init=true` sẽ **đặt lại cap và epoch** theo `home_dc_map.yaml`.
- `home_dc_map.yaml` của app phải khớp `home_dc_map` trong `group_vars/all.yml` (Envoy dùng); playbook dừng nếu lệch.
- MODE ban đầu của PU theo `envoy_routing_mode` (`home` → single-writer, `local` → multi-writer); khi đổi cần chạy cả `app.yml -t gateway` và `upi.yml -t deploy` cùng `-e envoy_routing_mode=...`. Trong lúc chạy test, đổi chế độ bằng `upi-ctl mode`.
- PU gọi bank-sim và Envoy chuyển request giữa site qua overlay, nên chịu độ trễ netem như WAN.

- Hành vi bank-sim (độ trễ, tỉ lệ từ chối / timeout / lỗi) đặt lại theo `upi_bank_behavior_defaults` (giá trị Spec) mỗi lần deploy. Lượt đo nền không chèn lỗi: `ansible-playbook upi.yml -t deploy -e '{"upi_bank_behavior": {"declineRate": 0, "timeoutRate": 0, "errorRate": 0}}'`.
- Trước mỗi lượt test: `ansible-playbook reset_net_debit.yml` đưa `nd:{bank}` về 0 (quyết toán). Playbook dừng nếu còn giao dịch đang xử lý.

Lệnh `ctl` trên app-sg (chạy bằng root, kết quả ở `/var/lib/poc/runs`):

```bash
ssh -J ubuntu@<lab-deployer> ubuntu@10.20.0.11
sudo upi-ctl ownership
sudo upi-ctl verify --mode full
sudo upi-ctl run --scenario /etc/upi/scenarios/dev-300tps-single.yaml
```

### Grafana

```bash
ssh -L 3000:10.20.0.11:3000 -L 9090:10.20.0.11:9090 lab-deployer     # rồi mở http://localhost:3000
ansible app-sg -b -m command -a "cat /etc/poc/secrets/grafana_admin_password"   # mật khẩu user admin
```

Dashboard ở thư mục `UPI PoC` (6 dashboard: tổng quan, WAN, giao dịch, nhân bản, ownership/fencing, hạ tầng) được nạp tự động từ `../grafana-dashboards/*.json`. Sửa dashboard: chỉnh `grafana-dashboards/generate.py`, chạy `python3 generate.py`, rồi `ansible-playbook app.yml -t monitoring -l app-sg`. Các file JSON cũng import tay được (Dashboards → New → Import), biến `Datasource` tự chọn Prometheus.

Prometheus scrape qua underlay nên vẫn có số liệu khi phân vùng WireGuard (L4). RTT từng cặp site: job `wan_icmp`, `wan_tcp_keydb` (blackbox trên app-<src> probe overlay của data-<dst>, label `src`, `dst`).

---

# Mesh WireGuard và giả lập độ trễ

Giả lập 3 site (DC-SG, DC-HAN, DC-HL) bằng 6 VM trong SJC. Độ trễ liên site được đặt bằng `tc netem` trên interface WireGuard, nên lưu lượng giữa hai VM trong cùng site **không** bị cộng trễ.

## Chuẩn bị

1. Sửa `inventory/sjc.yml`: đặt `ansible_host` là IP nội bộ của 6 VM trên SJC. Nếu SJC có mạng data riêng, đặt thêm `underlay_ip` cho từng host.
2. Firewall hoặc security group giữa 6 VM phải mở **UDP 51821–51823**. SSH từ máy chạy Ansible tới 6 VM.
3. Mỗi site nên nằm trên một compute host riêng (anti-affinity), để cô lập một site không ảnh hưởng hai site còn lại.
4. Hệ điều hành: Ubuntu 24.04 hoặc Rocky 9. Trên Rocky, role tự cài `kernel-modules-extra` để có `sch_netem`.

Chạy từ thư mục `ansible/`. Trên WSL với ổ `/mnt/c`, Ansible bỏ qua `ansible.cfg` vì thư mục bị coi là world-writable, nên cần đặt biến sau:

```bash
export ANSIBLE_CONFIG=$PWD/ansible.cfg
```

Repo không chứa secret. Private key WireGuard được sinh trên từng VM (`/etc/wireguard/private.key`, quyền 0600) và không đi qua máy điều khiển. Token Grafana (tùy chọn) lấy từ biến môi trường `GRAFANA_TOKEN`.

## Dựng mesh

```bash
ansible-playbook wireguard.yml
ansible-playbook check_latency.yml -e latency_profile=L0    # mọi cặp phải < 3 ms
```

Mỗi VM có:
- `ovl0` (dummy) mang IP overlay `10.99.<site>.10|20`.
- `wg-<site>` cho mỗi site đầu xa, mỗi interface 2 peer (`app`, `data` của site đó).
- Route tới VM cùng site đi thẳng qua underlay, không qua WireGuard.

**Ứng dụng (KeyDB, Kafka, Cassandra, ZooKeeper, Envoy) phải bind và quảng bá IP overlay.** Kết nối nào đi bằng IP underlay sẽ không bị netem cộng trễ.

## Hồ sơ độ trễ

| Hồ sơ | RTT SG–HAN / SG–HL / HAN–HL | Ghi chú |
|---|---|---|
| L0 | nền SJC (< 1 ms) | không netem |
| L1 | 25 / 30 / 20 ms | giống UPI |
| L2 | 40 / 40 / 40 ms | cận trên dải UPI |
| L3 | như L1, thêm jitter ±5 ms, mất gói 0,5 % | thêm spike bằng `latency_spike.yml` |
| L4 | phân vùng (iptables DROP gói WireGuard) | đi kèm L0–L3 |

Giá trị định nghĩa trong `inventory/group_vars/all.yml`. netem đặt mỗi chiều = RTT/2, `limit 100000`.

```bash
ansible-playbook latency.yml -e latency_profile=L1
ansible-playbook check_latency.yml -e latency_profile=L1          # kiểm chứng ±3 ms

ansible-playbook latency.yml -e latency_profile=L1 -e partition_site=han      # T7: cô lập DC-HAN
ansible-playbook latency.yml -e latency_profile=L1 -e partition_pairs=sg-han  # T8: chỉ cắt SG<->HAN
ansible-playbook latency.yml -e latency_profile=L1                            # nối lại (heal)

ansible-playbook latency.yml -e latency_profile=L3
ansible-playbook latency_spike.yml -e spike_pair=sg-hl -e spike_ms=100 -e spike_seconds=30   # RTT +100 ms trong 30 s
```

Mỗi lần đổi hồ sơ được ghi vào `runs/latency-events.log` (UTC). Nếu truyền `-e grafana_url=...` và có `GRAFANA_TOKEN`, Ansible tạo thêm annotation trên Grafana.

Trên từng VM có thể thao tác trực tiếp bằng lệnh `sudo latency-profile status|apply L1|partition han|heal|spike hl 50 30`.

## Lưu ý

- netem và iptables **không tồn tại sau khi reboot**. Sau khi khởi động lại VM, chạy lại `latency.yml`.
- Phân vùng chỉ chặn UDP WireGuard tới VM của site kia. SSH, Ansible và Prometheus (qua underlay) vẫn hoạt động.
- Jitter trong netem làm đảo thứ tự gói, nên TCP chịu ảnh hưởng nặng hơn WAN thật. Báo cáo T9 cần ghi rõ điểm này.
