# CLAUDE.md

PoC kiến trúc xử lý thanh toán active-active trên 3 DC (giả lập SG / HAN / HL) với KeyDB active-replica, ZooKeeper fencing, Kafka + MirrorMaker 2, Cassandra. Hạ tầng chạy trên Rackspace OpenStack Flex SJC3; độ trễ WAN giả lập bằng netem trên WireGuard.

Tài liệu gốc (nguồn sự thật về yêu cầu, đọc trước khi đổi hành vi):
- `Spec app giả lập.md`: API, key KeyDB, Lua, state machine, timeout, bất biến I1–I6, metric, tiêu chí nghiệm thu.
- `Kế hoạch triển khai.md`: kiến trúc, kịch bản test T1–T9, hồ sơ độ trễ. (`*.v1-aws-vnpt.md` là bản cũ, không dùng.)
- `terraform/README.md`, `ansible/README.md`, `upi-poc-sim/README.md`: cách chạy từng phần.

## Cấu trúc

| Thư mục | Nội dung |
|---|---|
| `terraform/` | 6 VM, mạng `10.20.0.0/24`, security group, volume. Credential từ env `OS_*`; state cục bộ, không commit |
| `ansible/` | Cấu hình VM, WireGuard, data tier, gateway, monitoring, PostgreSQL, build + deploy app, hồ sơ độ trễ |
| `upi-poc-sim/` | App Go (module `github.com/mdp/upi-poc-sim`): `pu-service`, `bank-sim`, `loadgen-agent`, `lag-probe`, `urcs-sim`, `ctl` |
| `grafana-dashboards/` | Dashboard sinh bởi `generate.py` (không sửa tay file JSON); Ansible provision vào folder "UPI PoC" |

`upi-poc-sim/deploy/compose` là stack dev 3 site trên một máy; môi trường SJC dùng Ansible, không dùng file đó.

## Môi trường SJC

- 6 VM: `app-sg` .11, `data-sg` .12, `app-han` .21, `data-han` .22, `app-hl` .31, `data-hl` .32 (underlay `10.20.0.x`). Overlay WireGuard `10.99.{1,2,3}.{10=app,20=data}`; netem đặt trên interface wg nên mọi lưu lượng giữa site qua overlay chịu độ trễ.
- Truy cập qua lab-deployer (ProxyJump, khai báo trong `ansible/inventory/group_vars/sjc_poc.yml`). Không có floating IP.
- **Không đụng tài nguyên OpenStack có sẵn** ngoài những gì Terraform này tạo.
- Prometheus / Grafana trên app-sg (9090 / 3000, underlay). Bảng port đầy đủ trong `ansible/README.md`.

## Lệnh thường dùng

```bash
# Go (trong upi-poc-sim/)
go vet ./... && go test -short ./...      # unit test; không có gcc nên không chạy được -race
go test ./...                             # thêm test Testcontainers (KeyDB 6.3.4), cần Docker

# Ansible (trong ansible/) — BẮT BUỘC export, vì /mnt/c world-writable nên ansible.cfg bị bỏ qua
export ANSIBLE_CONFIG=$PWD/ansible.cfg
ansible-playbook upi.yml -t build,deploy  # sau khi sửa code app
ansible-playbook reset_net_debit.yml      # trước mỗi lượt test
ansible-playbook latency.yml -e latency_profile=L1
ansible app-sg -m shell -a '...'          # lệnh ad-hoc

# Dashboard
python3 grafana-dashboards/generate.py && ansible-playbook app.yml -t monitoring

# Trên app-sg
sudo upi-ctl ownership | mode | limits | takeover | verify --mode full
sudo upi-ctl run --scenario /etc/upi/scenarios/dev-300tps-single.yaml
```

## Deploy app

- `upi.yml` tar source tất định → tag `upi-poc/app:src-<sha12>` → build trên từng VM app (một image chứa 6 binary, `roles/upi_app/files/Dockerfile`). VM đầu tiên chạy `go vet` + `go test -short` trước khi build; test fail thì dừng.
- Deploy khởi động lại container: **kiểm tra không có tải đang chạy** trước (`curl http://10.20.0.{11,21,31}:8085/status` → `running:false`).
- `home_dc_map.yaml` của app (`upi-poc-sim/deploy/config/`) phải khớp `home_dc_map` trong `ansible/inventory/group_vars/all.yml`; playbook assert.
- `ctl init` chỉ chạy một lần (marker `/opt/poc/app/.cluster-initialized`). `-e upi_force_init=true` đặt lại cap và epoch.
- Hành vi bank-sim (decline/timeout/error rate) đặt lại theo `upi_bank_behavior_defaults` mỗi lần deploy; ghi đè bằng `-e upi_bank_behavior=...`.
- Kết quả run và log loadgen: `/var/lib/poc/runs` trên mỗi VM app (container: `/runs`). `ctl run` tải log của các agent qua `GET /runs/{name}` vào bundle `runs/<runId>/loadgen/` trên app-sg.

## Mô hình miền cần nhớ

- `nd:{bank}` = net debit (minor unit), một key replicate sang cả 3 site (không phải giá trị riêng mỗi DC). Âm là hợp lệ (bên nhận ròng). `cap:{bank}` = capMinor (5e9). Sau khi xả hết tải: Σ nd = 0 (bảo toàn).
- Single-writer: Envoy chuyển request về home DC của ngân hàng trả; multi-writer: xử lý tại chỗ (`envoy_routing_mode=local` + `upi-ctl mode`).
- Epoch chỉ tăng khi takeover (`upi-ctl takeover` hoặc `AUTO_TAKEOVER=true` khi lease hết hạn); epoch = 1 khi chạy bình thường là đúng.
- *_UNCERTAIN: PU tự hỏi trạng thái bank trong luồng (`confirmBankOp`); NOT_FOUND chỉ được coi là kết quả cuối sau cửa sổ settle (2 × BANK_TIMEOUT). Không bao giờ nhả hạn mức chỉ vì timeout.
- Loadgen chọn cặp (remitter, beneficiary) từ phân phối đối xứng (`internal/loadgen/bankpicker.go`) để net debit không trôi. Thay đổi cách chọn ngân hàng phải giữ tính đối xứng.
- DEBIT_DECLINED / CREDIT_FAILED_REVERSED ở mức vài TPS là do bank-sim chèn lỗi theo Spec, không phải bug.

## Quy ước

- Tài liệu, README, tên task Ansible viết bằng tiếng Việt; code, comment Go và tên metric bằng tiếng Anh.
- Mọi thành phần chạy Docker Compose `network_mode: host`, cấu hình tại `/opt/poc/<thành phần>/` trên VM; image và port khai báo ở `group_vars/all.yml`.
- Sửa logic app thì thêm test cùng package (mẫu: `internal/txn/uncertain_inline_test.go`, `internal/ownership/fixes_test.go`). Test cần KeyDB thật thì skip trong `-short`.
- Dashboard dùng biến datasource `${ds}`, label `site`, `vm` (blackbox: `src`, `dst`).

## Bảo mật và dữ liệu

- Secret (`keydb_password`, `admin_token`, `postgres_password`, `grafana_admin_password`) sinh trên data-sg, lưu `/etc/poc/secrets/` (0600). Không đưa vào repo, log, output Ansible (`no_log`) hay máy điều khiển. File env trên VM để 0600.
- Không hardcode credential; dùng biến môi trường hoặc file secret.
- Chỉ dùng dữ liệu giả (`BANK01`–`BANK12`, `TXN-...`); không dùng tên, số tài khoản hay giao dịch khách hàng thật.
- Không commit: `*.tfstate`, `*.tfplan`, `deploy/compose/.env`, `*.ndjson.gz`, `ansible/.build/`.
- Việc tốn phí hoặc ảnh hưởng ra ngoài (terraform apply/destroy, tạo tài nguyên mới) cần người dùng xác nhận trước.
