# Terraform: 6 VM PoC trên SJC3 (Rackspace OpenStack Flex)

Credential lấy từ biến môi trường `OS_*` (application credential), không nằm trong repo. State lưu cục bộ (`terraform.tfstate`, không chứa mật khẩu); không commit state.

## Tạo gì

| Tài nguyên | Chi tiết |
|---|---|
| Mạng | `poc-mdc-net` / `10.20.0.0/24`, gắn vào `router-1` có sẵn (egress Internet qua SNAT; `deployer` 10.0.0.54 truy cập được) |
| Security group | SSH chỉ từ `10.0.0.0/24` (deployer); mọi lưu lượng giữa 6 VM (underlay `10.20.0.0/24` + overlay `10.99.0.0/16`) |
| Port | IP cố định `.11/.12/.21/.22/.31/.32` khớp `ansible/inventory/sjc.yml`; `allowed_address_pairs` = IP overlay của VM |
| VM | Ubuntu 24.04; `app-sg` gp.0.4.16, `app-han`/`app-hl` gp.0.4.8, `data-*` gp.0.8.32; server group `soft-anti-affinity` |
| Volume | 2 × 100 GB `Performance` cho mỗi `data-*` (Kafka, Cassandra) |
| File Ansible | `ansible/inventory/group_vars/sjc_poc.yml` (user, ProxyJump qua deployer), `ansible/inventory/host_vars/data-*.yml` (đường dẫn disk) |

Không gán floating IP: 6 VM không lộ ra Internet.

## Chạy

```bash
cd terraform
terraform init
terraform plan -out=poc.tfplan
terraform apply poc.tfplan

# Kiểm tra 6 VM có nằm trên compute host khác nhau không
eval "$(terraform output -raw check_spread)"

cd ../ansible && export ANSIBLE_CONFIG=$PWD/ansible.cfg
ansible sjc_poc -m ping
ansible-playbook wireguard.yml
```

Nếu `soft-anti-affinity` vẫn xếp hai site lên cùng host, đổi `server_group_policy = "anti-affinity"` (bắt buộc; có thể lỗi nếu cloud không đủ host).

Hủy toàn bộ sau PoC: `terraform destroy` (chỉ xóa tài nguyên do Terraform tạo; interface trên `router-1` được gỡ, router giữ nguyên).
