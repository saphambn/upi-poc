variable "name_prefix" {
  description = "Tiền tố tên mọi tài nguyên của PoC"
  type        = string
  default     = "poc-mdc"
}

variable "subnet_cidr" {
  description = "Underlay của 6 VM. Phải khớp ansible_host trong ansible/inventory/sjc.yml"
  type        = string
  default     = "10.20.0.0/24"
}

variable "dns_nameservers" {
  type    = list(string)
  default = []
}

variable "overlay_supernet" {
  description = "Dải overlay WireGuard (10.99.<site>.0/24)"
  type        = string
  default     = "10.99.0.0/16"
}

variable "router_name" {
  description = "Router có sẵn để gắn subnet PoC (egress Internet + để deployer truy cập). Để trống thì tạo router mới."
  type        = string
  default     = "router-1"
}

variable "external_network_name" {
  description = "Chỉ dùng khi tạo router mới"
  type        = string
  default     = "PUBLICNET"
}

variable "admin_cidrs" {
  description = "Nguồn được SSH vào VM (mặc định: subnet của deployer)"
  type        = list(string)
  default     = ["10.0.0.0/24"]
}

variable "image_name" {
  type    = string
  default = "Ubuntu 24.04"
}

variable "ssh_user" {
  description = "User mặc định của image"
  type        = string
  default     = "ubuntu"
}

variable "keypair" {
  description = "Tên keypair có sẵn trên OpenStack"
  type        = string
  default     = "sapd"
}

variable "flavor_app_sg" {
  description = "app-sg: 4 vCPU / 16 GiB (thêm Prometheus, Grafana, Tempo)"
  type        = string
  default     = "gp.0.4.16"
}

variable "flavor_app" {
  description = "app-han, app-hl: 4 vCPU / 8 GiB"
  type        = string
  default     = "gp.0.4.8"
}

variable "flavor_data" {
  description = "data-*: 8 vCPU / 32 GiB"
  type        = string
  default     = "gp.0.8.32"
}

variable "data_volume_size" {
  description = "GB cho mỗi volume Kafka / Cassandra"
  type        = number
  default     = 100
}

variable "data_volume_type" {
  type    = string
  default = "Performance"
}

variable "server_group_policy" {
  description = "anti-affinity (bắt buộc khác host) hoặc soft-anti-affinity (cố gắng khác host)"
  type        = string
  default     = "soft-anti-affinity"
  validation {
    condition     = contains(["anti-affinity", "soft-anti-affinity"], var.server_group_policy)
    error_message = "Chỉ nhận anti-affinity hoặc soft-anti-affinity."
  }
}

variable "bastion" {
  description = "Jump host cho Ansible, dạng user@host. Để trống nếu chạy Ansible ngay trên deployer."
  type        = string
  default     = ""
}
