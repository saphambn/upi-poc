terraform {
  required_version = ">= 1.6"
  required_providers {
    openstack = {
      source  = "terraform-provider-openstack/openstack"
      version = "~> 3.0"
    }
    local = {
      source  = "hashicorp/local"
      version = "~> 2.5"
    }
  }
}

# Xác thực lấy hoàn toàn từ biến môi trường OS_* (application credential).
# Không khai báo credential trong file này.
provider "openstack" {}
