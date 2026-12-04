locals {
  # suffix = octet cuối IP underlay; overlay theo kế hoạch (app .10, data .20)
  vms = {
    "app-sg"   = { site = "sg", vm_role = "app", suffix = 11, overlay_ip = "10.99.1.10", flavor = var.flavor_app_sg }
    "data-sg"  = { site = "sg", vm_role = "data", suffix = 12, overlay_ip = "10.99.1.20", flavor = var.flavor_data }
    "app-han"  = { site = "han", vm_role = "app", suffix = 21, overlay_ip = "10.99.2.10", flavor = var.flavor_app }
    "data-han" = { site = "han", vm_role = "data", suffix = 22, overlay_ip = "10.99.2.20", flavor = var.flavor_data }
    "app-hl"   = { site = "hl", vm_role = "app", suffix = 31, overlay_ip = "10.99.3.10", flavor = var.flavor_app }
    "data-hl"  = { site = "hl", vm_role = "data", suffix = 32, overlay_ip = "10.99.3.20", flavor = var.flavor_data }
  }

  data_volumes = merge([
    for name, vm in local.vms : {
      for purpose in ["kafka", "cassandra"] :
      "${name}-${purpose}" => { vm = name, purpose = purpose }
    } if vm.vm_role == "data"
  ]...)

  tags = ["${var.name_prefix}", "poc", "synthetic-data-only"]
}

# ---------------- Network ----------------
resource "openstack_networking_network_v2" "poc" {
  name           = "${var.name_prefix}-net"
  admin_state_up = true
  tags           = local.tags
}

resource "openstack_networking_subnet_v2" "poc" {
  name            = "${var.name_prefix}-subnet"
  network_id      = openstack_networking_network_v2.poc.id
  cidr            = var.subnet_cidr
  ip_version      = 4
  dns_nameservers = var.dns_nameservers
  allocation_pool {
    start = cidrhost(var.subnet_cidr, 100)
    end   = cidrhost(var.subnet_cidr, 200)
  }
  tags = local.tags
}

data "openstack_networking_router_v2" "existing" {
  count = var.router_name == "" ? 0 : 1
  name  = var.router_name
}

data "openstack_networking_network_v2" "external" {
  count = var.router_name == "" ? 1 : 0
  name  = var.external_network_name
}

resource "openstack_networking_router_v2" "poc" {
  count               = var.router_name == "" ? 1 : 0
  name                = "${var.name_prefix}-router"
  external_network_id = data.openstack_networking_network_v2.external[0].id
  tags                = local.tags
}

resource "openstack_networking_router_interface_v2" "poc" {
  router_id = var.router_name == "" ? openstack_networking_router_v2.poc[0].id : data.openstack_networking_router_v2.existing[0].id
  subnet_id = openstack_networking_subnet_v2.poc.id
}

# ---------------- Security group ----------------
resource "openstack_networking_secgroup_v2" "poc" {
  name        = "${var.name_prefix}-sg"
  description = "PoC multi-DC: SSH tu admin, moi thu giua 6 VM (underlay + overlay)"
  tags        = local.tags
}

resource "openstack_networking_secgroup_rule_v2" "ssh_admin" {
  for_each          = toset(var.admin_cidrs)
  security_group_id = openstack_networking_secgroup_v2.poc.id
  direction         = "ingress"
  ethertype         = "IPv4"
  protocol          = "tcp"
  port_range_min    = 22
  port_range_max    = 22
  remote_ip_prefix  = each.value
}

# Giữa 6 VM: underlay (WireGuard UDP, intra-site, Prometheus...) và overlay
# (lưu lượng cùng site đi underlay nhưng mang IP nguồn overlay).
resource "openstack_networking_secgroup_rule_v2" "intra" {
  for_each          = toset([var.subnet_cidr, var.overlay_supernet])
  security_group_id = openstack_networking_secgroup_v2.poc.id
  direction         = "ingress"
  ethertype         = "IPv4"
  remote_ip_prefix  = each.value
}

# ---------------- Compute ----------------
resource "openstack_compute_servergroup_v2" "poc" {
  name     = "${var.name_prefix}-spread"
  policies = [var.server_group_policy]
}

data "openstack_images_image_v2" "os" {
  name        = var.image_name
  most_recent = true
}

resource "openstack_networking_port_v2" "vm" {
  for_each           = local.vms
  name               = "${var.name_prefix}-${each.key}"
  network_id         = openstack_networking_network_v2.poc.id
  admin_state_up     = true
  security_group_ids = [openstack_networking_secgroup_v2.poc.id]

  fixed_ip {
    subnet_id  = openstack_networking_subnet_v2.poc.id
    ip_address = cidrhost(var.subnet_cidr, each.value.suffix)
  }

  # Cho phép IP overlay (trên ovl0) đi qua port-security khi đi thẳng underlay trong cùng site.
  allowed_address_pairs {
    ip_address = "${each.value.overlay_ip}/32"
  }

  tags = local.tags
}

resource "openstack_compute_instance_v2" "vm" {
  for_each    = local.vms
  name        = "${var.name_prefix}-${each.key}"
  image_id    = data.openstack_images_image_v2.os.id
  flavor_name = each.value.flavor
  key_pair    = var.keypair
  tags        = local.tags

  network {
    port = openstack_networking_port_v2.vm[each.key].id
  }

  scheduler_hints {
    group = openstack_compute_servergroup_v2.poc.id
  }

  metadata = {
    poc        = var.name_prefix
    site       = each.value.site
    vm_role    = each.value.vm_role
    overlay_ip = each.value.overlay_ip
  }

  user_data = <<-CLOUDINIT
    #cloud-config
    hostname: ${each.key}
    preserve_hostname: false
    manage_etc_hosts: true
    timezone: UTC
  CLOUDINIT

  depends_on = [openstack_networking_router_interface_v2.poc]

  lifecycle {
    ignore_changes = [image_id, user_data]
  }
}

resource "openstack_blockstorage_volume_v3" "data" {
  for_each    = local.data_volumes
  name        = "${var.name_prefix}-${each.key}"
  size        = var.data_volume_size
  volume_type = var.data_volume_type
  metadata = {
    poc     = var.name_prefix
    vm      = each.value.vm
    purpose = each.value.purpose
  }
}

resource "openstack_compute_volume_attach_v2" "data" {
  for_each    = local.data_volumes
  instance_id = openstack_compute_instance_v2.vm[each.value.vm].id
  volume_id   = openstack_blockstorage_volume_v3.data[each.key].id
}
