output "vms" {
  description = "IP underlay, overlay và host_id (host_id khác nhau = khác compute host)"
  value = {
    for k, vm in openstack_compute_instance_v2.vm : k => {
      underlay_ip = openstack_networking_port_v2.vm[k].all_fixed_ips[0]
      overlay_ip  = local.vms[k].overlay_ip
      site        = local.vms[k].site
      flavor      = local.vms[k].flavor
    }
  }
}

output "check_spread" {
  description = "Chạy lệnh này để xem các VM có nằm trên compute host khác nhau không"
  value       = "openstack server list --name '^${var.name_prefix}-' -f value -c Name -c ID | while read id n; do echo \"$n $(openstack server show $id -f value -c hostId)\"; done"
}
