# Sinh biến kết nối và thông tin disk cho Ansible (không chứa secret).
resource "local_file" "ansible_group_vars" {
  filename        = "${path.module}/../ansible/inventory/group_vars/sjc_poc.yml"
  file_permission = "0644"
  content = yamlencode(merge(
    {
      ansible_user = var.ssh_user
    },
    var.bastion == "" ? {} : {
      ansible_ssh_common_args = "-o ProxyJump=${var.bastion} -o StrictHostKeyChecking=accept-new"
    }
  ))
}

# Thiết bị theo by-id (virtio-<20 ký tự đầu của volume id>), không phụ thuộc thứ tự /dev/vdX.
resource "local_file" "ansible_host_vars" {
  for_each        = { for k, v in local.vms : k => v if v.vm_role == "data" }
  filename        = "${path.module}/../ansible/inventory/host_vars/${each.key}.yml"
  file_permission = "0644"
  content = yamlencode({
    kafka_disk     = "/dev/disk/by-id/virtio-${substr(openstack_blockstorage_volume_v3.data["${each.key}-kafka"].id, 0, 20)}"
    cassandra_disk = "/dev/disk/by-id/virtio-${substr(openstack_blockstorage_volume_v3.data["${each.key}-cassandra"].id, 0, 20)}"
  })
}
