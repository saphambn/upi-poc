# Giá trị môi trường SJC3 (không phải secret). Credential lấy từ biến môi trường OS_*.
router_name = "router-1"      # router có sẵn, đã gắn subnet của deployer (10.0.0.0/24)
admin_cidrs = ["10.0.0.0/24"] # chỉ deployer được SSH vào 6 VM
keypair     = "sapd"
bastion     = "ubuntu@65.17.193.223" # lab-deployer
