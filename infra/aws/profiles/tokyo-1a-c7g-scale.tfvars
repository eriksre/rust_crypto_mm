# Host profile: tokyo-1a-c7g-scale — scale-phase host next to Binance (more isolated cores).
# Use only via: ./provision_host.sh --host tokyo-1a-c7g-scale --profile <aws-profile> --action plan
#
# Placement: apne1-az4, same AZ as Binance Spot & Futures (see tokyo-1a-c7a.tfvars).
# arm64: deploy_binary.sh builds aarch64 automatically for this host.

host_profile         = "tokyo-1a-c7g-scale"
aws_region           = "ap-northeast-1"
availability_zone_id = "apne1-az4"
name_prefix          = "mm-tokyo-1a-scale"

# 8 physical Graviton3 cores, 16 GiB, no SMT. ~$265.6/mo On-Demand, ~$175/mo 1-yr Savings Plan.
# Core 0 = housekeeping; cores 1-7 isolated. "0-1" is possible but moves mm-recorder's core 1
# out of the isolated set (see systemd/mm-recorder.service CPUAffinity).
instance_type      = "c7g.2xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
