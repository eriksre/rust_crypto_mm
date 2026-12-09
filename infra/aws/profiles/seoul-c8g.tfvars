# Host profile: seoul-c8g — Korean (KRW) venues, if explored.
# Use only via: ./provision_host.sh --host seoul-c8g --profile <aws-profile> --action plan
#
# ap-northeast-2 sells no 7th/8th-gen AMD instances (no c7a/m7a/c8a as of 2026-12), and Intel
# c7i.xlarge is 2 cores x SMT, which would put the hot path on a hyperthread sibling of core 0.
# c8g.xlarge (Graviton4) keeps the c7a.xlarge shape: 4 physical cores, no SMT, so the systemd
# CPUAffinity layout is identical. arm64: deploy_binary.sh builds aarch64 for this host.
#
# Placement: apne2-az1 is a PLACEHOLDER, not venue-measured (all 4 Seoul AZs offer c8g.xlarge).

host_profile         = "seoul-c8g"
aws_region           = "ap-northeast-2"
availability_zone_id = "apne2-az1"
name_prefix          = "mm-seoul"

# 4 physical Graviton4 cores, 8 GiB, no SMT. ~$131.0/mo On-Demand.
instance_type      = "c8g.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
