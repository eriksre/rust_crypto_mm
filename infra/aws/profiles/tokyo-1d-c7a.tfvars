# Host profile: tokyo-1d-c7a — alternate Tokyo AZ for the Gate.io / Backpack / Bybit AZ sweep.
# Use only via: ./provision_host.sh --host tokyo-1d-c7a --profile <aws-profile> --action plan
#
# Placement: apne1-az2. In the account that ran M-010, apne1-az2 is named ap-northeast-1d.

host_profile         = "tokyo-1d-c7a"
aws_region           = "ap-northeast-1"
availability_zone_id = "apne1-az2"
name_prefix          = "mm-tokyo-1d"

# 4 physical 3.7 GHz AMD Genoa cores, no SMT. ~$188.6/mo On-Demand.
instance_type      = "c7a.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
