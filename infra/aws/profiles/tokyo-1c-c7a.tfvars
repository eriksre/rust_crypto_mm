# Host profile: tokyo-1c-c7a — alternate Tokyo AZ for the Gate.io / Backpack / Bybit AZ sweep.
# Use only via: ./provision_host.sh --host tokyo-1c-c7a --profile <aws-profile> --action plan
#
# Placement: apne1-az1. From apne1-az4 (M-010), Gate.io and Backpack showed ~1.2-1.3 ms TCP RTT
# (cross-AZ), so their engines sit in another Tokyo AZ; measure from here and from apne1-az2.
# In the account that ran M-010, apne1-az1 is named ap-northeast-1c.

host_profile         = "tokyo-1c-c7a"
aws_region           = "ap-northeast-1"
availability_zone_id = "apne1-az1"
name_prefix          = "mm-tokyo-1c"

# 4 physical 3.7 GHz AMD Genoa cores, no SMT. ~$188.6/mo On-Demand.
instance_type      = "c7a.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
