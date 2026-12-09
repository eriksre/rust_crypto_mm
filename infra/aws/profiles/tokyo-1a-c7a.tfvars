# Host profile: tokyo-1a-c7a — primary Tokyo trading/recording host.
# Use only via: ./provision_host.sh --host tokyo-1a-c7a --profile <aws-profile> --action plan
# (Terraform workspace = profile name, so every host has isolated state.)
#
# Placement: apne1-az4, the same AZ as Binance Spot & Futures (M-010: 0.20-0.36 ms TCP RTT).
# AZ names are shuffled per AWS account; the AZ ID pins the physical data center.
# In the account that ran M-010, apne1-az4 is named ap-northeast-1a.
#
# name_prefix matches the pre-profile Tokyo host, so moving its state into this workspace only
# adds the HostProfile tag (no security group / IAM role replacement). See README "Migrating".

host_profile         = "tokyo-1a-c7a"
aws_region           = "ap-northeast-1"
availability_zone_id = "apne1-az4"
name_prefix          = "mm-tokyo"

# 4 physical 3.7 GHz AMD Genoa cores, no SMT. ~$188.6/mo On-Demand.
instance_type      = "c7a.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
