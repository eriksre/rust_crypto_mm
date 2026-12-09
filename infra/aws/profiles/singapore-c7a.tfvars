# Host profile: singapore-c7a — APAC host for Singapore-hosted venues (BingX origin per M-010).
# Use only via: ./provision_host.sh --host singapore-c7a --profile <aws-profile> --action plan
#
# Placement: apse1-az1 is a PLACEHOLDER, not venue-measured. Before trading here, measure venue
# RTT from each Singapore AZ (apse1-az1/az2/az3 all offer c7a.xlarge) and pin the AZ ID that is
# same-AZ with the venue's matching engine.

host_profile         = "singapore-c7a"
aws_region           = "ap-southeast-1"
availability_zone_id = "apse1-az1"
name_prefix          = "mm-singapore"

# 4 physical AMD Genoa cores, no SMT. ~$172.8/mo On-Demand.
instance_type      = "c7a.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
