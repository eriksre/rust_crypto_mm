# Host profile: dublin-c7a — EU host (eu-west-1).
# Use only via: ./provision_host.sh --host dublin-c7a --profile <aws-profile> --action plan
#
# M-010 traced Deribit (LD4) and Kraken Futures to London origins; london-c7a.tfvars (eu-west-2)
# is the closer region for those. Use this profile for venues measured to be Dublin-hosted.
#
# Placement: euw1-az1 is a PLACEHOLDER, not venue-measured (euw1-az1/az2/az3 offer c7a.xlarge).

host_profile         = "dublin-c7a"
aws_region           = "eu-west-1"
availability_zone_id = "euw1-az1"
name_prefix          = "mm-dublin"

# 4 physical AMD Genoa cores, no SMT. ~$160.8/mo On-Demand.
instance_type      = "c7a.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
