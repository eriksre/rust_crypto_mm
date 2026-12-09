# Host profile: london-c7a — EU host for London-hosted venues (eu-west-2).
# Use only via: ./provision_host.sh --host london-c7a --profile <aws-profile> --action plan
#
# M-010 traced Deribit (Equinix LD4, Slough) and Kraken Futures to London origins, ~220-260 ms
# from Tokyo. eu-west-2 is the AWS region nearest LD4.
#
# Placement: euw2-az1 is a PLACEHOLDER, not venue-measured (euw2-az1/az2/az3 offer c7a.xlarge).

host_profile         = "london-c7a"
aws_region           = "eu-west-2"
availability_zone_id = "euw2-az1"
name_prefix          = "mm-london"

# 4 physical AMD Genoa cores, no SMT. ~$178.1/mo On-Demand.
instance_type      = "c7a.xlarge"
housekeeping_cores = "0"

tags = {
  Environment = "prod"
  Owner       = "eriks"
}
