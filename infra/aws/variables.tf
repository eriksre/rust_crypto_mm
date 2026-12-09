variable "aws_region" {
  description = "AWS region for the trading & recording EC2 host. Primary recommendation is ap-northeast-1 (Tokyo) for <3ms peering to Binance, Gate.io, and Backpack."
  type        = string
  default     = "ap-northeast-1"

  validation {
    condition     = can(regex("^[a-z]{2}-[a-z]+-[0-9]+$", var.aws_region))
    error_message = "aws_region must be a valid AWS region identifier (e.g. ap-northeast-1)."
  }
}

variable "name_prefix" {
  description = "Resource name prefix (lowercase alphanumeric and hyphens)."
  type        = string
  default     = "mm-tokyo"

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,30}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix must be 3-32 lowercase alphanumeric/hyphen characters."
  }
}

variable "instance_type" {
  description = "EC2 instance type. Recommended: c7a.xlarge (default, 4 physical 3.7 GHz AMD cores, no SMT), c7g.2xlarge (8 physical ARM64 Graviton3 cores), or c7i.xlarge (4 vCPU Intel Sapphire Rapids). Burstable (t*) and flex (*-flex) types are rejected."
  type        = string
  default     = "c7a.xlarge"

  validation {
    condition = (
      can(regex("^[a-z][0-9]+[a-z0-9]*\\.[a-z0-9]+$", var.instance_type)) &&
      !can(regex("^t[0-9]", var.instance_type)) &&
      !can(regex("-flex\\.", var.instance_type))
    )
    error_message = "Burstable (t*) and flex (*-flex) EC2 instance types cause CPU credit throttling and tail-latency spikes. Use dedicated compute instances such as c7a.xlarge, c7g.2xlarge, or c7i.xlarge."
  }
}

variable "availability_zone" {
  description = "Optional explicit Availability Zone NAME (e.g. ap-northeast-1a). AZ names are shuffled per AWS account, so host profiles pin availability_zone_id instead. When both are null, Terraform picks the first AZ in aws_region that offers instance_type."
  type        = string
  default     = null
}

variable "availability_zone_id" {
  description = "Physical AZ ID to colocate in (e.g. apne1-az4, the AZ that holds Binance Spot/Futures). AZ IDs name the same data center in every AWS account; AZ names do not. Takes precedence over availability_zone, and must agree with it when both are set."
  type        = string
  default     = null

  validation {
    condition     = var.availability_zone_id == null || can(regex("^[a-z]+[0-9]+-az[0-9]+$", var.availability_zone_id))
    error_message = "availability_zone_id must be an AZ ID such as apne1-az4, apse1-az1 or euw1-az2."
  }
}

variable "host_profile" {
  description = "Host profile name (infra/aws/profiles/<name>.tfvars). Must equal the selected Terraform workspace, so a profile can never be applied onto another host's state. Tagged on every resource as HostProfile for fleet deploys."
  type        = string
  default     = null

  validation {
    condition     = var.host_profile == null || (can(regex("^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$", var.host_profile)) && var.host_profile != "default")
    error_message = "host_profile must be 3-64 lowercase alphanumeric/hyphen characters and must not be 'default'."
  }
}

variable "create_vpc" {
  description = "When true, creates a minimal single-AZ public VPC with an Internet Gateway (no NAT gateway cost). Set false to place the host in an existing/default VPC."
  type        = bool
  default     = true
}

variable "vpc_cidr" {
  description = "CIDR block for the dedicated VPC when create_vpc = true."
  type        = string
  default     = "10.42.0.0/16"

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0))
    error_message = "vpc_cidr must be a valid IPv4 CIDR block."
  }
}

variable "subnet_cidr" {
  description = "CIDR block for the public subnet when create_vpc = true."
  type        = string
  default     = "10.42.1.0/24"

  validation {
    condition     = can(cidrhost(var.subnet_cidr, 0))
    error_message = "subnet_cidr must be a valid IPv4 CIDR block."
  }
}

variable "existing_vpc_id" {
  description = "Existing VPC ID to use when create_vpc = false. When null and create_vpc = false, uses the account default VPC."
  type        = string
  default     = null
}

variable "existing_subnet_id" {
  description = "Existing Subnet ID to use when create_vpc = false. When null and create_vpc = false, picks a default VPC subnet in an AZ offering instance_type."
  type        = string
  default     = null
}

variable "root_volume_size_gb" {
  description = "Encrypted gp3 root volume size in GiB (OS, binaries, journals)."
  type        = number
  default     = 30

  validation {
    condition     = var.root_volume_size_gb >= 20 && var.root_volume_size_gb <= 500
    error_message = "root_volume_size_gb must be between 20 and 500 GiB."
  }
}

variable "data_volume_size_gb" {
  description = "Dedicated encrypted gp3 data volume mounted at /var/lib/mm for zstd .mmtick segments before R2 shipping (no auto-deletion)."
  type        = number
  default     = 150

  validation {
    condition     = var.data_volume_size_gb >= 50 && var.data_volume_size_gb <= 4096
    error_message = "data_volume_size_gb must be between 50 and 4096 GiB."
  }
}

variable "data_volume_iops" {
  description = "Provisioned IOPS for the /var/lib/mm gp3 data volume (3000 baseline is free on gp3)."
  type        = number
  default     = 3000

  validation {
    condition     = var.data_volume_iops >= 3000 && var.data_volume_iops <= 16000
    error_message = "data_volume_iops must be between 3000 and 16000."
  }
}

variable "data_volume_throughput_mbps" {
  description = "Provisioned throughput (MB/s) for the /var/lib/mm gp3 data volume (125 baseline; 250 handles burst multi-venue writes + R2 reads cleanly)."
  type        = number
  default     = 250

  validation {
    condition     = var.data_volume_throughput_mbps >= 125 && var.data_volume_throughput_mbps <= 1000
    error_message = "data_volume_throughput_mbps must be between 125 and 1000 MB/s."
  }
}

variable "kms_key_arn" {
  description = "Optional customer-managed KMS key ARN for EBS encryption. When null, uses the AWS-managed EBS KMS key."
  type        = string
  default     = null
}

variable "associate_eip" {
  description = "Allocate and associate a static Elastic IP (useful for exchange API IP allowlists; ~$3.65/mo AWS IPv4 charge)."
  type        = bool
  default     = false
}

variable "enable_detailed_monitoring" {
  description = "Enable 1-minute EC2 CloudWatch detailed monitoring (~$2.10/mo)."
  type        = bool
  default     = false
}

variable "extra_egress_tcp_ports" {
  description = "Additional outbound TCP ports beyond 443/80/53 needed by venue WebSocket endpoints (e.g. 9443 for Binance Spot WS, 8443 for alt WS)."
  type        = list(number)
  default     = [9443, 8443]

  validation {
    condition     = alltrue([for p in var.extra_egress_tcp_ports : p >= 1 && p <= 65535])
    error_message = "All ports in extra_egress_tcp_ports must be in 1..65535."
  }
}

variable "allowed_s3_bucket_arns" {
  description = "Optional S3 bucket ARNs the instance IAM role may read artifacts/configs from (least-privilege)."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for arn in var.allowed_s3_bucket_arns : can(regex("^arn:aws[a-z-]*:s3:::[a-z0-9.-]+$", arn))])
    error_message = "Each entry in allowed_s3_bucket_arns must be a valid S3 bucket ARN (arn:aws:s3:::bucket-name)."
  }
}

variable "allowed_secrets_arns" {
  description = "Optional AWS Secrets Manager secret ARNs the instance IAM role may read via GetSecretValue (least-privilege)."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for arn in var.allowed_secrets_arns : can(regex("^arn:aws[a-z-]*:secretsmanager:", arn))])
    error_message = "Each entry in allowed_secrets_arns must be a valid Secrets Manager ARN."
  }
}

variable "create_trading_secret" {
  description = "Create an AWS Secrets Manager secret '<name_prefix>/trading-keys-*' that only this host's instance role may read. Terraform owns the container and the IAM grant, never the value: sync_trading_secrets.sh writes the JSON env map from the operator's Keychain, so credentials never land in Terraform state."
  type        = bool
  default     = true
}

variable "housekeeping_cores" {
  description = "CPU core list reserved for OS, NIC IRQs, and R2 shipper (default '0'; on 8-core c7g.2xlarge you can optionally set '0-1'). Remaining cores are isolated via GRUB isolcpus/nohz_full."
  type        = string
  default     = "0"

  validation {
    condition     = can(regex("^[0-9]+(-[0-9]+)?$", var.housekeeping_cores))
    error_message = "housekeeping_cores must be a single core index (e.g. '0') or contiguous range starting at 0 (e.g. '0-1')."
  }
}

variable "enable_auto_reboot_after_tuning" {
  description = "Automatically reboot once at the end of initial cloud-init bootstrap so GRUB isolcpus/nohz_full kernel arguments take effect."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Additional AWS tags applied to all resources."
  type        = map(string)
  default     = {}
}
