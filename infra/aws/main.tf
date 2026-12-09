locals {
  # Graviton families carry 'g' after the generation digit (c7g, c7gd, c7gn, c8g, m7g, r7g, etc.).
  is_arm64 = can(regex("^[a-z][0-9]+g[a-z]*\\.", var.instance_type))
  ami_arch = local.is_arm64 ? "arm64" : "amd64"
  ec2_arch = local.is_arm64 ? "arm64" : "x86_64"

  offered_azs = sort(data.aws_ec2_instance_type_offerings.selected.locations)

  # AZ names (ap-northeast-1a) are shuffled per AWS account; AZ IDs (apne1-az4) name the physical
  # data center. Resolve a pinned ID to this account's name so the host lands next to the venue.
  az_name_by_id = zipmap(data.aws_availability_zones.region.zone_ids, data.aws_availability_zones.region.names)
  az_id_by_name = zipmap(data.aws_availability_zones.region.names, data.aws_availability_zones.region.zone_ids)

  selected_az = (
    var.availability_zone_id != null ? local.az_name_by_id[var.availability_zone_id] :
    var.availability_zone != null ? var.availability_zone :
    local.offered_azs[0]
  )
  selected_az_id = local.az_id_by_name[local.selected_az]

  vpc_id = var.create_vpc ? aws_vpc.mm[0].id : (
    var.existing_vpc_id != null ? var.existing_vpc_id : data.aws_vpc.default[0].id
  )

  subnet_id = var.create_vpc ? aws_subnet.mm_public[0].id : (
    var.existing_subnet_id != null ? var.existing_subnet_id : data.aws_subnet.default_az[0].id
  )

  readable_secret_arns = concat(var.allowed_secrets_arns, aws_secretsmanager_secret.trading[*].arn)
  has_optional_iam     = length(var.allowed_s3_bucket_arns) > 0 || length(local.readable_secret_arns) > 0
}

data "aws_caller_identity" "current" {}

# Available standard AZs in aws_region (Local/Wavelength zones excluded).
data "aws_availability_zones" "region" {
  state = "available"

  filter {
    name   = "zone-type"
    values = ["availability-zone"]
  }

  lifecycle {
    postcondition {
      condition     = var.availability_zone_id == null || contains(self.zone_ids, var.availability_zone_id)
      error_message = "availability_zone_id '${coalesce(var.availability_zone_id, "(unset)")}' is not an available AZ in ${var.aws_region}. Available AZ IDs: ${join(", ", self.zone_ids)}."
    }

    postcondition {
      condition     = var.availability_zone == null || contains(self.names, var.availability_zone)
      error_message = "availability_zone '${coalesce(var.availability_zone, "(unset)")}' is not an available AZ in ${var.aws_region}. Available AZs: ${join(", ", self.names)}."
    }

    postcondition {
      condition = (
        var.availability_zone_id == null || var.availability_zone == null ||
        try(self.names[index(self.zone_ids, var.availability_zone_id)] == var.availability_zone, false)
      )
      error_message = "availability_zone '${coalesce(var.availability_zone, "(unset)")}' and availability_zone_id '${coalesce(var.availability_zone_id, "(unset)")}' name different data centers in this AWS account (AZ names are shuffled per account). Drop availability_zone and keep the AZ ID."
    }
  }
}

# Verify which AZs in the target region offer the chosen instance type (e.g. c7a.xlarge).
data "aws_ec2_instance_type_offerings" "selected" {
  location_type = "availability-zone"

  filter {
    name   = "instance-type"
    values = [var.instance_type]
  }

  lifecycle {
    postcondition {
      condition     = length(self.locations) > 0
      error_message = "${var.instance_type} is not offered in any AZ of ${var.aws_region}. Pick an instance type this region sells (e.g. c7g/c8g Graviton where c7a is absent)."
    }
  }
}

# Official Canonical Ubuntu 24.04 LTS (Noble Numbat) AMI matched automatically to x86_64 or arm64.
data "aws_ami" "ubuntu_2404" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-${local.ami_arch}-server-*"]
  }

  filter {
    name   = "architecture"
    values = [local.ec2_arch]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }

  filter {
    name   = "root-device-type"
    values = ["ebs"]
  }

  filter {
    name   = "state"
    values = ["available"]
  }
}

# Optional default VPC lookups when create_vpc = false and explicit IDs are not passed.
data "aws_vpc" "default" {
  count   = !var.create_vpc && var.existing_vpc_id == null ? 1 : 0
  default = true
}

data "aws_subnet" "default_az" {
  count             = !var.create_vpc && var.existing_subnet_id == null ? 1 : 0
  vpc_id            = local.vpc_id
  availability_zone = local.selected_az
  default_for_az    = true
}

# ------------------------------------------------------------------------------
# Minimal Single-AZ Public VPC (zero NAT gateway cost)
# ------------------------------------------------------------------------------
resource "aws_vpc" "mm" {
  count = var.create_vpc ? 1 : 0

  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = {
    Name = "${var.name_prefix}-vpc"
  }
}

resource "aws_internet_gateway" "mm" {
  count  = var.create_vpc ? 1 : 0
  vpc_id = aws_vpc.mm[0].id

  tags = {
    Name = "${var.name_prefix}-igw"
  }
}

resource "aws_subnet" "mm_public" {
  count = var.create_vpc ? 1 : 0

  vpc_id                  = aws_vpc.mm[0].id
  cidr_block              = var.subnet_cidr
  availability_zone       = local.selected_az
  map_public_ip_on_launch = true

  tags = {
    Name = "${var.name_prefix}-public-${local.selected_az}"
  }
}

resource "aws_route_table" "mm_public" {
  count  = var.create_vpc ? 1 : 0
  vpc_id = aws_vpc.mm[0].id

  tags = {
    Name = "${var.name_prefix}-public-rt"
  }
}

resource "aws_route" "mm_internet" {
  count                  = var.create_vpc ? 1 : 0
  route_table_id         = aws_route_table.mm_public[0].id
  destination_cidr_block = "0.0.0.0/0"
  gateway_id             = aws_internet_gateway.mm[0].id
}

resource "aws_route_table_association" "mm_public" {
  count          = var.create_vpc ? 1 : 0
  subnet_id      = aws_subnet.mm_public[0].id
  route_table_id = aws_route_table.mm_public[0].id
}

# ------------------------------------------------------------------------------
# Security Group: ZERO inbound ports (no SSH 22 — SSM Session Manager only!)
# ------------------------------------------------------------------------------
resource "aws_security_group" "mm" {
  name_prefix = "${var.name_prefix}-sg-"
  description = "Zero-ingress trading & recording host SG (SSM Session Manager access only)"
  vpc_id      = local.vpc_id

  lifecycle {
    create_before_destroy = true
  }

  tags = {
    Name = "${var.name_prefix}-sg"
  }
}

resource "aws_vpc_security_group_egress_rule" "https_wss" {
  security_group_id = aws_security_group.mm.id
  description       = "Outbound HTTPS/WSS to exchanges, Cloudflare R2/Workers, and AWS SSM endpoints"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_egress_rule" "extra_ws_tcp" {
  for_each = toset([for p in var.extra_egress_tcp_ports : tostring(p)])

  security_group_id = aws_security_group.mm.id
  description       = "Outbound exchange WebSocket TCP port ${each.value}"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = tonumber(each.value)
  to_port           = tonumber(each.value)
}

resource "aws_vpc_security_group_egress_rule" "apt_http" {
  security_group_id = aws_security_group.mm.id
  description       = "Outbound HTTP for Ubuntu apt package repositories"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
}

resource "aws_vpc_security_group_egress_rule" "dns_udp" {
  security_group_id = aws_security_group.mm.id
  description       = "Outbound DNS over UDP"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "udp"
  from_port         = 53
  to_port           = 53
}

resource "aws_vpc_security_group_egress_rule" "dns_tcp" {
  security_group_id = aws_security_group.mm.id
  description       = "Outbound DNS over TCP"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 53
  to_port           = 53
}

resource "aws_vpc_security_group_egress_rule" "ntp_udp" {
  security_group_id = aws_security_group.mm.id
  description       = "Outbound NTP fallback (primary time sync uses link-local 169.254.169.123 and /dev/ptp0)"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "udp"
  from_port         = 123
  to_port           = 123
}

resource "aws_vpc_security_group_egress_rule" "icmp_diag" {
  security_group_id = aws_security_group.mm.id
  description       = "Outbound ICMP for latency diagnostics (ping, mtr) and path MTU checks"
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "icmp"
  from_port         = -1
  to_port           = -1
}

# ------------------------------------------------------------------------------
# Least-Privilege IAM Role & Instance Profile (SSM Session Manager + optional S3/Secrets)
# ------------------------------------------------------------------------------
data "aws_iam_policy_document" "ec2_assume_role" {
  statement {
    sid     = "EC2AssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "mm" {
  name_prefix        = "${var.name_prefix}-role-"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume_role.json

  tags = {
    Name = "${var.name_prefix}-role"
  }
}

resource "aws_iam_role_policy_attachment" "ssm_core" {
  role       = aws_iam_role.mm.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

data "aws_iam_policy_document" "optional_access" {
  count = local.has_optional_iam ? 1 : 0

  dynamic "statement" {
    for_each = length(var.allowed_s3_bucket_arns) > 0 ? [1] : []
    content {
      sid    = "ReadReleaseArtifactsFromS3"
      effect = "Allow"
      actions = [
        "s3:GetObject",
        "s3:ListBucket",
      ]
      resources = concat(
        var.allowed_s3_bucket_arns,
        [for arn in var.allowed_s3_bucket_arns : "${arn}/*"]
      )
    }
  }

  dynamic "statement" {
    for_each = length(local.readable_secret_arns) > 0 ? [1] : []
    content {
      sid       = "ReadConfiguredSecrets"
      effect    = "Allow"
      actions   = ["secretsmanager:GetSecretValue"]
      resources = local.readable_secret_arns
    }
  }
}

# ------------------------------------------------------------------------------
# Trading credentials: Terraform creates the container and the read grant only.
# The value (a JSON map of env vars) is written by sync_trading_secrets.sh from the operator's
# macOS Keychain and rendered on the host to /etc/mm/trading.env, so it never enters tfstate.
# ------------------------------------------------------------------------------
resource "aws_secretsmanager_secret" "trading" {
  count = var.create_trading_secret ? 1 : 0

  name_prefix             = "${var.name_prefix}/trading-keys-"
  description             = "Venue trading credentials for ${var.name_prefix} (JSON env map). Written by infra/aws/sync_trading_secrets.sh; source of truth is the operator Keychain (scripts/secrets/mmkeys.py)."
  recovery_window_in_days = 7

  tags = {
    Name = "${var.name_prefix}-trading-keys"
  }
}

resource "aws_iam_role_policy" "optional_access" {
  count  = local.has_optional_iam ? 1 : 0
  name   = "${var.name_prefix}-optional-read"
  role   = aws_iam_role.mm.id
  policy = data.aws_iam_policy_document.optional_access[0].json
}

resource "aws_iam_instance_profile" "mm" {
  name_prefix = "${var.name_prefix}-profile-"
  role        = aws_iam_role.mm.name
}

# ------------------------------------------------------------------------------
# EC2 Trading & Recording Instance + Dedicated Encrypted gp3 Data Volume
# ------------------------------------------------------------------------------
resource "aws_ebs_volume" "mm_data" {
  availability_zone = local.selected_az
  size              = var.data_volume_size_gb
  type              = "gp3"
  iops              = var.data_volume_iops
  throughput        = var.data_volume_throughput_mbps
  encrypted         = true
  kms_key_id        = var.kms_key_arn

  tags = {
    Name    = "${var.name_prefix}-data"
    Mount   = "/var/lib/mm"
    Purpose = "zstd-mmtick-segments-no-ttl"
  }
}

resource "aws_instance" "mm" {
  ami                         = data.aws_ami.ubuntu_2404.id
  instance_type               = var.instance_type
  availability_zone           = local.selected_az
  subnet_id                   = local.subnet_id
  vpc_security_group_ids      = [aws_security_group.mm.id]
  iam_instance_profile        = aws_iam_instance_profile.mm.name
  ebs_optimized               = true
  monitoring                  = var.enable_detailed_monitoring
  user_data_replace_on_change = false

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
    instance_metadata_tags      = "enabled"
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_size_gb
    encrypted             = true
    kms_key_id            = var.kms_key_arn
    delete_on_termination = true
  }

  user_data_base64 = base64gzip(templatefile("${path.module}/user_data.sh.tftpl", {
    data_volume_id_clean = replace(aws_ebs_volume.mm_data.id, "-", "")
    housekeeping_cores   = var.housekeeping_cores
    auto_reboot          = var.enable_auto_reboot_after_tuning
    tune_linux_b64       = filebase64("${path.module}/tune_linux.sh")
    ship_r2_b64          = filebase64("${path.module}/ship_r2.sh")
    recorder_service_b64 = filebase64("${path.module}/systemd/mm-recorder.service")
    shipper_service_b64  = filebase64("${path.module}/systemd/mm-r2-shipper.service")
    engine_service_b64   = filebase64("${path.module}/systemd/mm-engine.service")
    nic_tune_service_b64 = filebase64("${path.module}/systemd/mm-nic-tune.service")
  }))

  lifecycle {
    # user_data only runs on first boot (cloud-init per-instance), and changing it makes the AWS
    # provider STOP/START the instance. Existing hosts take script/tuning changes via
    # `deploy_binary.sh --sync-scripts --retune`; new hosts get the current scripts at creation.
    # Rebuild a host from scratch deliberately with `terraform apply -replace=aws_instance.mm`.
    ignore_changes = [ami, user_data_base64]

    precondition {
      condition     = var.host_profile == null || var.host_profile == terraform.workspace
      error_message = "host_profile '${coalesce(var.host_profile, "(unset)")}' does not match the selected Terraform workspace '${terraform.workspace}'. Applying it here would move or replace another host. Use ./provision_host.sh --host ${coalesce(var.host_profile, "(unset)")}."
    }

    precondition {
      condition     = contains(local.offered_azs, local.selected_az)
      error_message = "${var.instance_type} is not offered in ${local.selected_az} (${local.selected_az_id}). AZs offering it in ${var.aws_region}: ${join(", ", local.offered_azs)}."
    }
  }

  tags = {
    Name         = "${var.name_prefix}-host"
    Architecture = local.ec2_arch
  }
}

resource "aws_volume_attachment" "mm_data" {
  device_name = "/dev/sdf"
  volume_id   = aws_ebs_volume.mm_data.id
  instance_id = aws_instance.mm.id
}

resource "aws_eip" "mm" {
  count    = var.associate_eip ? 1 : 0
  domain   = "vpc"
  instance = aws_instance.mm.id

  tags = {
    Name = "${var.name_prefix}-eip"
  }
}
