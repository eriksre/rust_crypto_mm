output "instance_id" {
  description = "EC2 instance ID of the trading & recording host."
  value       = aws_instance.mm.id
}

output "instance_type" {
  description = "Provisioned EC2 instance type."
  value       = aws_instance.mm.instance_type
}

output "architecture" {
  description = "Detected CPU architecture (x86_64 or arm64)."
  value       = local.ec2_arch
}

output "availability_zone" {
  description = "Availability zone name (account-specific) where the host and data EBS volume reside."
  value       = aws_instance.mm.availability_zone
}

output "availability_zone_id" {
  description = "Physical AZ ID (same data center in every AWS account) where the host resides."
  value       = local.az_id_by_name[aws_instance.mm.availability_zone]
}

output "aws_region" {
  description = "AWS region of the host."
  value       = var.aws_region
}

output "aws_account_id" {
  description = "AWS account that owns this workspace's resources (provision_host.sh refuses to plan with credentials for a different account)."
  value       = data.aws_caller_identity.current.account_id
}

output "host_profile" {
  description = "Host profile (= Terraform workspace) this host was provisioned from, or null for an ad-hoc terraform.tfvars host."
  value       = var.host_profile
}

output "ami_id" {
  description = "Resolved official Ubuntu 24.04 LTS AMI ID."
  value       = data.aws_ami.ubuntu_2404.id
}

output "private_ip" {
  description = "Private VPC IPv4 address of the host."
  value       = aws_instance.mm.private_ip
}

output "public_ip" {
  description = "Public IPv4 address (EIP if associate_eip = true, else ephemeral public IP)."
  value       = var.associate_eip ? aws_eip.mm[0].public_ip : aws_instance.mm.public_ip
}

output "data_volume_id" {
  description = "Encrypted gp3 EBS volume ID mounted at /var/lib/mm."
  value       = aws_ebs_volume.mm_data.id
}

output "security_group_id" {
  description = "Zero-ingress security group ID attached to the host."
  value       = aws_security_group.mm.id
}

output "iam_role_arn" {
  description = "Least-privilege IAM role ARN attached to the EC2 instance profile."
  value       = aws_iam_role.mm.arn
}

output "ssm_start_session_command" {
  description = "Ready-to-run SSM Session Manager command (no SSH keys or inbound ports required)."
  value       = "TMPDIR=/tmp aws ssm start-session --target ${aws_instance.mm.id} --region ${var.aws_region}"
}

output "trading_secret_arn" {
  description = "Secrets Manager secret holding this host's trading credentials (JSON env map), or null when create_trading_secret = false. Filled by sync_trading_secrets.sh, rendered to /etc/mm/trading.env."
  value       = var.create_trading_secret ? aws_secretsmanager_secret.trading[0].arn : null
}
