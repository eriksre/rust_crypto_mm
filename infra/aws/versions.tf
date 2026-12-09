terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.60, < 7.0"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = merge(
      {
        Project   = "rust_crypto_mm"
        ManagedBy = "terraform"
        Component = "trading-host"
      },
      var.host_profile == null ? {} : { HostProfile = var.host_profile },
      var.tags
    )
  }
}
