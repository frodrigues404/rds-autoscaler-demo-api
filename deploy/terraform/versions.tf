terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
    http = {
      source  = "hashicorp/http"
      version = "~> 3.4"
    }
    local = {
      source  = "hashicorp/local"
      version = "~> 2.5"
    }
  }
}

# Credentials come from the environment (AWS_PROFILE or the usual variables).
provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = "rds-autoscaler-demo"
      ManagedBy = "terraform"
    }
  }
}
