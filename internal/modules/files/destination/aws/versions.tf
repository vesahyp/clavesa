terraform {
  # >= 1.3 required for optional() in type constraints.
  required_version = ">= 1.3"
  # Exact pins, not ranges: clavesa runs `terraform init -upgrade`, which
  # ignores the lock file. Pinned after HCSEC-2026-64 (HashiCorp CI breach,
  # 2026-12-05); jeeves TODO.md has the line to lift them.
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.73.0"
    }
  }
}
