terraform {
  # >= 1.3 required for optional() in type constraints.
  # >= 1.9 required to enable cross-variable validation on the `sql` variable
  # (see variables.tf). If you need that validation and are on < 1.9, remove
  # the validation block and enforce the constraint via CI or code review.
  required_version = ">= 1.3"
  # Exact pins, not ranges: clavesa runs `terraform init -upgrade`, which
  # ignores the lock file. Pinned after HCSEC-2026-64 (HashiCorp CI breach,
  # 2026-12-05); jeeves TODO.md has the line to lift them.
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 6.73.0" # needs >= 5.6: open_table_format_input
    }
  }
}
