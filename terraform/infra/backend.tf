terraform {
  backend "s3" {
    bucket       = "temitopeasama-cdebites-tfstate"
    key          = "infra/terraform.tfstate"
    region       = "eu-central-1"
    encrypt      = true
    use_lockfile = true
  }
}
