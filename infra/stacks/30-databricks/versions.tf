terraform {
  required_version = "~> 1.11"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.60"
    }
    # Chỉ để đọc account ID từ cấu hình công khai của workspace (rule set của sp-test-bi).
    http = {
      source  = "hashicorp/http"
      version = "~> 3.5"
    }
  }

  backend "azurerm" {
    key = "databricks.tfstate"
  }
}

# Local: `az login` của P1. CI: phiên đăng nhập của azure/login (UAMI).
provider "databricks" {
  host                        = local.core.databricks_workspace_url
  azure_workspace_resource_id = local.core.databricks_workspace_id
  auth_type                   = "azure-cli"
}
