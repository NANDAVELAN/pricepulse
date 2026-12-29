# Lets GitHub Actions deploy the price sync Lambda without any stored AWS keys.
# GitHub proves which repo and branch a run comes from (OIDC), and AWS hands that run
# short-lived credentials for the role below. Nothing else can use the role.

locals {
  # GitHub names the repo with its permanent IDs, so another repo that gets the same name later is refused.
  # Shown by: gh api repos/NANDAVELAN/pricepulse/actions/oidc/customization/sub
  github_repo       = "NANDAVELAN@145291112/pricepulse@1495487275"
  price_sync_lambda = "arn:aws:lambda:${data.aws_region.here.region}:${data.aws_caller_identity.me.account_id}:function:pricepulse-price-sync"
}

# Tells AWS to trust sign-in tokens issued by GitHub Actions
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "github_deploy" {
  name                 = "pricepulse-github-deploy"
  description          = "Used by GitHub Actions on the main branch of NANDAVELAN/pricepulse to deploy the price sync Lambda"
  max_session_duration = 3600

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = aws_iam_openid_connect_provider.github.arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          # Only runs from the main branch of this repo; forks and other branches are refused
          "token.actions.githubusercontent.com:sub" = "repo:${local.github_repo}:ref:refs/heads/main"
        }
      }
    }]
  })
}

# The only things the role may do: replace the code of one Lambda, publish a version, and check on it
resource "aws_iam_role_policy" "github_deploy" {
  name = "deploy-price-sync-lambda"
  role = aws_iam_role.github_deploy.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "lambda:UpdateFunctionCode",
        "lambda:PublishVersion",
        "lambda:GetFunction",
        "lambda:GetFunctionConfiguration",
      ]
      Resource = local.price_sync_lambda
    }]
  })
}

output "github_deploy_role_arn" {
  description = "Put this in the repo's AWS_DEPLOY_ROLE_ARN secret"
  value       = aws_iam_role.github_deploy.arn
}
