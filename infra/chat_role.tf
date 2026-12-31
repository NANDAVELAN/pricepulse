# The login for SQL written by the chat's LLM. The app switches to this role only for that SQL.
# IAM lets it run queries on one workgroup; what it may read is set by the Redshift grants in docs/deployment.md.

resource "aws_iam_role" "chat" {
  name                 = "pricepulse-chat-role"
  description          = "Read-only Redshift login for the SQL that the PricePulse chat writes"
  max_session_duration = 3600

  # The hosted server, and the admin role used on the local PC
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = { AWS = [
        "arn:aws:iam::${data.aws_caller_identity.me.account_id}:role/pricepulse-app-ec2-role",
        "arn:aws:iam::${data.aws_caller_identity.me.account_id}:role/managed/AccountFullAccessRole",
      ] }
      Action = "sts:AssumeRole"
    }]
  })

  tags = { Project = "pricepulse" }
}

data "aws_redshiftserverless_workgroup" "pricepulse" {
  workgroup_name = "pricepulse-wg"
}

resource "aws_iam_role_policy" "chat" {
  name = "run-chat-queries"
  role = aws_iam_role.chat.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["redshift-data:ExecuteStatement", "redshift-serverless:GetCredentials"]
        Resource = data.aws_redshiftserverless_workgroup.pricepulse.arn
      },
      {
        # Only the results of its own queries
        Effect    = "Allow"
        Action    = ["redshift-data:DescribeStatement", "redshift-data:GetStatementResult", "redshift-data:CancelStatement"]
        Resource  = "*"
        Condition = { StringEquals = { "redshift-data:statement-owner-iam-userid" = "$${aws:userid}" } }
      },
    ]
  })
}

output "chat_role_arn" {
  description = "Put this in CHAT_ROLE_ARN, in the local .env and in /etc/pricepulse.env on the server"
  value       = aws_iam_role.chat.arn
}
