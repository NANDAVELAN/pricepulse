# PricePulse infrastructure as code: the two price sync queues. The roles are in github_deploy.tf and chat_role.tf.
# They were made by hand in the console and brought under Terraform with `terraform import` (see README.md here).

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = "us-east-1"
}

# The account id comes from your AWS login, so it never has to be written in this public repo
data "aws_caller_identity" "me" {}
data "aws_region" "here" {}

locals {
  arn_prefix = "arn:aws:sqs:${data.aws_region.here.region}:${data.aws_caller_identity.me.account_id}"
}

# The app sends one message here per Sync prices click; the pricepulse-price-sync Lambda reads it
resource "aws_sqs_queue" "price_sync" {
  name                       = "pricepulse-price-sync-q"
  visibility_timeout_seconds = 360  # longer than the Lambda can run, so a message is not handed out twice
  message_retention_seconds  = 3600 # a sync older than an hour is no longer wanted
  max_message_size           = 1048576
  sqs_managed_sse_enabled    = true
  redrive_policy = jsonencode({
    deadLetterTargetArn = "${local.arn_prefix}:pricepulse-price-sync-dlq"
    maxReceiveCount     = 3 # must match MAX_TRIES in the Lambda
  })
}

# Messages that failed 3 times wait here for 14 days
resource "aws_sqs_queue" "price_sync_dlq" {
  name                       = "pricepulse-price-sync-dlq"
  visibility_timeout_seconds = 6
  message_retention_seconds  = 1209600
  max_message_size           = 1048576
  sqs_managed_sse_enabled    = true
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = ["${local.arn_prefix}:pricepulse-price-sync-q"]
  })
}
