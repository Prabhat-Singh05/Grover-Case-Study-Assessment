variable "bucket_name" {
  description = "Globally unique name for the new event bucket."
  type        = string
  default     = "grover-assessment"
}

variable "region" {
  description = "AWS region for the event bucket."
  type        = string
  default     = "eu-central-1"
}

variable "prefix" {
  description = "Event key prefix, including its trailing slash."
  type        = string
  default     = "ecommerce/events/"
  validation {
    condition     = can(regex("^([a-zA-Z0-9._-]+/)+$", var.prefix))
    error_message = "Use slash-terminated path segments with letters, digits, periods, underscores or hyphens."
  }
}
