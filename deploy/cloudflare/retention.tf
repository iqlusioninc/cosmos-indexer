# The managed rule set owns the complete lifecycle policy of a dedicated
# private bucket. Existing operators must opt in explicitly.
variable "checkpoint_retention_days" {
  type        = number
  default     = 0
  description = "Expire v2 checkpoint bodies after 2–30 days. Zero leaves the bucket lifecycle unmanaged."
  validation {
    condition = var.checkpoint_retention_days == 0 || (
      floor(var.checkpoint_retention_days) == var.checkpoint_retention_days &&
      var.checkpoint_retention_days >= 2 && var.checkpoint_retention_days <= 30
    )
    error_message = "Choose zero or a whole number of days from 2 through 30."
  }
}

resource "cloudflare_r2_bucket_lifecycle" "checkpoints" {
  count       = var.checkpoint_retention_days > 0 ? 1 : 0
  account_id  = var.account_id
  bucket_name = cloudflare_r2_bucket.store["checkpoints"].name
  rules = [{
    id         = "Retain recent private edge snapshots"
    enabled    = true
    conditions = { prefix = "v2/checkpoints/" }
    delete_objects_transition = {
      condition = { type = "Age", max_age = 86400 * var.checkpoint_retention_days }
    }
    abort_multipart_uploads_transition = {
      condition = { type = "Age", max_age = 86400 }
    }
  }]
}
