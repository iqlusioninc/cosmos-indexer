resource "cloudflare_zone_setting" "h3" {
  count      = var.manage_zone_policy ? 1 : 0
  zone_id    = var.zone_id
  setting_id = "http3"
  value      = "on"
}

resource "cloudflare_ruleset" "firewall" {
  count   = var.manage_zone_policy ? 1 : 0
  zone_id = var.zone_id
  name    = "Wallet API allowlist"
  kind    = "zone"
  phase   = "http_request_firewall_custom"
  rules = [{
    ref    = "wallet_methods"
    action = "block"
    expression = trimspace(<<-RULE
      (${local.api_match} and not (
        (http.request.method eq "POST" and http.request.uri.path in {"/v1/sync" "/v1/stream" "/v1/authority"}) or
        (http.host eq "${local.api}" and http.request.method eq "POST" and http.request.uri.path in {"/v1/simulate" "/v1/broadcast" "/v1/broadcast/direct" "/v1/tx/stream"}) or
        (http.request.method eq "GET" and (http.request.uri.path eq "/healthz" or starts_with(http.request.uri.path, "/v1/bucket/")))
      )) or (http.host eq "${local.cdn}" and not http.request.method in {"GET" "HEAD"})
    RULE
    )
  }]
}

resource "cloudflare_ruleset" "rate" {
  count   = var.manage_zone_policy ? 1 : 0
  zone_id = var.zone_id
  name    = "Wallet service request budgets"
  kind    = "zone"
  phase   = "http_ratelimit"
  rules = [for service, budget in { api = 600, auth = 30 } : {
    ref        = "wallet_${service}_budget"
    action     = "block"
    expression = "(${service == "api" ? local.api_match : local.auth_match}) and http.request.uri.path ne \"/healthz\""
    ratelimit = {
      characteristics     = ["cf.colo.id", "ip.src"]
      requests_per_period = budget
      period              = 60
      mitigation_timeout  = 60
    }
  }]
}

resource "cloudflare_ruleset" "cache" {
  count   = var.manage_zone_policy ? 1 : 0
  zone_id = var.zone_id
  name    = "Wallet data cache boundaries"
  kind    = "zone"
  phase   = "http_request_cache_settings"
  rules = [
    {
      ref               = "wallet_session"
      expression        = "(${local.api_match}) or (${local.auth_match})"
      action            = "set_cache_settings"
      action_parameters = { cache = false }
    },
    {
      ref        = "wallet_archive"
      expression = "http.host eq \"${local.cdn}\" and (starts_with(http.request.uri.path, \"/history/\") or starts_with(http.request.uri.path, \"/denoms/\") or starts_with(http.request.uri.path, \"/proofs/\"))"
      action     = "set_cache_settings"
      action_parameters = {
        cache    = true
        edge_ttl = { mode = "bypass_by_default" }
      }
    }
  ]
}
