package uc.authz

# M5 default-deny authorization policy for UC serving resources.
# Roles match data_platform.auth.SERVING_ACCESS_MATRIX:
#   analyst_shipping / analyst_finance: own-domain gold + clean silver
#   platform_admin: all schemas/tables including bronze and quarantine
#   quarantine_reader: quarantine tables in silver only
# Unknown/absent roles and bronze access for analysts are denied.

default allow = false

is_admin if input.role == "platform_admin"
is_quarantine_reader if input.role == "quarantine_reader"

is_analyst if {
  startswith(input.role, "analyst_")
}

is_quarantine if contains(lower(input.table), "quarantine")
is_bronze if input.schema == "bronze"
is_clean_serving if input.schema == "gold"
is_clean_serving if { input.schema == "silver"; not is_quarantine }

domain_ok if {
  input.role == "analyst_shipping"
  startswith(input.catalog, "shipping_")
}
domain_ok if {
  input.role == "analyst_finance"
  startswith(input.catalog, "finance_")
}

allow if is_admin
allow if {
  is_quarantine_reader
  input.schema == "silver"
  is_quarantine
}
allow if {
  is_analyst
  domain_ok
  is_clean_serving
  not is_bronze
}
