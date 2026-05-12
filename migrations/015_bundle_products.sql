-- Migration: 015_bundle_products
-- A bundle product grants entitlements to MULTIPLE teams in one subscription.
-- When the subscription activates, _refresh_entitlements creates one row per
-- team_id in bundle_team_ids. Normal products have NULL here.

alter table public.products
  add column if not exists bundle_team_ids text[],
  add column if not exists bundle_label text;

comment on column public.products.bundle_team_ids is
  'Array of team_ids this product grants. NULL for single-team/agent products. '
  'e.g. {content,marketing,admin,sales,support} for All Access.';

comment on column public.products.bundle_label is
  'Marketing label for the bundle, e.g. "All Access" or "Growth Bundle".';
