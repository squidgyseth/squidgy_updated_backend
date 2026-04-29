-- Migration: 007_billing_intervals
-- Allows multiple billing intervals per product (monthly, yearly, etc).
-- A yearly version of "Content Team" is just another row with billing_interval='year'
-- and a different stripe_price_id.

alter table public.products
  add column if not exists billing_interval text not null default 'month'
    check (billing_interval in ('day','week','month','year'));

-- The old unique index excluded billing_interval; recreate with it included
drop index if exists products_active_lookup;

create unique index products_active_lookup
  on public.products (
    coalesce(team_id, ''),
    coalesce(agent_id, ''),
    whitelabel_id,
    currency,
    billing_interval
  ) where active;

comment on column public.products.billing_interval is
  'Subscription billing cadence. Stripe Price interval must match.';
