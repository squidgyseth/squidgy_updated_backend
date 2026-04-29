-- Migration: 001_billing_core
-- Creates the billing foundation: products, subscriptions, entitlements.

-- Products: (team_id | agent_id) x whitelabel x currency -> Stripe price
create table public.products (
  id                      uuid primary key default gen_random_uuid(),
  sku                     text unique not null,
  name                    text not null,
  team_id                 text,
  agent_id                text,
  whitelabel_id           text not null,
  currency                char(3) not null default 'USD',
  stripe_price_id         text not null,
  base_monthly_cents      integer not null default 0,
  included_units          integer,
  overage_cents_per_unit  integer,
  active                  boolean not null default true,
  created_at              timestamptz not null default now(),
  updated_at              timestamptz not null default now(),
  constraint products_team_xor_agent
    check ((team_id is not null) <> (agent_id is not null))
);

create unique index products_active_lookup
  on public.products (coalesce(team_id, ''), coalesce(agent_id, ''), whitelabel_id, currency)
  where active;

create index products_stripe_price
  on public.products (stripe_price_id);


-- Subscriptions: mirror of Stripe subscription state
create table public.subscriptions (
  id                        uuid primary key default gen_random_uuid(),
  account_id                uuid not null,
  whitelabel_id             text not null,
  stripe_subscription_id    text unique not null,
  stripe_customer_id        text not null,
  product_id                uuid not null references public.products(id),
  status                    text not null,
  current_period_start      timestamptz,
  current_period_end        timestamptz,
  trial_end                 timestamptz,
  canceled_at               timestamptz,
  created_at                timestamptz not null default now(),
  updated_at                timestamptz not null default now()
);

create index subscriptions_account
  on public.subscriptions (account_id, whitelabel_id);

create index subscriptions_active
  on public.subscriptions (account_id)
  where status in ('active', 'trialing');

create index subscriptions_customer
  on public.subscriptions (stripe_customer_id);


-- Entitlements: derived access rows, refreshed on subscription change
create table public.entitlements (
  id                      uuid primary key default gen_random_uuid(),
  account_id              uuid not null,
  whitelabel_id           text not null,
  team_id                 text,
  agent_id                text,
  included_units          integer,
  period_start            timestamptz not null,
  period_end              timestamptz not null,
  source_subscription_id  uuid not null references public.subscriptions(id) on delete cascade,
  created_at              timestamptz not null default now(),
  constraint entitlements_team_xor_agent
    check ((team_id is not null) <> (agent_id is not null))
);

create index entitlements_lookup
  on public.entitlements (account_id, whitelabel_id, period_end desc);


-- updated_at trigger function
create or replace function public.set_updated_at()
returns trigger language plpgsql as $$
begin
  new.updated_at = now();
  return new;
end $$;

create trigger products_updated_at
  before update on public.products
  for each row execute function public.set_updated_at();

create trigger subscriptions_updated_at
  before update on public.subscriptions
  for each row execute function public.set_updated_at();
