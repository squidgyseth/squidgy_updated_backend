-- Migration: 010_one_off_payments
-- Adds support for one-off / lifetime products. These use Stripe mode='payment'
-- (not 'subscription'), produce no Stripe subscription, and create an
-- entitlement with a "lifetime" period_end and no source_subscription_id.

alter table public.products
  add column if not exists purchase_type text not null default 'subscription'
    check (purchase_type in ('subscription', 'one_off'));

comment on column public.products.purchase_type is
  'subscription = recurring (default); one_off = single charge for permanent access';

-- Allow entitlements with no source subscription (one-off / free tier)
alter table public.entitlements
  alter column source_subscription_id drop not null;

alter table public.entitlements
  add column if not exists source_payment_session_id text;

comment on column public.entitlements.source_payment_session_id is
  'Stripe checkout session id for one-off payments. Mutually exclusive with source_subscription_id.';

create index if not exists entitlements_payment_session
  on public.entitlements (source_payment_session_id)
  where source_payment_session_id is not null;

-- Recreate the products unique index to include purchase_type so a 'one_off'
-- variant of the same (agent_id, whitelabel_id, currency, interval) can coexist
-- with the regular subscription variant.
drop index if exists products_active_lookup;
create unique index products_active_lookup
  on public.products (
    coalesce(team_id, ''),
    coalesce(agent_id, ''),
    whitelabel_id,
    currency,
    billing_interval,
    purchase_type
  ) where active;
