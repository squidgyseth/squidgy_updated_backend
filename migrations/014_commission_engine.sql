-- Migration: 014_commission_engine
-- Versioned commission rules + computed commission events.
-- Each invoice payment looks up the referee's signup_attribution and the
-- rule version effective at signup, then writes an immutable commission_event.
-- Payouts are tracked separately (manual transfer until App Store launches).

create table public.commission_rules (
  id                    uuid primary key default gen_random_uuid(),
  version               text unique not null,             -- 'v1', 'v2', …
  rule_type             text not null check (rule_type in ('platform_referrer', 'builder_affiliate')),
  rate_pct              numeric(5,2) not null,            -- e.g. 10.00
  window_months         integer not null,                 -- attribution window
  split_method          text not null check (split_method in ('proportional', 'platform_absorbs')),
  stacking_cap_pct      numeric(5,2) not null default 40, -- max total discounts+commissions per txn
  platform_floor_pct    numeric(5,2) not null default 10, -- platform slice never below this
  effective_from        timestamptz not null default now(),
  effective_until       timestamptz,
  notes                 text
);

-- Seed v1 rule (matches BUILDER_AGREEMENT.md Schedule A)
insert into public.commission_rules
  (version, rule_type, rate_pct, window_months, split_method, stacking_cap_pct, platform_floor_pct, notes)
values
  ('v1', 'platform_referrer', 10.00, 12, 'proportional', 40.00, 10.00,
   'Initial platform referrer rule. 10% to referrer for 12mo, proportional split.')
on conflict (version) do nothing;


create table public.commission_events (
  id                    uuid primary key default gen_random_uuid(),
  -- The transaction triggering the commission
  invoice_id            text,                              -- Stripe invoice id
  payment_intent_id     text,                              -- Stripe PI id (one-off purchases)
  account_id            uuid not null,                     -- payer (the referee)
  -- Allocation
  rule_id               uuid not null references public.commission_rules(id),
  gross_cents           bigint not null,                   -- amount paid by referee
  currency              char(3) not null default 'USD',
  builder_share_cents   bigint not null default 0,         -- 0 for native (platform owns 100%)
  platform_share_cents  bigint not null,                   -- platform's slice before commission
  platform_referrer_cents bigint not null default 0,       -- amount due to platform_referrer
  builder_affiliate_cents bigint not null default 0,       -- not used in v1
  -- Recipient
  referrer_account_id   uuid,                              -- who gets paid
  -- Bookkeeping
  paid_out_at           timestamptz,                       -- null until manually paid
  paid_out_reference    text,                              -- bank txn / Stripe transfer id
  computed_at           timestamptz not null default now(),
  metadata              jsonb not null default '{}'::jsonb
);

create index commission_events_referrer_unpaid
  on public.commission_events (referrer_account_id, computed_at desc)
  where paid_out_at is null;

create unique index commission_events_invoice
  on public.commission_events (invoice_id)
  where invoice_id is not null;

create unique index commission_events_payment_intent
  on public.commission_events (payment_intent_id)
  where payment_intent_id is not null;
