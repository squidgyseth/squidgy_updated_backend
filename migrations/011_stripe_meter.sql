-- Migration: 011_stripe_meter
-- Link a product to a Stripe billing meter so usage events get reported.

alter table public.products
  add column if not exists stripe_meter_id text,
  add column if not exists stripe_meter_event_name text;

comment on column public.products.stripe_meter_id is
  'Stripe billing meter id (e.g. mtr_…). When set, usage_events for this '
  'product trigger Stripe meter events for overage billing.';

comment on column public.products.stripe_meter_event_name is
  'Event name configured on the Stripe meter (e.g. "ai_message").';
