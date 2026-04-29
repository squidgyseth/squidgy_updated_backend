-- Migration: 006_trial_periods
-- Adds trial period support to products. NULL/0 = no trial.

alter table public.products
  add column if not exists trial_period_days integer not null default 0;

comment on column public.products.trial_period_days is
  'Number of free trial days at start of subscription. Passed to Stripe as '
  'subscription_data.trial_period_days. 0 = no trial.';
