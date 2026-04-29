-- Migration: 013_auto_topup_lock
-- Lock column to prevent concurrent auto-topup attempts. Stale lock (>10 min)
-- is treated as released so a stuck topup doesn't deadlock the account.

alter table public.account_balances
  add column if not exists pending_topup_at timestamptz,
  add column if not exists last_topup_payment_intent text;

comment on column public.account_balances.pending_topup_at is
  'Set when an auto-topup PaymentIntent is in flight. Cleared on success/failure. '
  'Treat as stale if older than 10 minutes.';
