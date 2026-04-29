-- Migration: 012_balance_ledger
-- Prepaid balance + immutable transaction history. Atomic decrement via
-- apply_balance_delta() prevents double-spend under concurrent usage.

create table public.account_balances (
  account_id        uuid not null,
  currency          char(3) not null default 'USD',
  balance_cents     bigint not null default 0,
  auto_topup_amount_cents  integer,         -- if set, triggers when balance dips
  auto_topup_threshold_cents integer,
  updated_at        timestamptz not null default now(),
  primary key (account_id, currency)
);

create table public.balance_transactions (
  id                uuid primary key default gen_random_uuid(),
  account_id        uuid not null,
  currency          char(3) not null default 'USD',
  delta_cents       bigint not null,                  -- positive = credit, negative = debit
  balance_after     bigint not null,                  -- snapshot for audit
  txn_type          text not null,                    -- 'topup' | 'usage' | 'refund' | 'adjustment'
  reference         text,                             -- Stripe id, usage_event id, etc
  metadata          jsonb not null default '{}'::jsonb,
  occurred_at       timestamptz not null default now()
);

create index balance_transactions_account
  on public.balance_transactions (account_id, occurred_at desc);

create unique index balance_transactions_dedup
  on public.balance_transactions (reference)
  where reference is not null;


-- Atomic delta application. Returns the new balance.
-- Use SELECT … FOR UPDATE on the balance row to serialise concurrent calls.
create or replace function public.apply_balance_delta(
  p_account_id uuid,
  p_currency char(3),
  p_delta_cents bigint,
  p_txn_type text,
  p_reference text default null,
  p_metadata jsonb default '{}'::jsonb
) returns bigint
language plpgsql
as $$
declare
  v_balance bigint;
begin
  -- Ensure the row exists, then lock it
  insert into public.account_balances (account_id, currency, balance_cents)
  values (p_account_id, p_currency, 0)
  on conflict (account_id, currency) do nothing;

  select balance_cents into v_balance
    from public.account_balances
   where account_id = p_account_id and currency = p_currency
   for update;

  v_balance := v_balance + p_delta_cents;

  update public.account_balances
     set balance_cents = v_balance, updated_at = now()
   where account_id = p_account_id and currency = p_currency;

  -- Record the transaction (de-duped by reference if provided)
  begin
    insert into public.balance_transactions
      (account_id, currency, delta_cents, balance_after, txn_type, reference, metadata)
    values
      (p_account_id, p_currency, p_delta_cents, v_balance, p_txn_type, p_reference, p_metadata);
  exception when unique_violation then
    -- duplicate reference; revert the balance update
    v_balance := v_balance - p_delta_cents;
    update public.account_balances set balance_cents = v_balance where account_id = p_account_id and currency = p_currency;
  end;

  return v_balance;
end $$;
