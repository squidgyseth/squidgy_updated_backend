-- Migration: 002_signup_attributions
-- Immutable record of who referred each account. Populated at signup from invite codes.

create table public.signup_attributions (
  account_id                 uuid primary key,
  invite_code_id             uuid,
  referrer_account_id        uuid,
  commission_rate_pct        numeric(5,2) not null default 10.00,
  commission_window_months   integer not null default 12,
  stacking_cap_pct           numeric(5,2) not null default 40.00,
  allocation_method          text not null default 'proportional'
                             check (allocation_method in ('proportional', 'platform_absorbs')),
  signed_up_at               timestamptz not null default now(),
  attribution_expires_at     timestamptz not null,
  rules_version              text not null default 'v1',
  created_at                 timestamptz not null default now()
);

create index signup_attributions_referrer
  on public.signup_attributions (referrer_account_id, attribution_expires_at)
  where referrer_account_id is not null;

create index signup_attributions_active
  on public.signup_attributions (attribution_expires_at)
  where referrer_account_id is not null;


-- Immutability guard: core attribution fields cannot be changed after insert.
create or replace function public.signup_attributions_immutable()
returns trigger language plpgsql as $$
begin
  if old.invite_code_id            is distinct from new.invite_code_id or
     old.referrer_account_id       is distinct from new.referrer_account_id or
     old.commission_rate_pct       is distinct from new.commission_rate_pct or
     old.commission_window_months  is distinct from new.commission_window_months or
     old.stacking_cap_pct          is distinct from new.stacking_cap_pct or
     old.allocation_method         is distinct from new.allocation_method or
     old.signed_up_at              is distinct from new.signed_up_at or
     old.attribution_expires_at    is distinct from new.attribution_expires_at or
     old.rules_version             is distinct from new.rules_version
  then
    raise exception 'signup_attributions rows are immutable after insert';
  end if;
  return new;
end $$;

create trigger signup_attributions_no_update
  before update on public.signup_attributions
  for each row execute function public.signup_attributions_immutable();
