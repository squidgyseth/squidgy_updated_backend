-- Migration: 009_usage_events
-- Foundation for token/message-based billing. Each chargeable action writes a row.
-- Aggregating per (account, whitelabel, period) gives current consumption.
-- Stripe meter event reporting is deferred — this layer just persists the events.

create table public.usage_events (
  id                       uuid primary key default gen_random_uuid(),
  account_id               uuid not null,
  whitelabel_id            text not null,
  agent_id                 text,
  event_type               text not null,        -- 'message' | 'token' | 'llm_call' …
  units                    integer not null default 1 check (units >= 0),
  occurred_at              timestamptz not null default now(),
  reported_to_stripe_at    timestamptz,           -- non-null = pushed to Stripe meter
  stripe_meter_event_id    text,
  request_id               text,                  -- de-dupe on n8n request_id
  metadata                 jsonb not null default '{}'::jsonb,
  created_at               timestamptz not null default now()
);

create index usage_events_account_window
  on public.usage_events (account_id, whitelabel_id, occurred_at desc);

-- Idempotency on per-message recording (request_id is unique per n8n call)
create unique index usage_events_request
  on public.usage_events (request_id)
  where request_id is not null;
