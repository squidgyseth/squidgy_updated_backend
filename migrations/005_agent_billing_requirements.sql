-- Migration: 005_agent_billing_requirements
-- Maps an agent (by agent_name as used at /n8n_main_req/{agent_name}/...) to the
-- entitlement required to invoke it. Empty table = no gating (every agent open).

create table public.agent_billing_requirements (
  id              uuid primary key default gen_random_uuid(),
  agent_name      text not null,            -- as used in /n8n_main_req URL
  whitelabel_id   text not null,
  required_team_id   text,                  -- one of these must be non-null
  required_agent_id  text,
  active          boolean not null default true,
  notes           text,
  created_at      timestamptz not null default now(),
  constraint requirement_team_xor_agent
    check ((required_team_id is not null) <> (required_agent_id is not null))
);

create unique index agent_billing_requirements_lookup
  on public.agent_billing_requirements (agent_name, whitelabel_id)
  where active;

comment on table public.agent_billing_requirements is
  'Per-agent gating rules. If an (agent_name, whitelabel_id) row exists and is active, '
  'the user must have an entitlement matching required_team_id or required_agent_id '
  'to invoke that agent. No row = no gating.';
