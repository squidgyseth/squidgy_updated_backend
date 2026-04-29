-- Migration: 008_agent_requirement_or
-- An agent gating rule can now require EITHER a team entitlement OR a per-agent
-- entitlement. The user is entitled if they hold any matching one.
-- Previously the XOR constraint forced exactly one — wrong for "Brandy is
-- unlocked by Content Team OR a Brandy-only sub."

alter table public.agent_billing_requirements
  drop constraint if exists requirement_team_xor_agent;

alter table public.agent_billing_requirements
  add constraint requirement_at_least_one
    check (required_team_id is not null or required_agent_id is not null);
