-- Migration: 004_link_invite_codes_to_stripe
-- Bridge the existing limited_activation_codes (invite code) system to Stripe coupons.
--
-- Model:
--   - Existing invite code validation (usage limits, expiry, registered_users)
--     is unchanged and remains the source of truth for who is eligible.
--   - When a user with a valid invite code reaches Stripe Checkout, the server
--     attaches the linked Stripe coupon programmatically. The Stripe-side promo
--     code (e.g. EARLYBIRD) exists as a manual/fallback path only and should
--     not be exposed in the public Checkout UI for protected codes.

alter table public.limited_activation_codes
  add column if not exists stripe_coupon_id text,
  add column if not exists notes text;

comment on column public.limited_activation_codes.stripe_coupon_id is
  'Stripe coupon ID applied at Checkout when this invite code is used. NULL = no discount.';

-- Seed the early-bird discount for existing invite codes.
-- Stripe coupon CBSjUD1p = $100 off forever (test mode).
update public.limited_activation_codes
   set stripe_coupon_id = 'CBSjUD1p'
 where code in ('BETA50', 'EARLY2026', 'FOUNDERS', 'LAUNCH20')
   and stripe_coupon_id is null;
