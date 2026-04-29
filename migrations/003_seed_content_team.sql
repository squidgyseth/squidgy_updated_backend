-- Migration: 003_seed_content_team
-- Seeds the Content Team product on Squidgy (USD).
--
-- Pricing model:
--   - One Stripe price ($199/mo). The $99 "early bird" rate is achieved by
--     applying a Stripe coupon at Checkout Session creation, gated by a valid
--     entry in public.limited_activation_codes (see migration 004).
--   - Stripe IDs below are TEST mode. Replace with live IDs before production.

insert into public.products (sku, name, team_id, whitelabel_id, currency, stripe_price_id, base_monthly_cents, active)
values
  ('content-team-squidgy-usd-199', 'Content Team', 'content', 'squidgy', 'USD', 'price_1TQRJrS6tAD9tyl4PrkUI48g', 19900, true);

-- Stripe references (test mode):
--   product:        prod_UPFpD9ncQMun5m
--   price ($199):   price_1TQRJrS6tAD9tyl4PrkUI48g
--   coupon ($100):  CBSjUD1p           (duration: forever)
--   promo code:     EARLYBIRD          (promo_1TQRK5S6tAD9tyl4g7Rn6f73)
