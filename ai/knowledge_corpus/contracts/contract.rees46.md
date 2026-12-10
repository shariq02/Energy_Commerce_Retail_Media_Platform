---
unit_id: contract.rees46
kind: contract
ecosystem: commerce
source:
- path: src/schemas/contracts/rees46.yml
  sha256: 22149137515ddc6f5a8dfa8c14480b56419bee5ef47a02812b3b49b91d80fad8
version: 2
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 2
  approved_content_hash: 06cf63c873ef3e01d70c8464d49fbaafe6f6417a3e00f66ed92e13c43d23933b
---

# Contract: rees46

Multi-category online store clickstream (view / cart / purchase events), October and November 2019. Static one-time acquisition (2 monthly CSVs consolidated to one events dataset). Not a German source.

Rule event_type_domain (rees46): expression event_type in {view, cart, purchase}; severity block.

Rule conflicting_dup_keys (rees46): expression 12 candidate-key groups have conflicting non-key values -- deterministic resolution needed; severity block.

Rule session_grain (rees46): expression session identity is (user_id, user_session), never user_session alone; severity block.

Rule category_taxonomy_not_1to1 (rees46): expression category_id <-> category_code is not 1:1 (58 category_code values map to >1 category_id); severity warn.

Rule product_attribute_drift (rees46): expression 22 products have >1 category_id; 277 have >1 brand -- product attributes are not stable; severity warn.

Rule negative_price_carts (rees46): expression 4558 cart rows and 252203 view rows have price <= 0; 0 purchases do; severity warn.

Rule funnel_not_ordered (rees46): expression in-session sequence is not strictly view->cart->purchase (539567 purchases with no prior cart; 29848 carts with no prior view) -- do not assume order ; severity warn.

Rule bot_bursts (rees46): expression 102 sessions show >20 events on a single event_time (likely bot / instrumentation); severity warn.
