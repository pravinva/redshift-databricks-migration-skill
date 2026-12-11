-- POC: consumer-side views on insurance-dw that read hub data through Redshift datashares (consumer databases
-- <share>_db). Cross-database views must be late-binding (WITH NO SCHEMA BINDING). Statements separated by --@@
CREATE SCHEMA IF NOT EXISTS poc_share;
--@@
CREATE OR REPLACE VIEW poc_share.claim_reserve_position_v AS
SELECT c.id                                   AS claim_id,
       c.code                                 AS claim_code,
       c.category                             AS line_of_business,
       c.amount                               AS claim_amount,
       COALESCE(SUM(r.amount), 0)             AS reserve_amount,
       c.amount - COALESCE(SUM(r.amount), 0)  AS reserve_gap,
       MAX(r.event_ts)                        AS last_reserve_ts
FROM hub_claims_db.src_claims.src_claim c
LEFT JOIN hub_claims_db.src_claims.src_reserve_line r ON r.parent_id = c.id
GROUP BY c.id, c.code, c.category, c.amount
WITH NO SCHEMA BINDING;
--@@
CREATE OR REPLACE VIEW poc_share.claim_lob_summary_v AS
SELECT c.category                    AS line_of_business,
       MAX(l.name)                   AS lob_name,
       COUNT(*)                      AS claim_count,
       SUM(c.amount)                 AS total_claim_amount,
       AVG(c.score)                  AS avg_score
FROM hub_claims_db.src_claims.src_claim c
LEFT JOIN hub_reference_db.src_reference.ref_line_of_business l ON l.category = c.category AND l.id = c.parent_id
GROUP BY c.category
WITH NO SCHEMA BINDING;
--@@
CREATE OR REPLACE VIEW poc_share.claim_party_v AS
SELECT k.id                  AS claim_id,
       k.code                AS claim_code,
       k.amount              AS claim_amount,
       p.name                AS party_name,
       p.country_cd          AS party_country,
       UPPER(p.category)     AS party_segment
FROM conf_claim.cc_claim k
LEFT JOIN hub_customer_db.src_customer.mdm_party p ON p.id = k.parent_id
WITH NO SCHEMA BINDING;
