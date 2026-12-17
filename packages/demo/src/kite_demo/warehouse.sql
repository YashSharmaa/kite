-- The demo enterprise. Each schema becomes one system (its own DuckDB file); cross-system links exist only as names
-- and addresses that identity must resolve. Every value is a function of a row number and a salt, so the data is
-- identical on every run at any thread count. $scale multiplies the population; company 0 is Acme.
CREATE MACRO rnd(k, salt) AS (hash(k::VARCHAR || '|' || salt) % 1000003) / 1000003.0;
CREATE MACRO pick(k, salt, xs) AS xs[1 + (hash(k::VARCHAR || '|' || salt) % len(xs))::INTEGER];

-- A registered tax number that passes its country's public check (tax_issue, tax_mistype: kite_demo.taxnumbers) and
-- the copy one system holds of it: some companies have none on record anywhere, each system misses some, and a few
-- are mistyped so that the check fails. Company 7 is the pair only a steward can settle: no number anywhere and an
-- abbreviated ERP name.
CREATE MACRO tax_number(k, country) AS CASE WHEN k = 0 THEN '34-1234567' ELSE tax_issue(k, country) END;
CREATE MACRO held(k, country, sys) AS CASE
    WHEN k IN (0, -1) THEN tax_number(k, country)  -- Acme and its look-alike always carry their (different) numbers
    WHEN k IN (-2, -3, 7) OR rnd(k, 'notax') < 0.12 THEN NULL
    WHEN rnd(k, sys || '|gap') < 0.15 THEN NULL
    WHEN rnd(k, sys || '|typo') < 0.04 THEN tax_mistype(country, tax_number(k, country))
    ELSE tax_number(k, country) END;

-- The ERP customer key of a company: every ERP row about it is joined on this, never on names
CREATE MACRO erp_key(cid, name) AS CASE WHEN cid = 0 THEN 'ACME_INC_09' WHEN cid = -1 THEN 'ACMEHOLD_GB'
    ELSE printf('%s_%04d', upper(regexp_replace(split_part(name, ' ', 1), '[^A-Za-z]', '', 'g')), cid) END;

CREATE SCHEMA crm; CREATE SCHEMA erp; CREATE SCHEMA billing; CREATE SCHEMA product; CREATE SCHEMA supply;
CREATE SCHEMA contracts; CREATE SCHEMA warehouse; CREATE SCHEMA truth;

CREATE TABLE truth.company AS
SELECT i AS cid,
       CASE WHEN i = 0 THEN 'Acme'
            ELSE (['Globex','Initech','Umbrella','Stark','Wayne','Hooli','Soylent','Tyrell','Cyberdyne','Wonka',
                   'Vandelay','Massive','Oscorp','Aperture','Duff','Monarch','Nakatomi','Gekko','Prestige','Sirius',
                   'Virtucon','Zorg','Rekall','Weyland','Kramerica'])[1 + i % 25]
                 || ' ' || (['Systems','Labs','Foods','Logistics','Energy','Health','Motors','Retail','Capital',
                             'Media','Dynamics','Industries','Networks','Pharma','Robotics'])[1 + (i // 25) % 15]
                 || CASE WHEN i >= 375 THEN ' ' || (i // 375 + 1)::VARCHAR ELSE '' END END AS name,
       CASE WHEN i = 0 THEN 'Manufacturing' ELSE pick(i, 'ind', ['Manufacturing','Retail','Healthcare',
            'Financial Services','Software','Logistics','Energy','Media']) END AS industry,
       CASE WHEN i = 0 THEN 'US' ELSE pick(i, 'cty', ['US','US','US','DE','GB','FR','JP','IN','BR','CA','AU','SG'])
            END AS country,
       CASE WHEN i = 0 THEN 'TOLEDO' ELSE pick(i, 'city', ['CHICAGO','BERLIN','LONDON','PARIS','TOKYO','PUNE',
            'SAO PAULO','TORONTO','SYDNEY','SINGAPORE','AUSTIN','BOSTON']) END AS city,
       CASE WHEN i = 0 OR rnd(i, 'tier') < 0.25 THEN 'Enterprise' WHEN rnd(i, 'tier') < 0.65 THEN 'Mid-Market'
            ELSE 'SMB' END AS tier
FROM range(200 * $scale) t(i)
-- look-alikes that are NOT Acme: identity must keep them apart
UNION ALL SELECT -1, 'Acme Holdings Ltd', 'Financial Services', 'GB', 'LONDON', 'Mid-Market'
UNION ALL SELECT -2, 'Acme Fund II', 'Financial Services', 'US', 'BOSTON', 'SMB'
UNION ALL SELECT -3, 'Acme Fund III', 'Financial Services', 'US', 'BOSTON', 'SMB';

CREATE TABLE truth.person AS
SELECT cid * 4 + k AS pid, cid,
       pick(cid * 4 + k, 'fn', ['Ana','Bo','Chen','Dana','Eli','Farah','Gus','Hana','Ivan','Jo','Kofi','Lena','Mo',
                                'Nia','Omar','Priya','Quinn','Ravi','Sara','Tom','Uma','Vik','Wen','Yara','Zoe'])
           AS first, pick(cid * 4 + k, 'ln', ['Smith','Garcia','Kim','Nguyen','Patel','Muller','Rossi','Silva',
                                              'Okafor','Tanaka','Cohen','Ivanova','Brown','Khan','Lopez']) AS last,
       pick(cid * 4 + k, 'role', ['CFO','VP Procurement','IT Director','Head of Operations']) AS title
FROM truth.company, range(2) r(k)
WHERE cid >= 0;

-- CRM (Salesforce shape): names as sales wrote them
CREATE TABLE crm.account AS
SELECT printf('001%012d', cid + 3) AS Id,
       CASE WHEN cid = 0 THEN 'Acme Corp' WHEN cid < 0 THEN name
            ELSE name || pick(cid, 'sfx', [' Inc', ' Inc.', '', ' LLC', ' Corp']) END AS Name,
       industry AS Industry, country AS BillingCountry, upper(city[1]) || lower(city[2:]) AS BillingCity, tier AS Tier,
       pick(cid, 'owner', ['Dana Whitfield','Raj Patel','Mei Chen','Luis Ortega','Sofia Rossi']) AS OwnerName,
       round(1e6 + rnd(cid, 'rev') * 5e9, -3) AS AnnualRevenue,
       TIMESTAMP '2019-01-01' + INTERVAL ((cid + 3) * 7 % 2000) DAY AS CreatedDate,
       TIMESTAMP '$as_of' - INTERVAL ((cid + 3) % 300) DAY AS updated_at
FROM truth.company;

-- every company has its own mail domain, and namesakes at one company get distinct addresses: one person, one email
CREATE MACRO mail_domain(name) AS regexp_replace(lower(name), '[^a-z0-9]+', '', 'g') || '.example';
CREATE TABLE crm.contact AS
SELECT printf('003%012d', pid) AS Id, printf('001%012d', cid + 3) AS AccountId, first AS FirstName, last AS LastName,
       lower(first || '.' || last) || CASE WHEN row_number() OVER namesakes > 1
                                           THEN (row_number() OVER namesakes)::VARCHAR ELSE '' END
           || '@' || mail_domain(c.name) AS Email,
       title AS Title, TIMESTAMP '$as_of' - INTERVAL (pid % 200) DAY AS updated_at
FROM truth.person JOIN truth.company c USING (cid)
WINDOW namesakes AS (PARTITION BY cid, first, last ORDER BY pid);

CREATE TABLE crm.opportunity AS
SELECT printf('006%012d', cid * 10 + k) AS Id, printf('001%012d', cid + 3) AS AccountId,
       pick(cid * 10 + k, 'stage', ['Closed Won','Closed Won','Closed Lost','Negotiation','Proposal']) AS StageName,
       round(2e4 + rnd(cid * 10 + k, 'amt') * 4e5, -2) AS Amount,
       DATE '2025-01-15' + INTERVAL ((cid * 37 + k * 91) % 700) DAY AS CloseDate,
       round(rnd(cid * 10 + k, 'dv') * 12, 1) AS Discount_Pct__c,
       TIMESTAMP '$as_of' - INTERVAL ((cid * 10 + k) % 250) DAY AS updated_at
FROM truth.company, range(3) r(k)
WHERE cid > 0;

-- ERP (SAP shape): customer master and contacts as finance keyed them
CREATE TABLE erp.kna1 AS
SELECT erp_key(cid, name) AS KUNNR,
       CASE WHEN cid = 0 THEN 'ACME INC'
            WHEN cid = 7 THEN upper(regexp_replace(name, '([A-Za-z])[A-Za-z]*\s*', '\1', 'g')) || ' INTL'
            ELSE upper(name) END AS NAME1,
       country AS LAND1, city AS ORT01,
       CASE WHEN tier = 'Enterprise' THEN 'KEY1' ELSE 'STD1' END AS KTOKD,
       round(5e4 + rnd(cid, 'cred') * 2e6, -3) AS CREDIT_LIMIT,
       held(cid, country, 'erp') AS STCEG,
       TIMESTAMP '$as_of' - INTERVAL ((cid + 3) % 180) DAY AS updated_at
FROM truth.company
WHERE cid <> -2 AND cid <> -3 AND rnd(cid, 'erp') < 0.9 OR cid IN (0, 7);

CREATE TABLE erp.knvk AS
SELECT printf('%010d', pid) AS PARNR, k.KUNNR, upper(p.first) AS NAMEV, upper(p.last) AS NAME1,
       CASE p.title WHEN 'CFO' THEN 'FINANCE' WHEN 'VP Procurement' THEN 'PURCHASING' ELSE 'OTHER' END AS ABTNR,
       TIMESTAMP '$as_of' - INTERVAL (pid % 150) DAY AS updated_at
FROM truth.person p JOIN truth.company c USING (cid)
JOIN erp.kna1 k ON k.KUNNR = erp_key(c.cid, c.name)
WHERE p.title IN ('CFO', 'VP Procurement');

CREATE TABLE erp.vbak AS
SELECT printf('45%08d', cid * 50 + k) AS VBELN, KUNNR,
       DATE '2026-01-05' + INTERVAL ((cid * 13 + k * 29) % 330) DAY AS ERDAT,
       round(5e3 + rnd(cid * 50 + k, 'net') * 9e4, 2) AS NETWR, 'USD' AS WAERK,
       pick(cid * 50 + k, 'sku', ['SKU-SENSOR-X2','SKU-GATEWAY-7','SKU-CTRL-PRO','SKU-ANALYTICS','SKU-EDGE-KIT']) AS MATNR,
       TIMESTAMP '$as_of' - INTERVAL ((cid * 50 + k) % 90) DAY AS updated_at
FROM truth.company c JOIN erp.kna1 k ON k.KUNNR = erp_key(c.cid, c.name), range(8) r(k)
WHERE c.cid > 0;

CREATE TABLE erp.likp AS
SELECT 'D' || VBELN AS VBELN_DLV, VBELN, ERDAT + INTERVAL 10 DAY AS PLANNED_DATE,
       ERDAT + INTERVAL (CASE WHEN rnd(VBELN, 'late') < 0.9 THEN 7 + (rnd(VBELN, 'lt') * 5)::INTEGER
                              ELSE 12 + (rnd(VBELN, 'lt2') * 20)::INTEGER END) DAY AS ACTUAL_DATE,
       'DELIVERED' AS STATUS, updated_at
FROM erp.vbak;

CREATE TABLE erp.invoice AS
SELECT 'INV' || VBELN AS BELNR, KUNNR, VBELN, NETWR AS AMOUNT, ERDAT + INTERVAL 30 DAY AS DUE_DATE,
       CASE WHEN rnd(VBELN, 'paid') < 0.93 THEN ERDAT + INTERVAL (10 + (rnd(VBELN, 'pd') * 25)::INTEGER) DAY END
           AS PAID_DATE,
       0.0::DOUBLE AS LATE_FEE, updated_at
FROM erp.vbak;
UPDATE erp.invoice SET LATE_FEE = round(AMOUNT * 0.015, 2) WHERE PAID_DATE IS NULL AND DUE_DATE < DATE '$as_of';

-- Billing: its own customer master (names as billing wrote them, CRM id kept only as an external reference)
CREATE TABLE billing.customer AS
SELECT printf('BC-%06d', cid + 3) AS customer_id,
       CASE WHEN cid = 0 THEN 'Acme Corporation' ELSE name || pick(cid, 'bsfx', ['', ' Inc', ' Ltd', ' GmbH']) END
           AS name,
       country, printf('001%012d', cid + 3) AS crm_ref,
       held(cid, country, 'billing') AS tax_id,
       TIMESTAMP '$as_of' - INTERVAL ((cid + 3) % 140) DAY AS updated_at
FROM truth.company
WHERE cid >= 0;

CREATE TABLE billing.subscription AS
SELECT printf('SUB-%07d', cid * 4 + k + 10) AS sub_id, printf('BC-%06d', cid + 3) AS customer_id,
       pick(cid * 4 + k, 'sku', ['PLATFORM','ANALYTICS','EDGE','SUPPORT-PREMIUM']) AS sku,
       round(CASE tier WHEN 'Enterprise' THEN 6e4 WHEN 'Mid-Market' THEN 2e4 ELSE 5e3 END
             * (0.5 + rnd(cid * 4 + k, 'arr')), 2) AS arr_usd,
       DATE '2024-01-01' + INTERVAL ((cid * 17 + k * 53) % 600) DAY AS start_date,
       DATE '2026-06-30' + INTERVAL ((cid * 23 + k * 41) % 500) DAY AS end_date,
       tier = 'Enterprise' AND rnd(cid * 4 + k, 'sbx') < 0.12 AS is_sandbox,
       CASE WHEN country IN ('US','CA','BR') THEN 'AMER' WHEN country IN ('JP','IN','SG','AU') THEN 'APAC'
            ELSE 'EMEA' END AS region,
       TIMESTAMP '$as_of' - INTERVAL ((cid * 4 + k) % 120) DAY AS updated_at
FROM truth.company, range(1 + (cid % 3)) r(k)
WHERE cid > 0;

-- Product: workspaces (slug and admin domain are the only clues to the customer) and daily usage
CREATE TABLE product.workspace AS
SELECT printf('ws_%06d', cid + 3) AS workspace_id,
       CASE WHEN cid = 0 THEN 'acme-corp' ELSE regexp_replace(lower(name), '[^a-z0-9]+', '-', 'g') END AS slug,
       mail_domain(name) AS admin_domain,
       TIMESTAMP '$as_of' - INTERVAL ((cid + 3) % 100) DAY AS updated_at
FROM truth.company
WHERE cid >= 0;

CREATE TABLE product.usage_daily AS
SELECT printf('ws_%06d', cid + 3) AS workspace_id, DATE '$as_of' - INTERVAL (120 - d) DAY AS day,
       greatest(1, (CASE tier WHEN 'Enterprise' THEN 400 WHEN 'Mid-Market' THEN 120 ELSE 25 END
                    * (0.85 + 0.3 * rnd(cid * 1000 + d, 'u')))::INTEGER) AS active_users,
       greatest(1, (CASE tier WHEN 'Enterprise' THEN 9000 WHEN 'Mid-Market' THEN 2600 ELSE 500 END
                    * (0.8 + 0.4 * rnd(cid * 1000 + d, 'e')))::INTEGER) AS events,
       TIMESTAMP '$as_of' - INTERVAL (120 - d) DAY + INTERVAL 1 DAY AS updated_at
FROM truth.company, range(1, 121) r(d)
WHERE cid > 0;

CREATE TABLE supply.supplier AS
SELECT *, TIMESTAMP '$as_of' - INTERVAL 30 DAY AS updated_at FROM (VALUES
    ('SUP-100', 'Taiwan Precision Semiconductor', 2, 'TW', 'Kaohsiung'),
    ('SUP-200', 'Shenzhen Board Assembly', 1, 'CN', 'Shenzhen'),
    ('SUP-300', 'Rheinland Optics', 2, 'DE', 'Hamburg'),
    ('SUP-400', 'Ohio Enclosures', 1, 'US', 'Toledo'))
    t(supplier_id, name, tier, country, port);
CREATE TABLE supply.sku_supplier AS
SELECT *, TIMESTAMP '$as_of' - INTERVAL 30 DAY AS updated_at FROM (VALUES
    ('SKU-SENSOR-X2', 'SUP-100'), ('SKU-SENSOR-X2', 'SUP-200'), ('SKU-GATEWAY-7', 'SUP-200'),
    ('SKU-CTRL-PRO', 'SUP-300'), ('SKU-EDGE-KIT', 'SUP-400'), ('SKU-ANALYTICS', 'SUP-400'))
    t(sku, supplier_id);
CREATE TABLE supply.event (event_id VARCHAR PRIMARY KEY, supplier_id VARCHAR, kind VARCHAR, started_at TIMESTAMP,
                           severity VARCHAR, description VARCHAR, updated_at TIMESTAMP);

-- Contracts (CLM shape): counterparties under their legal names, and the agreements signed with them
CREATE TABLE contracts.party (party_id VARCHAR PRIMARY KEY, name VARCHAR, country VARCHAR, city VARCHAR,
                              vat_number VARCHAR, updated_at TIMESTAMP);
INSERT INTO contracts.party
SELECT printf('P-%05d', cid), CASE WHEN rnd(cid, 'legal') < 0.5 THEN name || ' Holdings' ELSE name || ', Inc.' END,
       country, upper(city[1]) || lower(city[2:]), held(cid, country, 'contracts'),
       TIMESTAMP '$as_of' - INTERVAL (cid % 365) DAY
FROM truth.company WHERE cid > 0 AND tier = 'Enterprise';
CREATE TABLE contracts.contract (id VARCHAR PRIMARY KEY, party_id VARCHAR, signed DATE, expires DATE, arr_usd DOUBLE,
                                 late_fee_pct DOUBLE, sla_hours INTEGER, document_uri VARCHAR, updated_at TIMESTAMP);
INSERT INTO contracts.contract
SELECT printf('MSA-%05d', cid), printf('P-%05d', cid), DATE '2024-02-01' + INTERVAL (cid % 300) DAY,
       DATE '2026-09-30' + INTERVAL (cid % 400) DAY, NULL, 1.5, 240, printf('contracts://msa/%05d.md', cid),
       TIMESTAMP '$as_of' - INTERVAL (cid % 365) DAY
FROM truth.company WHERE cid > 0 AND tier = 'Enterprise';

CREATE TABLE warehouse.query_history (query_id VARCHAR PRIMARY KEY, user_name VARCHAR, role_name VARCHAR,
                                      start_time TIMESTAMP, query_text VARCHAR, rows_produced BIGINT,
                                      updated_at TIMESTAMP);
