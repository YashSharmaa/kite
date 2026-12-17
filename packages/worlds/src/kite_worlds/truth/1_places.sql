-- @calendar
SELECT n::INTEGER AS m, (DATE '2024-01-01' + to_months(n::INTEGER))::DATE AS month, year(month) AS y, month(month) AS moy,
    -- flu seasons differ in height and in the month of their peak
    CASE month WHEN DATE '2024-01-01' THEN 1.25 WHEN DATE '2025-01-01' THEN 1.35 WHEN DATE '2025-02-01' THEN 1.6
        WHEN DATE '2025-12-01' THEN 1.45 WHEN DATE '2026-01-01' THEN 1.2 ELSE 1.0 END AS flu
FROM range(36) t(n);

-- @org
WITH counts(kind, moment, n) AS (VALUES
    ('employer', 1, greatest(60, {people} // 350)), ('provider_group', 2, greatest(96, {people} // 900)),
    ('pharmacy', 3, greatest(60, {people} // 2500)), ('supplier', 4, greatest(80, {people} // 3000)),
    ('payer', 5, 14), ('manufacturer', 6, 24), ('broker', 7, 30)),
base AS (
    SELECT moment * 10000000 + i + 1 AS oid, kind, i::INTEGER AS slot,
        -- one in fifty is easily taken for its neighbour: same name, another company
        chance(oid, 'alike') < 0.02 AND i % 2 = 1 AS alike, CASE WHEN alike THEN oid - 1 ELSE oid END AS named
    FROM counts, range(n) t(i)),
made AS (
    SELECT b.*, s.state, s.region,
        one(named, 'start', getvariable('company_start')) AS short_name,
        short_name || ' ' || one(named, 'mid', getvariable('town_start')) || ' '
            || one(named, 'end', e.words) || CASE WHEN alike THEN ' ' || one(oid, 'alikeend', ['West', 'Holdings', 'Group', 'of Ohio', 'Partners']) ELSE '' END AS name,
        one(oid, 'form', ['Inc', 'LLC', 'Corp', 'Co', 'LP']) AS form,
        CASE kind WHEN 'employer' THEN least(45000, (22 / pow(chance(oid, 'size') + 0.0004, 1.02))::INTEGER)
            WHEN 'payer' THEN 2000 + (mix(oid, 'size') % 30000)::INTEGER ELSE 5 + (60 / pow(chance(oid, 'size') + 0.004, 0.9))::INTEGER END AS employees
    FROM base b JOIN vocab.company_end e USING (kind) JOIN vocab.state_slot s ON s.slot = CASE
        WHEN kind = 'provider_group' AND b.slot < 96 THEN -1 - b.slot % 12 ELSE (mix(named, 'state') % 100)::INTEGER END)
SELECT oid, kind, slot, name, name || ' ' || form AS legal_name, short_name, form,
    CASE WHEN chance(oid, 'renamed') < 0.05 THEN short_name || ' ' || one(oid, 'oldend', ['Associates', 'Brothers', 'Enterprises', 'Company']) END AS prev_name,
    CASE WHEN prev_name IS NOT NULL THEN day_after(oid, 'renamedon', DATE '2023-06-01', 0, 1200) END AS renamed_on,
    ein_of(oid) AS ein, CASE WHEN kind IN ('provider_group', 'pharmacy') THEN npi_of(oid) END AS npi,
    CASE WHEN employees > 1500 AND chance(oid, 'parent') < 0.3 AND slot > 3 THEN oid - 1 - (mix(oid, 'p') % 3)::INTEGER END AS parent_oid,
    CASE kind WHEN 'employer' THEN one(oid, 'ind', ['manufacturing', 'retail', 'education', 'construction', 'hospitality', 'logistics', 'technology', 'public_sector', 'finance_sector', 'agriculture'])
        WHEN 'manufacturer' THEN 'pharmaceuticals' WHEN 'payer' THEN 'insurance_sector' WHEN 'supplier' THEN 'professional_services'
        WHEN 'broker' THEN 'insurance_sector' ELSE 'health_care' END AS industry,
    regexp_replace(lower(name), '[^a-z]', '', 'g') || '.example' AS domain, phone_of(oid, 'org', state) AS phone,
    (100 + mix(oid, 'no') % 9800) || ' ' || one(oid, 'street', getvariable('street')) || ' Street' AS line1,
    t.town AS city, state, region, t.zip, employees, 39 + chance(state, 'lat') * 6 + chance(oid, 'lat') AS lat, -80 - chance(state, 'lon') * 30 - chance(oid, 'lon') AS lon,
    CASE WHEN kind = 'employer' THEN CASE WHEN employees > 500 AND chance(oid, 'fund') < 0.8 THEN 'self_funded' ELSE 'fully_insured' END END AS funding,
    CASE WHEN chance(oid, 'new') < 0.82 THEN day_after(oid, 'start', DATE '2012-01-01', 0, 4000) ELSE day_after(oid, 'start', DATE '2023-01-01', 0, 1300) END AS started_on,
    CASE WHEN slot > 20 AND chance(oid, 'left') < 0.05 THEN day_after(oid, 'leaves', DATE '2025-01-01', 0, 700) END AS ended_on,
    chance(oid, 'was_b') < 0.3 AS was_b, kind = 'provider_group' AND (slot < 24 OR chance(oid, 'owned') < 0.1) AS owned,
    kind IN ('provider_group', 'supplier', 'payer', 'manufacturer', 'pharmacy') AS has_contract, kind = 'pharmacy' AND slot < 3 AS mail,
    one(oid, 'cf', ['Dana', 'Lee', 'Morgan', 'Avery', 'Robin', 'Casey', 'Jordan', 'Taylor']) || ' ' || one(oid, 'cl', ['Hollis', 'Marsh', 'Keane', 'Ortiz', 'Nolan', 'Frey', 'Sato', 'Lund']) AS contact,
    CASE WHEN alike THEN oid - 1 END AS alike_of
FROM made JOIN vocab.town t USING (state) WHERE t.moment = mix(oid, 'town') % 24;

-- @facility
SELECT (row_number() OVER (ORDER BY oid, k))::BIGINT AS fid, oid, f.owned, f.region, f.state, t.town AS city, t.zip,
    CASE WHEN f.owned THEN 'Quillmark Care ' || t.town ELSE f.name END || CASE kind WHEN 'clinic' THEN ' Clinic' WHEN 'hospital' THEN ' Hospital'
        WHEN 'cancer_center' THEN ' Cancer Center' WHEN 'imaging_center' THEN ' Imaging' WHEN 'infusion_center' THEN ' Infusion' ELSE ' Surgery Center' END AS name,
    (100 + mix(oid, k, 'no') % 9800) || ' ' || one(oid * 10 + k, 'street', getvariable('street')) || ' Avenue' AS line1,
    phone_of(oid * 10 + k, 'fac', f.state) AS phone, f.started_on AS opened_on,
    CASE kind WHEN 'hospital' THEN 80 + (mix(oid, 'beds') % 500)::INTEGER END AS beds, f.kind AS kind, f.lat + k * 0.01 AS lat, f.lon + k * 0.01 AS lon
FROM (SELECT o.* EXCLUDE (kind), k::INTEGER AS k, CASE WHEN k = 0 THEN 'clinic' WHEN o.slot < 24 THEN ['cancer_center', 'hospital', 'imaging_center', 'infusion_center', 'surgery_center'][k]
        ELSE one(oid * 10 + k, 'kind', ['clinic', 'clinic', 'hospital', 'surgery_center', 'imaging_center']) END AS kind
    FROM org o, range(6) r(k) WHERE o.kind = 'provider_group' AND (k = 0 OR o.slot < 24 OR chance(o.oid * 10 + k, 'site') < 0.2)) f
JOIN vocab.town t ON t.state = f.state AND t.moment = mix(oid, k, 'town') % 24;

-- @clinician  without names: those come from the person behind each
WITH base AS (
    SELECT i + 1 AS prid, CASE WHEN i < 336 THEN s.state ELSE z.state END AS state,
        CASE WHEN i < 336 THEN s.specialty ELSE z.specialty END AS specialty
    FROM range(greatest(672, {people} // 110)) t(i)
    LEFT JOIN vocab.every_specialty s ON s.moment = i JOIN vocab.specialty_slot z ON z.slot = mix(i, 'spec') % 2048),
groups AS (SELECT state, list(oid ORDER BY slot) AS oids, list(oid ORDER BY slot) FILTER (WHERE owned) AS ours FROM org WHERE kind = 'provider_group' GROUP BY state),
placed AS (
    SELECT b.*, CASE WHEN chance(prid, 'ours') < CASE WHEN specialty IN ('medical_oncology', 'breast_surgery', 'radiation_oncology', 'genetics', 'home_nursing') THEN 0.75 ELSE 0.3 END
        THEN one(prid, 'grp', g.ours) ELSE one(prid, 'grp', g.oids) END AS oid
    FROM base b JOIN groups g USING (state))
SELECT p.prid::BIGINT AS prid, p.state, p.specialty, p.oid, o.owned, o.region, o.was_b, f.fid, f.city, f.zip, f.line1, f.phone,
    -- the adult behind the clinician: head of some household
    ((1000 + mix(p.prid, 'who') % {households}) * 8)::BIGINT AS pid, npi_of(p.prid) AS npi, chance(p.prid, 'acc') < 0.78 AS accepting,
    day_after(p.prid, 'started', o.started_on, 0, 900) AS started_on, CASE WHEN chance(p.prid, 'sanction') < 0.006 THEN day_after(p.prid, 'sanctioned', DATE '2024-06-01', 0, 800) END AS sanctioned_on,
    p.prid <= 336 OR o.owned OR chance(p.prid, 'contract') < 0.8 AS contracted, exp(0.22 * normal(p.prid, 'price')) AS price_factor, 1.5 + 0.9 * chance(p.oid, 'markup') AS markup,
    p.prid IN (9, 65, 149) OR (p.prid > 336 AND p.specialty IN ('orthopedics', 'physical_therapy') AND chance(p.prid, 'fraud') < 0.01) AS fraud
FROM placed p JOIN org o USING (oid) JOIN (SELECT oid, min_by(fid, fid) AS fid FROM facility GROUP BY oid) h USING (oid) JOIN facility f USING (fid);

-- @roster  who can be chosen, the busiest first
SELECT state, specialty, list(prid ORDER BY prid) AS prids, len(prids) AS n FROM clinician GROUP BY state, specialty;

-- @plan
SELECT ((y - 2024) * 40 + l.moment * 10 + tier + 1)::INTEGER AS plan_id, 'QP' || l.code || tier || right(y::VARCHAR, 2) AS code, l.lob, y::INTEGER AS year,
    'Quillmark ' || l.label || ' ' || ['Bronze', 'Silver', 'Gold', 'Platinum'][1 + tier // 2] || CASE WHEN tier % 2 = 0 THEN ' Open' ELSE ' Select' END AS name,
    CASE WHEN l.lob = 'medicaid' THEN 'none' ELSE ['bronze', 'silver', 'gold', 'platinum'][1 + tier // 2] END AS metal,
    CASE l.lob WHEN 'medicaid' THEN 0 WHEN 'medicare' THEN 250 ELSE [5000, 2500, 1500, 500][1 + tier // 2] END + (y - 2024) * CASE WHEN l.lob IN ('medicaid', 'medicare') THEN 0 ELSE 100 END AS deductible,
    CASE l.lob WHEN 'medicaid' THEN 200 WHEN 'medicare' THEN 5500 ELSE [8500, 7000, 5000, 3000][1 + tier // 2] END AS oop_max,
    CASE l.lob WHEN 'medicaid' THEN 0 ELSE [40, 30, 20, 10][1 + tier // 2] END AS coinsurance, CASE l.lob WHEN 'medicaid' THEN 2 ELSE [45, 35, 25, 15][1 + tier // 2] END AS copay,
    round(CASE l.lob WHEN 'medicaid' THEN 0 WHEN 'medicare' THEN 48 ELSE [340, 455, 560, 690][1 + tier // 2] END * pow(1.065, y - 2024), 2) AS premium,
    CASE WHEN tier % 2 = 0 THEN 'ppo' ELSE 'hmo' END AS network
FROM range(2024, 2027) t(y), range(8) r(tier), (VALUES ('commercial', 0, 'C', 'Employer'), ('medicare', 1, 'M', 'Senior'), ('medicaid', 2, 'S', 'Community'), ('individual', 3, 'N', 'Personal')) l(lob, moment, code, label);

-- @drug
WITH makers AS (SELECT list(oid ORDER BY oid) AS oids FROM org WHERE kind = 'manufacturer')
SELECT (d.moment * 10 + v + 1)::BIGINT AS did, '99' || lpad((mix(d.generic, v, 'lab') % 1000)::VARCHAR, 3, '0') || '-' || lpad((d.moment * 10 + v)::VARCHAR, 4, '0') || '-' || one(d.moment * 10 + v, 'pack', ['01', '30', '90']) AS ndc,
    CASE WHEN v = 0 THEN d.brand ELSE d.generic END || ' ' || d.strength AS name, d.generic, d.class, d.use, d.form, d.strength, v = 0 AS brand, d.specialty, d.controlled,
    round(d.price * CASE WHEN v = 0 AND NOT d.specialty THEN 4.5 WHEN v = 0 THEN 1 ELSE 0.85 + 0.1 * v END, 2) AS price, d.price > 450 AS costly,
    one(d.moment * 10 + v, 'maker', m.oids) AS maker_oid, day_after(d.moment * 10 + v, 'launch', DATE '2009-01-01', 0, 5000) AS launched_on,
    CASE WHEN d.specialty THEN 4 WHEN v = 0 THEN 3 ELSE 1 END AS tier, nullif(d.hcpcs, '') AS billing, nullif(d.hcpcs_unit, '') AS billing_unit, d.rxcui::VARCHAR AS rxcui,
    d.weight * CASE WHEN v = 0 THEN 0.18 ELSE 0.41 END AS weight, NULL::DATE AS ended_on,
    -- the planted shortage: one maker of the estrogen blocker stops, all its packages are scarce for five months
    CASE WHEN d.generic = 'tamoxifen' THEN DATE '2026-02-09' END AS short_from, CASE WHEN d.generic = 'tamoxifen' THEN DATE '2026-07-06' END AS short_to
FROM vocab.drug d, range(3) r(v), makers m WHERE v = 0 OR NOT d.specialty;

-- @campaign
SELECT n::BIGINT + 1 AS cmid, (DATE '2025-11-01' + to_months((n // 14)::INTEGER))::DATE AS starts_on, (starts_on + INTERVAL 1 MONTH)::DATE - 1 AS ends_on, c.topic || ' ' || strftime(starts_on, '%b %Y') AS name, c.tool, c.topic, c.channel, c.objective, c.unit, c.who,
    -- flu shots are for autumn, plan choice for the weeks of open enrolment, benefit letters for January
    c.rate * CASE c.topic WHEN 'flu_shot' THEN CASE WHEN month(starts_on) IN (9, 10, 11) THEN 2.5 ELSE 0.1 END WHEN 'open_enrollment' THEN CASE WHEN month(starts_on) IN (10, 11, 12) THEN 2.5 ELSE 0.02 END
        WHEN 'benefit_letter' THEN CASE WHEN month(starts_on) = 1 THEN 5 ELSE 0.6 END WHEN 'mammogram_reminder' THEN CASE WHEN month(starts_on) = 10 THEN 2 ELSE 1 END ELSE 1 END AS rate,
    5000 + 1000 * (mix(n, 'budget') % 60) AS budget, (rate * {people} * 0.5)::INTEGER AS audience, (rate * {people} * 0.4)::INTEGER AS sent
FROM range(196) t(n) JOIN vocab.campaign_kind c ON c.moment = n % 14;
