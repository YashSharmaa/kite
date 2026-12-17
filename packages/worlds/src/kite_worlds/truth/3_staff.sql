-- @provider
SELECT c.*, p.first, p.last, p.sex, p.born, lower(strip_accents(p.first) || '.' || strip_accents(p.last)) || '@' || o.domain AS email,
    (400 * pow(chance(c.prid, 'pop'), 2))::INTEGER + 20 AS popularity
FROM clinician c JOIN person p USING (pid) JOIN org o USING (oid);

-- @employee
WITH base AS (
    SELECT i + 1 AS empid, ((1000 + mix(i, 'staff') % {households}) * 8 + CASE WHEN chance(i, 'spouse') < 0.3 THEN 1 ELSE 0 END)::BIGINT AS pid,
        one(i, 'dept', ['claims', 'claims', 'customer_service', 'customer_service', 'customer_service', 'clinical', 'clinical', 'pharmacy', 'technology', 'technology', 'finance', 'people', 'legal', 'sales', 'marketing', 'underwriting', 'network', 'compliance', 'procurement', 'banking', 'data_science']) AS department
    FROM range({employees}) t(i))
SELECT b.empid::BIGINT AS empid, b.pid, CASE WHEN empid > 1 THEN greatest(1, empid // 8) END::BIGINT AS manager_empid, 'qmk' || lpad(empid::VARCHAR, 5, '0') AS login,
    lower(strip_accents(p.first) || '.' || strip_accents(p.last)) || empid || '@quillmark.example' AS work_email, department,
    CASE department WHEN 'claims' THEN 'insurance' WHEN 'underwriting' THEN 'insurance' WHEN 'network' THEN 'insurance' WHEN 'clinical' THEN one(empid, 'cu', ['care', 'care', 'insurance']) WHEN 'pharmacy' THEN 'pharmacy'
        WHEN 'banking' THEN 'bank' WHEN 'data_science' THEN 'services' WHEN 'technology' THEN one(empid, 'tu', ['services', 'corporate']) WHEN 'sales' THEN 'insurance' ELSE 'corporate' END AS unit,
    CASE WHEN empid <= 8 THEN 6 WHEN empid <= 64 THEN 5 WHEN empid <= 512 THEN 4 ELSE 1 + (mix(empid, 'lvl') % 3)::INTEGER END AS level,
    ['Specialist', 'Senior Specialist', 'Lead', 'Manager', 'Director', 'Vice President'][level] || ', ' || replace(department, '_', ' ') AS title,
    day_after(empid, 'hired', DATE '2012-01-01', 0, 5400) AS hired_on, CASE WHEN empid > 600 AND chance(empid, 'leaves') < 0.16 THEN greatest(hired_on + 60, day_after(empid, 'left', DATE '2024-02-01', 0, 1000)) END AS left_on,
    round((34000 + 17000 * level) * exp(0.12 * normal(empid, 'pay')), 0) AS salary, p.state, p.city, chance(empid, 'contractor') < 0.11 AS contractor, CASE WHEN empid <= {employees} // 8 THEN 8 ELSE 0 END AS reports
FROM base b JOIN person p USING (pid);

-- @desk  who answers calls and who reviews requests
SELECT list(empid ORDER BY empid) FILTER (WHERE department = 'customer_service') AS agents, list(empid ORDER BY empid) FILTER (WHERE department = 'clinical' AND unit = 'insurance') AS reviewers,
    list(empid ORDER BY empid) FILTER (WHERE department = 'clinical' AND unit = 'care') AS nurses FROM employee;

-- @policy
SELECT row_number() OVER (ORDER BY owner, code, version)::BIGINT AS plcid, *, 'policies/' || lower(code) || '-v' || version || '.pdf' AS uri FROM (
    SELECT w.owner, 'QMP-' || w.prefix || lpad((d.did)::VARCHAR, 4, '0') AS code, v.version, d.did, 'Coverage of ' || d.generic AS title,
        CASE v.version WHEN 1 THEN DATE '2023-01-01' WHEN 2 THEN DATE '2025-01-01' + (mix(d.did, w.owner) % 90)::INTEGER ELSE DATE '2026-11-16' END AS valid_from,
        CASE v.version WHEN 1 THEN DATE '2025-01-01' + (mix(d.did, w.owner) % 90)::INTEGER WHEN 2 THEN CASE WHEN d.did % 4 = 1 OR d.generic = 'trastuzumab' THEN DATE '2026-11-16' END END AS valid_to,
        'commercial' AS lob, true AS required, v.version >= 2 AND (d.use IN ('oral_targeted', 'diabetes', 'arthritis', 'immunotherapy') OR v.version = 3) AS step_therapy, 0.92 AS gold_card_rate,
        CASE WHEN v.version = 1 THEN 336 ELSE 168 END AS standard_hours, 72 AS urgent_hours
    FROM drug d, (VALUES ('plans', 'M'), ('rx', 'R'), ('vendor', 'V')) w(owner, prefix), (VALUES (1), (2), (3)) v(version)
    WHERE d.brand AND d.costly AND (v.version < 3 OR d.did % 4 = 1 OR d.generic = 'trastuzumab'));

-- @trial
SELECT i + 1 AS tlid, 'XCT' || lpad((90000000 + i * 137)::VARCHAR, 8, '0') AS registry, one(i, 'sub', ['hormone_positive', 'triple_negative', 'her2_positive', 'triple_positive']) AS subtype,
    1 + (i % 3) AS phase, 'Phase ' || (1 + i % 3) || ' study of a new treatment for ' || replace(subtype, '_', ' ') || ' breast cancer' AS title, 18 AS min_age, 70 + 5 * (i % 4) AS max_age,
    one(i, 'st', ['II, III', 'I, II', 'III, IV', 'IV']) AS stages, DATE '2023-06-01' + (i * 41)::INTEGER AS opens_on, opens_on + 900 AS closes_on, 'protocols/' || registry || '.pdf' AS uri,
    f.fid, m.oid, 8 + (mix(i, 'enr') % 90)::INTEGER AS enrolled, e.first || ' ' || e.last AS lead, 'other cancer within five years; heart failure; kidney filtration below 45' AS exclusions
FROM range(40) t(i) JOIN (SELECT fid, row_number() OVER (ORDER BY fid) - 1 AS moment, count(*) OVER () AS n FROM facility WHERE kind = 'cancer_center') f ON f.moment = i % f.n
JOIN (SELECT oid, row_number() OVER (ORDER BY oid) - 1 AS moment FROM org WHERE kind = 'manufacturer') m ON m.moment = i % 24 JOIN provider e ON e.prid = 19 + i * 3;

-- @shops
SELECT state, list(oid ORDER BY oid) AS pharmacies, len(pharmacies) AS n FROM (SELECT s.state, coalesce(o.oid, a.oid) AS oid FROM (SELECT DISTINCT state FROM vocab.town) s LEFT JOIN org o ON o.state = s.state AND o.kind = 'pharmacy' AND NOT o.mail, (SELECT max(oid) AS oid FROM org WHERE kind = 'pharmacy') a) GROUP BY state;

-- @segment
SELECT sgid::BIGINT AS sgid, name, definition, rule, destination, look_alike, approved, DATE '2025-11-03' + ((sgid * 11) % 300)::INTEGER AS made_on, ({people} * CASE rule WHEN 'illness' THEN 0.002 WHEN 'look_alike' THEN 0.01 ELSE 0.15 END)::INTEGER AS size FROM vocab.segment;

-- @assumption  what each message takes for granted; no source holds it
SELECT template, topic, tool, assumes FROM vocab.campaign_kind;

-- @workplace  big employers come up more often
WITH sized AS (SELECT oid, sum(pow(employees, 0.85)) OVER (ORDER BY oid) AS upto, pow(employees, 0.85) AS own FROM org WHERE kind = 'employer'), whole AS (SELECT max(upto) AS total FROM sized)
SELECT n::INTEGER AS slot, s.oid FROM range(4096) t(n), whole w ASOF JOIN sized s ON (n + 0.5) / 4096 * w.total < s.upto;

-- @drug_slot
WITH sized AS (SELECT did, generic, use, sum(weight) OVER (PARTITION BY use ORDER BY did) / sum(weight) OVER (PARTITION BY use) AS upto FROM drug)
SELECT g.slot, g.use, s.did, s.generic FROM (SELECT n::INTEGER AS slot, use, (n + 0.5) / 256 AS place FROM range(256) t(n), (SELECT DISTINCT use FROM drug)) g ASOF JOIN sized s ON g.use = s.use AND g.place < s.upto;
