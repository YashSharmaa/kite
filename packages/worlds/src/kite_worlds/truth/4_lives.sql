-- @_month  one row per person and month: who pays, under which plan
WITH jobs AS (
    SELECT h.hid, h.state, h.income, c.m, c.month, c.y, c.moy, sum((chance(h.hid * 100 + c.m, 'job') < 0.005)::INTEGER) OVER (PARTITION BY h.hid ORDER BY c.m) AS job,
        sum((c.moy = 1 AND chance(h.hid * 100 + c.y, 'switch') < 0.12)::INTEGER) OVER (PARTITION BY h.hid ORDER BY c.m) AS choice,
        sum((chance(h.hid * 100 + c.m, 'lapse') < 0.012)::INTEGER) OVER (PARTITION BY h.hid ORDER BY c.m ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) > 0 AS lapsed
    FROM household h, calendar c),
work AS (SELECT j.*, e.oid AS eid, o.funding, o.ended_on, o.started_on FROM jobs j JOIN workplace e ON e.slot = mix(j.hid * 100 + j.job, 'employer', {seed}) % 4096 JOIN org o ON o.oid = e.oid),
lives AS (
    SELECT p.pid, p.hid, p.head_pid, p.role, w.m, w.month, w.y, w.moy, w.choice, w.state, date_diff('month', p.born, w.month) / 12.0 AS age, p.sex, p.conds, p.frail, p.risk, p.died,
        CASE WHEN age >= 65 THEN 'medicare' WHEN w.income < 0.19 THEN 'medicaid' WHEN w.income < 0.25 THEN 'individual' WHEN p.role = 'child' AND age >= 26 THEN 'none' ELSE 'commercial' END AS kind,
        CASE kind WHEN 'medicare' THEN chance(p.pid * 10 + w.choice, 'ours') < 0.46 WHEN 'medicaid' THEN chance(p.hid, 'ours') < 0.55 AND NOT w.lapsed
            WHEN 'individual' THEN chance(p.hid * 10 + w.choice, 'ours') < 0.4 WHEN 'commercial' THEN chance(p.hid * 100 + w.job, 'ours') < 0.6 AND w.started_on <= w.month AND (w.ended_on IS NULL OR w.month < w.ended_on) ELSE false END AS ours,
        w.eid
    FROM work w JOIN person p USING (hid) WHERE w.month >= date_trunc('month', p.born) AND (p.died IS NULL OR w.month <= p.died))
SELECT *, CASE WHEN ours THEN kind END AS lob, CASE WHEN ours THEN (y - 2024) * 40 + CASE kind WHEN 'commercial' THEN 0 WHEN 'medicare' THEN 10 WHEN 'medicaid' THEN 20 ELSE 30 END
        + (8 * sqrt(chance(CASE WHEN kind = 'medicare' THEN pid ELSE hid END * 10 + choice, 'tier')))::INTEGER % 8 + 1 END AS plan_id,
    CASE WHEN ours AND kind = 'commercial' THEN eid END AS group_id,
    CASE WHEN NOT ours AND kind <> 'none' THEN 50000001 + (14 * pow(chance(hid * 10 + choice, 'payer'), 1.6))::INTEGER % 14 END AS payer_oid,
    CASE WHEN age < 2 THEN 1 WHEN age < 18 THEN 2 WHEN age < 45 THEN 3 WHEN age < 65 THEN 4 ELSE 5 END AS band
FROM lives;

-- @coverage
WITH spans AS (
    SELECT pid, hid, head_pid, role, lob, group_id, plan_id, min(month) AS valid_from, max(month) AS last_month, any_value(state) AS state, any_value(died) AS died
    FROM (SELECT *, m - row_number() OVER (PARTITION BY pid, lob, group_id, plan_id ORDER BY m) AS run FROM _month WHERE ours) GROUP BY ALL),
numbered AS (SELECT *, row_number() OVER (PARTITION BY pid ORDER BY valid_from) AS n, lead(valid_from) OVER (PARTITION BY pid ORDER BY valid_from) AS next_from, lead(group_id) OVER (PARTITION BY pid ORDER BY valid_from) AS next_group FROM spans)
SELECT pid * 100 + n AS cvid, n.pid, CASE WHEN lob = 'medicare' THEN pid ELSE head_pid END AS sub_pid, CASE WHEN lob = 'medicare' THEN 'self' ELSE role END AS relationship, n.lob, group_id AS eid, n.plan_id, state, valid_from,
    CASE WHEN died < last_month + INTERVAL 1 MONTH THEN died + 1 WHEN last_month < DATE '2026-12-01' THEN (last_month + INTERVAL 1 MONTH)::DATE END AS valid_to,
    CASE WHEN valid_to IS NULL THEN NULL WHEN died < last_month + INTERVAL 1 MONTH THEN 'death' WHEN next_from = valid_to AND month(valid_to) = 1 THEN 'open_enrollment' WHEN next_from = valid_to AND next_group IS DISTINCT FROM group_id THEN 'job_change'
        WHEN next_from = valid_to THEN 'plan_change' WHEN lob = 'medicaid' THEN 'redetermination' WHEN lob = 'commercial' THEN one(pid * 100 + n, 'why', ['job_change', 'job_change', 'divorce', 'age_out', 'moved']) ELSE one(pid * 100 + n, 'why', ['nonpayment', 'moved', 'plan_change']) END AS reason,
    -- employers report late, and some months late
    least(today() - 1, valid_from + CASE WHEN chance(pid * 100 + n, 'retro') < 0.04 THEN 30 + (mix(pid, n) % 60)::INTEGER ELSE -18 + (mix(pid, n) % 24)::INTEGER END) AS recorded_on,
    l.list_premium * CASE WHEN relationship = 'self' THEN 1 ELSE 0.62 END AS premium, CASE WHEN lob = 'medicare' OR count(*) OVER covered = 1 THEN 'member only' WHEN count(*) OVER covered > 2 THEN 'family' WHEN bool_or(role = 'spouse') OVER covered THEN 'member and spouse' ELSE 'member and child' END AS tier, chance(hid, 'rx') < 0.93 AS has_rx
FROM numbered n JOIN (SELECT plan_id, premium AS list_premium FROM plan) l USING (plan_id) WINDOW covered AS (PARTITION BY head_pid, n.plan_id, group_id, valid_from);

-- @_visit  everyday care
WITH rate AS (
    SELECT r.reason, r.specialty, c.m, b.band, s.sex, r.rates[b.band] * r.months[c.moy] * CASE WHEN r.reason = 'respiratory' THEN c.flu ELSE 1 END * CASE WHEN s.sex = 'female' THEN r.women ELSE 2 - r.women END / 12.0 AS each
    FROM vocab.reason r, calendar c, range(1, 6) b(band), (VALUES ('female'), ('male')) s(sex)),
ladder AS (SELECT *, sum(each) OVER w AS upto, sum(each) OVER (PARTITION BY m, band, sex) AS total FROM rate WINDOW w AS (PARTITION BY m, band, sex ORDER BY reason)),
steps AS (SELECT m, band, sex, any_value(total) AS total, list(upto / total ORDER BY reason) AS upto, list(reason ORDER BY reason) AS reasons FROM ladder WHERE total > 0 GROUP BY m, band, sex),
counted AS (
    SELECT l.*, s.total, s.upto, s.reasons, pid * 100 + l.m AS pm,
        poisson(least(5, total * 0.74 * pow(frail, 1.9)), chance(pm, 'routine')) AS routine, poisson(least(4, bit_count(conds) * 0.095 * frail), chance(pm, 'chronic')) AS chronic
    FROM _month l JOIN steps s USING (m, band, sex)),
every AS (
    SELECT c.* EXCLUDE (upto, reasons), x, (x >= routine) AS followup, c.pm * 10 + x AS vk,
        CASE WHEN x >= routine THEN 'chronic' ELSE c.reasons[list_position(list_transform(c.upto, lambda u: u >= chance(c.pm * 10 + x, 'reason')), true)] END AS reason
    FROM counted c, range(10) r(x) WHERE x < routine + chronic),
placed AS (
    SELECT e.*, r.specialty, t.setting, row_number() OVER (PARTITION BY pid ORDER BY vk) AS seq, in_month(e.month, mix(vk, 'day')) AS any_day,
        CASE WHEN t.setting IN ('emergency', 'inpatient') THEN any_day ELSE CASE WHEN chance(vk, 'weekend') < 0.04 THEN any_day ELSE open_day(any_day, vk) END END AS on_date
    FROM every e JOIN vocab.reason r USING (reason) JOIN vocab.setting_slot t ON t.reason = e.reason AND t.slot = mix(vk, 'setting', {seed}) % 256)
SELECT p.pid * 1000 + seq AS vid, p.pid, p.hid, p.on_date, p.reason, p.setting, p.sex, p.conds, p.age, p.band, p.lob, p.plan_id, p.group_id AS eid, p.payer_oid, d.code AS dx1, d.text AS complaint, pr.code AS proc, pr.text AS proc_text, CASE WHEN p.setting = 'inpatient' THEN 15500 * g.weight ELSE pr.price END AS price, g.code AS drg, g.days AS usual_days, NULL::BIGINT AS did,
    CASE WHEN p.setting IN ('emergency', 'inpatient') OR p.reason NOT IN ('preventive', 'respiratory') THEN
        o.prids[1 + (o.n * pow(chance(p.pid, p.specialty), 2.2))::INTEGER % o.n] ELSE o.prids[1 + (o.n * pow(chance(p.hid, 'family'), 1.8))::INTEGER % o.n] END AS prid, p.state, false AS fraud, 1::INTEGER AS units, p.died
FROM placed p JOIN roster o ON o.state = p.state AND o.specialty = p.specialty
JOIN vocab.diagnosis_slot d ON d.reason = p.reason AND d.sex = p.sex AND d.band = p.band AND d.slot = mix(vk, 'dx', {seed}) % 1024 AND d.cond = CASE WHEN p.reason = 'chronic' THEN
    list_filter([1, 2, 4, 8, 16, 32, 128, 256, 512], lambda b: p.conds & b > 0)[1 + (mix(vk, 'which') % greatest(1, bit_count(p.conds & 959)))::INTEGER] ELSE 0 END
JOIN vocab.procedure_slot pr ON pr.reason = p.reason AND pr.setting = p.setting AND pr.slot = mix(vk, 'proc', {seed}) % 64
LEFT JOIN vocab.drg_slot g ON p.setting = 'inpatient' AND g.key = CASE WHEN p.reason = 'chronic' THEN d.cond::VARCHAR ELSE p.reason END AND g.slot = mix(vk, 'drg', {seed}) % 512
WHERE p.on_date <= today() + 45 AND (p.died IS NULL OR p.on_date <= p.died) AND seq < 700;

-- @episode  breast cancer: who, when, how far, which kind
WITH years AS (
    SELECT p.*, y::INTEGER AS y, y - year(p.born) AS age_then, r.rate / 100000.0 * CASE WHEN p.sex = 'male' THEN {men} ELSE 1 + {in_situ} / (1 - {in_situ}) END AS risk_then
    FROM person p, range(2012, 2027) t(y) JOIN vocab.cancer_rate r ON y - year(p.born) BETWEEN r.low AND r.high WHERE p.pid >= 8000),
hit AS (SELECT * FROM years WHERE chance(pid * 100 + y - 2000, 'cancer') < risk_then QUALIFY row_number() OVER (PARTITION BY pid ORDER BY y) = 1),
typed AS (
    SELECT h.*, open_day(make_date(y, 1, 1) + (mix(pid, 'cday') % 350)::INTEGER, pid) AS found, chance(pid, 'insitu') < {in_situ} AS insitu,
        CASE WHEN insitu THEN '0' ELSE st.stage END AS stage, CASE WHEN insitu THEN 'in_situ' ELSE su.subtype END AS subtype, s5.survival,
        sex = 'female' AND age_then BETWEEN 40 AND 79 AND chance(pid, 'how') < {screen_found} + 0.12 AS screened
    FROM hit h JOIN vocab.stage_slot st ON st.slot = mix(pid, 'stage', {seed}) % 1000 JOIN vocab.subtype_slot su ON su.slot = mix(pid, 'subtype', {seed}) % 1000
    JOIN vocab.survival s5 ON s5.stage = CASE WHEN chance(pid, 'insitu') < {in_situ} THEN '0' ELSE st.stage END),
course AS (
    SELECT t.*, -365.25 * 5 * ln(1 - chance(pid, 'fate')) / -ln(survival) / CASE WHEN subtype = 'triple_negative' THEN {tn_death} ELSE 1 END AS to_death,
        CASE WHEN stage IN ('0', 'I', 'II', 'III') THEN -365.25 * ln(1 - chance(pid, 'again')) / CASE stage WHEN '0' THEN 0.006 WHEN 'I' THEN 0.010 WHEN 'II' THEN 0.022 ELSE 0.050 END / CASE WHEN subtype = 'triple_negative' THEN 1.7 ELSE 1 END END AS to_return,
        found + CASE WHEN chance(pid, 'slow') < 0.15 THEN 60 ELSE 24 END + (mix(pid, 'wait') % 22)::INTEGER AS starts
    FROM typed t WHERE found <= today() AND (died IS NULL OR found < died))
SELECT c.pid AS epid, c.pid, c.found AS diagnosed_on, c.stage, CASE WHEN chance(pid, 'miscoded') < 0.06 THEN CASE c.stage WHEN 'II' THEN 'I' WHEN 'III' THEN 'II' ELSE 'II' END ELSE c.stage END AS first_stage,
    CASE WHEN first_stage <> c.stage THEN found + 12 + (mix(pid, 'fix') % 20)::INTEGER END AS corrected_on, c.subtype, one(pid, 'side', ['left', 'left', 'right']) AS side, breast_code(c.stage, c.sex, side, pid) AS dx1,
    CASE WHEN screened THEN 'screening' WHEN chance(pid, 'inc') < 0.1 THEN 'incidental' ELSE 'symptom' END AS detected_by,
    CASE WHEN chance(pid, 'refuse') > 0.03 THEN open_day(starts, pid) END AS planned_start, CASE WHEN planned_start <= today() THEN planned_start END AS treated_on,
    CASE WHEN stage = 'IV' THEN NULL ELSE planned_start + CASE WHEN stage = '0' THEN 60 WHEN subtype IN ('her2_positive', 'triple_positive') THEN 390 WHEN subtype = 'triple_negative' OR stage = 'III' THEN 250 ELSE 100 END END AS ends, CASE WHEN ends <= today() THEN ends END AS completed_on,
    CASE WHEN to_return < 5500 AND found + to_return::INTEGER + 180 <= today() THEN found + to_return::INTEGER + 180 END AS recurred_on,
    CASE WHEN died IS NOT NULL THEN died WHEN found + greatest(90, least(20000, to_death))::INTEGER <= today() THEN found + greatest(90, to_death)::INTEGER END AS ended_on,
    CASE WHEN ended_on IS NOT NULL THEN 'deceased' ELSE 'alive' END AS vital,
    CASE WHEN ended_on IS NOT NULL THEN 'closed' WHEN recurred_on IS NOT NULL THEN 'recurrent' WHEN treated_on IS NULL THEN 'workup' WHEN completed_on IS NULL THEN 'treatment' WHEN subtype IN ('hormone_positive', 'triple_positive') AND completed_on > today() - 1825 THEN 'hormone_therapy' ELSE 'surveillance' END AS status,
    CASE stage WHEN '0' THEN 8 WHEN 'I' THEN 9 + mix(pid, 'mm') % 10 WHEN 'II' THEN 21 + mix(pid, 'mm') % 25 WHEN 'III' THEN 35 + mix(pid, 'mm') % 40 ELSE 25 + mix(pid, 'mm') % 50 END::INTEGER AS size_mm,
    CASE stage WHEN '0' THEN 0 WHEN 'I' THEN 0 WHEN 'II' THEN mix(pid, 'ln') % 3 ELSE 2 + mix(pid, 'ln') % 9 END::INTEGER AS nodes, 1 + (CASE WHEN subtype = 'triple_negative' THEN 2 ELSE mix(pid, 'gr') % 3 END)::INTEGER AS grade,
    CASE WHEN stage = '0' THEN 'in_situ' ELSE one(pid, 'hist', ['ductal', 'ductal', 'ductal', 'ductal', 'lobular']) END AS histology,
    CASE WHEN subtype IN ('hormone_positive', 'triple_positive', 'in_situ') THEN 'positive' ELSE 'negative' END AS er, CASE WHEN er = 'positive' AND chance(pid, 'pr') < 0.85 THEN 'positive' ELSE 'negative' END AS pr,
    CASE WHEN subtype IN ('her2_positive', 'triple_positive') THEN 'positive' WHEN stage = '0' THEN 'not_tested' ELSE 'negative' END AS her2,
    least(150, (10 + 60 * pow(chance(c.hid, 'far'), 3) * 2.4))::INTEGER AS drive_minutes, state, region, hid, sex, born, coalesce(ended_on, today() - (mix(pid, 'lc') % 120)::INTEGER) AS last_contact,
    o.prids[1 + (o.n * pow(chance(pid, 'onc'), 1.6))::INTEGER % o.n] AS prid, v.fid, v.owned, one(pid, 'nav', k.nurses) AS empid, NULL::VARCHAR AS case_id, EXISTS (FROM coverage i WHERE i.pid = c.pid) AS insured
FROM course c JOIN (SELECT state AS there, prids, n FROM roster WHERE specialty = 'medical_oncology') o ON o.there = c.state JOIN (SELECT prid, fid, owned FROM clinician) v ON v.prid = o.prids[1 + (o.n * pow(chance(c.pid, 'onc'), 1.6))::INTEGER % o.n], desk k;

-- @imaging  screening of women and what follows it
WITH due AS (
    SELECT p.pid, p.sex, p.born, p.state, p.hid, n, DATE '2024-01-01' + (mix(p.pid, 'mday') % 730)::INTEGER + 730 * n::INTEGER - CASE WHEN chance(p.pid, 'october') < 0.2 THEN 30 ELSE 0 END AS wanted
    FROM person p, range(2) t(n) WHERE p.sex = 'female' AND p.pid >= 8000 AND year(wanted) - year(p.born) BETWEEN 40 AND 76 AND chance(p.pid * 10 + n, 'goes') < {screened} AND (p.died IS NULL OR wanted < p.died)),
screens AS (
    SELECT d.pid, d.state, d.hid, open_day(wanted, pid) AS on_date, 'mammogram' AS modality, 'screening' AS purpose, chance(pid * 10 + n, 'recall') < {recall} AS recalled, 10 + n AS moment, NULL::INTEGER AS size_mm, chance(pid * 10 + n, 'lost') < {lost} AS lost, false AS cancer
    FROM due d WHERE NOT EXISTS (FROM episode e WHERE e.pid = d.pid AND e.diagnosed_on < d.wanted + 200)
    UNION ALL SELECT pid, state, hid, open_day(diagnosed_on - 24 - (mix(pid, 'scr') % 12)::INTEGER, pid), 'mammogram', 'screening', true, 1, size_mm, false, true FROM episode WHERE detected_by = 'screening'),
chain AS (
    SELECT pid, state, hid, on_date, modality, purpose, CASE WHEN recalled THEN 0 ELSE 1 + (mix(pid, on_date) % 2)::INTEGER END AS category, moment, size_mm, CASE WHEN recalled THEN on_date + 30 END AS due_on,
        CASE WHEN recalled AND NOT lost THEN open_day(on_date + 9 + (mix(pid, moment) % 20)::INTEGER, pid) END AS followed, cancer, 'routine' AS why FROM screens
    UNION ALL SELECT pid, state, hid, CASE WHEN cancer THEN on_date + 9 ELSE open_day(on_date + 9 + (mix(pid, moment) % 20)::INTEGER, pid) END, 'mammogram', 'diagnostic', CASE WHEN cancer THEN 5 WHEN chance(pid * 10 + moment, 'benign') < {benign} / {recall} THEN 4 ELSE 2 + (mix(pid, 'cat') % 2)::INTEGER END, moment + 20, size_mm, NULL, NULL, cancer, 'recall'
        FROM screens WHERE recalled AND NOT lost
    UNION ALL SELECT pid, state, hid, open_day(diagnosed_on - 16, pid), 'ultrasound', 'diagnostic', 5, 50, size_mm, NULL, NULL, true, 'symptom' FROM episode WHERE detected_by <> 'screening'
    UNION ALL SELECT pid, state, hid, diagnosed_on + 8, 'mri', 'staging', 6, 51, size_mm, NULL, NULL, true, 'staging' FROM episode WHERE stage <> '0' AND chance(pid, 'mri') < 0.6
    UNION ALL SELECT pid, state, hid, open_day(ends + 120 + 365 * n::INTEGER, pid), 'mammogram', 'surveillance', CASE WHEN recurred_on BETWEEN ends + 365 * n::INTEGER AND ends + 365 * (n::INTEGER + 1) THEN 4 ELSE 2 END, 60 + n, NULL, NULL, NULL, true, 'yearly' FROM episode, range(12) t(n) WHERE ends IS NOT NULL AND chance(pid * 100 + n, 'comes') < 0.85),
read AS (SELECT c.*, row_number() OVER (PARTITION BY c.pid ORDER BY on_date, moment) AS n, lag(on_date) OVER (PARTITION BY c.pid ORDER BY on_date, moment) AS prior_on FROM chain c)
SELECT r.pid * 100 + r.moment AS imid, r.pid, r.on_date, r.on_date::TIMESTAMP + to_hours(20 + (mix(r.pid, r.moment) % 60)::INTEGER) AS reported_at, r.modality, r.purpose, r.category, one(r.pid, 'dens', ['fatty', 'scattered', 'scattered', 'heterogeneous', 'heterogeneous', 'extreme']) AS density,
    CASE WHEN r.category IN (1, 2) THEN 'bilateral' ELSE one(r.pid, 'side', ['left', 'left', 'right']) END AS side, r.due_on, CASE WHEN r.followed <= today() THEN r.followed END AS followed_on, r.size_mm, r.prior_on, r.n = 1 AS first_exam,
    CASE WHEN r.category >= 4 THEN 'mass with irregular edge' WHEN r.category = 0 THEN 'asymmetry, needs further views' WHEN r.category = 3 THEN 'probably benign nodule' ELSE 'no suspicious finding' END AS finding, 'imaging/' || imid || '.pdf' AS uri,
    v.prid, v.fid, l.lob IS NOT NULL AS insured, r.cancer, r.state, r.moment, r.hid
FROM read r JOIN roster o ON o.state = r.state AND o.specialty = 'radiology' JOIN clinician v ON v.prid = o.prids[1 + (mix(r.hid, 'rad') % o.n)::INTEGER]
LEFT JOIN _month l ON l.pid = r.pid AND l.month = date_trunc('month', r.on_date) WHERE r.on_date <= today();

-- @pathology
WITH taken AS (
    SELECT pid, imid, on_date, false AS bad FROM imaging WHERE category = 4 AND NOT cancer
    UNION ALL SELECT e.pid, i.imid, e.diagnosed_on - 4, true FROM episode e LEFT JOIN imaging i ON i.pid = e.pid AND i.category = 5 QUALIFY row_number() OVER (PARTITION BY e.pid ORDER BY i.imid) = 1),
cases AS (SELECT t.*, e.* EXCLUDE (pid), p.state AS lives, p.hid AS house, p.sex AS gender FROM taken t JOIN person p USING (pid) LEFT JOIN episode e ON e.pid = t.pid AND t.bad)
SELECT c.pid * 10 + v AS ptid, c.pid, c.imid, CASE WHEN bad THEN c.on_date ELSE open_day(c.on_date + 8, c.pid) END AS collected_on, collected_on::TIMESTAMP + to_hours(76 + (mix(c.pid, 'path') % 30)::INTEGER + 264 * (v - 1)::INTEGER) AS reported_at, v::INTEGER AS version,
    CASE WHEN v = 2 THEN 'amended' ELSE 'final' END AS status, bad AS malignant, coalesce(c.histology, 'benign') AS histology, c.grade, c.er, c.pr, CASE WHEN v = 1 AND chance(c.pid, 'amend') < 0.07 AND bad THEN 'equivocal' ELSE c.her2 END AS her2,
    c.size_mm, c.nodes, CASE WHEN bad THEN c.dx1 ELSE one(c.pid, 'benign', ['D24.1', 'D24.2']) END AS dx1, 'pathology/' || ptid || '.pdf' AS uri, CASE WHEN bad THEN 5 + (mix(c.pid, 'ki') % 60)::INTEGER END AS ki67, s.prid, s.fid, c.lives AS state
FROM cases c JOIN roster o ON o.state = c.lives AND o.specialty = 'breast_surgery' JOIN clinician s ON s.prid = o.prids[1 + (mix(c.house, 'surg') % o.n)::INTEGER], range(1, 3) t(v)
WHERE (v = 1 OR (bad AND chance(c.pid, 'amend') < 0.07)) AND collected_on <= today();

-- @genetic
WITH asked AS (
    SELECT pid, pid AS index_pid, diagnosed_on + 12 AS moment, 'hereditary_panel' AS panel, chance(pid, 'gene') < {hereditary} * 2.2 AS found, state FROM episode WHERE chance(pid, 'gtest') < 0.45
    UNION ALL SELECT p.pid, e.pid, e.diagnosed_on + 70 + (mix(p.pid, 'rel') % 90)::INTEGER, 'familial_variant', chance(p.pid, 'inherits') < 0.5, e.state FROM episode e JOIN person p ON p.hid = e.hid AND p.role = 'child' AND p.pid <> e.pid AND p.born < DATE '2006-01-01'
        WHERE chance(e.pid, 'gtest') < 0.45 AND chance(e.pid, 'gene') < {hereditary} * 2.2)
SELECT a.pid * 10 + 1 AS gnid, a.pid, a.index_pid, open_day(a.moment, a.pid) AS collected_on, CASE WHEN collected_on + 19 <= today() THEN collected_on + 19 END AS resulted_on, a.panel,
    CASE WHEN found THEN one(a.index_pid, 'which', ['BRCA1', 'BRCA2', 'BRCA2', 'PALB2']) ELSE 'none' END AS gene, CASE WHEN resulted_on IS NULL THEN 'pending' WHEN found THEN 'pathogenic' WHEN chance(a.pid, 'vus') < 0.2 THEN 'uncertain' ELSE 'negative' END AS result,
    chance(a.pid, 'gcons') < 0.97 AS consented, chance(a.pid, 'gcoun') < 0.88 AS counselled, o.prids[1] AS prid
FROM asked a JOIN roster o ON o.state = a.state AND o.specialty = 'genetics' WHERE collected_on <= today() AND a.pid >= 8000;

-- @_regimen  what each stage and kind of cancer is treated with, in order
SELECT e.*, r.* FROM (SELECT * FROM episode WHERE planned_start IS NOT NULL) e, LATERAL (
    SELECT 'chemotherapy' AS kind, 0 AS after, {cycles} AS planned, 21 AS every, 'chemotherapy' AS use, 'medical_oncology' AS specialty WHERE e.stage IN ('III', 'IV') OR (e.subtype = 'triple_negative' AND e.stage = 'II')
    UNION ALL SELECT 'surgery', CASE WHEN e.stage = 'III' OR (e.subtype = 'triple_negative' AND e.stage = 'II') THEN 175 ELSE 0 END, 1, 0, NULL, 'breast_surgery' WHERE e.stage <> 'IV'
    UNION ALL SELECT 'chemotherapy', 35, 4, 21, 'chemotherapy', 'medical_oncology' WHERE e.stage IN ('I', 'II') AND e.subtype <> 'in_situ' AND (e.subtype IN ('her2_positive', 'triple_positive') OR (e.stage = 'II' AND e.subtype = 'hormone_positive' AND chance(e.pid, 'chemo') < 0.4) OR (e.stage = 'I' AND e.subtype = 'triple_negative'))
    UNION ALL SELECT 'radiation', CASE WHEN e.stage = 'III' THEN 215 ELSE 60 END, {sessions}, 1, NULL, 'radiation_oncology' WHERE e.stage IN ('0', 'I', 'II', 'III') AND chance(e.pid, 'rad') < 0.72
    UNION ALL SELECT 'targeted', 35, {infusions}, 21, 'targeted', 'medical_oncology' WHERE e.subtype IN ('her2_positive', 'triple_positive') AND e.stage <> '0'
    UNION ALL SELECT 'immunotherapy', 0, 8, 21, 'immunotherapy', 'medical_oncology' WHERE e.subtype = 'triple_negative' AND e.stage IN ('II', 'III', 'IV')
    UNION ALL SELECT 'supportive', 1, 6, 21, 'supportive', 'medical_oncology' WHERE e.stage IN ('III', 'IV') AND chance(e.pid, 'growth') < 0.6
    UNION ALL SELECT 'hormone', CASE WHEN e.stage = 'III' THEN 260 ELSE 100 END, 60, 30, 'hormone', 'medical_oncology' WHERE e.er = 'positive' AND e.stage <> 'unknown'
    UNION ALL SELECT 'targeted', 60, 24, 30, 'oral_targeted', 'medical_oncology' WHERE e.er = 'positive' AND e.her2 = 'negative' AND e.stage IN ('III', 'IV')) r;

-- @orders
WITH wanted AS (
    SELECT *, CASE use WHEN 'hormone' THEN CASE WHEN sex = 'male' OR date_diff('year', born, diagnosed_on) < 52 THEN 'tamoxifen' ELSE 'anastrozole' END WHEN 'chemotherapy' THEN one(pid, 'cdrug', ['paclitaxel', 'doxorubicin']) WHEN 'supportive' THEN 'filgrastim'
        WHEN 'oral_targeted' THEN 'palbociclib' WHEN 'targeted' THEN 'trastuzumab' WHEN 'immunotherapy' THEN 'pembrolizumab' END AS generic, use <> 'hormone' OR chance(pid, 'brand') < 0.2 AS branded FROM _regimen)
SELECT (r.pid * 100 + row_number() OVER (PARTITION BY r.pid ORDER BY after, r.kind, use))::BIGINT AS orid, r.pid AS epid, r.pid, r.kind, open_day(planned_start + after - 12, r.pid) AS ordered_on, planned_start + after AS needed_on, planned_start + after + planned * every + 30 AS ends_on,
    c.code AS proc, r.dx1, d.did, d.price AS drug_price, CASE WHEN d.did IS NOT NULL THEN round(CASE r.kind WHEN 'chemotherapy' THEN 140 WHEN 'targeted' THEN 420 WHEN 'immunotherapy' THEN 200 WHEN 'hormone' THEN 20 ELSE 300 END * (0.9 + 0.2 * chance(r.pid, 'bsa')), 0) END AS dose,
    CASE WHEN d.did IS NOT NULL THEN 'mg' END AS unit, CASE WHEN use IN ('hormone', 'oral_targeted') THEN 'pharmacy' ELSE 'medical' END AS benefit, r.planned, r.every, r.use, r.after, r.planned_start, r.ended_on, r.state, r.region, r.subtype, r.stage, r.owned,
    CASE WHEN ordered_on > today() - 8 AND r.use IN ('targeted', 'immunotherapy', 'chemotherapy', 'oral_targeted') THEN 'awaiting_authorization' WHEN ends_on < today() THEN 'completed' ELSE 'active' END AS status, stage IN ('III', 'IV') AND chance(r.pid, 'urg') < 0.5 AS urgent,
    CASE WHEN r.use IN ('targeted', 'immunotherapy', 'chemotherapy', 'oral_targeted') THEN orid * 10 + 1 END AS auid,
    -- what the clinic wrote down of the approval: nothing, the number, or the number with an error
    CASE WHEN auid IS NULL OR chance(orid, 'noted') < 0.28 THEN NULL WHEN chance(orid, 'noted') < 0.34 THEN mistype(reference_of(auid), orid) ELSE reference_of(auid) END AS auth_note,
    s.prid, s.fid, 'Start ' || r.kind || ' for ' || replace(r.subtype, '_', ' ') || ' breast cancer, stage ' || r.stage AS comment, r.case_id
FROM wanted r JOIN roster o ON o.state = r.state AND o.specialty = r.specialty JOIN (SELECT prid, fid FROM clinician) s ON s.prid = CASE WHEN r.specialty = 'medical_oncology' THEN r.prid ELSE o.prids[1 + (mix(r.pid, r.specialty) % o.n)::INTEGER] END
JOIN (SELECT kind AS what, code FROM vocab.cancer_procedure) c ON c.what = CASE WHEN r.use = 'oral_targeted' THEN 'hormone' ELSE r.kind END
LEFT JOIN (SELECT generic, brand, min(did) AS did, min(price) AS price FROM drug GROUP BY generic, brand) d ON d.generic = r.generic AND d.brand = r.branded
WHERE ordered_on <= today() AND (r.ended_on IS NULL OR ordered_on < r.ended_on);

-- @treatment
SELECT o.orid * 100 + n AS trid, o.epid, o.orid, o.pid, o.prid, o.fid, o.did, o.kind, o.dose, o.unit, o.planned, n::INTEGER + 1 AS cycle, open_day(CASE o.kind WHEN 'radiation' THEN o.needed_on + (8 - isodow(o.needed_on))::INTEGER + n::INTEGER + 2 * (n // 5)::INTEGER ELSE o.needed_on + n::INTEGER * o.every END + CASE WHEN o.kind <> 'radiation' AND chance(o.orid * 100 + n, 'late') < 0.08 THEN 7 ELSE 0 END, o.orid) AS on_date,
    CASE WHEN o.kind <> 'radiation' AND chance(o.orid * 100 + n, 'late') < 0.08 THEN 'delayed' WHEN chance(o.orid * 100 + n, 'held') < 0.03 THEN 'held' WHEN on_date > today() THEN 'planned' ELSE 'given' END AS status,
    CASE WHEN o.kind = 'radiation' THEN (mix(trid, 'tox') % 2)::INTEGER ELSE greatest(0, (5 * pow(chance(trid, 'tox'), 2.4))::INTEGER) END AS toxicity, o.region, o.state, o.dx1, o.case_id
FROM orders o, range(24) t(n) WHERE o.benefit = 'medical' AND n < o.planned AND on_date <= today() + 30 AND (o.ended_on IS NULL OR on_date < o.ended_on);

-- @visit  everyday care, cancer care and, for a few clinics, care that never took place
WITH extra AS (
    SELECT i.pid, on_date, 'imaging' AS reason, CASE WHEN purpose = 'screening' THEN 'Z12.31' WHEN category = 6 THEN e.dx1 WHEN purpose = 'surveillance' THEN 'Z85.3' ELSE 'R92.8' END AS dx1, CASE WHEN modality = 'mri' THEN 'mri' WHEN purpose = 'screening' THEN 'mammogram' ELSE 'diagnostic' END AS what, i.prid, NULL::BIGINT AS did, 1.0 AS units, 'outpatient' AS setting, i.state, false AS fraud, NULL::BIGINT AS orid FROM imaging i LEFT JOIN episode e ON e.pid = i.pid
    UNION ALL SELECT pid, collected_on, 'oncology', dx1, 'biopsy', prid, NULL, 1, 'outpatient', state, false, NULL FROM pathology WHERE version = 1
    UNION ALL SELECT g.pid, collected_on, 'oncology', 'Z15.01', 'genetic', prid, NULL, 1, 'laboratory', p.state, false, NULL FROM genetic g JOIN person p USING (pid)
    UNION ALL SELECT pid, on_date, 'oncology', dx1, kind, prid, did, 1, CASE kind WHEN 'surgery' THEN 'inpatient' ELSE 'outpatient' END, state, false, orid FROM treatment WHERE status IN ('given', 'delayed')
    UNION ALL SELECT e.pid, open_day(diagnosed_on + 14 + 90 * n::INTEGER, e.pid), 'oncology', CASE WHEN n < 5 THEN dx1 ELSE 'Z85.3' END, 'visit', prid, NULL, 1, 'office', state, false, NULL FROM episode e, range(40) t(n) WHERE n < 6 OR n % 2 = 0
    UNION ALL SELECT pid, on_date + 3, 'oncology', dx1, 'supportive', prid, NULL, 1, 'emergency', state, false, NULL FROM treatment WHERE toxicity >= 4 AND kind = 'chemotherapy' AND status = 'given'
    UNION ALL SELECT p.pid, DATE '2025-03-01' + (mix(p.pid, n, 'ghost') % 600)::INTEGER, 'musculoskeletal', 'M54.50', 'ghost', f.prid, NULL, 1, 'office', p.state, true, NULL FROM person p JOIN clinician f ON f.state = p.state AND f.fraud, range(9) t(n) WHERE chance(p.pid, 'victim') < 0.012 AND p.pid >= 8000),
priced AS (
    SELECT x.*, l.lob, l.plan_id, l.group_id, l.payer_oid, l.band, l.age, l.sex, l.conds, l.hid, p.died,
        CASE WHEN x.what = 'ghost' THEN 'Z1103' ELSE c.code END AS proc, CASE WHEN x.what = 'ghost' THEN 'Office visit long' ELSE c.text END AS proc_text, CASE WHEN x.what = 'ghost' THEN 206 WHEN x.did IS NOT NULL THEN c.price * 0.2 + d.price ELSE c.price END AS price
    FROM extra x JOIN person p USING (pid) LEFT JOIN vocab.cancer_procedure c ON c.kind = x.what LEFT JOIN drug d ON d.did = x.did
    ASOF LEFT JOIN _month l ON l.pid = x.pid AND l.month <= x.on_date WHERE x.on_date BETWEEN DATE '2024-01-01' AND today() AND (p.died IS NULL OR x.on_date <= p.died OR x.fraud)),
united AS (
    SELECT vid, pid, hid, on_date, reason, setting, sex, conds, age, band, lob, plan_id, eid, payer_oid, dx1, complaint, proc, proc_text, price, drg, usual_days, did, prid, state, fraud, units, NULL::BIGINT AS orid FROM _visit
    UNION ALL SELECT pid * 1000 + 700 + row_number() OVER (PARTITION BY pid ORDER BY on_date, what, prid), pid, hid, on_date, reason, setting, sex, conds, age, band, lob, plan_id, group_id, payer_oid, dx1, CASE reason WHEN 'imaging' THEN 'breast imaging' WHEN 'oncology' THEN 'breast cancer care' ELSE 'Low back pain' END, proc, proc_text, price, CASE WHEN setting = 'inpatient' THEN one(pid, 'mdrg', ['583', '583', '582']) END, CASE WHEN setting = 'inpatient' THEN 2.2 END, did, prid, state, fraud, 1, orid
        FROM priced QUALIFY row_number() OVER (PARTITION BY pid ORDER BY on_date, what, prid) < 300)
SELECT u.*, u.on_date > today() AS booked, v.fid, v.oid, v.owned, v.region, v.specialty, u.on_date + CASE WHEN setting = 'inpatient' THEN 1 + floor(-ln(1 - chance(vid, 'los')) * greatest(0.8, usual_days - 0.5) * 1.15)::INTEGER ELSE 0 END AS until,
    u.on_date::TIMESTAMP + to_minutes(CASE WHEN setting IN ('emergency', 'inpatient') THEN mix(vid, 'time') % 1440 ELSE 480 + 15 * (mix(vid, 'time') % 36) END::INTEGER) AS moment, CASE setting WHEN 'inpatient' THEN 1440 WHEN 'emergency' THEN 190 ELSE one(vid, 'mins', [15, 20, 20, 30, 30, 45]) END::INTEGER AS minutes,
    list_distinct(list_filter([u.dx1, CASE WHEN conds & 1 > 0 THEN 'E11.9' END, CASE WHEN conds & 2 > 0 THEN 'I10' END, CASE WHEN conds & 16 > 0 THEN 'I50.9' END, CASE WHEN conds & 32 > 0 THEN 'N18.30' END, CASE WHEN conds & 8 > 0 THEN 'J44.9' END, CASE WHEN conds & 64 > 0 THEN 'F33.1' END,
        CASE WHEN conds & 128 > 0 THEN 'M19.90' END, CASE WHEN conds & 256 > 0 THEN 'E03.9' END, CASE WHEN conds & 512 > 0 THEN 'E78.5' END], lambda d: d IS NOT NULL)[1:CASE setting WHEN 'inpatient' THEN 12 WHEN 'emergency' THEN 6 ELSE 1 + (mix(vid, 'ndx') % 4)::INTEGER END]) AS unordered,
    list_prepend(u.dx1, list_sort(list_filter(unordered, lambda d: d <> u.dx1))) AS dxs, dxs[2] AS dx2, dxs[3] AS dx3, on_date - CASE WHEN setting IN ('emergency', 'inpatient') THEN 0 ELSE one(vid, 'lead', [1, 3, 7, 14, 21, 30, 45, 60]) END::INTEGER AS booked_on,
    round(price * v.price_factor * growth(on_date) * CASE setting WHEN 'inpatient' THEN exp(0.75 * normal(vid, 'price') - 0.26) WHEN 'outpatient' THEN exp(0.6 * normal(vid, 'price') - 0.18) WHEN 'emergency' THEN exp(0.45 * normal(vid, 'price') - 0.1) ELSE exp(0.16 * normal(vid, 'price')) END, 2) AS allowed, round(allowed * v.markup, 2) AS billed, 112 + 6 * (conds & 2) + (mix(vid, 'sys') % 22)::INTEGER AS systolic, 70 + 3 * (conds & 2) + (mix(vid, 'dia') % 14)::INTEGER AS diastolic,
    CASE WHEN age < 18 THEN least(172, 52 + 6.6 * age) ELSE CASE WHEN sex = 'male' THEN 176 ELSE 163 END + 7 * normal(pid, 'cm') END::DECIMAL(5,1) AS height, (CASE WHEN age < 18 THEN 4 + 3.3 * age ELSE (22 + 9 * chance(pid, 'bmi') + 3 * (conds & 1)) * pow(height / 100.0, 2) END + chance(vid, 'kg') * 3)::DECIMAL(5,1) AS weight,
    62 + (mix(vid, 'hr') % 34)::INTEGER + CASE WHEN setting = 'emergency' THEN 14 ELSE 0 END AS heart_rate, round(36.4 + 0.7 * chance(vid, 'temp') + CASE WHEN reason = 'respiratory' AND chance(vid, 'fev') < 0.5 THEN 1.6 ELSE 0 END, 1) AS temperature, setting IN ('office', 'outpatient') AND chance(vid, 'lab') < 0.3 AS has_lab,
    CASE WHEN chance(vid, 'cancel') < 0.04 AND on_date > today() THEN one(vid, 'cwhy', ['patient', 'clinic', 'weather']) END AS cancelled
FROM united u JOIN (SELECT prid, fid, oid, owned, region, specialty, price_factor, markup FROM clinician) v USING (prid) WHERE {visit_came};

-- @_line  main service first, then what comes with it
WITH shared AS (
    SELECT v.*, n, CASE WHEN n = 0 THEN v.proc ELSE a.code END AS code, CASE WHEN n = 0 THEN v.proc_text ELSE a.text END AS text, CASE WHEN n = 0 THEN v.allowed ELSE round(a.price * c.price_factor * growth(v.on_date) * (0.85 + 0.3 * chance(v.vid * 10 + n, 'lp')), 2) END AS amount,
        CASE WHEN a.code = 'Z2032' AND n > 0 THEN greatest(1, date_diff('day', v.on_date, v.until)) ELSE 1 END AS qty, c.markup
    FROM visit v JOIN clinician c USING (prid), range(8) r(n) LEFT JOIN vocab.addon_slot a ON a.setting = v.setting AND a.slot = mix(v.vid * 10 + n, 'add', {seed}) % 64
    WHERE NOT v.booked AND n <= CASE v.setting WHEN 'inpatient' THEN 4 + mix(v.vid, 'lines') % 4 WHEN 'emergency' THEN 2 + mix(v.vid, 'lines') % 3 WHEN 'telehealth' THEN 0 WHEN 'laboratory' THEN 0 ELSE CASE WHEN v.fraud THEN 0 ELSE least(mix(v.vid, 'lines') % 5, mix(v.vid, 'lines2') % 4) END END AND (n = 0 OR a.code IS NOT NULL)),
run AS (SELECT *, round(amount * qty, 2) AS line_allowed, sum(line_allowed) OVER (PARTITION BY vid ORDER BY n) AS upto FROM shared)
SELECT vid, n::INTEGER + 1 AS ln, code AS proc, text AS proc_text, qty::INTEGER AS units, line_allowed AS allowed, round(line_allowed * markup, 2) AS billed, upto, did FROM run;

-- @_billed
WITH sums AS (SELECT vid, round(sum(allowed), 2) AS allowed, round(sum(billed), 2) AS billed, count(*) AS line_count, list(proc ORDER BY ln) AS procs FROM _line GROUP BY vid)
SELECT v.* EXCLUDE (allowed, billed), s.allowed, s.billed, s.line_count::INTEGER AS line_count, s.procs, c.was_b AS clinic_b, coalesce(o.was_b, v.state IN ('TX', 'FL', 'AZ')) AS was_b,
    v.until + 1 + least(170, floor(-ln(1 - chance(v.vid, 'send')) * 8))::INTEGER AS received_on, c.contracted AS in_network
FROM visit v JOIN sums s USING (vid) JOIN clinician c USING (prid) LEFT JOIN org o ON o.oid = v.eid;
