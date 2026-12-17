-- @auth  approvals asked of the insurer, for cancer treatment and for planned surgery
WITH asked AS (
    SELECT auid, orid, NULL::BIGINT AS vid, pid, prid, ordered_on + 1 AS requested_on, needed_on, ends_on, proc, dx1, did, urgent, benefit, planned, state, kind AS what, drug_price * planned AS cost, stage, subtype, case_id, CASE WHEN benefit = 'medical' THEN 'outpatient' ELSE 'home' END AS setting FROM orders WHERE auid IS NOT NULL
    UNION ALL SELECT vid * 10 + 5, NULL, vid, pid, prid, greatest(DATE '2024-01-01', on_date - 5 - (mix(vid, 'ask') % 20)::INTEGER), on_date, on_date + 90, proc, dx1, NULL, chance(vid, 'urg') < 0.12, 'medical', 1, state, 'surgery', allowed, NULL, NULL, NULL, setting
        FROM visit WHERE (proc IN ('Z1402', 'Z1404') OR (setting = 'inpatient' AND reason IN ('surgery', 'musculoskeletal'))) AND NOT fraud),
covered AS (
    SELECT a.*, l.lob, l.plan_id, l.group_id AS eid, p.language, p.region, c.oid, c.fid, c.contracted, d.generic, d.strength, x.owner, x.code AS policy, x.version, coalesce(x.standard_hours, CASE WHEN a.requested_on < DATE '2026-01-01' THEN 336 ELSE 168 END) AS hours,
        a.requested_on::TIMESTAMP + to_minutes(480 + (mix(a.auid, 'rt') % 560)::INTEGER) AS moment, l.age, a.did IS NOT NULL AND a.benefit = 'medical' AND chance(a.auid, 'vendor') < 0.7 AS vendor,
        chance(a.auid, 'pause') < CASE WHEN p.region = 'west' THEN 0.34 ELSE 0.16 END AS paused, greatest(1, date_diff('day', a.requested_on, a.needed_on)) AS lead
    FROM asked a JOIN person p USING (pid) JOIN clinician c USING (prid) JOIN _month l ON l.pid = a.pid AND l.month = date_trunc('month', a.requested_on) LEFT JOIN drug d ON d.did = a.did
    LEFT JOIN policy x ON x.did = a.did AND x.owner = CASE WHEN a.benefit = 'pharmacy' THEN 'rx' WHEN chance(a.auid, 'vendor') < 0.7 THEN 'vendor' ELSE 'plans' END AND a.requested_on >= x.valid_from AND (x.valid_to IS NULL OR a.requested_on < x.valid_to)
    WHERE l.lob IS NOT NULL AND a.requested_on BETWEEN DATE '2024-01-01' AND today()),
decided AS (
    SELECT *, CASE WHEN paused THEN 24 + (mix(auid, 'ph') % 190)::INTEGER ELSE 0 END AS paused_hours, CASE WHEN urgent THEN 72 ELSE hours END AS allowed_hours,
        -- a standard decision may take two weeks more, once, when the member is told why
        NOT urgent AND chance(auid, 'extend') < 0.04 AS extended, moment + to_hours(allowed_hours + paused_hours + CASE WHEN extended THEN 336 ELSE 0 END) AS due_at,
        -- reviewers are slower in winter, and in this world slower for people who do not speak English: a fault to be found
        moment + to_minutes((60 * allowed_hours * clamp(exp(-0.95 + 0.62 * normal(auid, 'speed')) * CASE WHEN month(requested_on) IN (1, 2, 12) THEN 1.3 ELSE 1 END * CASE WHEN language <> 'english' THEN 1.35 ELSE 1 END, 0.01, 1.7))::INTEGER + 60 * paused_hours) AS decided,
        chance(auid, 'decision') AS u FROM covered)
SELECT d.* EXCLUDE (u, decided, moment, paused, allowed_hours, lead), moment AS received_at, CASE WHEN decided <= now_at() THEN decided END AS decided_at, CASE WHEN decided_at IS NULL THEN NULL ELSE decided_at::DATE END AS decided_on,
    CASE WHEN decided_at IS NULL THEN 'pended' WHEN u < 0.845 THEN 'approved' WHEN u < 0.875 THEN 'partial' WHEN u < 0.98 THEN 'denied' ELSE 'withdrawn' END AS decision,
    CASE WHEN decision NOT IN ('denied', 'partial') THEN 'none' WHEN paused THEN one(auid, 'r1', ['missing_pathology', 'missing_pathology', 'missing_staging']) ELSE one(auid, 'r2', ['not_medically_necessary', 'step_therapy', 'out_of_network', 'wrong_strength', 'duplicate']) END AS reason,
    d.planned AS requested_units, CASE WHEN decision = 'approved' THEN d.planned WHEN decision = 'partial' THEN greatest(1, d.planned // 2) ELSE 0 END AS units, CASE WHEN decision IN ('approved', 'partial') THEN least(needed_on, decided_on) END AS valid_from,
    CASE WHEN valid_from IS NOT NULL THEN valid_from + CASE WHEN chance(auid, 'short') < 0.2 THEN 90 ELSE 365 END END AS valid_to, chance(auid, 'peer') < 0.06 AND decided_at IS NOT NULL AS peer, false AS retro, contracted AS in_network,
    CASE WHEN chance(auid, 'twice') < 0.12 THEN 2 ELSE 1 END AS request_count, decision IN ('approved', 'partial') AND needed_on < today() AS used, one(auid, 'rev', k.reviewers) AS empid
FROM decided d, desk k;

-- @pa_request  the same request may come by portal, by 278 and by fax
SELECT auid * 10 + n AS rqid, a.auid, a.pid, a.prid, a.oid, a.fid, a.did, a.benefit, a.received_at + to_hours(n::INTEGER * (20 + (mix(auid, 'again') % 30)::INTEGER)) AS moment, moment::DATE AS on_date, CASE WHEN n = 0 THEN one(auid, 'in', ['portal', 'portal', 'edi_278', 'edi_278', 'fax', 'phone']) ELSE 'fax' END AS channel,
    CASE WHEN chance(rqid, 'ref') < 0.2 AND channel IN ('fax', 'phone') THEN NULL WHEN chance(rqid, 'ref') < 0.24 THEN mistype(reference_of(auid), rqid) ELSE reference_of(auid) END AS reference,
    CASE WHEN a.orid IS NOT NULL AND chance(rqid, 'ord') < 0.6 THEN 'ORD-' || a.orid % 1000000 END AS order_reference, CASE WHEN chance(rqid, 'u') < 0.07 THEN NOT a.urgent ELSE a.urgent END AS urgent, a.proc,
    CASE WHEN a.did IS NULL THEN NULL WHEN n = 1 OR chance(rqid, 'sp') < 0.1 THEN mistype(a.generic, rqid) ELSE a.generic || ' ' || a.strength END AS drug_text, a.dx1, CASE WHEN n = 1 AND a.did IS NOT NULL THEN a.requested_units * 10 ELSE a.requested_units END AS units,
    CASE WHEN n = 1 AND a.did IS NOT NULL THEN 'billing_unit' ELSE 'package' END AS unit_basis, CASE WHEN channel = 'fax' THEN 'fax/' || rqid || '.pdf' END AS uri, CASE WHEN n = 1 THEN 'merged' ELSE 'received' END AS status, a.needed_on, a.strength,
    'Request for ' || coalesce(a.generic, a.what) || ', ' || a.planned || ' planned, needed by ' || a.needed_on AS note, n AS copy, a.paused_hours = 0 OR coalesce(a.decided_at <= now_at(), false) AS complete, a.empid
FROM auth a, range(2) r(n) WHERE n < a.request_count AND moment <= now_at();

-- @pa_event
WITH steps AS (
    SELECT auid, received_at AS moment, 'received' AS event, 'start' AS clock, 'none' AS reason, empid, policy, version, 0 AS n, NULL AS note FROM auth
    UNION ALL SELECT auid, received_at + INTERVAL 2 HOUR, 'assigned', 'none', 'none', empid, policy, version, 1, NULL FROM auth
    UNION ALL SELECT auid, received_at + INTERVAL 5 HOUR, 'information_requested', 'pause', one(auid, 'r1', ['missing_pathology', 'missing_pathology', 'missing_staging']), empid, policy, version, 2, 'Tissue report asked of the clinic' FROM auth WHERE paused_hours > 0
    UNION ALL SELECT auid, received_at + INTERVAL 5 HOUR + to_hours(paused_hours), 'information_received', 'resume', 'none', empid, policy, version, 3, NULL FROM auth WHERE paused_hours > 0
    UNION ALL SELECT auid, received_at + INTERVAL 70 HOUR, 'extended', 'none', 'specialist_review_pending', empid, policy, version, 7, 'Decision needs a specialist; member told of the later date' FROM auth WHERE extended AND (decided_at IS NULL OR decided_at > received_at + INTERVAL 70 HOUR)
    UNION ALL SELECT auid, decided_at - INTERVAL 1 HOUR, 'peer_review', 'none', 'none', empid, policy, version, 4, 'Reviewer spoke with the treating physician' FROM auth WHERE peer
    UNION ALL SELECT auid, decided_at, 'decided', 'stop', reason, empid, policy, version, 5, decision FROM auth WHERE decided_at IS NOT NULL
    UNION ALL SELECT auid, decided_at + INTERVAL 20 HOUR, 'letter_sent', 'none', 'none', empid, policy, version, 6, NULL FROM auth WHERE decided_at IS NOT NULL)
SELECT auid * 10 + n AS pvid, *, moment::DATE AS on_date FROM steps WHERE moment <= now_at();

-- @vendor_case
SELECT auid AS vcid, auid, pid, prid, received_at + INTERVAL 1 HOUR AS moment, moment::DATE AS on_date, decision, decided_at, subtype, version, generic AS regimen, stage,
    CASE WHEN chance(auid, 'pref') < 0.15 THEN NULL WHEN chance(auid, 'pref') < 0.2 THEN mistype(reference_of(auid), auid) ELSE reference_of(auid) END AS payer_reference,
    CASE decision WHEN 'approved' THEN 'Meets criteria ' || coalesce(policy, '') || ' version ' || coalesce(version, 1) WHEN 'denied' THEN 'Not supported: ' || replace(reason, '_', ' ') ELSE 'See note' END AS rationale
FROM auth WHERE vendor;

-- @claim
WITH base AS (
    SELECT b.*, b.vid * 10 AS cid, c.cvid, c.sub_pid, l.deductible AS limit_ded, l.oop_max, l.coinsurance AS rate, l.copay AS flat, b.was_b AND received_on < DATE '2025-07-01' AS on_b, a.auid AS real_auid, a.decision,
        received_on + 1 + floor(-ln(1 - chance(b.vid, 'adj')) * 5)::INTEGER + CASE WHEN received_on BETWEEN DATE '2025-07-01' AND DATE '2025-09-20' THEN 12 + (mix(b.vid, 'queue') % 34)::INTEGER ELSE 0 END AS decided, chance(b.vid, 'deny') AS u
    FROM _billed b JOIN coverage c ON c.pid = b.pid AND c.valid_from <= b.on_date AND (c.valid_to IS NULL OR b.on_date < c.valid_to) JOIN plan l ON l.plan_id = b.plan_id LEFT JOIN auth a ON a.auid = coalesce(b.orid * 10 + 1, b.vid * 10 + 5)
    WHERE b.lob IS NOT NULL AND b.received_on <= today() QUALIFY row_number() OVER (PARTITION BY b.vid ORDER BY c.valid_from DESC) = 1),
judged AS (
    SELECT *, CASE WHEN decided > today() THEN 'pended' WHEN decision = 'denied' OR u < CASE lob WHEN 'individual' THEN 0.19 WHEN 'medicaid' THEN 0.13 WHEN 'medicare' THEN 0.08 ELSE 0.1 END THEN 'denied' ELSE 'paid' END AS status,
        CASE WHEN status <> 'denied' THEN 'none' WHEN decision = 'denied' THEN 'no_authorization' ELSE one(vid, 'dr', ['missing_information', 'missing_information', 'not_covered', 'no_authorization', 'duplicate', 'not_eligible', 'out_of_network', 'untimely']) END AS denial FROM base),
shared AS (
    SELECT *, coalesce(sum(CASE WHEN status = 'paid' THEN allowed END) OVER (PARTITION BY pid, year(on_date) ORDER BY on_date, vid ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS before,
        CASE WHEN status <> 'paid' OR reason = 'preventive' OR dx1 = 'Z12.31' THEN 0 ELSE round(clamp(limit_ded - before, 0, allowed), 2) END AS ded, CASE WHEN status = 'paid' AND setting IN ('office', 'telehealth') AND ded = 0 AND reason <> 'preventive' THEN least(flat, allowed) ELSE 0 END AS flat_paid,
        CASE WHEN status <> 'paid' OR reason = 'preventive' OR dx1 = 'Z12.31' OR flat_paid > 0 OR before * rate / 100 > oop_max THEN 0 ELSE round(least((allowed - ded) * rate / 100, greatest(0, oop_max - before * rate / 100)), 2) END AS coins FROM judged),
first AS (
    SELECT cid, vid, pid, sub_pid, eid, plan_id, prid, oid, fid, cvid, lob, on_date, until, received_on, CASE WHEN status <> 'pended' THEN decided END AS adjudicated_on, CASE WHEN status = 'paid' THEN decided + 1 + ((12 - isodow(decided + 1)) % 7)::INTEGER END AS pay_day, CASE WHEN pay_day <= today() THEN pay_day END AS paid_on, status, denial, setting, dx1, dx2, dx3, dxs, procs, billed, allowed,
        ded AS deductible, flat_paid AS copay, coins AS coinsurance, CASE WHEN status = 'paid' THEN round(allowed - ded - flat_paid - coins, 2) ELSE 0 END AS paid, line_count, CASE WHEN on_b THEN 'B' ELSE 'A' END AS sys, on_b AND received_on >= DATE '2025-05-01' AS dual, state, fraud, in_network, drg, NULL::BIGINT AS replaces_cid,
        -- the approval number on the claim: often missing, sometimes another one
        CASE WHEN real_auid IS NULL OR chance(vid, 'ano') < 0.3 THEN NULL WHEN chance(vid, 'ano') < 0.34 THEN real_auid + 10 ELSE real_auid END AS auid, real_auid, denial IN ('no_authorization', 'missing_information', 'not_covered') AND chance(vid, 'appeal') < 0.22 AS appealed, reason,
        chance(vid, 'corrected') < 0.022 AND status = 'paid' AND received_on < today() - 60 AS corrected FROM shared)
SELECT * REPLACE (CASE WHEN corrected THEN 'void' ELSE status END AS status) FROM first
UNION ALL SELECT * REPLACE (cid + 1 AS cid, cid AS replaces_cid, 'adjusted' AS status, received_on + 45 AS received_on, adjudicated_on + 45 AS adjudicated_on, pay_day + 49 AS pay_day, CASE WHEN pay_day + 49 <= today() THEN pay_day + 49 END AS paid_on, round(paid * 0.9, 2) AS paid, round(allowed - paid + round(paid * 0.9, 2), 2) AS allowed, false AS dual, CASE WHEN received_on + 45 < DATE '2025-07-01' THEN sys ELSE 'A' END AS sys)
    FROM first WHERE corrected AND received_on + 45 <= today();

-- @line  the parts add up to the claim, to the cent
WITH parts AS (
    SELECT c.*, l.ln, l.proc, l.proc_text, l.units, l.did, l.billed AS line_billed, sum(l.allowed) OVER (PARTITION BY c.cid ORDER BY l.ln) / greatest(0.01, sum(l.allowed) OVER (PARTITION BY c.cid)) AS share
    FROM claim c JOIN _line l USING (vid)),
running AS (SELECT *, round(allowed * share, 2) AS allowed_to, round(paid * share, 2) AS paid_to FROM parts),
shares AS (
    SELECT *, round(allowed_to - coalesce(lag(allowed_to) OVER w, 0), 2) AS line_allowed, round(paid_to - coalesce(lag(paid_to) OVER w, 0), 2) AS line_paid FROM running WINDOW w AS (PARTITION BY cid ORDER BY ln))
SELECT cid * 100 + ln AS lid, cid, ln, pid, prid, plan_id, eid, lob, on_date, received_on, adjudicated_on, paid_on, s.proc, proc_text, CASE WHEN setting IN ('inpatient', 'outpatient', 'emergency') THEN '9' || lpad((mix(s.proc, 'rev') % 900)::VARCHAR, 3, '0') END AS revenue, dx1, units, status, denial, setting,
    line_billed AS billed, line_allowed AS allowed, line_paid AS paid, round(line_allowed - line_paid, 2) AS member_amount, d.ndc, in_network, f.zip AS service_zip, sys, dual
FROM shares s LEFT JOIN drug d ON d.did = s.did JOIN facility f USING (fid);

-- @xclaim  claims of other insurers' people, cleared by the services line
SELECT vid AS xid, pid, payer_oid, prid, oid, on_date, until, received_on, dx1, dxs, proc, procs, billed, allowed, CASE WHEN chance(vid, 'xd') < 0.1 THEN 0 ELSE round(allowed * 0.8, 2) END AS paid, CASE WHEN chance(vid, 'xd') < 0.1 THEN 'denied' ELSE 'paid' END AS status, setting, state
FROM _billed WHERE lob IS NULL AND payer_oid IS NOT NULL AND received_on <= today() AND (payer_oid % 10000000 <= 4 OR chance(prid, 'clears') < 0.5);

-- @fill
WITH regular AS (
    SELECT l.pid, l.hid, l.m, l.month, l.lob, l.plan_id, l.group_id, l.state, b.bit, b.use, d.did, chance(l.pid * 10, 'mail') < 0.17 AS by_mail, l.pid * 1000 + l.m * 10 + b.moment AS k
    FROM _month l JOIN vocab.condition b ON l.conds & b.bit > 0 JOIN drug_slot d ON d.use = b.use AND d.slot = mix(l.pid, b.use, {seed}) % 256 WHERE l.lob IS NOT NULL AND chance(l.hid, 'rx') < 0.93),
kept AS (
    SELECT pid, in_month(month, mix(pid, use)) AS filled_on, did, CASE WHEN by_mail THEN 90 ELSE 30 END AS days, by_mail, lob, plan_id, group_id, state, k, row_number() OVER (PARTITION BY pid, use ORDER BY m) - 1 AS refill, CASE use WHEN 'diabetes' THEN 'E11.9' WHEN 'hypertension' THEN 'I10' WHEN 'asthma' THEN 'J45.909' WHEN 'lung_disease' THEN 'J44.9' WHEN 'heart_failure' THEN 'I50.9' WHEN 'kidney_disease' THEN 'N18.30' WHEN 'depression' THEN 'F33.1' WHEN 'arthritis' THEN 'M19.90' WHEN 'thyroid' THEN 'E03.9' ELSE 'E78.5' END AS dx1, false AS substituted
    FROM regular WHERE chance(k, 'takes') < 0.74 + 0.24 * chance(pid, 'adh') AND (NOT by_mail OR (m + mix(pid, use) % 3) % 3 = 0)),
single AS (
    SELECT v.pid, on_date + (mix(vid, 'fillday') % 2)::INTEGER AS filled_on, d.did, one(vid, 'sup', [5, 7, 10, 10, 14, 30]) AS days, false AS by_mail, v.lob, v.plan_id, v.eid, v.state, v.pid * 1000 + 500 + (row_number() OVER (PARTITION BY v.pid ORDER BY vid)) % 300 AS k, NULL::BIGINT AS refill, dx1, false
    FROM visit v JOIN drug_slot d ON d.use = v.reason AND d.slot = mix(vid, 'acute', {seed}) % 256 WHERE v.lob IS NOT NULL AND chance(vid, 'script') < 0.62 AND v.on_date <= today() AND NOT v.fraud AND (d.generic <> 'oseltamivir' OR dx1 IN ('J10.1', 'J11.1')) QUALIFY row_number() OVER (PARTITION BY v.pid ORDER BY vid) < 300),
monthly AS (
    SELECT o.orid, o.pid, o.did AS wanted, o.state, o.dx1, d.generic, n, o.needed_on + 30 * n::INTEGER + (mix(o.orid, n, 'slip') % 5)::INTEGER AS filled_on, filled_on BETWEEN d.short_from AND d.short_to AS scarce
    FROM orders o JOIN drug d ON d.did = o.did, range(60) t(n) WHERE o.benefit = 'pharmacy' AND n < o.planned AND filled_on BETWEEN DATE '2024-01-01' AND today() AND (o.ended_on IS NULL OR filled_on < o.ended_on)
        AND n < CASE WHEN chance(o.orid, 'stops') < {stopped} THEN 4 + mix(o.orid, 'when') % 50 ELSE 60 END AND chance(o.orid * 100 + n, 'miss') > 0.07),
cancer AS (SELECT y.*, l.lob, l.plan_id, l.group_id FROM monthly y ASOF JOIN _month l ON l.pid = y.pid AND y.filled_on >= l.month WHERE l.lob IS NOT NULL),
oncology AS (
    SELECT pid, filled_on, CASE WHEN scarce AND chance(orid * 100 + n, 'swap') < 0.35 THEN z.other ELSE wanted END AS did, 30 AS days, false, lob, plan_id, group_id, state, pid * 1000 + 800 + (dense_rank() OVER (PARTITION BY pid ORDER BY orid) - 1) % 3 * 65 + n AS k, n AS refill, dx1, scarce IS true AND did <> wanted
    FROM cancer, (SELECT min(did) AS other FROM drug WHERE generic = 'anastrozole' AND NOT brand) z WHERE scarce IS NOT true OR chance(orid * 100 + n, 'none') > 0.4),
every AS (SELECT * FROM kept UNION ALL SELECT * FROM single UNION ALL SELECT * FROM oncology),
priced AS (
    SELECT e.*, d.price, d.generic, d.form, d.tier, d.specialty, d.brand, d.controlled, d.use, round(d.price * e.days / 30.0 * pow(1.047, date_diff('day', DATE '2026-01-01', filled_on) / 365.0), 2) AS cost, CASE WHEN d.specialty THEN 'specialty' WHEN by_mail THEN 'mail' ELSE 'retail' END AS channel,
        s.pharmacies, s.n AS shops, o.prids, o.n AS docs FROM every e JOIN drug d USING (did) JOIN shops s ON s.state = e.state JOIN roster o ON o.state = e.state AND o.specialty = CASE WHEN d.use IN ('hormone', 'oral_targeted') THEN 'medical_oncology' ELSE 'family_medicine' END WHERE filled_on <= today())
SELECT k AS rxid, p.pid, p.did, p.prids[1 + (p.docs * pow(chance(p.pid, 'family'), 1.8))::INTEGER % p.docs] AS prid, CASE WHEN channel = 'mail' THEN 30000001 WHEN channel = 'specialty' THEN 30000002 ELSE pharmacies[1 + (shops * pow(chance(p.pid, 'shop'), 1.7))::INTEGER % shops] END AS oid,
    group_id AS eid, plan_id, lob, CASE WHEN refill IS NULL THEN k ELSE p.pid * 1000 + p.did % 1000 END AS script, coalesce(refill, 0)::INTEGER AS refill, refill IS NULL AS acute, filled_on, filled_on - 1 - 30 * coalesce(refill, 0)::INTEGER % 360 AS written_on, days, CASE form WHEN 'injection' THEN 1 WHEN 'inhaler' THEN 1 WHEN 'cream' THEN 45 ELSE days END AS quantity, channel,
    CASE WHEN chance(k, 'st') < 0.035 THEN 'reversed' WHEN chance(k, 'st') < 0.085 THEN 'rejected' ELSE 'paid' END AS status, CASE WHEN chance(k, 'st') < 0.035 AND filled_on + 6 <= today() THEN filled_on + 6 END AS reversed_on, cost, CASE WHEN lob = 'medicaid' THEN least(2, cost) WHEN tier = 1 THEN least(10, cost) WHEN tier = 3 THEN least(45, cost) ELSE round(least(cost * 0.3, 250), 2) END AS copay,
    1.5 AS fee, round(cost + 1.5 - copay, 2) AS paid, substituted, brand AND NOT specialty AS brand_kept, dx1, tier, specialty, brand, controlled, state
FROM priced p WHERE {fill_came};

-- @lab
WITH tested AS (
    SELECT v.vid, v.pid, v.prid, v.fid, v.on_date, v.conds, t.*, v.vid * 10 + t.moment AS labid FROM visit v, vocab.lab t
    WHERE v.has_lab AND v.owned AND v.on_date <= today() AND (v.conds & t.bit > 0 OR chance(v.vid * 10 + t.moment, 'order') < 0.25))
SELECT labid, vid, pid, prid, fid, code AS test, name AS test_name, round(greatest(low * 0.3, CASE WHEN conds & bit > 0 THEN ill ELSE mean END + spread * normal(labid, 'lab') + spread * 0.5 * normal(pid, code)), 1) AS value, unit, low, high, value > high OR value < low AS abnormal, on_date AS collected_on,
    on_date::TIMESTAMP + to_hours(14 + (mix(labid, 'res') % 40)::INTEGER) AS resulted_at, lag(value) OVER (PARTITION BY pid, code ORDER BY on_date, labid) AS prev_value FROM tested WHERE {lab_came};

-- @symptom  asked at home during cancer treatment
SELECT trid * 10 + n AS syid, pid, on_date + 2 * (n::INTEGER + 1) AS day, day::TIMESTAMP + to_minutes(420 + (mix(trid, n) % 900)::INTEGER) AS moment, day AS on_date, one(trid * 10 + n, 'sym', ['fatigue', 'fatigue', 'nausea', 'fever', 'pain', 'neuropathy', 'rash', 'breathlessness', 'low_mood']) AS symptom,
    least(5, toxicity + (mix(trid, n, 'sev') % 2)::INTEGER) AS severity, severity >= 4 AS escalated, CASE WHEN severity >= 4 AND chance(trid * 10 + n, 'ans') < 0.85 THEN moment + to_minutes(20 + (mix(trid, n, 'a') % 900)::INTEGER) END AS answered_at
FROM treatment, range(2) t(n) WHERE kind IN ('chemotherapy', 'targeted', 'immunotherapy') AND status = 'given' AND day BETWEEN DATE '2024-06-01' AND today();

-- @reading  one device in ten goes back in July and to the next patient
WITH holders AS (SELECT pid, conds, died, row_number() OVER (ORDER BY pid) - 1 AS n FROM person WHERE conds & 19 > 0 AND chance(pid, 'device') < 0.05),
worn AS (SELECT *, n // 2 AS pair, chance(min(pid) OVER (PARTITION BY n // 2), 'reused') < 0.1 AND count(*) OVER (PARTITION BY n // 2) = 2 AS reused, CASE WHEN reused THEN min(pid) OVER (PARTITION BY n // 2) ELSE pid END AS device,
    CASE WHEN reused AND n % 2 = 1 THEN DATE '2026-07-15' ELSE DATE '2025-12-18' END AS from_day, CASE WHEN reused AND n % 2 = 0 THEN DATE '2026-07-01' ELSE DATE '2026-12-16' END AS to_day FROM holders)
SELECT (pid * 1000 + date_diff('day', DATE '2025-12-17', day)) * 2 AS rdid, pid, device, day AS on_date, day::TIMESTAMP + to_minutes(360 + (mix(pid, day) % 200)::INTEGER) AS moment, CASE WHEN conds & 16 > 0 THEN 'weight' WHEN conds & 1 > 0 THEN 'glucose' ELSE 'blood_pressure' END AS metric,
    round(CASE metric WHEN 'weight' THEN 74 + 14 * normal(pid, 'kg') + 1.4 * sin(date_diff('day', DATE '2025-12-17', day) / 40.0) WHEN 'glucose' THEN 148 + 24 * normal(pid, day) ELSE 136 + 11 * normal(pid, day) END, 1) AS value
FROM worn, generate_series(DATE '2025-12-18', DATE '2026-12-16', INTERVAL 1 DAY) g(d), LATERAL (SELECT d::DATE AS day) WHERE day BETWEEN from_day AND to_day AND (died IS NULL OR day <= died) AND chance(pid * 1000 + date_diff('day', DATE '2025-12-17', day), 'worn') < 0.82;

-- @care_case
WITH found AS (
    SELECT pid, CASE WHEN conds & 16 > 0 THEN 'heart_failure' WHEN conds & 1 > 0 THEN 'diabetes' WHEN conds & 64 > 0 THEN 'behavioral' WHEN age < 18 THEN 'pediatric_complex' ELSE 'readmission' END AS program, day_after(pid, 'case', DATE '2024-02-01', 0, 1000) AS opened_on, pid * 10 AS caid, NULL::BIGINT AS nurse FROM person WHERE risk > 2.4 AND chance(pid, 'caseok') < 0.35
    UNION ALL SELECT pid, 'oncology', greatest(DATE '2024-01-02', diagnosed_on + 3), pid * 10 + 1, empid FROM episode WHERE diagnosed_on > DATE '2023-10-01')
SELECT f.caid, f.pid, f.program, f.opened_on, CASE WHEN opened_on + 90 + (mix(caid, 'len') % 260)::INTEGER <= today() THEN opened_on + 90 + (mix(caid, 'len') % 260)::INTEGER END AS closed_on, least(5, 2 + (p.risk / 2)::INTEGER) AS acuity, CASE WHEN closed_on IS NULL THEN 'open' ELSE 'closed' END AS status, coalesce(nurse, one(caid, 'nurse', k.nurses)) AS empid,
    row_number() OVER (PARTITION BY f.pid ORDER BY f.caid) = 1 AS first_case, least(today() - 1, opened_on + 20 + (mix(caid, 'lc') % 60)::INTEGER) AS last_contact, CASE program WHEN 'oncology' THEN 'treatment started in time, side effects under control' WHEN 'diabetes' THEN 'blood sugar average below 7' WHEN 'heart_failure' THEN 'no hospital stay in 90 days' ELSE 'stable at home' END AS goal, p.kin AS caregiver
FROM found f JOIN person p USING (pid), desk k WHERE opened_on <= today() AND (p.died IS NULL OR opened_on < p.died);

-- @note
SELECT caid * 10 + n AS ntid, caid, pid, empid, opened_on + 14 * n::INTEGER AS on_date, on_date::TIMESTAMP + to_minutes(540 + (mix(caid, n) % 420)::INTEGER) AS moment, CASE WHEN n % 3 = 0 THEN 'call' WHEN program = 'oncology' THEN 'navigation' WHEN n % 3 = 1 THEN 'visit' ELSE 'social' END AS kind,
    CASE WHEN program = 'oncology' THEN one(caid * 10 + n, 'nt', ['Spoke with her about the next infusion, transport is arranged.', 'Asked about the open approval, will call the plan.', 'Nausea better since the new tablets.', 'Worried about cost in January when the deductible starts again.', 'Daughter will come along to the next visit.'])
        ELSE one(caid * 10 + n, 'nt', ['Reached by phone, takes the medicine as planned.', 'No answer, left a message.', 'Weight stable, no swelling.', 'Needs a refill, pharmacy informed.', 'Asks for an appointment in the evening.']) END AS body
FROM care_case, range(6) t(n) WHERE on_date <= today() AND (closed_on IS NULL OR on_date <= closed_on);

-- @need
SELECT c.caid AS ndid, c.pid, c.empid, c.opened_on + 2 AS on_date, CASE WHEN e.drive_minutes > 60 THEN 'transport' ELSE one(c.caid, 'need', ['transport', 'food', 'cost', 'cost', 'work', 'childcare', 'housing']) END AS need, one(c.caid, 'partner', ['Harborlift', 'Table for All', 'Meadow Rides', 'Open Door Housing']) AS partner, c.status, coalesce(e.drive_minutes, 15 + (mix(c.pid, 'dm') % 40)::INTEGER) AS drive_minutes
FROM care_case c LEFT JOIN episode e USING (pid) WHERE chance(c.caid, 'screened') < 0.4 AND on_date <= today();

-- @ride
SELECT v.vid * 10 + 7 AS rdeid, n.ndid, v.pid, v.fid, v.on_date, v.moment - INTERVAL 70 MINUTE AS moment, round(n.drive_minutes * 0.75, 1) AS miles, CASE WHEN v.on_date > today() THEN 'booked' ELSE one(v.vid, 'ride', ['completed', 'completed', 'completed', 'completed', 'completed', 'no_show', 'cancelled']) END AS status, round(8 + n.drive_minutes * 0.9, 2) AS cost, p.city AS town
FROM need n JOIN visit v USING (pid) JOIN person p USING (pid) WHERE n.need = 'transport' AND v.on_date > n.on_date AND v.setting = 'outpatient' AND v.on_date <= today() + 14;

-- @trial_match
SELECT e.pid * 100 + t.tlid AS tmid, e.pid, t.tlid, greatest(e.diagnosed_on + 20, t.opens_on) AS on_date, CASE WHEN date_diff('year', e.born, on_date) > t.max_age THEN 'age' WHEN NOT contains(t.stages, e.stage) THEN 'stage' WHEN e.drive_minutes > 110 THEN 'distance' WHEN chance(tmid, 'ill') < 0.2 THEN 'other_illness' ELSE 'none' END AS failed, failed = 'none' AS eligible, chance(e.pid, 'research') < 0.38 AS consented, 'S-' || t.tlid || '-' || lpad((mix(e.pid, t.tlid, 'blind') % 100000)::VARCHAR, 5, '0') AS subject,
    CASE WHEN eligible AND consented AND chance(tmid, 'joins') < 0.4 THEN on_date + 21 END AS enrolled_on FROM episode e JOIN trial t ON t.subtype = e.subtype WHERE on_date <= least(t.closes_on, today()) AND e.diagnosed_on > DATE '2023-06-01' AND chance(tmid, 'looked') < 0.5;

-- @appeal
SELECT cid * 10 + 1 AS apid, cid, NULL::BIGINT AS auid, pid, eid, adjudicated_on + 12 + (mix(cid, 'file') % 60)::INTEGER AS filed_on, filed_on + 6 + (mix(cid, 'solve') % 34)::INTEGER AS ends, CASE WHEN ends <= today() THEN ends END AS resolved_on, 1 + (chance(cid, 'lvl') < 0.15)::INTEGER + (chance(cid, 'lvl') < 0.03)::INTEGER AS level,
    CASE WHEN resolved_on IS NULL THEN 'pending' WHEN chance(cid, 'out') < CASE WHEN denial = 'missing_information' THEN 0.72 ELSE 0.41 END THEN 'overturned' ELSE 'upheld' END AS outcome, billed AS amount, denial, false AS expedited, 'Claim refused: ' || replace(denial, '_', ' ') AS summary, 'claims team ' || state AS team FROM claim WHERE appealed AND filed_on <= today()
UNION ALL SELECT auid * 10 + 2, NULL, auid, pid, eid, decided_on + 4 + (mix(auid, 'file') % 30)::INTEGER AS filed_on, filed_on + CASE WHEN urgent THEN 2 ELSE 5 + (mix(auid, 'solve') % 30)::INTEGER END AS ends, CASE WHEN ends <= today() THEN ends END AS resolved_on, 1, CASE WHEN resolved_on IS NULL THEN 'pending' WHEN chance(auid, 'out') < CASE WHEN reason LIKE 'missing%' THEN 0.86 ELSE 0.44 END THEN 'overturned' ELSE 'upheld' END, cost, 'no_authorization', urgent, 'Approval refused: ' || replace(reason, '_', ' '), 'review team ' || region FROM auth WHERE decision = 'denied' AND chance(auid, 'appeals') < 0.3 AND filed_on <= today();

-- @call
WITH rung AS (
    SELECT l.pid, l.hid, in_month(l.month, mix(l.pid, l.m, 'cd')) AS day, CASE WHEN l.moy = 1 AND chance(l.pid * 100 + l.m, 'jan') < 0.5 THEN 'id_card' ELSE one(l.pid * 100 + l.m, 'cr', ['benefits', 'benefits', 'billing', 'find_doctor', 'pharmacy', 'enrollment', 'id_card', 'complaint']) END AS reason, NULL::BIGINT AS cid, 0.0 AS heat FROM _month l
        WHERE l.lob IS NOT NULL AND chance(l.pid * 100 + l.m, 'calls') < CASE WHEN l.moy = 1 THEN 0.13 WHEN l.month BETWEEN DATE '2025-08-01' AND DATE '2025-10-01' THEN 0.11 ELSE 0.05 END
    UNION ALL SELECT pid, NULL, adjudicated_on + 5 + (mix(cid, 'cc') % 14)::INTEGER, 'claim_status', cid, 0.4 FROM claim WHERE status = 'denied' AND chance(cid, 'rings') < 0.24
    UNION ALL SELECT pid, NULL, received_on + 35, 'claim_status', cid, 0.5 FROM claim WHERE date_diff('day', received_on, adjudicated_on) > 30 AND chance(cid, 'waits') < 0.16
    UNION ALL SELECT pid, NULL, requested_on + 4, 'authorization', NULL, 0.3 FROM auth WHERE chance(auid, 'asks') < 0.2),
placed AS (SELECT r.*, open_day(day, pid) AS on_date, row_number() OVER (PARTITION BY pid ORDER BY day, reason, cid) AS n FROM rung r)
SELECT c.pid * 1000 + n AS clid, c.pid, c.cid, c.on_date, on_date::TIMESTAMP + to_seconds(28800 + (mix(clid, 'ct') % 36000)::INTEGER) AS moment, c.reason, (40 + 260 * exp(0.6 * normal(clid, 'len')))::INTEGER AS seconds, (25 * exp(0.9 * normal(clid, 'hold')) * CASE WHEN month(on_date) = 1 OR heat = 0.5 THEN 3.5 ELSE 1 END)::INTEGER AS hold,
    one(clid, 'cch', ['phone', 'phone', 'phone', 'phone', 'chat', 'email']) AS channel, chance(clid, 'ok') > 0.22 + heat AS resolved, CASE WHEN chance(clid, 'survey') < 0.3 THEN clamp(5 - (heat * 5 + 2 * chance(clid, 'sc'))::INTEGER, 1, 5) END AS score, one(clid, 'agent', k.agents) AS empid,
    coalesce(on_date - lag(on_date) OVER (PARTITION BY c.pid ORDER BY c.n) <= 7, false) AS repeated, CASE WHEN chance(clid, 'othernum') < 0.2 THEN phone_of(clid, 'other', p.state) ELSE p.phone END AS number, 'Asked about ' || replace(c.reason, '_', ' ') AS summary
FROM placed c JOIN person p USING (pid), desk k WHERE c.on_date <= today() AND (p.died IS NULL OR c.on_date <= p.died + 30);

-- @consent
SELECT p.pid * 100 + g.moment * 10 + n AS coid, p.pid, g.purpose, one(p.pid * 10 + g.moment, 'cch', ['email', 'email', 'phone', 'text_message', 'mail', 'app']) AS channel, n = 0 AND chance(p.pid * 10 + g.moment, 'yes') < g.share AS granted, CASE WHEN n = 0 THEN greatest(p.known_from, day_after(coid, 'on', DATE '2022-01-01', 0, 1500)) ELSE day_after(coid, 'off', DATE '2026-02-01', 0, 318) END AS on_date,
    CASE WHEN n = 0 AND g.purpose = 'research' THEN on_date + 1095 END AS until, one(coid, 'cap', ['web_form', 'web_form', 'paper', 'call', 'app', 'imported']) AS captured, CASE WHEN n = 1 THEN on_date END AS withdrawn_on, 'all' AS scope, p.language
FROM person p, (VALUES (1, 'marketing', 0.46), (2, 'care_outreach', 0.83), (3, 'data_sharing', 0.31), (4, 'research', 0.38)) g(moment, purpose, share), range(2) t(n)
WHERE p.age >= 18 AND chance(p.pid, 'asked') < 0.8 AND (n = 0 OR (chance(p.pid * 10 + g.moment, 'yes') < g.share AND chance(p.pid * 10 + g.moment, 'withdraws') < 0.06));

-- @_account
SELECT p.pid * 10 + 1 AS acid, p.pid, l.group_id AS eid, CASE WHEN l.deductible >= 1700 THEN 'health_savings' ELSE one(p.pid, 'ak', ['flexible_spending', 'reimbursement']) END AS kind, day_after(p.pid, 'opens', DATE '2018-01-01', 0, 2900) AS opened_on, CASE WHEN chance(p.pid, 'closes') < 0.05 THEN day_after(p.pid, 'closed', DATE '2026-01-05', 0, 330) END AS closed_on,
    round(60 + 3600 * pow(chance(p.pid, 'bal'), 2.6), 2) AS balance, one(p.pid, 'kyc', ['verified', 'verified', 'verified', 'verified', 'verified', 'verified', 'verified', 'verified', 'review', 'failed']) AS kyc, true AS first_account, round(40 + 260 * chance(p.pid, 'dep'), 0) AS monthly, p.kin AS joint
FROM person p JOIN (SELECT m.pid, any_value(m.group_id) AS group_id, max(x.deductible) AS deductible FROM _month m JOIN plan x USING (plan_id) WHERE m.lob = 'commercial' GROUP BY m.pid) l USING (pid) WHERE p.role = 'self' AND chance(p.pid, 'hsa') < 0.45;

-- @txn
WITH moves AS (
    SELECT a.acid, a.pid, c.month + (14 + mix(a.acid, c.m) % 3)::INTEGER AS day, 'employee_deposit' AS kind, a.monthly AS amount, NULL AS category, NULL::BIGINT AS oid, 'Payroll contribution' AS text FROM _account a, calendar c WHERE c.month >= a.opened_on
    UNION ALL SELECT a.acid, a.pid, c.month + 5, 'employer_deposit', 500 + 250 * (mix(a.eid, 'seed') % 4), NULL, NULL, 'Employer yearly contribution' FROM _account a, calendar c WHERE c.moy = 1 AND a.eid IS NOT NULL AND c.month >= a.opened_on
    UNION ALL SELECT a.acid, a.pid, c.on_date + (mix(c.cid, 'pays') % 25)::INTEGER, 'card_purchase', c.deductible + c.copay + c.coinsurance, CASE c.setting WHEN 'inpatient' THEN 'hospital' WHEN 'emergency' THEN 'hospital' ELSE 'physician' END, c.oid, 'Clinic payment' FROM _account a JOIN claim c USING (pid) WHERE c.status = 'paid' AND c.deductible + c.copay + c.coinsurance BETWEEN 1 AND 2500 AND chance(c.cid, 'bycard') < 0.6
    UNION ALL SELECT a.acid, a.pid, f.filled_on, 'card_purchase', f.copay, 'pharmacy', f.oid, 'Pharmacy purchase' FROM _account a JOIN fill f USING (pid) WHERE f.status = 'paid' AND f.copay > 0 AND chance(f.rxid, 'bycard') < 0.6
    UNION ALL SELECT a.acid, a.pid, c.month + 27, CASE WHEN a.balance > 2500 THEN 'interest' ELSE 'fee' END, CASE WHEN a.balance > 2500 THEN round(a.balance * 0.0003, 2) ELSE 2.75 END, NULL, NULL, CASE WHEN a.balance > 2500 THEN 'Interest' ELSE 'Monthly fee' END FROM _account a, calendar c WHERE c.month >= a.opened_on)
SELECT m.acid * 1000 + row_number() OVER (PARTITION BY m.acid ORDER BY day, kind, text, amount) AS txid, m.acid, m.pid, m.day AS on_date, m.day::TIMESTAMP + to_seconds(25000 + (mix(txid, 'tt') % 48000)::INTEGER) AS moment, m.kind, m.amount, m.category, m.oid, m.text, m.kind = 'card_purchase' AND chance(txid, 'flag') < 0.004 AS flagged, m.kind = 'card_purchase' AND chance(txid, 'decl') < 0.03 AS declined,
    round(60 + sum(CASE WHEN kind IN ('card_purchase', 'fee') THEN -amount ELSE amount END) OVER (PARTITION BY m.acid ORDER BY day, kind, text, amount), 2) AS balance_after
FROM moves m JOIN (SELECT acid, closed_on FROM _account) a USING (acid) WHERE m.day BETWEEN DATE '2024-01-01' AND today() AND (a.closed_on IS NULL OR m.day <= a.closed_on);

-- @account
SELECT a.*, t.last_txn, coalesce(t.deposits, 0) AS deposits, coalesce(t.payments, 0) AS payments FROM _account a LEFT JOIN (
    SELECT acid, max(on_date) AS last_txn, sum(amount) FILTER (WHERE kind IN ('employee_deposit', 'employer_deposit') AND year(on_date) = 2026) AS deposits, sum(amount) FILTER (WHERE kind = 'card_purchase' AND year(on_date) = 2026) AS payments FROM txn GROUP BY acid) t USING (acid);

-- @contact  what every tool sends or is about to send
WITH reach AS (
    SELECT l.*, p.email, p.phone, p.line1, p.language, p.role, p.died AS gone, g.granted AS agreed FROM _month l JOIN person p USING (pid) LEFT JOIN (SELECT pid, bool_and(granted) AS granted FROM consent WHERE purpose = 'marketing' GROUP BY pid) g USING (pid) WHERE l.month >= DATE '2025-11-01' AND l.age >= 18),
picked AS (
    SELECT r.pid * 1000 + c.cmid AS snid, r.pid, c.cmid, c.tool, c.topic, c.channel, c.who, in_month(c.starts_on, mix(r.pid, c.cmid)) AS day, r.* EXCLUDE (pid, died), k.template, k.subject, k.moment::BIGINT AS sgid
    FROM reach r JOIN campaign c ON c.starts_on = r.month JOIN vocab.campaign_kind k ON k.topic = c.topic
    WHERE chance(r.pid * 1000 + c.cmid, 'gets') < c.rate AND CASE c.who WHEN 'member' THEN r.lob IS NOT NULL WHEN 'woman' THEN r.lob IS NOT NULL AND r.sex = 'female' AND r.age BETWEEN 40 AND 74 WHEN 'diabetes' THEN r.lob IS NOT NULL AND r.conds & 1 > 0 WHEN 'rx' THEN r.conds > 0 AND r.lob IS NOT NULL
        WHEN 'holder' THEN r.role = 'self' AND r.lob = 'commercial' AND chance(r.pid, 'hsa') < 0.45 WHEN 'patient' THEN chance(r.pid, 'patient') < 0.4 ELSE true END AND (c.tool NOT IN ('adobe', 'marketo') OR r.agreed OR chance(r.pid * 1000 + c.cmid, 'slip') < 0.01))
SELECT snid, pid, cmid, sgid, tool, topic, template, subject, channel, CASE WHEN language = 'spanish' AND chance(pid, 'es') < 0.6 THEN 'spanish' ELSE 'english' END AS language, day AS planned_on, day::TIMESTAMP + to_hours(CASE tool WHEN 'call_centre' THEN 18 WHEN 'adobe' THEN 9 ELSE 8 + (mix(snid, 'h') % 9)::INTEGER END) AS planned_at,
    CASE WHEN planned_at > now_at() THEN 'planned' WHEN gone < day AND chance(snid, 'late') > 0.1 THEN 'cancelled' WHEN chance(snid, 'bad') < 0.02 THEN 'bounced' WHEN chance(snid, 'hold') < 0.01 THEN 'held' ELSE 'sent' END AS status, CASE WHEN status IN ('sent', 'bounced') THEN planned_at + to_minutes((mix(snid, 'min') % 50)::INTEGER) END AS sent_at,
    CASE channel WHEN 'email' THEN email WHEN 'mail' THEN line1 ELSE phone END AS address, status = 'sent' AND channel IN ('email', 'app', 'text_message') AND chance(snid, 'open') < 0.15 + 0.35 * chance(pid, 'opener') AS opened, opened AND chance(snid, 'click') < 0.14 AS clicked, status = 'sent' AND channel = 'email' AND chance(snid, 'unsub') < 0.002 AS unsubscribed
FROM picked;

-- @message  letters and notices about approvals
SELECT auid * 10 + n AS msid, a.auid, a.pid, CASE WHEN n = 0 THEN 'information_request' ELSE 'decision_letter' END AS template, CASE WHEN n = 2 THEN 'app' ELSE 'mail' END AS channel, CASE WHEN n = 0 THEN received_at + INTERVAL 8 HOUR ELSE decided_at + INTERVAL 20 HOUR END AS moment, moment::DATE AS on_date,
    CASE WHEN n = 0 THEN 'We need the tissue report to decide on your request ' || reference_of(auid) WHEN decision = 'approved' THEN 'Your request ' || reference_of(auid) || ' was approved' ELSE 'Your request ' || reference_of(auid) || ' was not approved: ' || replace(reason, '_', ' ') END AS body, chance(msid, 'arr') < 0.98 AS delivered, CASE WHEN n = 2 AND chance(msid, 'read') < 0.7 THEN moment + INTERVAL 5 HOUR END AS read_at
FROM auth a, range(3) t(n) WHERE ((n = 0 AND paused_hours > 0) OR (n > 0 AND decided_at IS NOT NULL)) AND moment <= now_at() AND (n < 2 OR chance(a.pid, 'registered') < 0.55);

-- @session
WITH browsing AS (
    SELECT p.pid, p.hid, p.head_pid, p.role, p.state, p.city, m, chance(p.pid, 'registered') < 0.55 AS registered, poisson(CASE WHEN chance(p.pid, 'registered') < 0.55 THEN 0.8 ELSE 0.12 END, chance(p.pid * 100 + m, 'surf')) AS n, e.diagnosed_on FROM person p JOIN calendar c ON c.m >= 23 LEFT JOIN episode e ON e.pid = p.pid AND e.diagnosed_on > DATE '2025-10-01' WHERE p.age >= 18 AND (p.died IS NULL OR c.month < p.died)),
sat AS (
    SELECT b.*, i, in_month(c.month, mix(b.pid, c.m, i)) AS day, b.pid * 1000 + c.m * 10 + i AS k, 'routine' AS why FROM browsing b JOIN calendar c USING (m), range(5) t(i) WHERE i < n
    UNION ALL SELECT b.*, i, diagnosed_on + i::INTEGER * 2 - 6, b.pid * 1000 + 500 + i, 'illness' FROM browsing b, range(8) t(i) WHERE b.m = 24 AND diagnosed_on IS NOT NULL),
placed AS (SELECT s.*, one(s.k, 'dev', ['mobile', 'mobile', 'mobile', 'desktop', 'desktop', 'tablet']) AS device, row_number() OVER (PARTITION BY pid ORDER BY k) AS nth FROM sat s WHERE day <= today())
SELECT k AS sid, pid, day AS on_date, day::TIMESTAMP + to_seconds(23000 + (mix(k, 'st') % 60000)::INTEGER) AS moment, device, one(pid, 'br', ['type_a', 'type_a', 'type_b', 'type_c', 'type_d']) AS browser, one(k, 'med', ['direct', 'direct', 'organic', 'organic', 'paid_search', 'email', 'social', 'referral']) AS medium,
    -- the family laptop: the second adult's visits carry the first one's browser
    CASE WHEN device = 'desktop' AND role = 'spouse' AND chance(hid, 'laptop') < 0.45 THEN head_pid * 10 + 2 ELSE pid * 10 + CASE device WHEN 'mobile' THEN 1 WHEN 'desktop' THEN 2 ELSE 3 END END AS visitor,
    CASE WHEN medium IN ('email', 'paid_search') THEN 1 + (mix(k, 'cm') % 14 + 14 * least(13, greatest(0, date_diff('month', DATE '2025-11-01', day))))::BIGINT END AS cmid, 1 + least(14, floor(-ln(1 - chance(k, 'pages')) * 3.5))::INTEGER AS pages, registered AND chance(k, 'login') < 0.6 AS signed_in, why, state, city, nth = 1 AS first,
    CASE WHEN why = 'illness' THEN '/health/breast-cancer' ELSE one(k, 'land', ['/', '/', '/find-care', '/pharmacy', '/claims', '/plans', '/health/flu']) END AS landing, '2001:db8:' || printf('%x', mix(visitor, 'ip') % 65536) || ':' || printf('%x', mix(visitor, 'ip2') % 65536) || '::' || printf('%x', 1 + mix(visitor) % 999) AS ip, chance(k, 'conv') < 0.05 AS converted,
    CASE WHEN cmid IS NOT NULL THEN 'campaign ' || cmid END AS campaign FROM placed;

-- @web
WITH paged AS (
    SELECT s.*, i, s.sid * 20 + i AS weid, CASE WHEN i = 0 THEN s.landing WHEN s.why = 'illness' THEN one(weid, 'pgi', ['/health/breast-cancer', '/health/breast-cancer/treatment', '/health/breast-cancer/stages', '/find-care/oncology', '/health/support-groups', '/claims'])
        ELSE one(weid, 'pg', ['/claims', '/claims/detail', '/id-card', '/find-care', '/find-care/doctor', '/pharmacy', '/pharmacy/refill', '/plans', '/plans/compare', '/billing', '/messages', '/health/flu', '/health/sleep', '/health/diabetes']) END AS page FROM session s, range(15) t(i) WHERE i < s.pages)
SELECT weid, sid, pid, visitor, moment::DATE AS on_date, moment + to_seconds(i::INTEGER * 47 + (mix(weid, 'gap') % 40)::INTEGER) AS moment, CASE WHEN i > 0 AND chance(weid, 'ev') < 0.2 THEN one(weid, 'evn', ['search', 'click', 'click', 'form_submit', 'download', 'video_play']) WHEN i = 1 AND signed_in THEN 'login' ELSE 'page_view' END AS event, page, i::INTEGER + 1 AS seq, device, (5 + 60 * chance(weid, 'dw'))::INTEGER AS dwell, signed_in, cmid, medium, state,
    CASE WHEN event = 'search' THEN CASE WHEN why = 'illness' THEN one(weid, 'q', ['breast cancer stage 2', 'oncologist near me', 'chemotherapy side effects', 'hair loss']) ELSE one(weid, 'q', ['flu shot', 'id card', 'urgent care', 'deductible', 'refill']) END END AS query, replace(split_part(page, '/', -1), '-', ' ') AS title FROM paged;

-- @profile
SELECT visitor AS pfid, visitor, min_by(s.pid, s.moment) AS pid, min_by(s.pid, s.moment) AS person_key, min(s.on_date) AS seen_on, max(s.on_date) AS last_on, bool_or(s.signed_in) AS signed_in, any_value(p.email) AS email, any_value(p.language) AS language, any_value(p.household)::INTEGER AS household, arg_min(s.medium, s.moment) AS medium, arg_min(s.device, s.moment) AS device, arg_min(s.cmid, s.moment) AS cmid,
    coalesce(bool_and(c.marketing), false) AS marketing, coalesce(bool_and(c.sharing), false) AS sharing, one(visitor, 'pc', ['email', 'email', 'text_message', 'app', 'phone']) AS channel, bool_or(s.signed_in) AS known, bool_or(m.lob IS NOT NULL) AS member, (count(*) FILTER (WHERE s.on_date > today() - 90))::INTEGER AS visits_90, arg_max(split_part(s.landing, '/', 2), s.moment) AS last_section, count(DISTINCT s.pid)::INTEGER + 1 AS identities,
    max(c.last_consent) AS consent_on, max(x.last_open) AS last_open, max(x.opens)::INTEGER AS opens_90, max(x.clicks)::INTEGER AS clicks_90, max(x.n)::INTEGER AS contacts_90, bool_or(s.why = 'illness') AS ill, row_number() OVER (PARTITION BY min_by(s.pid, s.moment) ORDER BY visitor) = 1 AS main
FROM session s JOIN person p USING (pid) LEFT JOIN (SELECT pid, bool_and(granted) FILTER (WHERE purpose = 'marketing') AS marketing, bool_and(granted) FILTER (WHERE purpose = 'data_sharing') AS sharing, max(on_date) AS last_consent FROM consent GROUP BY pid) c USING (pid)
LEFT JOIN (SELECT pid, max(sent_at::DATE) FILTER (WHERE opened) AS last_open, count(*) FILTER (WHERE opened) AS opens, count(*) FILTER (WHERE clicked) AS clicks, count(*) AS n FROM contact WHERE planned_on BETWEEN today() - 90 AND today() GROUP BY pid) x USING (pid) LEFT JOIN _month m ON m.pid = s.pid AND m.m = 35 GROUP BY visitor;

-- @segment_member  including segments whose name or rule gives an illness away
SELECT f.visitor * 100 + s.sgid AS smid, s.sgid, f.visitor, f.pid, greatest(s.made_on, f.seen_on) AS on_date, s.destination = 'ad_network' AND f.marketing AS exported
FROM profile f JOIN segment s ON CASE s.rule WHEN 'all' THEN chance(f.visitor * 100 + s.sgid, 'in') < 0.2 WHEN 'illness' THEN f.ill WHEN 'look_alike' THEN f.ill OR chance(f.visitor * 100 + s.sgid, 'in') < 0.01 WHEN 'family' THEN f.household >= 3 WHEN 'active' THEN f.visits_90 > 1 ELSE f.marketing AND chance(f.visitor * 100 + s.sgid, 'in') < 0.3 END;

-- @risk
WITH yearly AS (SELECT l.pid, y, any_value(lob) AS lob, max(plan_id) AS plan_id, any_value(risk) AS risk, any_value(conds) AS conds, any_value(frail) AS frail FROM _month l WHERE lob IS NOT NULL AND band >= 4 GROUP BY l.pid, y)
SELECT pid * 10 + y - 2024 AS rkid, pid, y::INTEGER AS year, lob, plan_id, round(q.risk * (0.9 + 0.2 * chance(rkid, 'noise')) * pow(1.02, y - 2024), 3) AS score, bit_count(conds)::INTEGER AS condition_count, chance(rkid, 'again') < 0.83 AS recaptured, round(score * 10400, 0) AS revenue, p.born, lag(score) OVER (PARTITION BY pid ORDER BY y) AS prev_score FROM yearly q JOIN (SELECT pid, born FROM person) p USING (pid);

-- @gap
WITH people AS (SELECT l.pid, l.y, max(l.plan_id) AS plan_id, any_value(l.conds) AS conds, any_value(l.sex) AS sex, max(l.age) AS age FROM _month l WHERE lob IS NOT NULL GROUP BY l.pid, l.y)
SELECT (p.pid * 10 + q.moment) * 10 + p.y - 2024 AS gpid, p.pid, p.plan_id, p.y::INTEGER AS year, q.code AS measure, q.name, least(date_trunc('month', today())::DATE, make_date(p.y::INTEGER, 12, 31)) AS measured_on,
    CASE q.code WHEN 'QM-MAM' THEN EXISTS (FROM imaging i WHERE i.pid = p.pid AND i.modality = 'mammogram' AND year(i.on_date) BETWEEN p.y - 1 AND p.y) ELSE chance(p.pid * 10 + q.moment, 'met') < 0.45 + 0.1 * (p.y - 2024) + 0.2 * chance(p.pid, 'adh') END AS met
FROM people p JOIN vocab.measure q ON CASE q.who WHEN 'women_40_74' THEN p.sex = 'female' AND p.age BETWEEN 40 AND 75 WHEN 'adults_45_75' THEN p.age BETWEEN 45 AND 76 WHEN 'any_condition' THEN p.conds > 0 ELSE p.conds & q.bit > 0 END;

-- @member
WITH months AS (
    SELECT l.pid, c.m, any_value(l.lob) IS NOT NULL AS enrolled FROM _month l JOIN calendar c USING (m) GROUP BY l.pid, c.m),
paid AS (SELECT pid, date_diff('month', DATE '2024-01-01', on_date) AS m, sum(paid) AS paid FROM claim WHERE status IN ('paid', 'adjusted') GROUP BY ALL),
drugs AS (SELECT pid, date_diff('month', DATE '2024-01-01', filled_on) AS m, sum(paid) AS paid FROM fill WHERE status = 'paid' GROUP BY ALL),
seen AS (SELECT pid, date_diff('month', DATE '2024-01-01', on_date) AS m, count(*) AS n FROM visit WHERE NOT booked GROUP BY ALL),
arrays AS (
    SELECT g.pid, list(coalesce(x.enrolled, false) ORDER BY g.m) AS enrolled_m, list(coalesce(a.paid, 0)::DECIMAL(12,2) ORDER BY g.m) AS paid_m, list(coalesce(b.paid, 0)::DECIMAL(12,2) ORDER BY g.m) AS rx_m, list(coalesce(s.n, 0)::INTEGER ORDER BY g.m) AS visits_m
    FROM (SELECT pid, m FROM (SELECT DISTINCT pid FROM coverage), calendar) g LEFT JOIN months x USING (pid, m) LEFT JOIN paid a USING (pid, m) LEFT JOIN drugs b USING (pid, m) LEFT JOIN seen s USING (pid, m) GROUP BY g.pid),
spans AS (SELECT pid, min(valid_from) AS first_from, arg_max(cvid, valid_from) AS cvid, count(*) AS n FROM coverage GROUP BY pid),
cared AS (SELECT pid, max(on_date) AS last_visit, count(*) FILTER (WHERE setting = 'emergency' AND on_date > today() - 365) AS er_12, count(*) FILTER (WHERE setting = 'inpatient' AND on_date > today() - 365) AS ip_12, count(*) FILTER (WHERE setting IN ('office', 'telehealth') AND on_date > today() - 365) AS office_12 FROM visit WHERE NOT booked GROUP BY pid),
took AS (SELECT pid, max(filled_on) AS last_fill, count(DISTINCT prid) FILTER (WHERE filled_on > today() - 365) AS prescribers_12, count(DISTINCT did) FILTER (WHERE filled_on > today() - 365) AS drugs_12, bool_or(channel = 'mail') AS has_mail, bool_or(channel = 'specialty') AS has_specialty FROM fill GROUP BY pid)
SELECT p.pid, c.sub_pid, c.eid, c.plan_id, c.lob, c.relationship, c.state, s.first_from, c.valid_from, c.valid_to, c.valid_to IS NULL OR c.valid_to > today() AS active, list_count(list_filter(a.enrolled_m, lambda e: e))::INTEGER AS months, c.tier, p.conds, p.risk, p.born, (p.pid % 8 + 1)::INTEGER AS dependent_no, coalesce(o.was_b, c.state IN ('TX', 'FL', 'AZ')) AS was_b, chance(p.pid, 'registered') < 0.55 AS registered,
    EXISTS (FROM account x WHERE x.pid = p.pid) AS has_account, a.enrolled_m, a.paid_m, a.rx_m, a.visits_m, list_sum(a.paid_m[25:36]) AS paid_2026, list_sum(a.paid_m[13:24]) AS paid_2025, list_sum(a.rx_m[25:36]) AS rx_2026, list_sum(a.rx_m[13:24]) AS rx_2025, coalesce(d.ded, 0) AS ded_2026, coalesce(v.er_12, 0) AS er_12, coalesce(v.ip_12, 0) AS ip_12, coalesce(v.office_12, 0) AS office_12, v.last_visit, t.last_fill,
    coalesce(t.prescribers_12, 0) AS prescribers_12, coalesce(t.drugs_12, 0) AS drugs_12, c.has_rx, coalesce(t.has_mail, false) AS has_mail, coalesce(t.has_specialty, false) AS has_specialty, EXISTS (FROM episode e WHERE e.pid = p.pid) AS cancer, EXISTS (FROM care_case k WHERE k.pid = p.pid AND k.closed_on IS NULL) AS in_program,
    coalesce(g.gaps, 0) AS gaps, coalesce(q.calls, 0) AS calls_12, r.prids[1 + (r.n * pow(chance(p.hid, 'family'), 1.8))::INTEGER % r.n] AS pcp_prid
FROM spans s JOIN person p USING (pid) JOIN coverage c ON c.cvid = s.cvid JOIN arrays a ON a.pid = p.pid LEFT JOIN cared v ON v.pid = p.pid LEFT JOIN took t ON t.pid = p.pid LEFT JOIN org o ON o.oid = c.eid JOIN roster r ON r.state = p.state AND r.specialty = 'family_medicine'
LEFT JOIN (SELECT pid, sum(deductible) AS ded FROM claim WHERE year(on_date) = 2026 AND status = 'paid' GROUP BY pid) d ON d.pid = p.pid LEFT JOIN (SELECT pid, count(*) AS gaps FROM gap WHERE year = 2026 AND NOT met GROUP BY pid) g ON g.pid = p.pid LEFT JOIN (SELECT pid, count(*) AS calls FROM call WHERE on_date > today() - 365 GROUP BY pid) q ON q.pid = p.pid;

-- @patient  people seen at the group's own clinics
WITH own AS (SELECT pid, min(on_date) AS first_visit, max(on_date) FILTER (WHERE NOT booked) AS last_visit, count(*) FILTER (WHERE NOT booked)::INTEGER AS visits, min(on_date) FILTER (WHERE booked) AS next_visit, arg_max(fid, on_date) AS fid, arg_max(prid, on_date) AS pcp_prid, arg_max(payer_oid, on_date) AS payer_oid, arg_max(lob, on_date) AS lob, arg_max(weight, on_date) AS weight, arg_max(height, on_date) AS height, arg_max(systolic, on_date) AS systolic, arg_max(diastolic, on_date) AS diastolic,
    bool_or(setting = 'home') AS home_care, arg_max(region, on_date) AS region, count(*) FILTER (WHERE chance(vid, 'noshow') < 0.05)::INTEGER AS no_shows FROM visit WHERE owned GROUP BY pid)
SELECT o.*, p.conds, p.born, coalesce(m.drugs_12, 0) AS drugs_12, coalesce(y.name, CASE WHEN o.lob IS NOT NULL THEN 'Quillmark Health Plans' ELSE 'self pay' END) AS payer_name, chance(o.pid, 'portal') < 0.5 AS portal, CASE WHEN chance(o.pid, 'shield') < 0.01 THEN one(o.pid, 'shieldwhy', ['employee-patient', 'employee-patient', 'asked for by the patient', 'public figure']) END AS restricted, EXISTS (FROM lab b WHERE b.pid = o.pid) OR EXISTS (FROM pathology b WHERE b.pid = o.pid) OR EXISTS (FROM genetic b WHERE b.pid = o.pid) AS has_lab, (SELECT max(on_date) FROM imaging i WHERE i.pid = o.pid AND i.modality = 'mammogram') AS last_mammogram,
    EXISTS (FROM episode e WHERE e.pid = o.pid) AS cancer, v.visits_m FROM own o JOIN person p USING (pid) LEFT JOIN member m USING (pid) LEFT JOIN org y ON y.oid = o.payer_oid
JOIN (SELECT pid, list(n ORDER BY m) AS visits_m FROM (SELECT k.pid, c.m, count(v.vid)::INTEGER AS n FROM own k CROSS JOIN calendar c LEFT JOIN visit v ON v.pid = k.pid AND v.owned AND NOT v.booked AND date_trunc('month', v.on_date) = c.month GROUP BY k.pid, c.m) GROUP BY pid) v ON v.pid = o.pid;

-- @identifier  whose each number was, and when; shared ones have several holders at a time
SELECT 'phone' AS kind, phone AS value, pid, coalesce(phone_changed_on, known_from) AS valid_from, NULL::DATE AS valid_to, count(*) OVER (PARTITION BY phone) > 1 AS shared FROM person WHERE phone IS NOT NULL
UNION ALL SELECT 'phone', prev_phone, pid, known_from, phone_changed_on, false FROM person WHERE prev_phone IS NOT NULL
UNION ALL SELECT 'email', email, pid, known_from, NULL, count(*) OVER (PARTITION BY email) > 1 FROM person WHERE email IS NOT NULL
UNION ALL SELECT 'browser', visitor::VARCHAR, pid, min(on_date), max(on_date) + 1, count(*) OVER (PARTITION BY visitor) > 1 FROM session GROUP BY visitor, pid
UNION ALL SELECT 'device', device::VARCHAR, pid, min(on_date), max(on_date) + 1, false FROM reading GROUP BY device, pid
UNION ALL SELECT 'trial_subject', subject, pid, on_date, NULL, false FROM trial_match;

-- @link  what the office for master data has put on record: which record of which system is whom
SELECT p.pid * 16 + s.n AS lkid, p.pid, CASE WHEN s.n = 1 THEN p.linked_pid ELSE p.pid END AS record_pid, s.system, s.kind, p.known_from AS since,
    CASE WHEN chance(lkid, 'unlinked') < 0.01 THEN greatest(p.known_from, DATE '2025-06-30') END AS until, round(1 - 0.2 * pow(chance(lkid, 'sure'), 3), 3) AS score,
    chance(p.pid, 'master_data|twice') < 0.02 AND s.n % 2 = 0 AS by_old
FROM person p JOIN (
    SELECT pid, 1 AS n, 'ENROLLMENT' AS system, CASE relationship WHEN 'self' THEN 'MEMBER' ELSE 'DEPENDENT' END AS kind FROM member
    UNION ALL SELECT pid, 2, 'CLAIMS A', CASE relationship WHEN 'self' THEN 'MEMBER' ELSE 'DEPENDENT' END FROM member
    UNION ALL SELECT pid, 3, 'CRM', 'MEMBER' FROM member UNION ALL SELECT pid, 4, 'MEMBER APP', 'MEMBER' FROM member WHERE registered UNION ALL SELECT pid, 5, 'RX CLAIMS', 'CARDHOLDER' FROM member WHERE has_rx
    UNION ALL SELECT pid, 6, 'EHR EAST', 'PATIENT' FROM patient WHERE region = 'east' UNION ALL SELECT pid, 7, 'EHR WEST', 'PATIENT' FROM patient WHERE region = 'west' UNION ALL SELECT pid, 8, 'LAB', 'PATIENT' FROM patient WHERE has_lab
) s USING (pid) WHERE p.in_mdm AND p.erased_on IS NULL;

-- @merged  people whom the same office had entered twice
SELECT pid, known_from + 30 AS merged_on FROM person WHERE in_mdm AND erased_on IS NULL AND chance(pid, 'master_data|twice') < 0.02;

-- @acting  who speaks for whom
SELECT pid * 4 AS agid, head_pid AS rep_pid, pid, 'PERSONAL REPRESENTATIVE' AS role, 'EVERYTHING' AS scope, known_from AS since, (born + INTERVAL 18 YEAR)::DATE AS until
FROM person WHERE role = 'child' AND erased_on IS NULL AND born > today() - 18 * 366
UNION ALL SELECT p.pid * 4 + 1, s.pid, p.pid, 'CAREGIVER', 'APPOINTMENTS AND MEDICINES', DATE '2024-03-01', NULL FROM person p JOIN person s ON s.hid = p.hid AND s.role = 'spouse'
WHERE p.role = 'self' AND p.age > 68 AND p.erased_on IS NULL AND s.erased_on IS NULL AND (chance(p.pid, 'cared for') < 0.3 OR p.pid < 8000)
UNION ALL SELECT pid * 4 + 2, head_pid, pid, 'DELEGATE', 'BILLS AND CLAIMS', DATE '2025-01-01', CASE WHEN chance(pid, 'taken back') < 0.2 THEN DATE '2026-03-31' END
FROM person WHERE role = 'spouse' AND erased_on IS NULL AND chance(pid, 'delegate') < 0.05;
