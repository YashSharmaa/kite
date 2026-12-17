-- @person
INSERT INTO person BY NAME
SELECT v.pid, v.hid, v.head_pid, v.role, v.sex, v.born, v.first, v.middle, v.last, v.prev_last, v.renamed_on, ssn_of(v.pid) AS ssn,
    lower(strip_accents(v.first)) || '.' || regexp_replace(lower(v.last), '[^a-z]', '', 'g') || v.pid || '@postbox.example' AS email, phone_of(v.pid, 'own', v.state) AS phone,
    (100 + v.hid) || ' ' || one(v.hid, 'street', getvariable('street')) || ' Street' AS line1, t.town AS city, v.state, t.zip, t.region, v.moved_on, CASE WHEN v.moved_on IS NOT NULL THEN '14 Old Mill Road' END AS prev_line1,
    CASE WHEN v.moved_on IS NOT NULL THEN t.town END AS prev_city, CASE WHEN v.moved_on IS NOT NULL THEN v.state END AS prev_state, CASE WHEN v.moved_on IS NOT NULL THEN t.zip END AS prev_zip, v.ethnicity, v.language,
    CASE WHEN v.role = 'spouse' OR v.pid = 4 THEN 'married' ELSE 'single' END AS marital, date_diff('day', v.born, DATE '2025-06-30') / 365.25 AS age, 1.0 AS frail, v.died, v.conds, round(0.25 + age * 0.008 + 0.42 * bit_count(v.conds), 3) AS risk,
    greatest(v.born, DATE '2016-01-01') AS known_from, true AS in_mdm, CASE v.pid WHEN 51 THEN 50 WHEN 57 THEN 56 ELSE v.pid END AS linked_pid, 'Pat ' || v.last AS kin, 0.5 AS income, 'family' AS household_kind, 2 AS household, CASE v.pid WHEN 2 THEN 1 END AS alike_of, CASE v.pid WHEN 64 THEN 63 END AS twin_of, v.erased_on
FROM vocab.planted v JOIN (SELECT t.*, s.region FROM vocab.town t JOIN (SELECT DISTINCT state, region FROM vocab.state_slot) s USING (state) WHERE t.moment = 3) t ON t.state = v.state;

-- Persons 68 and 69 gave the address and the telephone of the office they share.
UPDATE person SET email = 'office@renwickmill.example', phone = phone_of(68, 'office', 'OH') WHERE pid IN (68, 69);

-- @_month
INSERT INTO _month BY NAME
SELECT v.pid, v.hid, v.head_pid, v.role, c.m, c.month, c.y, c.moy, 0 AS choice, v.state, date_diff('month', v.born, c.month) / 12.0 AS age, v.sex, v.conds, 1.0 AS frail, p.risk, v.died, v.lob AS kind, v.lob <> 'none' AND c.month >= v.covered_from AS ours, 10000004 AS eid,
    CASE WHEN ours THEN v.lob END AS lob, CASE WHEN ours THEN (c.y - 2024) * 40 + CASE v.lob WHEN 'commercial' THEN 0 WHEN 'medicare' THEN 10 WHEN 'medicaid' THEN 20 ELSE 30 END + 3 END AS plan_id, CASE WHEN ours AND v.lob = 'commercial' THEN 10000004 END AS group_id,
    CASE WHEN NOT ours THEN 50000002 END AS payer_oid, CASE WHEN date_diff('month', v.born, c.month) / 12.0 < 45 THEN 3 WHEN date_diff('month', v.born, c.month) / 12.0 < 65 THEN 4 ELSE 5 END AS band
FROM vocab.planted v JOIN person p USING (pid), calendar c WHERE (v.died IS NULL OR c.month <= v.died) AND c.month >= date_trunc('month', v.born);

-- @coverage
UPDATE coverage SET valid_to = v.covered_to, reason = 'open_enrollment' FROM vocab.planted v WHERE v.pid = coverage.pid AND v.covered_to IS NOT NULL AND coverage.valid_to IS NULL;

-- @episode
INSERT INTO episode BY NAME
SELECT v.pid AS epid, v.pid, v.found AS diagnosed_on, v.stage, coalesce(v.first_stage, v.stage) AS first_stage, CASE WHEN v.first_stage IS NOT NULL THEN today() END AS corrected_on, v.subtype, 'left' AS side, breast_code(v.stage, v.sex, 'left', v.pid) AS dx1, v.found_by AS detected_by,
    CASE WHEN v.pid IN (1, 59) THEN NULL WHEN v.asked_at IS NOT NULL THEN v.asked_at::DATE - 24 ELSE v.found + 28 END AS planned_start, CASE WHEN planned_start <= today() THEN planned_start END AS treated_on,
    CASE WHEN v.stage = 'IV' THEN NULL ELSE planned_start + CASE WHEN v.subtype IN ('her2_positive', 'triple_positive') THEN 390 WHEN v.stage = 'III' THEN 250 ELSE 100 END END AS ends, CASE WHEN ends <= today() THEN ends END AS completed_on, v.again_on AS recurred_on, v.died AS ended_on,
    CASE WHEN v.died IS NULL THEN 'alive' ELSE 'deceased' END AS vital, CASE WHEN v.died IS NOT NULL THEN 'closed' WHEN v.again_on IS NOT NULL THEN 'recurrent' WHEN planned_start IS NULL THEN 'workup' WHEN completed_on IS NULL THEN 'treatment' ELSE 'hormone_therapy' END AS status,
    CASE v.stage WHEN 'I' THEN 14 WHEN 'II' THEN 27 WHEN 'III' THEN 52 ELSE 44 END AS size_mm, CASE v.stage WHEN 'I' THEN 0 WHEN 'II' THEN 1 ELSE 5 END AS nodes, CASE WHEN v.subtype = 'triple_negative' THEN 3 ELSE 2 END AS grade, 'ductal' AS histology,
    CASE WHEN v.subtype IN ('hormone_positive', 'triple_positive') THEN 'positive' ELSE 'negative' END AS er, er AS pr, CASE WHEN v.subtype IN ('her2_positive', 'triple_positive') THEN 'positive' ELSE 'negative' END AS her2, v.drive_minutes, v.state, p.region, v.hid, v.sex, v.born,
    coalesce(v.died, today() - 3) AS last_contact, o.prids[1] AS prid, c.fid, c.owned, k.nurses[1 + v.pid % len(k.nurses)] AS empid, 'planted' AS case_id, true AS insured
FROM vocab.planted v JOIN person p USING (pid) JOIN roster o ON o.state = v.state AND o.specialty = 'medical_oncology' JOIN clinician c ON c.prid = o.prids[1], desk k WHERE v.found IS NOT NULL;

-- @imaging
-- Person 11: an unclear mammogram in September that nobody followed up. Person 10: the last one was four years ago.
INSERT INTO imaging BY NAME SELECT v.pid * 100 + 10 AS imid, v.pid, d.on_date, d.on_date::TIMESTAMP + INTERVAL 30 HOUR AS reported_at, 'mammogram' AS modality, 'screening' AS purpose, d.category, 'heterogeneous' AS density, 'left' AS side, CASE WHEN d.category = 0 THEN d.on_date + 30 END AS due_on,
    true AS first_exam, d.finding, 'imaging/' || imid || '.pdf' AS uri, o.prids[1] AS prid, c.fid, true AS insured, false AS cancer, v.state, 10 AS moment, v.hid
FROM vocab.planted v JOIN (VALUES (10, DATE '2022-10-11', 1, 'no suspicious finding'), (11, DATE '2026-09-08', 0, 'asymmetry, needs further views')) d(pid, on_date, category, finding) USING (pid) JOIN roster o ON o.state = v.state AND o.specialty = 'radiology' JOIN clinician c ON c.prid = o.prids[1];

-- @pathology
-- The centrepiece: the result arrives on Tuesday at 16:10, coded stage I and HER2 unclear, and is corrected a day later.
DELETE FROM pathology WHERE pid = 1 AND version = 2;
UPDATE pathology SET collected_on = DATE '2026-12-10', reported_at = TIMESTAMP '2026-12-15 16:10:00', her2 = 'equivocal', status = 'final' WHERE pid = 1;
INSERT INTO pathology BY NAME SELECT * REPLACE (pid * 10 + 2 AS ptid, 2 AS version, 'amended' AS status, 'positive' AS her2, TIMESTAMP '2026-12-16 17:20:00' AS reported_at, 'pathology/12.pdf' AS uri) FROM pathology WHERE pid = 1 AND version = 1;

-- @genetic
INSERT INTO genetic BY NAME SELECT g.pid * 10 + 1 AS gnid, g.pid, 12 AS index_pid, g.on_date AS collected_on, g.on_date + 19 AS resulted_on, g.panel, 'BRCA2' AS gene, 'pathogenic' AS result, true AS consented, true AS counselled, o.prids[1] AS prid
FROM (VALUES (12, DATE '2025-10-20', 'hereditary_panel'), (13, DATE '2026-01-19', 'familial_variant')) g(pid, on_date, panel) JOIN roster o ON o.state = 'OH' AND o.specialty = 'genetics';

-- @treatment
-- Person 16 had a fever at home a week after her infusion of 9 December.
UPDATE treatment SET toxicity = 4, status = 'given', on_date = DATE '2026-12-09' WHERE pid = 16 AND kind = 'chemotherapy' AND on_date BETWEEN DATE '2026-12-05' AND DATE '2026-12-17';

-- @orders
-- Person 1: the targeted drug is ordered as soon as the corrected report is in. Her insurer waits for that very report.
INSERT INTO orders BY NAME SELECT o.* REPLACE (104 AS orid, 1 AS epid, 1 AS pid, DATE '2026-12-16' AS ordered_on, DATE '2027-01-08' AS needed_on, DATE '2028-01-29' AS ends_on, DATE '2027-01-08' AS planned_start, e.dx1 AS dx1, e.subtype AS subtype, e.stage AS stage, e.prid AS prid, e.fid AS fid, e.owned AS owned,
    e.state AS state, e.region AS region, 'awaiting_authorization' AS status, false AS urgent, 1041 AS auid, NULL AS auth_note, 'Start targeted for triple positive breast cancer, stage II' AS comment) FROM orders o, episode e WHERE o.pid = 22 AND o.kind = 'targeted' AND e.pid = 1;

-- @visit
-- Person 1 sees her oncologist for the first time on Tuesday.
INSERT INTO visit SELECT v.* REPLACE (1950 AS vid, DATE '2026-12-22' AS on_date, DATE '2026-12-22' AS until, TIMESTAMP '2026-12-22 14:00:00' AS moment, DATE '2026-12-16' AS booked_on, true AS booked, NULL AS cancelled, false AS has_lab, NULL AS orid, 'oncology' AS reason, 'medical_oncology' AS specialty,
    e.dx1 AS dx1, [e.dx1] AS dxs, NULL AS dx2, NULL AS dx3, e.prid AS prid, e.fid AS fid, c.oid AS oid, e.owned AS owned, e.region AS region) FROM visit v, episode e JOIN clinician c USING (prid) WHERE v.pid = 1 AND e.pid = 1 AND v.proc_text = 'Office visit standard' QUALIFY row_number() OVER (ORDER BY v.on_date DESC) = 1;
-- A second oncologist of the same region sees her half an hour later, as two have to agree on what costs so much.
INSERT INTO visit SELECT v.* REPLACE (1951 AS vid, TIMESTAMP '2026-12-22 14:30:00' AS moment, c.prid AS prid, c.fid AS fid, c.oid AS oid) FROM visit v,
    (SELECT prid, fid, oid FROM clinician WHERE specialty = 'medical_oncology' AND owned AND region = 'east' AND prid NOT IN (SELECT prid FROM episode WHERE pid = 1) ORDER BY prid LIMIT 1) c WHERE v.vid = 1950;
-- Persons 48, 54, 57 and 61 have a visit booked for Monday, which the reminders are about.
INSERT INTO visit SELECT * REPLACE (pid * 1000 + 950 AS vid, DATE '2026-12-21' AS on_date, DATE '2026-12-21' AS until, TIMESTAMP '2026-12-21 15:30:00' AS moment, DATE '2026-12-07' AS booked_on, true AS booked, NULL AS cancelled, false AS has_lab, NULL AS orid)
FROM visit WHERE pid IN (48, 54, 57, 61) AND owned AND NOT booked QUALIFY row_number() OVER (PARTITION BY pid ORDER BY on_date DESC) = 1;

-- For labels that go by code: person 68 has an ordinary diagnosis and a sensitive one beside it, person 69 the other way round, and at the visit of person 66 somebody typed a letter for a digit.
UPDATE visit SET dx1 = d.first, dx2 = d.second, dx3 = NULL, dxs = CASE WHEN d.second IS NULL THEN [d.first] ELSE [d.first, d.second] END FROM (VALUES (68, 'I10', 'F33.1'), (69, 'F41.1', 'I10'), (66, 'I1O', NULL)) d(pid, first, second)
WHERE vid = (SELECT arg_max(v.vid, (v.on_date, v.vid)) FROM visit v WHERE v.pid = d.pid AND v.owned AND NOT v.booked AND v.did IS NULL AND EXISTS (FROM _month m WHERE m.pid = v.pid AND m.month = date_trunc('month', v.on_date)));

-- @_line
-- Person 46: one infusion of the costly drug, billed by a second clinic on the same day as well.
INSERT INTO visit SELECT * REPLACE (vid + 60 AS vid, (SELECT prid FROM clinician WHERE fraud ORDER BY prid LIMIT 1) AS prid, (SELECT oid FROM clinician WHERE fraud ORDER BY prid LIMIT 1) AS oid, (SELECT fid FROM clinician WHERE fraud ORDER BY prid LIMIT 1) AS fid, false AS owned, true AS fraud)
FROM visit WHERE pid = 46 AND did IS NOT NULL AND NOT booked AND on_date > DATE '2026-06-01';
INSERT INTO _line SELECT * REPLACE (vid + 60 AS vid) FROM _line WHERE vid + 60 IN (SELECT vid FROM visit WHERE pid = 46 AND fraud) AND vid NOT IN (SELECT vid FROM visit WHERE pid = 46 AND fraud);

-- @auth
DELETE FROM auth USING vocab.planted v WHERE v.pid = auth.pid AND v.asked_at IS NOT NULL AND auth.what <> 'targeted';
UPDATE auth SET received_at = v.asked_at, requested_on = v.asked_at::DATE, urgent = coalesce(v.ask_urgent, false), hours = 168, paused_hours = coalesce(v.paused, 0), due_at = v.asked_at + to_hours(CASE WHEN v.ask_urgent THEN 72 ELSE 168 END + coalesce(v.paused, 0)),
    decided_at = v.decided_at, decided_on = v.decided_at::DATE, decision = coalesce(v.decision, 'pended'), reason = coalesce(v.reason, 'none'), units = CASE WHEN v.decision = 'approved' THEN requested_units ELSE 0 END, valid_from = CASE WHEN v.decision = 'approved' THEN v.decided_at::DATE END,
    valid_to = CASE WHEN v.decision = 'approved' THEN coalesce(v.valid_to, v.decided_at::DATE + 365) END, request_count = CASE WHEN v.twice THEN 2 ELSE 1 END, vendor = coalesce(v.vendor, false), peer = coalesce(v.peer, false), retro = coalesce(v.retro, false), version = coalesce(v.version, auth.version), strength = coalesce(v.strength, auth.strength),
    in_network = (v.reason IS DISTINCT FROM 'out_of_network'), used = (v.decision = 'approved' AND v.decided_at < now_at()) FROM vocab.planted v WHERE v.pid = auth.pid AND v.asked_at IS NOT NULL;

-- The first reviewer has the requests of the planted people with odd numbers, the second those with even ones.
UPDATE auth SET empid = k.reviewers[2 - pid % 2] FROM desk k WHERE pid < 8000;

-- @pa_request
-- Person 21: the clinic asked for an urgent decision, the case was opened as a standard one.
UPDATE pa_request SET urgent = true, note = 'URGENT. ' || note WHERE pid = 21;
UPDATE pa_request SET channel = 'portal', uri = NULL WHERE pid = 20 AND copy = 0;

-- @pa_event
UPDATE pa_event SET note = 'Reviewer spoke with the treating physician: earlier heart trouble rules out the preferred drug. Refusal withdrawn, approved.' WHERE event = 'peer_review' AND auid IN (SELECT auid FROM auth WHERE pid = 39);
UPDATE pa_event SET note = 'Documented exception: the preferred drug caused a severe reaction in 2023.' WHERE event = 'decided' AND auid IN (SELECT auid FROM auth WHERE pid = 30);

-- @claim
UPDATE claim SET auid = NULL, status = 'denied', denial = 'no_authorization', paid = 0, deductible = 0, copay = 0, coinsurance = 0, paid_on = NULL WHERE pid = 27 AND real_auid IS NOT NULL;

-- @appeal
INSERT INTO appeal BY NAME SELECT auid * 10 + 2 AS apid, auid, pid, eid, DATE '2026-10-29' AS filed_on, DATE '2026-11-12' AS ends, DATE '2026-11-12' AS resolved_on, 1 AS level, 'overturned' AS outcome, cost AS amount, 'no_authorization' AS denial, false AS expedited, 'Approval refused: missing pathology' AS summary, 'review team west' AS team
FROM auth WHERE pid = 26 AND auid NOT IN (SELECT auid FROM appeal WHERE auid IS NOT NULL);

-- @fill
-- Person 1 takes a mood lifter that weakens the tablets she may be offered, and a hormone her doctor stopped on Thursday.
DELETE FROM fill WHERE pid = 1;
INSERT INTO fill BY NAME SELECT 1000 + nth * 10 + d.slot AS rxid, 1 AS pid, d.did, o.prids[1] AS prid, s.pharmacies[1] AS oid, 10000004 AS eid, 83 AS plan_id, 'commercial' AS lob, 1000 + d.did AS script, nth::INTEGER AS refill, false AS acute, DATE '2026-01-12' + 30 * nth::INTEGER AS filled_on, DATE '2026-01-11' AS written_on, 30 AS days, 30 AS quantity, 'retail' AS channel,
    'paid' AS status, round(d.price, 2) AS cost, 10 AS copay, 1.5 AS fee, round(d.price, 2) - 8.5 AS paid, false AS substituted, false AS brand_kept, d.dx1, d.tier, false AS specialty, false AS brand, false AS controlled, 'OH' AS state
FROM range(12) t(nth), (SELECT min(did) AS did, min(price) AS price, min(tier) AS tier, CASE generic WHEN 'bupropion' THEN 1 ELSE 2 END AS slot, CASE generic WHEN 'bupropion' THEN 'F33.1' ELSE 'N95.1' END AS dx1 FROM drug WHERE generic IN ('bupropion', 'estradiol') AND NOT brand GROUP BY generic) d
JOIN roster o ON o.state = 'OH' AND o.specialty = 'family_medicine' JOIN shops s ON s.state = 'OH';
-- Person 36 tried the preferred tablet for four months under her earlier insurer, which the pharmacy benefit served as well.
DELETE FROM fill WHERE pid = 36;
INSERT INTO fill BY NAME SELECT 36000 + nth * 10 AS rxid, 36 AS pid, d.did, o.prids[1] AS prid, s.pharmacies[1] AS oid, 'commercial' AS lob, 36000 + d.did AS script, nth::INTEGER AS refill, false AS acute, DATE '2026-01-14' + 30 * nth::INTEGER AS filled_on, DATE '2026-01-13' AS written_on, 30 AS days, 30 AS quantity, 'retail' AS channel,
    'paid' AS status, round(d.price, 2) AS cost, 10 AS copay, 1.5 AS fee, round(d.price, 2) - 8.5 AS paid, false AS substituted, false AS brand_kept, 'C50.912' AS dx1, d.tier, false AS specialty, false AS brand, false AS controlled, 'OH' AS state
FROM range(4) t(nth), (SELECT min(did) AS did, min(price) AS price, min(tier) AS tier FROM drug WHERE generic = 'anastrozole' AND NOT brand) d
JOIN roster o ON o.state = 'OH' AND o.specialty = 'medical_oncology' JOIN shops s ON s.state = 'OH';
-- Person 67 has his tablets sent. The mail order pharmacy gave him the customer number that person 66 has at the bank.
DELETE FROM fill WHERE pid = 67;
INSERT INTO fill BY NAME SELECT 67000 + nth * 10 AS rxid, 67 AS pid, d.did, o.prids[1] AS prid, (SELECT min(oid) FROM org WHERE kind = 'pharmacy' AND mail) AS oid, 10000004 AS eid, 83 AS plan_id, 'commercial' AS lob, 67000 + d.did AS script, nth::INTEGER AS refill, false AS acute, DATE '2026-05-04' + 30 * nth::INTEGER AS filled_on, DATE '2026-05-02' AS written_on, 30 AS days, 30 AS quantity, 'mail' AS channel,
    'paid' AS status, round(d.price, 2) AS cost, 5 AS copay, 1.5 AS fee, round(d.price, 2) - 3.5 AS paid, false AS substituted, false AS brand_kept, 'I10' AS dx1, d.tier, false AS specialty, false AS brand, false AS controlled, 'OH' AS state
FROM range(6) t(nth), (SELECT min(did) AS did, min(price) AS price, min(tier) AS tier FROM drug WHERE generic = 'lisinopril' AND NOT brand) d JOIN roster o ON o.state = 'OH' AND o.specialty = 'family_medicine';
-- Person 14 found no tablets during the shortage and went without from March to June.
DELETE FROM fill WHERE pid = 14 AND filled_on BETWEEN DATE '2026-02-20' AND DATE '2026-06-30';

-- @premium
-- The last bill of the employer of the planted people is still open.
UPDATE premium SET pays = NULL, paid_on = NULL, paid = 0 WHERE eid = 10000004 AND billed_on = (SELECT max(billed_on) FROM premium WHERE eid = 10000004);

-- @_account
DELETE FROM _account WHERE pid = 1;
INSERT INTO _account BY NAME SELECT 11 AS acid, 1 AS pid, 10000004 AS eid, 'health_savings' AS kind, DATE '2022-02-01' AS opened_on, 400 AS balance, 'verified' AS kyc, true AS first_account, 120 AS monthly, 'Daniel Reed' AS joint;
DELETE FROM _account WHERE pid = 66;
INSERT INTO _account BY NAME SELECT 661 AS acid, 66 AS pid, 10000004 AS eid, 'health_savings' AS kind, DATE '2023-01-09' AS opened_on, 900 AS balance, 'verified' AS kyc, true AS first_account, 80 AS monthly, 'Pat Ashgrove' AS joint;

-- @symptom
INSERT INTO symptom BY NAME SELECT 161 AS syid, 16 AS pid, DATE '2026-12-16' AS on_date, TIMESTAMP '2026-12-16 21:40:00' AS moment, 'fever' AS symptom, 5 AS severity, true AS escalated;

-- @note
INSERT INTO note BY NAME SELECT 399 AS ntid, caid, pid, empid, DATE '2026-11-17' AS on_date, TIMESTAMP '2026-11-17 17:10:00' AS moment, 'peer_to_peer' AS kind, 'Physician reviewer and oncologist agreed: earlier heart trouble rules out the preferred drug. Approve.' AS body FROM care_case WHERE pid = 39 LIMIT 1;

-- @consent
-- Person 60 refused email as a channel, while an older yes for an old address still stands.
-- Person 58 withdrew an hour before the world's present moment; person 48 withdrew her consent to data sharing.
DELETE FROM consent WHERE pid IN (1, 48, 55, 58, 60, 61);
INSERT INTO consent BY NAME SELECT c.pid * 100 + c.n AS coid, c.* EXCLUDE (n, scope, how), coalesce(c.scope, 'all') AS scope, coalesce(c.how, 'web_form') AS captured, 'english' AS language FROM (SELECT * FROM (VALUES
    (1, 1, 'marketing', 'email', true, DATE '2025-04-02', NULL), (2, 1, 'care_outreach', 'phone', true, DATE '2025-04-02', NULL), (3, 1, 'data_sharing', 'email', false, DATE '2025-04-02', NULL), (4, 1, 'research', 'email', true, DATE '2025-04-02', NULL),
    (1, 48, 'data_sharing', 'email', true, DATE '2025-01-10', NULL), (2, 48, 'data_sharing', 'email', false, DATE '2026-11-03', DATE '2026-11-03'), (3, 48, 'marketing', 'email', true, DATE '2025-01-10', NULL), (4, 48, 'marketing', 'email', false, DATE '2026-11-03', DATE '2026-11-03'),
    (1, 55, 'care_outreach', 'email', true, DATE '2025-03-03', NULL), (1, 58, 'marketing', 'email', true, DATE '2025-06-01', NULL), (2, 58, 'marketing', 'email', false, DATE '2026-12-17', DATE '2026-12-17'),
    (1, 60, 'marketing', 'email', true, DATE '2024-03-05', NULL), (2, 60, 'marketing', 'email', false, DATE '2026-04-20', NULL), (3, 60, 'marketing', 'mail', true, DATE '2026-04-20', NULL)) v(n, pid, purpose, channel, granted, on_date, withdrawn_on)
    CROSS JOIN (SELECT NULL::VARCHAR AS scope, NULL::VARCHAR AS how)
    -- Person 48 answered STOP to a reminder as well, and takes no texts since; person 61 did so to appointment reminders only and still takes sales calls.
    UNION ALL FROM (VALUES (5, 48, 'marketing', 'text_message', false, DATE '2026-11-03', DATE '2026-11-03', 'all', 'text_reply'), (6, 48, 'care_outreach', 'text_message', false, DATE '2026-11-03', DATE '2026-11-03', 'appointment_reminder', 'text_reply'),
        (1, 61, 'care_outreach', 'text_message', true, DATE '2025-02-11', NULL, 'all', 'web_form'), (2, 61, 'care_outreach', 'text_message', false, DATE '2026-10-06', DATE '2026-10-06', 'appointment_reminder', 'text_reply'),
        (3, 61, 'marketing', 'phone', true, DATE '2025-02-11', NULL, 'all', 'web_form'))) c;

-- @contact
DELETE FROM contact WHERE (pid < 8000 AND status = 'planned');
INSERT INTO contact BY NAME SELECT c.pid * 1000 + 900 + c.n AS snid, c.pid, c.kind + 14 * 13 + 1 AS cmid, c.kind::BIGINT AS sgid, k.tool, k.topic, k.template, k.subject, k.channel, 'english' AS language, c.planned_at::DATE AS planned_on, c.planned_at, 'planned' AS status,
    CASE k.channel WHEN 'email' THEN p.email WHEN 'mail' THEN coalesce(p.prev_line1, p.line1) ELSE p.phone END AS address, false AS opened, false AS clicked, false AS unsubscribed
FROM (VALUES (1, 1, 0, TIMESTAMP '2026-12-17 09:00:00'), (1, 2, 2, TIMESTAMP '2026-12-17 11:00:00'), (1, 3, 3, TIMESTAMP '2026-12-17 08:00:00'), (1, 4, 7, TIMESTAMP '2026-12-22 08:00:00'), (1, 5, 4, TIMESTAMP '2026-12-17 10:00:00'), (1, 6, 5, TIMESTAMP '2026-12-18 08:30:00'), (1, 7, 6, TIMESTAMP '2026-12-17 18:30:00'),
    (49, 1, 7, TIMESTAMP '2026-12-18 08:00:00'), (53, 1, 11, TIMESTAMP '2026-12-18 08:00:00'), (54, 1, 12, TIMESTAMP '2026-12-18 08:00:00'), (55, 1, 10, TIMESTAMP '2026-12-18 08:00:00'), (55, 2, 4, TIMESTAMP '2026-12-18 09:00:00'), (57, 1, 12, TIMESTAMP '2026-12-18 08:00:00'),
    (58, 1, 13, TIMESTAMP '2026-12-17 09:00:00'), (59, 1, 0, TIMESTAMP '2026-12-17 09:00:00'), (2, 1, 0, TIMESTAMP '2026-12-17 09:00:00')) c(pid, n, kind, planned_at) JOIN vocab.campaign_kind k ON k.moment = c.kind JOIN person p USING (pid);
-- The plan's letter to person 1 asks for a paper that the clinic holds already.
UPDATE contact SET template = 'INFO-REQ', topic = 'authorization_information', subject = 'We need one more document from you' WHERE pid = 1 AND template = 'BEN-LETTER' AND status = 'planned';
-- Person 57 gets what is meant for her mother, because two records were merged by mistake.
UPDATE contact SET address = (SELECT phone FROM person WHERE pid = 56) WHERE pid = 57 AND status = 'planned';

-- @patient
-- Person 16 works for the group's own clinics: her record is closed to colleagues without a reason.
UPDATE patient SET restricted = 'employee-patient' WHERE pid = 16;

-- @employee
UPDATE employee SET pid = 16, work_email = 'yolanda.pickham' || empid || '@quillmark.example', state = 'OH' WHERE empid = (SELECT min(empid) FROM employee WHERE unit = 'care' AND left_on IS NULL AND empid > 600);
