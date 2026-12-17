-- @payment  one payment run a week for each clinic group
SELECT row_number() OVER (ORDER BY paid_on, oid, lob)::BIGINT AS rmid, oid, paid_on, lob, sum(paid) AS amount, count(*)::INTEGER AS claims, sum(CASE WHEN date_diff('day', received_on, adjudicated_on) > 30 THEN round(paid * 0.015, 2) ELSE 0 END) AS interest, one(oid, 'paym', ['electronic', 'electronic', 'electronic', 'check', 'virtual_card']) AS method,
    (7000000 + mix(oid, paid_on) % 900000)::INTEGER AS check_no FROM claim WHERE paid_on IS NOT NULL AND status IN ('paid', 'void', 'adjusted') GROUP BY oid, paid_on, lob;

-- @premium
SELECT row_number() OVER (ORDER BY c.month, v.eid)::BIGINT AS pmid, v.eid, c.month - 10 AS billed_on, c.month AS due_on, count(DISTINCT v.pid)::INTEGER AS lives, sum(v.premium)::DECIMAL(14,2) AS amount, CASE WHEN chance(v.eid, c.month) < 0.06 THEN c.month + 25 ELSE c.month - 2 END AS pays, CASE WHEN pays <= today() THEN pays END AS paid_on, CASE WHEN pays <= today() THEN amount ELSE 0 END AS paid, any_value(o.state) AS state, any_value(o.funding) AS funding
FROM coverage v JOIN calendar c ON c.month >= v.valid_from AND (v.valid_to IS NULL OR c.month < v.valid_to) JOIN org o ON o.oid = v.eid WHERE c.month - 10 <= today() GROUP BY v.eid, c.month;

-- @employer_report
WITH totals AS (
    SELECT eid, date_trunc('month', on_date)::DATE AS month, unnest(['all', CASE WHEN reason IN ('oncology', 'imaging') THEN 'oncology' WHEN setting = 'emergency' THEN 'emergency' WHEN reason = 'maternity' THEN 'maternity' WHEN reason = 'mental' THEN 'mental' END]) AS topic, pid, paid FROM claim WHERE eid IS NOT NULL AND status IN ('paid', 'adjusted') AND month < DATE '2026-12-01')
SELECT row_number() OVER (ORDER BY month, eid, topic)::BIGINT AS erid, eid, month, topic, count(DISTINCT pid)::INTEGER AS members, sum(paid)::DECIMAL(14,2) AS paid, members < 10 AS suppressed FROM totals WHERE topic IS NOT NULL GROUP BY eid, month, topic;

-- @stock  weekly, with the planted shortage
WITH weeks AS (SELECT (DATE '2025-01-06' + 7 * n::INTEGER)::DATE AS week FROM range(102) t(n)),
used AS (SELECT oid, did, (date_trunc('week', filled_on))::DATE AS week, sum(quantity) AS demand FROM fill WHERE status = 'paid' AND filled_on >= DATE '2025-01-06' GROUP BY ALL),
pairs AS (SELECT oid, did, avg(demand) AS usual FROM used GROUP BY oid, did)
SELECT row_number() OVER (ORDER BY w.week, p.oid, p.did)::BIGINT AS stid, w.week, p.oid, p.did, coalesce(u.demand, 0)::INTEGER AS demand, w.week BETWEEN d.short_from AND d.short_to AS scarce, CASE WHEN scarce THEN CASE WHEN chance(stid, 'some') < 0.25 THEN (p.usual * 0.2)::INTEGER ELSE 0 END ELSE (p.usual * (1 + 2 * chance(stid, 'oh')))::INTEGER END AS on_hand,
    CASE WHEN scarce THEN (p.usual * 3)::INTEGER ELSE (p.usual * chance(stid, 'oo'))::INTEGER END AS on_order, CASE WHEN scarce THEN (p.usual * 2.5)::INTEGER ELSE 0 END AS backorder, CASE WHEN scarce THEN 0 ELSE (p.usual * 1.05)::INTEGER END AS received, round(d.price / 30 * 0.83, 2) AS unit_cost
FROM pairs p CROSS JOIN weeks w LEFT JOIN used u ON u.oid = p.oid AND u.did = p.did AND u.week = w.week JOIN drug d ON d.did = p.did;

-- @rebate
SELECT row_number() OVER (ORDER BY quarter, did)::BIGINT AS rbid, f.did, d.maker_oid, date_trunc('quarter', filled_on)::DATE AS quarter, sum(quantity)::INTEGER AS units, sum(cost)::DECIMAL(14,2) AS sales, CASE WHEN d.specialty THEN 9 ELSE 24 + (mix(f.did, 'pct') % 20)::INTEGER END AS percent, round(sales * percent / 100, 2) AS amount FROM fill f JOIN drug d USING (did) WHERE f.brand AND f.status = 'paid' GROUP BY f.did, d.maker_oid, d.specialty, quarter;

-- @exemption  clinics that rarely hear no need not ask
WITH halves AS (SELECT DATE '2024-07-01' AS valid_from UNION ALL SELECT DATE '2025-01-01' UNION ALL SELECT DATE '2025-07-01' UNION ALL SELECT DATE '2026-01-01' UNION ALL SELECT DATE '2026-07-01')
SELECT row_number() OVER (ORDER BY h.valid_from, a.oid)::BIGINT AS exid, a.oid, h.valid_from - 183 AS measured_from, h.valid_from - 1 AS measured_to, h.valid_from, (h.valid_from + INTERVAL 6 MONTH)::DATE AS valid_to, count(*)::INTEGER AS requests, round(avg((decision IN ('approved', 'partial'))::INTEGER), 4) AS rate, requests >= 5 AND rate >= 0.92 AS exempt
FROM auth a JOIN halves h ON a.decided_on BETWEEN h.valid_from - 183 AND h.valid_from - 1 GROUP BY a.oid, h.valid_from;

-- @contract
WITH parties AS (SELECT o.*, CASE kind WHEN 'provider_group' THEN 'provider' WHEN 'payer' THEN 'payer_client' WHEN 'pharmacy' THEN 'pharmacy_network' ELSE kind END AS type FROM org o WHERE has_contract),
k AS (SELECT p.*, n, oid * 10 + n AS ktid, CASE WHEN n = 0 THEN DATE '2023-01-01' + (mix(oid, 'kt') % 300)::INTEGER ELSE DATE '2025-06-01' + (mix(oid, 'kt') % 400)::INTEGER END AS signed_on FROM parties p, range(2) t(n) WHERE n = 0 OR chance(oid, 'second') < 0.35)
SELECT ktid, oid, type AS kind, signed_on, signed_on + 30 AS valid_from, CASE WHEN n = 0 AND chance(oid, 'second') < 0.35 THEN DATE '2025-07-01' + (mix(oid, 'kt') % 400)::INTEGER ELSE signed_on + 1460 END AS valid_to, round(92 + 40 * chance(ktid, 'rate'), 1) AS rate, one(ktid, 'late', [1.0, 1.5, 1.5, 2.0]) AS late_fee, one(ktid, 'days', [30, 30, 45, 60]) AS pay_days,
    round(40000 + 900000 * pow(chance(ktid, 'val'), 3), -3) AS value, one(ktid, 'sla', [24, 48, 72]) AS sla_hours, 'contracts/QK-' || ktid || '.pdf' AS uri, titled(type) || ' agreement with ' || name AS title, state, (chance(ktid, 'amend') < 0.2)::INTEGER AS amendments, CASE WHEN amendments > 0 THEN signed_on + 200 END AS amended_on, CASE WHEN amendments > 0 THEN rate + 4 END AS amended_rate, contact AS signer, 1 + (mix(ktid, 'own') % 60)::BIGINT AS empid,
    -- planted: the document says something else than the register
    type IN ('provider', 'supplier') AND chance(ktid, 'conflict') < 0.04 AS conflict FROM k WHERE signed_on <= today();

-- @purchase
SELECT i + 1 AS poid, s.oid, day_after(i, 'po', DATE '2024-01-02', 0, 1070) AS ordered_on, CASE WHEN ordered_on + 4 + (mix(i, 'del') % 30)::INTEGER <= today() AND chance(i, 'cx') > 0.04 THEN ordered_on + 4 + (mix(i, 'del') % 30)::INTEGER END AS delivered_on, one(s.oid, 'cat', ['software', 'medical_supplies', 'medical_supplies', 'facilities', 'consulting', 'marketing', 'staffing', 'hardware']) AS category, round(120 * exp(1.6 + 1.5 * normal(i, 'amt')), 2) AS amount,
    CASE WHEN chance(i, 'cx') <= 0.04 THEN 'cancelled' WHEN delivered_on IS NULL THEN 'open' WHEN chance(i, 'cl') < 0.85 THEN 'closed' ELSE 'received' END AS status, 1 + (mix(i, 'req') % {employees})::BIGINT AS empid, titled(category) || ' order' AS item, s.state
FROM range(greatest(1500, {people} // 12)) t(i) JOIN (SELECT list(oid ORDER BY oid) AS oids FROM org WHERE kind = 'supplier') l ON true JOIN org s ON s.oid = l.oids[1 + (len(l.oids) * pow(chance(i, 'sup'), 2))::INTEGER % len(l.oids)];

-- @payable
SELECT p.poid AS ivid, p.poid, p.oid, p.delivered_on + 3 AS invoiced_on, k.pay_days, invoiced_on + k.pay_days::INTEGER AS due_on, CASE WHEN due_on - 4 + (mix(p.poid, 'pd') % 16)::INTEGER <= today() THEN due_on - 4 + (mix(p.poid, 'pd') % 16)::INTEGER END AS paid_on, round(p.amount * CASE WHEN chance(p.poid, 'md') < 0.07 THEN 1.03 ELSE 1 END, 2) AS amount, CASE WHEN paid_on > due_on THEN round(p.amount * k.late_fee / 100, 2) ELSE 0 END AS late_fee
FROM purchase p JOIN (SELECT oid, arg_max(pay_days, ktid) AS pay_days, arg_max(late_fee, ktid) AS late_fee FROM contract GROUP BY oid) k USING (oid) WHERE p.delivered_on IS NOT NULL AND invoiced_on <= today();

-- @payroll
SELECT e.empid * 1000 + n AS pyid, e.empid, (DATE '2024-01-12' + 14 * n::INTEGER)::DATE AS paid_on, round(e.salary * pow(1.033, year(paid_on) - 2026) / 26, 2) AS base, CASE WHEN month(paid_on) = 3 AND day(paid_on) <= 14 THEN round(e.salary * 0.03 * e.level, 2) ELSE 0 END AS bonus, base + bonus AS gross, round(gross * 0.24, 2) AS tax, round(gross - tax - gross * 0.05 - 142.5, 2) AS net, CASE WHEN e.department IN ('claims', 'customer_service') AND chance(pyid, 'ot') < 0.3 THEN 2 + (mix(pyid, 'oth') % 12)::INTEGER ELSE 0 END AS overtime, CASE WHEN chance(e.empid, 'hsa') < 0.3 THEN 85 ELSE 0 END AS hsa
FROM employee e, range(78) t(n) WHERE paid_on >= e.hired_on AND (e.left_on IS NULL OR paid_on <= e.left_on + 14) AND paid_on <= today();

-- @ledger  both sides of what was billed, paid, bought and earned
WITH facts AS (
    SELECT paid_on AS day, amount, '600100' AS debit, '100100' AS credit, 'insurance' AS unit, 'KZ' AS doctype, 'Claim payment run' AS text, 'PY' || rmid AS reference FROM payment WHERE amount > 0
    UNION ALL SELECT billed_on, amount, '120100', '400100', 'insurance', 'DR', 'Premium invoice', 'PR' || pmid FROM premium UNION ALL SELECT paid_on, paid, '100100', '120100', 'insurance', 'DZ', 'Premium received', 'PR' || pmid FROM premium WHERE paid_on IS NOT NULL
    UNION ALL SELECT invoiced_on, amount, '610200', '200100', 'corporate', 'KR', 'Supplier invoice', 'IV' || ivid FROM payable UNION ALL SELECT paid_on, amount, '200100', '100100', 'corporate', 'KZ', 'Supplier payment', 'IV' || ivid FROM payable WHERE paid_on IS NOT NULL
    UNION ALL SELECT paid_on, sum(gross), '620100', '100100', e.unit, 'SA', 'Payroll', 'PAY' FROM payroll JOIN employee e USING (empid) GROUP BY paid_on, e.unit, e.department
    UNION ALL SELECT quarter + 120, amount, '130200', '420100', 'pharmacy', 'DR', 'Manufacturer rebate', 'RB' || rbid FROM rebate WHERE quarter + 120 <= today()),
numbered AS (SELECT *, row_number() OVER (ORDER BY day, reference, debit, unit, amount) AS doc FROM facts)
SELECT doc * 10 + ln AS glid, doc, ln::INTEGER AS ln, day AS posted_on, CASE WHEN ln = 1 THEN debit ELSE credit END AS account, CASE WHEN ln = 1 THEN 'debit' ELSE 'credit' END AS side, amount, unit, doctype, text, reference, 'CC' || lpad((mix(unit, reference) % 900)::VARCHAR, 4, '0') AS cost_center FROM numbered, (VALUES (1), (2)) t(ln);

-- @opportunity
SELECT i + 1 AS opid, o.oid, one(i, 'st', ['prospecting', 'proposal', 'negotiation', 'won', 'won', 'lost', 'lost']) AS stage, round(least(o.employees, 8000) * (3000 + 4000 * chance(i, 'a')), -2) AS amount, day_after(i, 'opened', DATE '2024-01-15', 0, 1040) AS opened_on, opened_on + 40 + (mix(i, 'cl') % 200)::INTEGER AS closed_on, CASE o.kind WHEN 'payer' THEN 'services' WHEN 'manufacturer' THEN 'services' ELSE one(i, 'ou', ['insurance', 'insurance', 'insurance', 'pharmacy', 'bank']) END AS unit, 1 + (mix(i, 'ow') % 200)::BIGINT AS empid
FROM range(greatest(400, {people} // 150)) t(i) JOIN (SELECT list(oid ORDER BY oid) AS oids FROM org WHERE kind IN ('employer', 'payer', 'manufacturer')) l ON true JOIN org o ON o.oid = one(i, 'oo', l.oids);

-- @project
SELECT i + 1 AS prjid, 50000001 + i % 14 AS oid, 1 + (mix(i, 'ld') % 100)::BIGINT AS empid, one(i, 'pn', ['Cost review', 'Oncology review service', 'Data platform', 'Fraud screening', 'Benchmark study']) || ' ' || (100 + i) AS name, day_after(i, 'ps', DATE '2023-09-01', 0, 1000) AS starts_on, starts_on + 120 + (mix(i, 'pe') % 400)::INTEGER AS ends_on, 20000 * (2 + mix(i, 'pb') % 60) AS budget, 100 + (mix(i, 'ph') % 4000)::INTEGER AS hours FROM range(160) t(i);

-- @ticket
SELECT i + 1 AS tkid, 1 + (mix(i, 'rq') % {employees})::BIGINT AS empid, open_day(DATE '2025-01-02' + (mix(i, 'td') % 710)::INTEGER, i) AS opened_on, opened_on::TIMESTAMP + to_seconds(27000 + (mix(i, 'tt') % 36000)::INTEGER) AS moment, 1 + least(mix(i, 'p1') % 5, 3)::INTEGER AS priority, one(i, 'tc', ['access', 'access', 'outage', 'data_quality', 'hardware', 'request', 'request', 'security']) AS category, opened_on + (CASE WHEN priority = 1 THEN 1 ELSE 5 END)::INTEGER AS on_date_due,
    CASE WHEN opened_on + (mix(i, 'tr') % 9)::INTEGER <= today() - 1 THEN opened_on + (mix(i, 'tr') % 9)::INTEGER END AS resolved_on, one(i, 'ts', ['claims platform', 'member portal', 'warehouse', 'electronic health record', 'laptop', 'mail']) AS system, titled(category) || ' issue: ' || system AS summary, 'Reported by the user, see the summary for the system concerned.' AS description, one(i, 'tu', ['insurance', 'care', 'pharmacy', 'services', 'bank', 'corporate']) AS unit
FROM range(greatest(2500, {people} // 10)) t(i);

-- @access  ordinary work, and one attempt to reach across the wall
WITH systems(unit, systems) AS (VALUES ('insurance', ['plans_edw', 'claims_core_a', 'um_review', 'member_crm', 'enrollment_hub']), ('care', ['ehr_east', 'ehr_west', 'lab_results', 'care_mgmt', 'care_warehouse']), ('pharmacy', ['rx_claims', 'rx_warehouse', 'specialty_pharmacy']), ('services', ['insight_lake', 'claims_exchange', 'um_services']), ('bank', ['hsa_core', 'bank_warehouse']), ('corporate', ['group_warehouse', 'finance', 'hr', 'aep'])),
normal_use AS (
    SELECT i AS k, e.empid, open_day(DATE '2025-06-01' + (mix(i, 'ad') % 564)::INTEGER, i) AS on_date, 25200 + mix(i, 'as') % 39000 AS sec, CASE WHEN chance(i, 'strays') < 0.004 THEN one(i, 'other', ['plans_edw', 'insight_lake', 'ehr_east']) ELSE one(i, 'sys', s.systems) END AS system, s.systems, e.unit, one(i, 'act', ['read', 'read', 'read', 'read', 'read', 'login', 'update', 'export']) AS action, (4 * exp(1.8 * normal(i, 'rows')))::INTEGER AS row_count,
        CASE e.unit WHEN 'care' THEN 'treatment' WHEN 'insurance' THEN one(i, 'pu', ['payment', 'operations', 'payment']) ELSE 'operations' END AS purpose, NULL::BOOLEAN AS forced
    FROM range(greatest(20000, {people})) t(i) JOIN employee e ON e.empid = 1 + mix(i, 'who') % {employees} JOIN systems s ON s.unit = e.unit WHERE e.left_on IS NULL OR on_date <= e.left_on),
breach AS (
    SELECT 900000000 + i, b.empid, DATE '2026-10-03' + (i // 14)::INTEGER, 79200 + (mix(i, 'bs') % 7000), CASE WHEN i % 14 < 9 THEN 'plans_edw' ELSE 'insight_lake' END, ['insight_lake'], 'services', CASE WHEN i % 7 = 6 THEN 'export' ELSE 'read' END, 4000 + (mix(i, 'br') % 90000)::INTEGER, 'operations', i % 14 >= 9
    FROM range(42) t(i), (SELECT min(empid) AS empid FROM employee WHERE unit = 'services' AND contractor AND left_on IS NULL) b),
glass AS (
    SELECT 910000000 + i, e.empid, DATE '2026-02-01' + (i * 13)::INTEGER, 3000 + (mix(i, 'gs') % 80000), 'ehr_east', ['ehr_east'], 'care', 'break_glass', 1, 'treatment', true FROM range(24) t(i) JOIN (SELECT empid, row_number() OVER (ORDER BY empid) AS n FROM employee WHERE unit = 'care') e ON e.n = 1 + i % 20),
every AS (SELECT * FROM normal_use UNION ALL SELECT * FROM breach UNION ALL SELECT * FROM glass)
SELECT k + 1 AS aeid, v.empid, e.login, v.on_date, v.on_date::TIMESTAMP + to_seconds(v.sec::INTEGER) AS moment, v.system, v.system || '.' || one(k, 'obj', ['member', 'claim', 'patient', 'prescription', 'report', 'authorization']) AS object, v.action, v.purpose, v.row_count, coalesce(v.forced, list_contains(v.systems, v.system)) AS allowed, '198.18.' || (mix(v.empid, 'ip') % 256) || '.' || (mix(v.empid, 'ip2') % 256) AS ip
FROM every v JOIN employee e USING (empid) WHERE v.on_date <= today();
