-- @household
SELECT 1000 + i AS hid, s.state, s.region, t.town AS city, t.zip, chance(hid, 'alike') < 0.004 AND hid > 1000 AS alike, CASE WHEN alike THEN hid - 1 ELSE hid END AS named,
    CASE WHEN alike AND chance(hid, 'sameday') < 0.4 THEN named ELSE hid END AS aged, chance(aged, 'kind') AS u, chance(hid, 'income') AS income, chance(hid, 'eth') AS x,
    CASE WHEN u < 0.27 THEN 'senior' WHEN u < 0.52 THEN 'single' ELSE 'family' END AS kind,
    CASE kind WHEN 'senior' THEN 1 + (chance(hid, 'two') < 0.55)::INTEGER WHEN 'single' THEN 1 + (chance(hid, 'two') < 0.3)::INTEGER ELSE 1 + (chance(hid, 'two') < 0.78)::INTEGER END AS adults,
    CASE WHEN kind = 'family' THEN 1 + least(4, floor(-ln(1 - chance(hid, 'kids')) * 1.25))::INTEGER ELSE 0 END AS kids,
    CASE WHEN x < CASE s.state WHEN 'TX' THEN 0.36 WHEN 'AZ' THEN 0.3 WHEN 'FL' THEN 0.25 ELSE 0.1 END THEN 'hispanic'
        WHEN x < 0.48 THEN 'white' WHEN x < 0.62 THEN 'black' WHEN x < 0.69 THEN 'asian' WHEN x < 0.7 THEN 'native' WHEN x < 0.72 THEN 'other' WHEN x < 0.75 THEN 'declined' ELSE 'white' END AS ethnicity,
    -- some share a building, the rest have a house of their own
    CASE WHEN chance(hid // 6, 'block') < 0.12 THEN hid // 6 ELSE hid END AS lot,
    (100 + mix(lot, 'no') % 9800) || ' ' || one(lot, 'street', getvariable('street')) || ' ' || one(lot, 'way', ['Street', 'Avenue', 'Road', 'Lane', 'Drive', 'Court']) AS line1,
    CASE WHEN chance(hid, 'moved') < 0.15 THEN day_after(hid, 'movedon', DATE '2023-03-01', 0, 1370) END AS moved_on,
    CASE WHEN moved_on IS NOT NULL THEN (100 + mix(hid, 'oldno') % 9800) || ' ' || one(hid, 'oldstreet', getvariable('street')) || ' Street' END AS prev_line1,
    CASE WHEN moved_on IS NOT NULL THEN p.town END AS prev_city, CASE WHEN moved_on IS NOT NULL THEN s.state END AS prev_state, CASE WHEN moved_on IS NOT NULL THEN p.zip END AS prev_zip
FROM range({low}, {high}) r(i) JOIN vocab.state_slot s ON s.slot = (mix(1000 + i, 'state') % 100)::INTEGER
JOIN vocab.town t ON t.state = s.state AND t.moment = (mix(1000 + i, 'town') % 24 * (mix(1000 + i, 'town2') % 24)) // 24
JOIN vocab.town p ON p.state = s.state AND p.moment = mix(1000 + i, 'oldtown') % 24;

-- @person
WITH born AS (
    SELECT h.*, k::INTEGER AS k, hid * 8 + k AS pid, CASE WHEN k = 0 THEN 'self' WHEN k < adults THEN 'spouse' ELSE 'child' END AS role,
        CASE h.kind WHEN 'senior' THEN 65 + 30 * pow(chance(aged, 'age'), 1.5) WHEN 'single' THEN 19 + 45 * chance(aged, 'age') ELSE 25 + 32 * pow(chance(aged, 'age'), 0.9) END AS head_age,
        CASE WHEN k = 3 AND adults = 2 AND chance(hid, 'twins') < 0.035 THEN 2 ELSE k END AS birth,  -- twins share a birthday
        CASE role WHEN 'self' THEN head_age WHEN 'spouse' THEN greatest(20, head_age - 3 + 6 * chance(hid, 'gap')) ELSE chance(hid * 8 + birth, 'age') * least(head_age - 19, 25) END AS age0
    FROM household h, range(8) r(k) WHERE k < adults + kids),
dated AS (
    SELECT *, today() - (age0 * 365.25 + mix((CASE WHEN k = 0 THEN aged ELSE hid END) * 8 + birth, 'day') % 365)::INTEGER AS own_born,
        CASE WHEN k = 1 AND adults = 2 THEN CASE WHEN chance(hid * 8, 'sex') < 0.5 THEN 'male' ELSE 'female' END
            WHEN chance((CASE WHEN k = 0 THEN named ELSE hid END) * 8 + k, 'sex') < 0.5 THEN 'female' ELSE 'male' END AS sex
    FROM born),
named_rows AS (
    SELECT d.*, own_born AS born_on, CASE ethnicity WHEN 'hispanic' THEN 'es' WHEN 'asian' THEN one(hid, 'asia', ['vi', 'in', 'ko', 'zh']) WHEN 'white' THEN one(hid, 'eu', ['us', 'us', 'us', 'us', 'de', 'it', 'pl', 'fr']) ELSE 'us' END AS origin,
        role = 'child' AND sex = 'male' AND k = adults AND chance(hid, 'junior') < 0.07 AND chance(hid * 8, 'sex') >= 0.5 AS junior,
        CASE WHEN junior THEN hid * 8 WHEN k = 0 THEN named * 8 ELSE pid END AS first_pid,
        role = 'spouse' AND sex = 'female' AND chance(hid, 'ownname') < 0.72 AS took_name,
        day_after(hid, 'wedding', DATE '1985-01-01', 0, 15200) AS wedding
    FROM dated d)
SELECT n.pid, n.hid, n.hid * 8 AS head_pid, n.role, n.sex, born_on AS born,
    -- brothers and sisters have different first names; those of twins often start alike
    CASE WHEN n.birth <> n.k AND chance(n.hid, 'letter') < 0.4 AND len(near) > 0 THEN one(n.pid, 'near', near) ELSE f.name END AS first, m.name AS middle,
    CASE WHEN role = 'spouse' AND NOT took_name AND n.sex = 'female' THEN o.name ELSE l.name END AS last,
    CASE WHEN took_name AND wedding > greatest(born_on + 7300, DATE '2014-01-01') THEN o.name END AS prev_last, CASE WHEN prev_last IS NOT NULL THEN wedding END AS renamed_on,
    CASE WHEN junior THEN 'Jr' END AS suffix, ssn_of(n.pid) AS ssn, k.nick, CASE WHEN k.nick IS NOT NULL AND chance(n.pid, 'nick') < 0.5 THEN DATE '2020-01-01' END AS nicked_on,
    adults = 2 AND role <> 'child' AND chance(hid, 'onemail') < 0.04 AS one_email,
    -- some sons who carry their father's name write from his mailbox
    CASE WHEN one_email OR junior AND chance(hid, 'onebox') < 0.35 THEN hid * 8 ELSE n.pid END AS mail_pid,
    CASE WHEN born_on < DATE '2013-01-01' THEN regexp_replace(lower(strip_accents(CASE WHEN one_email THEN 'family' ELSE first END || '.' || l.name)), '[^a-z.]', '', 'g')
        || (mix(mail_pid, 'mailno') % 990 + 10) || '@' || one(mail_pid, 'mail', ['postbox.example', 'mailhaven.example', 'webpost.example', 'inboxly.example']) END AS email,
    CASE WHEN role = 'child' AND born_on > DATE '2010-01-01' OR role = 'spouse' AND chance(hid, 'onephone') < 0.06 THEN hid * 8 ELSE n.pid END AS phone_pid,
    -- a number given up is later handed to somebody else, here the head of the next household
    CASE WHEN chance(phone_pid, 'newphone') < 0.05 THEN day_after(phone_pid, 'newphoneon', DATE '2024-03-01', 0, 900) END AS phone_changed_on, CASE WHEN phone_changed_on IS NOT NULL THEN phone_of(phone_pid, 'own', state) END AS prev_phone,
    CASE WHEN phone_pid % 8 = 0 AND chance(phone_pid - 8, 'newphone') < 0.05 AND chance(phone_pid, 'handed') < 0.5 AND phone_pid > 8000 THEN phone_of(phone_pid - 8, 'own', state)
        WHEN phone_changed_on IS NOT NULL THEN phone_of(phone_pid, 'second number', state) ELSE phone_of(phone_pid, 'own', state) END AS phone,
    n.line1, n.city, n.state, n.zip, n.region, n.moved_on, n.prev_line1, n.prev_city, n.prev_state, n.prev_zip, n.ethnicity,
    CASE WHEN ethnicity = 'hispanic' AND chance(hid, 'lang') < 0.42 THEN 'spanish' WHEN ethnicity = 'asian' AND chance(hid, 'lang') < 0.35 THEN CASE n.origin WHEN 'vi' THEN 'vietnamese' WHEN 'zh' THEN 'chinese' WHEN 'in' THEN 'hindi' ELSE 'other' END ELSE 'english' END AS language,
    CASE WHEN role = 'child' THEN 'single' WHEN adults = 2 THEN 'married' WHEN n.kind = 'senior' THEN 'widowed' ELSE one(n.pid, 'mar', ['single', 'single', 'divorced']) END AS marital,
    date_diff('day', born_on, DATE '2025-06-30') / 365.25 AS age, exp(0.5 * normal(n.pid, 'frail')) AS frail,
    CASE WHEN age > 1 AND chance(n.pid, 'death') < 3 * least(0.3, 0.0026 * exp(0.095 * (age - 50))) THEN day_after(n.pid, 'died', DATE '2024-01-05', 0, 1070) END AS died,
    ((chance(n.pid, 'c1') < clamp((age - 25) * 0.0048, 0.002, 0.24) * frail)::INTEGER * 1 | (chance(n.pid, 'c2') < clamp((age - 24) * 0.0145, 0.003, 0.74) * sqrt(frail))::INTEGER * 2
        | (chance(n.pid, 'c3') < 0.097)::INTEGER * 4 | (chance(n.pid, 'c4') < clamp((age - 42) * 0.0056, 0, 0.14) * frail)::INTEGER * 8
        | (chance(n.pid, 'c5') < clamp((age - 55) * 0.0035, 0, 0.13) * frail)::INTEGER * 16 | (chance(n.pid, 'c6') < clamp((age - 45) * 0.0036, 0, 0.12) * frail)::INTEGER * 32
        | (age > 12 AND chance(n.pid, 'c7') < CASE WHEN n.sex = 'female' THEN 0.23 ELSE 0.135 END * frail)::INTEGER * 64 | (chance(n.pid, 'c8') < clamp((age - 27) * 0.0125, 0, 0.55))::INTEGER * 128
        | (chance(n.pid, 'c9') < clamp((age - 20) * 0.0035, 0, 0.16) * CASE WHEN n.sex = 'female' THEN 1 ELSE 0.35 END)::INTEGER * 256 | (chance(n.pid, 'c10') < clamp((age - 24) * 0.0145, 0, 0.58))::INTEGER * 512)::INTEGER AS conds,
    round((0.25 + age * 0.008 + 0.42 * bit_count(conds)) * sqrt(frail), 3) AS risk, greatest(born_on, DATE '2016-01-01') AS known_from,
    chance(n.pid, 'mdm') < 0.85 AS in_mdm, CASE WHEN chance(n.pid, 'mislinked') < 0.005 AND n.pid > 8008 THEN n.pid - 8 ELSE n.pid END AS linked_pid, one(hid, 'kin', ['Pat', 'Alex', 'Sam', 'Chris', 'Jamie', 'Terry']) || ' ' || l.name AS kin, n.income, n.kind AS household_kind, n.adults + n.kids AS household,
    CASE WHEN alike AND n.k = 0 THEN named * 8 END AS alike_of, CASE WHEN n.birth <> n.k THEN hid * 8 + n.birth END AS twin_of, NULL::DATE AS erased_on
FROM named_rows n
JOIN vocab.first_name f ON f.origin = n.origin AND f.sex = CASE WHEN junior THEN 'male' ELSE n.sex END AND f.slot = CASE WHEN n.role = 'child' AND NOT junior THEN mix(n.hid, 'children', {seed}) + n.k * 293 ELSE mix(first_pid, 'first', {seed}) END % 2048
JOIN vocab.first_name t ON t.origin = n.origin AND t.sex = n.sex AND t.slot = (mix(n.hid, 'children', {seed}) + n.birth * 293) % 2048
JOIN (SELECT origin, sex, left(name, 1) AS letter, list(DISTINCT name ORDER BY name) AS names FROM vocab.first_name GROUP BY ALL) a ON a.origin = n.origin AND a.sex = n.sex AND a.letter = left(t.name, 1)
CROSS JOIN (SELECT list(name || '|' || nick) AS pairs FROM vocab.nickname) forms
CROSS JOIN LATERAL (SELECT list_filter(a.names, lambda x: x <> t.name AND jaro_winkler_similarity(x, t.name) < 0.85 AND NOT list_contains(forms.pairs, x || '|' || t.name) AND NOT list_contains(forms.pairs, t.name || '|' || x)) AS near) w
JOIN vocab.first_name m ON m.origin = 'us' AND m.sex = n.sex AND m.slot = mix(n.pid, 'middle', {seed}) % 2048
JOIN vocab.last_name l ON l.origin = n.origin AND l.slot = mix(n.named, 'last', {seed}) % 8192
JOIN vocab.last_name o ON o.origin = 'us' AND o.slot = mix(n.pid, 'maiden', {seed}) % 8192
LEFT JOIN vocab.nickname k ON k.name = f.name;
