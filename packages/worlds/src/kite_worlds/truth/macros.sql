-- DuckDB's hash of several values leaves their low bits related, so that two choices for one row would go together.
-- Hashing once more breaks that.
CREATE MACRO mix(a) AS hash(hash(a)), (a, b) AS hash(hash(a, b)), (a, b, c) AS hash(hash(a, b, c)), (a, b, c, d) AS hash(hash(a, b, c, d));
CREATE MACRO today() AS DATE '2026-12-17';
CREATE MACRO chance(k, s) AS (mix(k, s, {seed}) >> 11)::DOUBLE / 9007199254740992.0;
CREATE MACRO one(k, s, xs) AS xs[1 + (mix(k, s, {seed}) % len(xs))::INTEGER];
CREATE MACRO maybe(p, k, s, x) AS CASE WHEN chance(k, s) < p THEN x END;
CREATE MACRO day_after(k, s, d, a, b) AS d + (a + (mix(k, s, {seed}) % (b - a + 1)::UBIGINT)::BIGINT)::INTEGER;
-- Some day of the month that d starts, every day as likely as the others.
CREATE MACRO in_month(d, draw) AS d + floor((draw >> 11)::DOUBLE / 9007199254740992.0 * day(last_day(d)))::INTEGER;
CREATE MACRO normal(k, s) AS sqrt(-2 * ln(chance(k, s) + 1e-12)) * cos(2 * pi() * chance(s, k));
CREATE MACRO poisson(l, u) AS CASE WHEN u < exp(-l) THEN 0 WHEN u < exp(-l) * (1 + l) THEN 1
    WHEN u < exp(-l) * (1 + l + l * l / 2) THEN 2 WHEN u < exp(-l) * (1 + l + l * l / 2 + l * l * l / 6) THEN 3
    WHEN u < exp(-l) * (1 + l + l * l / 2 + l * l * l / 6 + l * l * l * l / 24) THEN 4 ELSE 5 END;
CREATE MACRO clamp(x, low, high) AS least(greatest(x, low), high);
-- Area codes with a 9 in the middle are kept free for a later, longer numbering plan: none of these can ring.
CREATE MACRO area(state) AS ((2 + mix(state) % 8) * 100 + 90 + mix(state, 1) % 10)::INTEGER;
CREATE MACRO phone_of(k, s, state) AS area(state) || '-' || (200 + mix(k, s) % 800) || '-' || lpad((mix(s, k) % 10000)::VARCHAR, 4, '0');
-- Social security numbers never start with 9; tax numbers here use prefixes that were never given out; clinician
-- numbers start with 9, real ones with 1 or 2. The check digit is right.
CREATE MACRO ssn_at(x) AS (900 + x // 490000) || '-' || lpad((1 + (x // 10000) % 49)::VARCHAR, 2, '0') || '-' || lpad((x % 10000)::VARCHAR, 4, '0');
CREATE MACRO ssn_of(n) AS ssn_at((n * 7368787 + 1234567) % 49000000);
CREATE MACRO ein_of(n) AS ['07','08','09','17','18','19','28','29','49','69','70','78','79','89','96','97'][1 + (mix(n, 'ein') % 16)::INTEGER]
    || '-' || lpad(((n * 3917 + 77) % 9999991)::VARCHAR, 7, '0');
CREATE MACRO luhn(d) AS ((10 - list_sum(list_transform(range(1, len(d) + 1), lambda i: CASE WHEN (len(d) - i) % 2 = 0
    THEN (d[i]::INTEGER * 2) // 10 + (d[i]::INTEGER * 2) % 10 ELSE d[i]::INTEGER END)) % 10) % 10)::INTEGER;
CREATE MACRO npi_at(d) AS d || luhn('80840' || d);
CREATE MACRO npi_of(n) AS npi_at('9' || lpad(((n * 611953 + 40961) % 99999989)::VARCHAR, 8, '0'));
CREATE MACRO mistype_at(s, p, how) AS CASE how WHEN 0 THEN left(s, p - 1) || substr(s, p + 1, 1) || substr(s, p, 1) || substr(s, p + 2)
    WHEN 1 THEN left(s, p) || substr(s, p + 2) ELSE left(s, p) || substr(s, p) END;
CREATE MACRO mistype(s, k) AS CASE WHEN len(s) < 4 THEN s ELSE mistype_at(s, 2 + (mix(k, 'typo') % (len(s) - 3)::UBIGINT)::INTEGER, mix(k, 'how') % 3) END;
-- Closed on New Year, Memorial Day, 4 July, Labor Day, Thanksgiving and Christmas.
CREATE MACRO holiday(d) AS (month(d) = 1 AND day(d) = 1) OR (month(d) = 7 AND day(d) = 4) OR (month(d) = 12 AND day(d) = 25)
    OR (month(d) = 11 AND isodow(d) = 4 AND day(d) BETWEEN 22 AND 28) OR (month(d) = 9 AND isodow(d) = 1 AND day(d) <= 7)
    OR (month(d) = 5 AND isodow(d) = 1 AND day(d) >= 25);
-- A day that falls on a weekend moves to the coming week, a little more often to its first days.
CREATE MACRO on_week(d, k) AS d + CASE WHEN isodow(d) > 5 THEN (7 - isodow(d))::INTEGER + [1, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5][1 + (mix(k, 'weekday', d) % 20)::INTEGER]
    WHEN isodow(d) = 5 AND mix(k, 'friday', d) % 10 = 0 THEN 3 ELSE 0 END;
CREATE MACRO after_holiday(d) AS CASE WHEN holiday(d) AND d <> DATE '{open}' THEN d + CASE isodow(d) WHEN 5 THEN 3 ELSE 1 END ELSE d END;
CREATE MACRO open_day(d, k) AS after_holiday(on_week(d, k));
CREATE MACRO growth(d) AS pow(1.041, date_diff('day', DATE '2024-01-01', d) / 365.0);
CREATE MACRO reference_of(n) AS 'QPA-' || lpad(((n * 7919 + 13) % 99999989)::VARCHAR, 8, '0');
CREATE MACRO now_at() AS TIMESTAMP '2026-12-17 06:00:00';
CREATE MACRO titled(s) AS upper(left(s, 1)) || replace(substr(s, 2), '_', ' ');
CREATE MACRO breast_code(stage, sex, side, k) AS CASE WHEN stage = '0' THEN 'D05.1' ELSE 'C50.' || one(k, 'quadrant', ['4', '4', '4', '9', '9', '2', '8', '1']) || CASE sex WHEN 'male' THEN '2' ELSE '1' END END || CASE side WHEN 'right' THEN '1' ELSE '2' END;
