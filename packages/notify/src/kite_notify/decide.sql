-- What stands between `--? part` and `--.` is left out where nobody in the question needs it.
WITH known AS (
    SELECT person,
        max(value) FILTER (WHERE property = {deceased} AND certain) AS deceased,
        coalesce(bool_or(property = {deceased} AND NOT certain AND value IS NOT NULL), false) AS perhaps_deceased,
        {deceased} = '' OR coalesce(bool_or(property = {deceased} AND NOT certain AND value IS NULL), false) AS life_unknown,
        {language} = '' OR coalesce(bool_or(property = {language} AND NOT certain AND value IS NULL), false) AS tongue_unknown,
        max(value) FILTER (WHERE property = {language} AND certain) AS tongue,
        string_agg(DISTINCT value, '|') FILTER (WHERE property = {zone} AND certain) AS zone,
        string_agg(DISTINCT value, '|') FILTER (WHERE property = {zone} AND NOT certain AND value IS NOT NULL) AS zones
    FROM facts WHERE path = 0 GROUP BY person
), homed AS (SELECT person, channel, bool_or(certain) AS sure FROM homes GROUP BY ALL),
plain AS ({verdicts}),
verdicts AS (
    SELECT p.id, p.test, CASE WHEN p.holds AND d.test IS NOT NULL THEN NULL ELSE p.holds END AS holds, d.doubt, d.ask
    FROM plain p JOIN wanted w USING (id)
    LEFT JOIN (SELECT person, test, min(doubt) AS doubt, min(ask) AS ask FROM doubted GROUP BY ALL) d
        ON d.person = w.person AND d.test = p.test
)
--? policies
, in_force AS (
    SELECT w.id, w.person, w.message, w.wanted_at, w.planned_at, p.* FROM wanted w
    JOIN covers USING (message) JOIN policies p USING (policy)
    WHERE (p.always
        OR (p.policy, w.person) IN (SELECT (policy, person) FROM live)
        OR (p.policy, w.id) IN (SELECT (h.policy, v.id) FROM when_holds h JOIN verdicts v USING (test) WHERE v.holds))
    AND (p.policy, w.id) NOT IN (SELECT (u.policy, v.id) FROM unless_holds u JOIN verdicts v USING (test) WHERE v.holds)
)
--.
, ways AS (
    SELECT w.id, o.channel, o.place, o.channel = w.channel AS planned, c.outcome = 'allow' AS allowed, c.rule,
        NOT o.housed OR h.person IS NOT NULL AS housed
    FROM wanted w JOIN offers o USING (message)
    LEFT JOIN consents c ON c.person = w.person AND c.purpose = o.purpose AND c.channel = o.channel
    LEFT JOIN homed h ON h.person = w.person AND h.channel = o.channel
), way AS (
    SELECT id, coalesce(bool_or(planned AND allowed AND housed), false) AS fits, bool_or(planned) AS offered,
        coalesce(bool_or(planned AND allowed), false) AS allowed, max(rule) FILTER (WHERE planned) AS rule,
        arg_min(channel, place) FILTER (WHERE allowed AND housed AND NOT planned) AS other
    FROM ways GROUP BY id
)
--? addresses
, moved AS (
    SELECT w.id, bool_or(h.certain) AS sure FROM wanted w JOIN homes h ON h.person = w.person AND h.channel = w.channel
    WHERE w.address IS NOT NULL GROUP BY w.id, w.address HAVING NOT bool_or(h.certain AND h.tag = w.address)
)
--.
--? sensitive
, doors AS (  -- by which channel it would go, and whether everything known there is proven to reach the person
    SELECT w.id, max(n.notice) AS notice, w.address IS NOT NULL AND o.channel = w.channel
            AND coalesce(bool_or(h.certain AND h.tag = w.address), false) AS fits,
        coalesce(bool_or(h.certain AND h.proven AND h.tag = w.address), false) AS same,
        coalesce(bool_and(h.certain AND h.proven), false) AS proven
    FROM wanted w JOIN sensitive USING (message) JOIN offers o USING (message) JOIN way ON way.id = w.id
    LEFT JOIN homes h ON h.person = w.person AND h.channel = o.channel
    LEFT JOIN neutral n ON n.message = w.message AND n.channel = o.channel
    WHERE NOT o.signed_in AND o.channel = CASE WHEN way.fits OR way.other IS NULL THEN w.channel ELSE way.other END
    GROUP BY w.id, w.address, w.channel, o.channel
)
--.
--? languages
, tongues AS (
    SELECT w.id, k.tongue, s.tag, lower(split_part(w.language, '-', 1)) AS planned
    FROM wanted w JOIN known k USING (person)
    LEFT JOIN speaks s ON s.message = w.message AND s.tongue = lower(split_part(k.tongue, '-', 1))
    WHERE k.tongue IS NOT NULL
)
--.
--? limits
, rivals AS (
    SELECT f.id, f.policy, f.times, count(h.id) FILTER (WHERE NOT h.waits) AS n, count(h.id) AS n_open FROM in_force f
    JOIN ranks mine ON mine.message = f.message
    JOIN history h ON h.person = f.person AND h.id <> f.id
    JOIN counted c ON c.message = h.message AND c.policy = f.policy JOIN ranks theirs ON theirs.message = h.message
    WHERE f.times IS NOT NULL AND CASE
        WHEN h.sent THEN h.at <= f.wanted_at AND h.at > f.wanted_at - f.per
        WHEN theirs.rank <> mine.rank THEN theirs.rank > mine.rank
            AND h.at > f.wanted_at - f.per AND h.at < f.wanted_at + f.per
        WHEN h.waits THEN h.at > f.wanted_at - f.per AND h.at < f.wanted_at + f.per
        ELSE h.at > f.wanted_at - f.per AND (h.at, h.id) < (f.planned_at, f.id) END
    GROUP BY f.id, f.policy, f.times
)
--.
, twins AS (  -- of one message to one person the first goes
    SELECT DISTINCT w.id FROM wanted w JOIN once USING (message)
    JOIN history h ON h.person = w.person AND h.message = w.message AND h.id <> w.id
    WHERE abs(epoch(h.at) - epoch(w.wanted_at)) < {repeat} AND NOT h.waits AND (h.sent OR (h.at, h.id) < (w.planned_at, w.id))
)
, whys AS (
    SELECT w.id, 5 AS level, 'deceased' AS code, '' AS of, NULL AS ask, NULL AS instead FROM wanted w JOIN known USING (person)
        WHERE lower(deceased) NOT IN ('false', '0', 'no', '')
    UNION ALL SELECT w.id, 4, 'deceased', 'unconfirmed', NULL, NULL FROM wanted w JOIN known USING (person)
        WHERE deceased IS NULL AND perhaps_deceased
    UNION ALL SELECT id, 2, 'person', 'unknown', NULL, NULL FROM wanted JOIN strangers USING (person)
    UNION ALL SELECT id, 3, 'twice', '', NULL, NULL FROM twins
    UNION ALL SELECT id, 3, 'channel', 'not-offered', NULL, NULL FROM way WHERE NOT offered
    UNION ALL SELECT id, 5, 'consent', rule, NULL, NULL FROM way WHERE offered AND NOT allowed AND other IS NULL
    UNION ALL SELECT id, 3, 'address', 'unknown', NULL, NULL FROM way WHERE allowed AND NOT fits AND other IS NULL
    UNION ALL SELECT id, 1, 'channel', other, NULL, NULL FROM way WHERE NOT fits AND offered AND other IS NOT NULL
--? addresses
    UNION ALL SELECT id, CASE WHEN sure THEN 1 ELSE 2 END, 'address', CASE WHEN sure THEN 'changed' ELSE 'disputed' END,
        NULL, NULL FROM moved
--.
--? sensitive
    UNION ALL SELECT id, 3, 'address', 'unproven', NULL, notice FROM doors
        WHERE NOT CASE WHEN fits THEN same ELSE proven END
    UNION ALL SELECT id, 1, 'address', 'known', NULL, NULL FROM doors WHERE NOT fits AND proven
--.
    UNION ALL SELECT v.id, 3, 'assumption', v.test, NULL, NULL FROM verdicts v JOIN wanted w USING (id)
        JOIN relies r ON r.message = w.message AND r.test = v.test WHERE v.holds = false
    UNION ALL SELECT v.id, 2, CASE WHEN doubt IS NULL THEN 'unclear' ELSE 'doubt' END, coalesce(doubt, v.test), v.ask, NULL
        FROM verdicts v JOIN wanted w USING (id)
        JOIN relies r ON r.message = w.message AND r.test = v.test WHERE v.holds IS NULL
--? broken
    UNION ALL SELECT w.id, 2, 'unclear', b.problem, NULL, NULL FROM wanted w JOIN broken b USING (message)
--.
--? policies
    UNION ALL SELECT id, level, 'policy', policy, ask, instead FROM in_force WHERE level IS NOT NULL
--.
--? orders
    UNION ALL SELECT f.id, 3, 'before', f.policy, NULL, NULL FROM in_force f WHERE f.first_within IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM history h JOIN counts_as_first c ON c.message = h.message AND c.policy = f.policy
            WHERE h.person = f.person AND h.reached AND h.at <= f.wanted_at AND h.at > f.wanted_at - f.first_within)
--.
--? limits
    UNION ALL SELECT id, 3, CASE WHEN n >= times THEN 'often' ELSE 'waits' END, policy, NULL, NULL
        FROM rivals WHERE n_open >= times
--.
--? languages
    UNION ALL SELECT id, 1, 'language', tag, NULL, NULL FROM tongues WHERE tag IS NOT NULL
        AND planned IS NOT NULL AND planned <> lower(split_part(tag, '-', 1))
    UNION ALL SELECT id, 2, 'language', tongue, NULL, NULL FROM tongues WHERE tag IS NULL
--.
), summed AS (
    SELECT id, max(level) AS level, list(struct_pack(level := level, code := code, of := of)
            ORDER BY level DESC, code, of) AS why,
        arg_max(ask, level) FILTER (WHERE ask IS NOT NULL) AS ask,
        -- a neutral notice only where the address is all that stands in the way
        arg_max(instead, level) FILTER (WHERE instead IS NOT NULL AND (code <> 'address' OR NOT others)) AS instead,
        max(of) FILTER (WHERE code = 'channel' AND level = 1) AS to_channel,
        max(of) FILTER (WHERE code = 'language' AND level = 1) AS to_language,
        bool_or(code = 'address' AND level = 1) AS to_address
    FROM (SELECT *, bool_or(level >= 2 AND code <> 'address') OVER (PARTITION BY id) AS others FROM whys) GROUP BY id
)
SELECT w.id, w.person, w.message, w.channel AS planned_channel, w.wanted_at,
    coalesce(k.zone, k.zones) AS zone, coalesce(s.level, 0)::INTEGER AS level, s.why, s.ask,
    s.instead, s.to_channel, s.to_language, coalesce(s.to_address, false) AS to_address,
    list_filter([CASE WHEN coalesce(k.life_unknown, true) THEN 'life' END,
        CASE WHEN o.homeless OR NOT coalesce(h.sure, true) THEN 'address' END,
        CASE WHEN coalesce(k.tongue_unknown, true) THEN 'language' END,
        CASE WHEN k.zone IS NULL OR contains(k.zone, '|') THEN 'zone' END], lambda x: x IS NOT NULL) AS unchecked
FROM wanted w LEFT JOIN known k USING (person) LEFT JOIN summed s USING (id)
    LEFT JOIN (SELECT message, channel, NOT bool_or(housed OR signed_in) AS homeless FROM offers GROUP BY ALL) o
        ON o.message = w.message AND o.channel = w.channel
    LEFT JOIN homed h ON h.person = w.person AND h.channel = w.channel
ORDER BY w.id
