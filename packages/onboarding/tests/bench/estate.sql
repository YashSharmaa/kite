-- source: fleet
CREATE TABLE customer AS SELECT i AS customer_id, ['Ana','Ben','Carla','Dario','Eva','Finn','Greta','Hugo'][1 + i % 8] AS first_name,
  ['Abel','Brandt','Costa','Duran','Engel','Fabre','Gallo'][1 + i % 7] AS last_name,
  CAST(current_date - INTERVAL (18 + i % 60) YEAR - INTERVAL (i % 300) DAY AS DATE) AS birth_date, ['Porto','Ulm','Lyon','Graz'][1 + i % 4] AS city,
  ['en','de','es'][1 + i % 3] AS preferred_language, CAST(current_date + (i * 37 % 900 - 200) * INTERVAL 1 DAY AS DATE) AS licence_expires
  FROM range(1, 241) t(i);
CREATE TABLE vehicle AS SELECT 'V-' || lpad(i::VARCHAR, 4, '0') AS vehicle_id, 'P ' || (1000 + i * 7) AS plate, ['van','truck','car','car'][1 + i % 4] AS vehicle_class,
  5000 + i * 1931 % 190000 AS mileage_km, i % 5 <> 0 AS inspected, i % 7 = 0 AS brakes_replaced, ['available','in repair','retired'][CASE WHEN i % 9 = 0 THEN 3 WHEN i % 6 = 0 THEN 2 ELSE 1 END] AS status,
  CAST(current_date - (i * 11 % 700) * INTERVAL 1 DAY AS DATE) AS last_service_date FROM range(1, 161) t(i);
CREATE TABLE rental AS SELECT 'R-' || lpad(i::VARCHAR, 5, '0') AS rental_id, 'V-' || lpad((1 + i * 7 % 150)::VARCHAR, 4, '0') AS vehicle_id, 1 + i * 13 % 200 AS customer_id,
  CAST(current_date - (i % 800) * INTERVAL 1 DAY AS DATE) AS start_date,
  CASE WHEN i % 800 < 20 AND i % 3 = 0 THEN NULL ELSE CAST(current_date - (i % 800) * INTERVAL 1 DAY + (1 + i % 12) * INTERVAL 1 DAY AS DATE) END AS end_date,
  30.0 + i % 90 AS daily_rate, 100.0 * (1 + i % 9) AS deposit_amount, ['returned','returned','breakdown','distance limit'][1 + i % 4] AS end_reason FROM range(1, 2401) t(i);
ALTER TABLE customer ADD PRIMARY KEY (customer_id);
ALTER TABLE vehicle ADD PRIMARY KEY (vehicle_id);
ALTER TABLE rental ADD PRIMARY KEY (rental_id);
-- source: plant
CREATE TABLE machine AS SELECT 'M' || lpad(i::VARCHAR, 3, '0') AS machine_id, 'Press ' || i AS machine_name, ['A','B','C'][1 + i % 3] AS production_line,
  CAST(current_date - (200 + i * 61 % 4000) * INTERVAL 1 DAY AS DATE) AS commissioned_on, CASE WHEN i % 11 = 0 THEN CAST(current_date - i * INTERVAL 1 DAY AS DATE) END AS decommissioned_on FROM range(1, 91) t(i);
CREATE TABLE technician AS SELECT i AS technician_id, ['Ivo','Jana','Kai','Lea','Mia'][1 + i % 5] AS first_name, ['Moser','Novak','Ortiz','Pohl'][1 + i % 4] AS last_name,
  ['electrical','mechanical','hydraulic'][1 + i % 3] AS trade, CAST(current_date - (i * 97 % 3000) * INTERVAL 1 DAY AS DATE) AS hired_on FROM range(1, 41) t(i);
CREATE TABLE work_order AS SELECT 70000 + i AS work_order_id, 'M' || lpad((1 + i * 17 % 80)::VARCHAR, 3, '0') AS machine_id, 1 + i * 7 % 36 AS technician_id,
  CAST(current_date - (i % 500) * INTERVAL 1 DAY AS DATE) AS opened_on, CASE WHEN i % 500 < 60 AND i % 4 <> 0 THEN NULL ELSE least(current_date, CAST(current_date - (i % 500) * INTERVAL 1 DAY + (i % 25) * INTERVAL 1 DAY AS DATE)) END AS closed_on,
  ['low','normal','high','urgent'][1 + i % 4] AS priority, ['preventive','corrective','inspection'][1 + i % 3] AS order_type, i % 40 * 12.5 AS cost FROM range(1, 1501) t(i);
CREATE TABLE downtime AS SELECT i AS downtime_id, 'M' || lpad((1 + i * 5 % 70)::VARCHAR, 3, '0') AS machine_id, current_date::TIMESTAMP - (i * 9 % 8000) * INTERVAL 1 HOUR AS started_at, 5 + i * 13 % 400 AS minutes,
  ['jam','power loss','sensor fault','planned stop'][1 + i % 4] AS cause FROM range(1, 901) t(i);
ALTER TABLE machine ADD PRIMARY KEY (machine_id);
ALTER TABLE technician ADD PRIMARY KEY (technician_id);
ALTER TABLE work_order ADD PRIMARY KEY (work_order_id);
ALTER TABLE downtime ADD PRIMARY KEY (downtime_id);
-- source: hr
CREATE TABLE DEPARTMENT AS SELECT i AS DEPT_ID, ['Finance','Logistics','Sales','Legal','Research','Support'][i] AS DEPT_NAME FROM range(1, 7) t(i);
CREATE TABLE EMPLOYEE AS SELECT 'E' || (5000 + i) AS EMP_ID, ['Nils','Olga','Pia','Rosa','Sven','Tina'][1 + i % 6] AS FIRST_NAME, ['Quint','Reyes','Sato','Thoma','Urban'][1 + i % 5] AS LAST_NAME,
  1 + i % 6 AS DEPT_ID, ['F','M'][1 + i % 2] AS GENDER, CAST(current_date - (i * 41 % 5000) * INTERVAL 1 DAY AS DATE) AS HIRE_DT,
  CASE WHEN i % 8 = 0 THEN CAST(current_date - (i % 300) * INTERVAL 1 DAY AS DATE) END AS TERM_DT, ['FT','PT','CT'][1 + i % 3] AS EMP_TYPE_CD, 30000 + i * 977 % 90000 AS ANNUAL_SALARY FROM range(1, 301) t(i);
CREATE TABLE REF_EMP_TYPE AS SELECT * FROM (VALUES ('FT', 'full time'), ('PT', 'part time'), ('CT', 'contractor')) v(EMP_TYPE_CD, DESCR);
CREATE TABLE LEAVE_REQUEST AS SELECT 'L' || (100000 + i) AS LEAVE_ID, 'E' || (5000 + 1 + i * 11 % 280) AS EMP_ID, CAST(current_date - (i % 400 - 40) * INTERVAL 1 DAY AS DATE) AS FROM_DT,
  CAST(current_date - (i % 400 - 40) * INTERVAL 1 DAY + (1 + i % 15) * INTERVAL 1 DAY AS DATE) AS TO_DT, ['VAC','SICK','PAR'][1 + i % 3] AS LEAVE_TYPE_CD, ['A','R','P'][CASE WHEN i % 10 = 0 THEN 2 WHEN i % 7 = 0 THEN 3 ELSE 1 END] AS STS_CD FROM range(1, 1201) t(i);
CREATE TABLE REF_LEAVE_TYPE AS SELECT * FROM (VALUES ('VAC', 'vacation'), ('SICK', 'sick leave'), ('PAR', 'parental leave')) v(LEAVE_TYPE_CD, DESCR);
CREATE TABLE REF_STS AS SELECT * FROM (VALUES ('A', 'approved'), ('R', 'rejected'), ('P', 'pending')) v(STS_CD, DESCR);
ALTER TABLE DEPARTMENT ADD PRIMARY KEY (DEPT_ID);
ALTER TABLE EMPLOYEE ADD PRIMARY KEY (EMP_ID);
ALTER TABLE LEAVE_REQUEST ADD PRIMARY KEY (LEAVE_ID);
-- source: clinic
CREATE TABLE patient AS SELECT 'PT' || (20000 + i) AS patient_id, ['Uma','Vito','Wanda','Xaver','Yara','Zeno'][1 + i % 6] AS first_name, ['Adler','Bauer','Cano','Diaz','Egger'][1 + i % 5] AS last_name,
  CAST(current_date - INTERVAL (i % 95) YEAR - INTERVAL (i % 200) DAY AS DATE) AS date_of_birth, ['female','male'][1 + i // 2 % 2] AS sex, ['German','Spanish','English'][1 + i % 3] AS preferred_language FROM range(1, 401) t(i);
CREATE TABLE appointment AS SELECT 900000 + i AS appointment_id, 'PT' || (20001 + i * 17 % 380) AS patient_id, current_date::TIMESTAMP + (i % 420 - 360) * INTERVAL 1 DAY + (8 + i % 9) * INTERVAL 1 HOUR AS scheduled_start,
  CASE WHEN i % 420 > 360 THEN ['booked','cancelled'][1 + (i % 6 = 0)::INT] ELSE ['completed','cancelled','no show'][CASE WHEN i % 9 = 0 THEN 2 WHEN i % 13 = 0 THEN 3 ELSE 1 END] END AS status,
  ['video','in person'][1 + i // 3 % 2] AS visit_type FROM range(1, 2601) t(i);
CREATE TABLE prescription AS SELECT 'RX' || i AS prescription_id, 'PT' || (20001 + i * 23 % 350) AS patient_id, ['metformin','lisinopril','warfarin','atorvastatin','amoxicillin'][1 + i % 5] AS drug_name,
  CAST(current_date - (i * 3 % 900) * INTERVAL 1 DAY AS DATE) AS prescribed_on, CASE WHEN i % 3 = 0 THEN CAST(current_date - (i * 3 % 900) * INTERVAL 1 DAY + (i * 3 % 900 / 2) * INTERVAL 1 DAY AS DATE) END AS stopped_on, i % 6 AS refills_left FROM range(1, 1801) t(i);
CREATE TABLE lab_result AS SELECT i AS result_id, 'PT' || (20001 + i * 29 % 360) AS patient_id, ['HbA1c','INR','LDL cholesterol','creatinine'][1 + i % 4] AS test_name, round(1.0 + i * 7 % 130 / 10.0, 1) AS result_value,
  ['%','ratio','mg/dL','mg/dL'][1 + i % 4] AS unit, CAST(current_date - (i % 720) * INTERVAL 1 DAY AS DATE) AS collected_on, i % 11 = 0 AS abnormal FROM range(1, 3001) t(i);
ALTER TABLE patient ADD PRIMARY KEY (patient_id);
ALTER TABLE appointment ADD PRIMARY KEY (appointment_id);
ALTER TABLE prescription ADD PRIMARY KEY (prescription_id);
ALTER TABLE lab_result ADD PRIMARY KEY (result_id);
-- source: trade
CREATE TABLE client AS SELECT 'C' || (300 + i) AS client_id, ['Nordlicht','Alba','Cobre','Delta','Estrela'][1 + i % 5] || ' ' || i || [' GmbH',' SA',' Ltd'][1 + i % 3] AS company_name, ['retail','wholesale','public sector'][1 + i % 3] AS segment,
  ['DE','ES','PT','AT'][1 + i % 4] AS country, 5000.0 * (1 + i % 12) AS credit_limit, CAST(current_date - (i * 53 % 3000) * INTERVAL 1 DAY AS DATE) AS client_since, i % 17 = 0 AS blocked FROM range(1, 201) t(i);
CREATE TABLE product AS SELECT 'SKU-' || (1000 + i) AS sku, 'Item ' || i AS product_name, ['tools','paint','lighting','garden'][1 + i % 4] AS category, 4.5 + i % 80 AS list_price, i * 37 % 120 AS units_in_stock, 20 AS reorder_level, i % 13 = 0 AS discontinued FROM range(1, 121) t(i);
CREATE TABLE sales_order AS SELECT 'SO' || (40000 + i) AS order_no, 'C' || (301 + i * 7 % 180) AS client_id, CAST(current_date - (i % 600) * INTERVAL 1 DAY AS DATE) AS ordered_on,
  CASE WHEN i % 600 < 15 OR i % 31 = 0 THEN NULL ELSE least(current_date, CAST(current_date - (i % 600) * INTERVAL 1 DAY + (2 + i % 14) * INTERVAL 1 DAY AS DATE)) END AS shipped_on, ['new','shipped','cancelled'][CASE WHEN i % 600 < 15 OR i % 31 = 0 THEN 1 WHEN i % 23 = 0 THEN 3 ELSE 2 END] AS order_status, 50.0 + i * 31 % 4000 AS order_total FROM range(1, 2001) t(i);
CREATE TABLE order_line AS SELECT i AS line_id, 'SO' || (40000 + 1 + i % 2000) AS order_no, 'SKU-' || (1001 + i * 11 % 110) AS sku, 1 + i % 9 AS quantity FROM range(1, 5001) t(i);
CREATE TABLE complaint AS SELECT 'K' || i AS complaint_id, 'C' || (301 + i * 13 % 160) AS client_id, CAST(current_date - (i % 300) * INTERVAL 1 DAY AS DATE) AS received_on, CASE WHEN i % 4 <> 0 THEN least(current_date, CAST(current_date - (i % 300) * INTERVAL 1 DAY + (i % 20) * INTERVAL 1 DAY AS DATE)) END AS resolved_on, ['late delivery','damaged goods','wrong item'][1 + i % 5 % 3] AS topic FROM range(1, 401) t(i);
ALTER TABLE client ADD PRIMARY KEY (client_id);
ALTER TABLE product ADD PRIMARY KEY (sku);
ALTER TABLE sales_order ADD PRIMARY KEY (order_no);
ALTER TABLE order_line ADD PRIMARY KEY (line_id);
ALTER TABLE complaint ADD PRIMARY KEY (complaint_id);
-- source: cover
CREATE TABLE policyholder AS SELECT 80000 + i AS holder_id, ['Aldo','Bea','Curt','Dora','Emil'][1 + i % 5] AS first_name, ['Funk','Garcia','Hahn','Iglesias'][1 + i % 4] AS last_name, CAST(current_date - INTERVAL (20 + i % 60) YEAR AS DATE) AS birth_date, i % 4 = 0 AS smoker, ['north','south','east'][1 + i % 3] AS region FROM range(1, 261) t(i);
CREATE TABLE policy AS SELECT 'POL' || (600000 + i) AS policy_no, 80001 + i * 3 % 250 AS holder_id, ['home','motor','travel','life'][1 + i % 4] AS product_line, CAST(current_date - (i * 7 % 1400) * INTERVAL 1 DAY AS DATE) AS effective_date,
  CAST(current_date - (i * 7 % 1400) * INTERVAL 1 DAY + (365 * (1 + i % 4)) * INTERVAL 1 DAY AS DATE) AS expiry_date, 120.0 + i * 17 % 1900 AS annual_premium, CASE WHEN i % 19 = 0 THEN 'lapsed' WHEN i % 1400 * 7 % 1400 > 365 * (1 + i % 4) THEN 'expired' ELSE 'in force' END AS policy_status FROM range(1, 901) t(i);
CREATE TABLE claim AS SELECT 'CL' || (10000 + i) AS claim_no, 'POL' || (600001 + i * 7 % 860) AS policy_no, CAST(current_date - (i % 700) * INTERVAL 1 DAY AS DATE) AS reported_on, CASE WHEN i % 5 <> 0 THEN least(current_date, CAST(current_date - (i % 700) * INTERVAL 1 DAY + (i % 60) * INTERVAL 1 DAY AS DATE)) END AS settled_on,
  ['water damage','theft','collision','storm'][1 + i % 4] AS cause_of_loss, CASE WHEN i % 5 <> 0 THEN 100.0 + i * 43 % 9000 END AS amount_paid, i % 29 = 0 AS fraud_suspected, CASE WHEN i % 5 = 0 THEN 'open' WHEN i % 11 = 0 THEN 'rejected' ELSE 'settled' END AS claim_status FROM range(1, 1301) t(i);
ALTER TABLE policyholder ADD PRIMARY KEY (holder_id);
ALTER TABLE policy ADD PRIMARY KEY (policy_no);
ALTER TABLE claim ADD PRIMARY KEY (claim_no);
