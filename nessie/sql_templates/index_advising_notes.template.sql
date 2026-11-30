/**
 * Copyright ©2025. The Regents of the University of California (Regents). All Rights Reserved.
 *
 * Permission to use, copy, modify, and distribute this software and its documentation
 * for educational, research, and not-for-profit purposes, without fee and without a
 * signed licensing agreement, is hereby granted, provided that the above copyright
 * notice, this paragraph and the following two paragraphs appear in all copies,
 * modifications, and distributions.
 *
 * Contact The Office of Technology Licensing, UC Berkeley, 2150 Shattuck Avenue,
 * Suite 510, Berkeley, CA 94720-1620, (510) 643-7201, otl@berkeley.edu,
 * http://ipira.berkeley.edu/industry-info for commercial licensing opportunities.
 *
 * IN NO EVENT SHALL REGENTS BE LIABLE TO ANY PARTY FOR DIRECT, INDIRECT, SPECIAL,
 * INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING LOST PROFITS, ARISING OUT OF
 * THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION, EVEN IF REGENTS HAS BEEN ADVISED
 * OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 * REGENTS SPECIFICALLY DISCLAIMS ANY WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE. THE
 * SOFTWARE AND ACCOMPANYING DOCUMENTATION, IF ANY, PROVIDED HEREUNDER IS PROVIDED
 * "AS IS". REGENTS HAS NO OBLIGATION TO PROVIDE MAINTENANCE, SUPPORT, UPDATES,
 * ENHANCEMENTS, OR MODIFICATIONS.
 */

CREATE SCHEMA IF NOT EXISTS {rds_schema_advising_notes};
GRANT USAGE ON SCHEMA {rds_schema_advising_notes} TO {rds_app_boa_user};
ALTER DEFAULT PRIVILEGES IN SCHEMA {rds_schema_advising_notes} GRANT SELECT ON TABLES TO {rds_app_boa_user};

CREATE SCHEMA IF NOT EXISTS {rds_schema_advising_appointments};
GRANT USAGE ON SCHEMA {rds_schema_advising_appointments} TO {rds_app_boa_user};
ALTER DEFAULT PRIVILEGES IN SCHEMA {rds_schema_advising_appointments} GRANT SELECT ON TABLES TO {rds_app_boa_user};

BEGIN TRANSACTION;

DROP TABLE IF EXISTS {rds_schema_advising_notes}.advising_note_authors CASCADE;

CREATE TABLE {rds_schema_advising_notes}.advising_note_authors
(
    uid VARCHAR NOT NULL,
    sid VARCHAR,
    first_name VARCHAR NOT NULL,
    last_name VARCHAR NOT NULL,
    campus_email VARCHAR,
    PRIMARY KEY (uid)
);

CREATE INDEX IF NOT EXISTS advising_note_authors_uid_idx ON {rds_schema_advising_notes}.advising_note_authors (uid);
CREATE INDEX IF NOT EXISTS advising_note_authors_sid_idx ON {rds_schema_advising_notes}.advising_note_authors (sid);
CREATE INDEX IF NOT EXISTS advising_note_authors_campus_email_idx ON {rds_schema_advising_notes}.advising_note_authors (campus_email);

INSERT INTO {rds_schema_advising_notes}.advising_note_authors (
  SELECT DISTINCT uid, MAX(sid) AS sid, first_name, last_name, MAX(campus_email) AS campus_email FROM (
    SELECT DISTINCT uid, sid, first_name, last_name, campus_email
      FROM {rds_schema_sis_advising_notes}.advisors
    UNION
    SELECT DISTINCT ba.ldap_uid as uid, ba.sid, ba.first_name, ba.last_name, ba.email_address AS campus_email
      FROM {rds_schema_asc}.advising_notes an
      JOIN {rds_schema_sis_internal}.basic_attributes ba ON an.advisor_uid = ba.ldap_uid
    UNION
    SELECT DISTINCT ba.ldap_uid as uid, ba.sid, ba.first_name, ba.last_name, ba.email_address AS campus_email
      FROM {rds_schema_e_i}.advising_notes an
      JOIN {rds_schema_sis_internal}.basic_attributes ba ON an.advisor_uid = ba.ldap_uid
    UNION
    SELECT DISTINCT ba.ldap_uid as uid, ba.sid, ba.first_name, ba.last_name, ba.email_address AS campus_email
      FROM {rds_schema_eop}.advising_notes an
      JOIN {rds_schema_sis_internal}.basic_attributes ba ON an.advisor_uid = ba.ldap_uid
    UNION
    SELECT DISTINCT ba.ldap_uid as uid, ba.sid, ba.first_name, ba.last_name, ba.email_address AS campus_email
      FROM {rds_schema_history_dept}.advising_notes an
      JOIN {rds_schema_sis_internal}.basic_attributes ba ON an.advisor_uid = ba.ldap_uid
    UNION
    SELECT DISTINCT ba.ldap_uid as uid, ba.sid, ba.first_name, ba.last_name, ba.email_address AS campus_email
      FROM {rds_schema_data_science}.advising_notes an
      JOIN {rds_schema_sis_internal}.basic_attributes ba ON an.advisor_email = ba.email_address
     WHERE advisor_email IS NOT NULL
  ) a
  GROUP BY uid, first_name, last_name
);

--

DROP TABLE IF EXISTS {rds_schema_advising_notes}.advising_note_author_names CASCADE;

CREATE TABLE {rds_schema_advising_notes}.advising_note_author_names
(
    uid VARCHAR NOT NULL,
    name VARCHAR NOT NULL,
    PRIMARY KEY (uid, name)
);

CREATE INDEX IF NOT EXISTS advising_note_author_names_name_idx
ON {rds_schema_advising_notes}.advising_note_author_names (name);

INSERT INTO {rds_schema_advising_notes}.advising_note_author_names (
    SELECT DISTINCT uid, unnest(string_to_array(
        regexp_replace(upper(first_name), '[^\w ]', '', 'g'),
        ' '
    )) AS name FROM {rds_schema_advising_notes}.advising_note_authors
    UNION
    SELECT DISTINCT uid, unnest(string_to_array(
        regexp_replace(upper(last_name), '[^\w ]', '', 'g'),
        ' '
    )) AS name FROM {rds_schema_advising_notes}.advising_note_authors
);

--

DROP TABLE IF EXISTS {rds_schema_advising_notes}.advising_notes CASCADE;

CREATE TABLE {rds_schema_advising_notes}.advising_notes AS (
SELECT sis.sid AS student_sid, sis.id, sis.note_body, sis.advisor_sid,
       sisa.uid AS advisor_uid, sisa.first_name AS advisor_first_name, sisa.last_name AS advisor_last_name,
       sis.note_category, sis.note_subcategory, FALSE AS is_private, sis.created_by, sis.created_at, sis.updated_at
FROM {rds_schema_sis_advising_notes}.advising_notes sis
-- BOA no longer looks advisors up in LDAP when parsing search results, so fill in advisor name and UID here. The author
-- index is keyed by UID, and a SID could in theory map to more than one; pick one deterministically to avoid duplicating notes.
LEFT JOIN (
  SELECT DISTINCT ON (sid) sid, uid, first_name, last_name
  FROM {rds_schema_advising_notes}.advising_note_authors
  WHERE sid IS NOT NULL
  ORDER BY sid, uid
) sisa ON sis.advisor_sid = sisa.sid
UNION
SELECT ascn.sid AS student_sid, ascn.id,
       COALESCE(ascn.subject, '') || ' ' || COALESCE(ascn.body, '') AS note_body,
       NULL AS advisor_sid, ascn.advisor_uid, ascn.advisor_first_name, ascn.advisor_last_name,
       NULL AS note_category, NULL AS note_subcategory, FALSE AS is_private, NULL AS created_by,
       ascn.created_at, ascn.updated_at
FROM {rds_schema_asc}.advising_notes ascn
UNION
SELECT dsn.sid AS student_sid, dsn.id, dsn.body AS note_body, dsna.sid AS advisor_sid, dsna.uid AS advisor_uid, dsna.first_name AS advisor_first_name,
       dsna.last_name AS advisor_last_name, NULL AS note_category, NULL AS note_subcategory, FALSE AS is_private,
       NULL AS created_by, dsn.created_at, dsn.created_at AS updated_at
FROM {rds_schema_data_science}.advising_notes dsn
LEFT JOIN {rds_schema_advising_notes}.advising_note_authors dsna ON dsn.advisor_email = dsna.campus_email
UNION
SELECT ein.sid AS student_sid, ein.id, NULL AS note_body, NULL AS advisor_sid, ein.advisor_uid, ein.advisor_first_name, ein.advisor_last_name,
       NULL AS note_category, NULL AS note_subcategory, FALSE AS is_private, NULL AS created_by, ein.created_at, ein.updated_at
FROM {rds_schema_e_i}.advising_notes ein
UNION
SELECT eop.sid AS student_sid, eop.id, eop.note AS note_body, NULL AS advisor_sid, eop.advisor_uid AS advisor_uid,
       advisor_first_name, advisor_last_name, NULL AS note_category, NULL AS note_subcategory,
       CASE
          WHEN eop.privacy_permissions IS NOT NULL THEN TRUE
          ELSE FALSE
       END AS is_private, eop.advisor_uid AS created_by, eop.created_at, eop.created_at AS updated_at
FROM {rds_schema_eop}.advising_notes eop
UNION
SELECT hist.sid AS student_sid, hist.id, hist.note AS note_body, NULL AS advisor_sid, hist.advisor_uid AS advisor_uid,
       NULL AS advisor_first_name, NULL AS advisor_last_name, NULL AS note_category, NULL AS note_subcategory,
       FALSE AS is_private, hist.advisor_uid AS created_by, hist.created_at, hist.created_at AS updated_at
FROM {rds_schema_history_dept}.advising_notes hist
);

CREATE INDEX idx_advising_notes_id ON {rds_schema_advising_notes}.advising_notes(id);
CREATE INDEX idx_advising_notes_sid ON {rds_schema_advising_notes}.advising_notes(student_sid);
CREATE INDEX idx_advising_notes_advisor_sid ON {rds_schema_advising_notes}.advising_notes(advisor_sid);
CREATE INDEX idx_advising_notes_advisor_uid ON {rds_schema_advising_notes}.advising_notes(advisor_uid);
CREATE INDEX idx_advising_notes_created_at ON {rds_schema_advising_notes}.advising_notes(created_at);
CREATE INDEX idx_advising_notes_created_by ON {rds_schema_advising_notes}.advising_notes(created_by);
CREATE INDEX idx_advising_notes_updated_at ON {rds_schema_advising_notes}.advising_notes(updated_at);

--

DROP MATERIALIZED VIEW IF EXISTS {rds_schema_advising_notes}.advising_notes_search_index CASCADE;

CREATE MATERIALIZED VIEW {rds_schema_advising_notes}.advising_notes_search_index AS (
  SELECT id, raw_text, fts_index, age_days FROM {rds_schema_asc}.advising_notes_search_index
  UNION SELECT id, raw_text, fts_index, age_days FROM {rds_schema_data_science}.advising_notes_search_index
  UNION SELECT id, raw_text, fts_index, age_days FROM {rds_schema_e_i}.advising_notes_search_index
  UNION SELECT id, raw_text, fts_index, age_days FROM {rds_schema_eop}.advising_notes_search_index
  UNION SELECT id, raw_text, fts_index, age_days FROM {rds_schema_history_dept}.advising_notes_search_index
  UNION SELECT id, raw_text, fts_index, age_days FROM {rds_schema_sis_advising_notes}.advising_notes_search_index
);

CREATE INDEX idx_advising_notes_ft_search
ON {rds_schema_advising_notes}.advising_notes_search_index
USING gin(fts_index);

CREATE UNIQUE INDEX idx_advising_notes_search_index_pkey
  ON {rds_schema_advising_notes}.advising_notes_search_index(id text_ops);


--

DROP TABLE IF EXISTS {rds_schema_advising_appointments}.ycbm_advising_appointments CASCADE;

CREATE TABLE {rds_schema_advising_appointments}.ycbm_advising_appointments (
  id VARCHAR NOT NULL,
  student_uid VARCHAR,
  student_sid VARCHAR,
  title VARCHAR,
  starts_at TIMESTAMP WITH TIME ZONE,
  ends_at TIMESTAMP WITH TIME ZONE,
  cancelled BOOLEAN,
  cancellation_reason TEXT,
  advisor_name VARCHAR,
  advisor_email VARCHAR,
  appointment_type VARCHAR,
  details VARCHAR,
  PRIMARY KEY (id)
);

INSERT INTO {rds_schema_advising_appointments}.ycbm_advising_appointments (
  SELECT *
  FROM dblink('{rds_dblink_to_redshift}',$REDSHIFT$
    SELECT
      b.id,
      b.ldap_uid AS student_uid,
      b.ycbm_sid AS student_sid,
      b.title,
      b.starts_at,
      b.ends_at,
      b.cancelled,
      b.cancellation_reason,
      b.advisor_name,
      b.advisor_email,
      b.q5 AS appointment_type,
      b.q6 AS details
    FROM {redshift_schema_ycbm_internal}.bookings b
    JOIN (SELECT b2.id, MAX(b2.imported_at) AS imported_at FROM ycbm_data.bookings b2 GROUP BY b2.id) latest
      ON b.id = latest.id and b.imported_at = latest.imported_at
    ORDER BY starts_at DESC
  $REDSHIFT$)
  AS redshift_appointments (
    id VARCHAR,
    student_uid VARCHAR,
    student_sid VARCHAR,
    title VARCHAR,
    starts_at TIMESTAMP WITH TIME ZONE,
    ends_at TIMESTAMP WITH TIME ZONE,
    cancelled BOOLEAN,
    cancellation_reason TEXT,
    advisor_name VARCHAR,
    advisor_email VARCHAR,
    appointment_type VARCHAR,
    details VARCHAR
  )
);

CREATE INDEX idx_ycbm_advising_appointments_student_sid ON {rds_schema_advising_appointments}.ycbm_advising_appointments(student_sid);
CREATE INDEX idx_ycbm_advising_appointments_starts_at ON {rds_schema_advising_appointments}.ycbm_advising_appointments(starts_at);

--

DROP TABLE IF EXISTS {rds_schema_advising_appointments}.calendly_advising_appointments CASCADE;

CREATE TABLE {rds_schema_advising_appointments}.calendly_advising_appointments (
  id VARCHAR NOT NULL,
  canceled_at TIMESTAMP WITH TIME ZONE,
  canceled_by VARCHAR,
  cancellation_reason TEXT,
  end_time TIMESTAMP WITH TIME ZONE,
  host_name VARCHAR,
  host_sid VARCHAR,
  host_uid VARCHAR,
  is_rescheduled BOOLEAN,
  is_student_no_show BOOLEAN,
  meeting_notes_html TEXT,
  meeting_notes_plain TEXT,
  questions_and_answers TEXT,
  start_time TIMESTAMP WITH TIME ZONE,
  student_email VARCHAR,
  student_sid VARCHAR,
  student_uid VARCHAR,
  title VARCHAR,
  created_at TIMESTAMP WITH TIME ZONE,
  updated_at TIMESTAMP WITH TIME ZONE,
  PRIMARY KEY (id)
);

INSERT INTO {rds_schema_advising_appointments}.calendly_advising_appointments (
  SELECT *
  FROM dblink('{rds_dblink_to_redshift}',$REDSHIFT$
    SELECT
      e.id,
      e.canceled_at,
      e.canceled_by,
      e.cancellation_reason,
      e.end_time,
      e.host_name,
      e.host_sid,
      e.host_uid,
      e.is_rescheduled,
      e.is_student_no_show,
      e.meeting_notes_html,
      e.meeting_notes_plain,
      e.questions_and_answers,
      e.start_time,
      e.student_email,
      s.sid AS student_sid,
      s.ldap_uid AS student_uid,
      e.title,
      e.created_at,
      e.updated_at
    FROM {redshift_schema_calendly_internal}.events e
    JOIN (SELECT email_address, sid, ldap_uid FROM (
      SELECT
          email_address,
          sid,
          ldap_uid,
          ROW_NUMBER() OVER (
              PARTITION BY email_address
              ORDER BY sid DESC
          ) AS rn
        FROM edl_sis_data.basic_attributes
      ) ranked
      WHERE rn = 1) s ON LOWER(s.email_address) = LOWER(e.student_email)
    JOIN (SELECT e2.id, MAX(e2.imported_at) AS imported_at FROM {redshift_schema_calendly_internal}.events e2 GROUP BY e2.id) latest
      ON e.id = latest.id and e.imported_at = latest.imported_at
    ORDER BY start_time DESC
  $REDSHIFT$)
  AS redshift_appointments (
      id VARCHAR,
      canceled_at TIMESTAMP WITH TIME ZONE,
      canceled_by VARCHAR,
      cancellation_reason TEXT,
      end_time TIMESTAMP WITH TIME ZONE,
      host_name VARCHAR,
      host_sid VARCHAR,
      host_uid VARCHAR,
      is_rescheduled BOOLEAN,
      is_student_no_show BOOLEAN,
      meeting_notes_html TEXT,
      meeting_notes_plain TEXT,
      questions_and_answers TEXT,
      start_time TIMESTAMP WITH TIME ZONE,
      student_email VARCHAR,
      student_sid VARCHAR,
      student_uid VARCHAR,
      title VARCHAR,
      created_at TIMESTAMP WITH TIME ZONE,
      updated_at TIMESTAMP WITH TIME ZONE
  )
);

CREATE INDEX idx_calendly_advising_appointments_student_sid ON {rds_schema_advising_appointments}.calendly_advising_appointments(student_sid);
CREATE INDEX idx_calendly_advising_appointments_starts_at ON {rds_schema_advising_appointments}.ycbm_advising_appointments(starts_at);

--

DROP TABLE IF EXISTS {rds_schema_advising_appointments}.advising_appointments CASCADE;

CREATE TABLE {rds_schema_advising_appointments}.advising_appointments AS (
  SELECT DISTINCT on (aa.id)
    aa.id,
    students.ldap_uid AS student_uid,
    aa.sid AS student_sid,
    advisors.ldap_uid AS advisor_uid,
    aa.advisor_sid,
    advisors.first_name || ' ' || advisors.last_name AS advisor_name,
    aa.note_subcategory AS subject,
    COALESCE(NULLIF(aa.note_body, ' '), aa.note_category) AS body,
    aa.created_by,
    aa.created_at,
    aa.updated_at
  FROM {rds_schema_sis_advising_notes}.advising_appointments aa
  LEFT JOIN {rds_schema_sis_internal}.basic_attributes advisors
    ON aa.advisor_sid = advisors.sid
  LEFT JOIN {rds_schema_sis_internal}.basic_attributes students
    ON aa.sid = students.sid
  UNION
  SELECT DISTINCT on (aa.id)
    aa.id,
    COALESCE(aa.student_uid, students.ldap_uid) AS student_uid,
    COALESCE(aa.student_sid, students.sid) AS student_sid,
    advisors.ldap_uid AS advisor_uid,
    advisors.sid AS advisor_sid,
    aa.advisor_name,
    aa.title AS subject,
    aa.details AS body,
    'YCBM' AS created_by,
    aa.starts_at AS created_at,
    NULL AS updated_at
  FROM {rds_schema_advising_appointments}.ycbm_advising_appointments aa
  LEFT JOIN {rds_schema_sis_internal}.basic_attributes advisors
    ON aa.advisor_email = advisors.email_address
  LEFT JOIN {rds_schema_sis_internal}.basic_attributes students
    ON (aa.student_uid = students.ldap_uid OR aa.student_sid = students.sid)
  UNION
  SELECT DISTINCT on (aa.id)
    aa.id,
    aa.student_uid,
    students.sid AS student_sid,
    advisors.ldap_uid AS advisor_uid,
    advisors.sid AS advisor_sid,
    aa.host_name AS advisor_name,
    aa.title AS subject,
    aa.meeting_notes_plain AS body,
    'Calendly' AS created_by,
    aa.created_at,
    aa.updated_at
  FROM {rds_schema_advising_appointments}.calendly_advising_appointments aa
  LEFT JOIN {rds_schema_sis_internal}.basic_attributes advisors
    ON (aa.host_uid = advisors.ldap_uid OR aa.host_sid = advisors.sid)
  LEFT JOIN {rds_schema_sis_internal}.basic_attributes students
    ON (aa.student_uid = students.ldap_uid)
);

CREATE INDEX advising_appointments_id_idx ON {rds_schema_advising_appointments}.advising_appointments (id);
CREATE INDEX advising_appointments_student_uid_idx ON {rds_schema_advising_appointments}.advising_appointments (student_uid);
CREATE INDEX advising_appointments_student_sid_idx ON {rds_schema_advising_appointments}.advising_appointments (student_sid);
CREATE INDEX advising_appointments_advisor_uid_idx ON {rds_schema_advising_appointments}.advising_appointments (advisor_uid);
CREATE INDEX advising_appointments_advisor_sid_idx ON {rds_schema_advising_appointments}.advising_appointments (advisor_sid);
CREATE INDEX advising_appointments_created_at_idx ON {rds_schema_advising_appointments}.advising_appointments (created_at);

--

DROP TABLE IF EXISTS {rds_schema_advising_appointments}.advising_appointments_search_index CASCADE;

CREATE TABLE {rds_schema_advising_appointments}.advising_appointments_search_index AS (
  SELECT id, raw_text, fts_index, age_days FROM {rds_schema_sis_advising_notes}.advising_appointments_search_index
   UNION
  SELECT
      id,
      COALESCE(meeting_notes_plain, '') || ' ' || COALESCE(title, '') AS raw_text,
      to_tsvector('english', COALESCE(meeting_notes_plain, '') || ' ' || COALESCE(title, '')) AS fts_index,
      GREATEST(EXTRACT(EPOCH FROM (now() - created_at)), 0) / 86400.0 AS age_days
    FROM {rds_schema_advising_appointments}.calendly_advising_appointments
   UNION
  SELECT
      id,
      COALESCE(details, '') || ' ' || COALESCE(title, '') AS raw_text,
      to_tsvector('english', COALESCE(details, '') || ' ' || COALESCE(title, '')) AS fts_index,
      GREATEST(EXTRACT(EPOCH FROM (now() - starts_at)), 0) / 86400.0 AS age_days
    FROM {rds_schema_advising_appointments}.ycbm_advising_appointments
);

CREATE INDEX idx_advising_appointments_ft_search
ON {rds_schema_advising_appointments}.advising_appointments_search_index
USING gin(fts_index);

CREATE UNIQUE INDEX idx_advising_appointments_search_index_pkey
  ON {rds_schema_advising_appointments}.advising_appointments_search_index(id text_ops);


COMMIT TRANSACTION;
