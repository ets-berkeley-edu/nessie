"""
Copyright ©2025. The Regents of the University of California (Regents). All Rights Reserved.

Permission to use, copy, modify, and distribute this software and its documentation
for educational, research, and not-for-profit purposes, without fee and without a
signed licensing agreement, is hereby granted, provided that the above copyright
notice, this paragraph and the following two paragraphs appear in all copies,
modifications, and distributions.

Contact The Office of Technology Licensing, UC Berkeley, 2150 Shattuck Avenue,
Suite 510, Berkeley, CA 94720-1620, (510) 643-7201, otl@berkeley.edu,
http://ipira.berkeley.edu/industry-info for commercial licensing opportunities.

IN NO EVENT SHALL REGENTS BE LIABLE TO ANY PARTY FOR DIRECT, INDIRECT, SPECIAL,
INCIDENTAL, OR CONSEQUENTIAL DAMAGES, INCLUDING LOST PROFITS, ARISING OUT OF
THE USE OF THIS SOFTWARE AND ITS DOCUMENTATION, EVEN IF REGENTS HAS BEEN ADVISED
OF THE POSSIBILITY OF SUCH DAMAGE.

REGENTS SPECIFICALLY DISCLAIMS ANY WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE. THE
SOFTWARE AND ACCOMPANYING DOCUMENTATION, IF ANY, PROVIDED HEREUNDER IS PROVIDED
"AS IS". REGENTS HAS NO OBLIGATION TO PROVIDE MAINTENANCE, SUPPORT, UPDATES,
ENHANCEMENTS, OR MODIFICATIONS.
"""

# The test environment mocks the Redshift interface with a local Postgres db.

AWS_APP_ROLE_ARN = 'arn:aws:iam::123456789012:role/test-role'

TESTING = True

# Fake credentials so that mocked-HTTP tests never reach Secrets Manager.
SECRETS_OVERRIDES = {
    'ldap': {'host': 'ldap-test.berkeley.edu', 'bind': 'mybind', 'password': 'test-password'},
    'redshift': {'dbname': 'nessie_redshift_test', 'host': 'localhost', 'port': 5432, 'username': 'nessie', 'password': 'nessie'},
    'nessie-api': {
        'username': 'username',
        'password': 'password',
        'upload_keys': ['test-upload-key'],
        'worker_host': 'hard-working-nessie.berkeley.edu',
    },
    'ycbm': {
        'base_url': 'https://api.youcanbook.me/v1/',
        'username': 'test-user',
        'password': 'test-password',
        'organization_uuid': 'test-org-uuid',
    },
    'calendly': {'auth_token': 'test-token', 'organization_uuid': 'test-org-uuid'},
    'asc-athletes-api': {'api_key': 'test-key', 'url': 'https://secreturl.berkeley.edu/intensives.php'},
    'canvas-data-api': {'host': 'foo.instructure.com', 'api_key': 'test-key', 'api_secret': 'test-secret'},
    'canvas-http': {'url': 'https://wottsamatta.instructure.com', 'account_id': 1, 'tokens': ['test-token-1', 'test-token-2']},
    'cal1card-photo-api': {'url': 'https://secreturl.berkeley.edu/photos', 'username': 'test-user', 'password': 'test-password'},
}

API_UPLOAD_BUCKETS = ['mock-bucket', 'mock-bucket-2']
API_UPLOAD_BUCKETS_PROTECTED = ['mock-protected-bucket']

EARLIEST_LEGACY_TERM = 'Summer 1995'

EDL_SCHEMA_MAX_THREADS = 1

LOCH_S3_BUCKET = 'mock-bucket'
LOCH_S3_PUBLIC_BUCKET = 'mock-bucket'

RDS_SCHEMA_ASC = 'asc_test'
RDS_SCHEMA_COE = 'coe_test'
RDS_SCHEMA_DATA_SCIENCE = 'data_science_test'
RDS_SCHEMA_E_I = 'e_i_test'
RDS_SCHEMA_EOP = 'eop_test'
RDS_SCHEMA_HISTORY_DEPT = 'history_dept_test'
RDS_SCHEMA_OUA = 'oua_test'
RDS_SCHEMA_SIS_INTERNAL = 'sis_internal_test'
RDS_SCHEMA_STUDENT = 'student_test'
RDS_SCHEMA_TERMS = 'terms_test'


# Set all these users to 'nessie' to avoid creating a bunch of new roles for tests.
RDS_APP_BOA_USER = 'nessie'
RDS_APP_RIPLEY_USER = 'nessie'
REDSHIFT_APP_BOA_USER = 'nessie'
RDS_DBLINK_ROLE_DAMIEN = 'nessie'
RDS_DBLINK_ROLE_DIABLO = 'nessie'

REDSHIFT_SCHEMA_ADVISOR = 'boac_advisor_external_test'
REDSHIFT_SCHEMA_ADVISOR_INTERNAL = 'boac_advisor_test'
REDSHIFT_SCHEMA_ASC = 'asc_test'
REDSHIFT_SCHEMA_ASC_ADVISING_NOTES = 'asc_advising_notes_external_test'
REDSHIFT_SCHEMA_ASC_ADVISING_NOTES_INTERNAL = 'asc_advising_notes_test'
REDSHIFT_SCHEMA_BOAC = 'boac_test'
REDSHIFT_SCHEMA_CANVAS = 'canvas_test'
REDSHIFT_SCHEMA_COE = 'coe_test'
REDSHIFT_SCHEMA_COE_EXTERNAL = 'coe_external_test'
REDSHIFT_SCHEMA_DATA_SCIENCE_ADVISING = 'data_science_advising_external_test'
REDSHIFT_SCHEMA_DATA_SCIENCE_ADVISING_INTERNAL = 'data_science_advising_test'
REDSHIFT_SCHEMA_E_I_ADVISING_NOTES = 'e_i_advising_notes_external_test'
REDSHIFT_SCHEMA_E_I_ADVISING_NOTES_INTERNAL = 'e_i_advising_notes_test'
REDSHIFT_SCHEMA_EDL = 'edl_test'
REDSHIFT_SCHEMA_EDL_EXTERNAL = 'edl_external_test'
REDSHIFT_SCHEMA_EDL_EXTERNAL_EDW = 'edl_external_edw_test'
REDSHIFT_SCHEMA_EDL_EXTERNAL_STAGING = 'edl_external_staging_test'
REDSHIFT_SCHEMA_EOP_ADVISING_NOTES = 'eop_advising_notes_external_test'
REDSHIFT_SCHEMA_HISTORY_DEPT_ADVISING = 'history_dept_advising_external_test'
REDSHIFT_SCHEMA_HISTORY_DEPT_ADVISING_INTERNAL = 'history_dept_advising_test'
REDSHIFT_SCHEMA_INTERMEDIATE = 'intermediate_test'
REDSHIFT_SCHEMA_SISEDO = 'sisedo_test'
REDSHIFT_SCHEMA_STUDENT = 'student_test'

SQLALCHEMY_DATABASE_URI = 'postgresql://nessie:nessie@localhost:5432/nessie_test'

LOGGING_LOCATION = 'STDOUT'

JOB_SYNC_CANVAS_SNAPSHOTS = {'hour': 1, 'minute': 0}
JOB_RESYNC_CANVAS_SNAPSHOTS = {'hour': 1, 'minute': 40}
JOB_GENERATE_ALL_TABLES = {'hour': 3, 'minute': 30}

INDEX_HTML = 'public/index.html'
