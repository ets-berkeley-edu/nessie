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

import moto
import pytest

from nessie.externals import rds, redshift
from nessie.jobs.bi_refresh_bcourses_service_cd2_schemas import BiRefreshBcoursesServiceCd2Schemas
from nessie.jobs.bi_refresh_bcourses_usage_schemas import RefreshBiBcoursesUsageSchemas
from nessie.jobs.bi_refresh_boa_advising_schemas import BiRefreshBoaAdvisingSchemas
from tests.util import override_config

SECRET = {
    'username': 'reports',
    'password': 'p@ss',
    'host': 'bi.example.com',
    'port': 5432,
    'dbname': 'reports',
}
EXPECTED_URI = 'postgresql://reports:p%40ss@bi.example.com:5432/reports'


@pytest.fixture
def rds_calls(app, monkeypatch):
    """Stub the database calls, and record the (SQL, RDS URI) of each rds.execute call the jobs make."""
    calls = []
    monkeypatch.setattr(redshift, 'execute_ddl_script', lambda _sql: True)

    def fake_execute(sql, rds_uri=None, **_kwargs):
        calls.append((sql, rds_uri))
        return True

    monkeypatch.setattr(rds, 'execute', fake_execute)
    with override_config(app, 'SECRETS_OVERRIDES', {**app.config['SECRETS_OVERRIDES'], 'bi-rds-la-reports': SECRET}):
        yield calls


class TestBiRefreshSchemas:
    """BI jobs connect to the LA Reports database with a URI built from Secrets Manager."""

    def test_bcourses_service_cd2(self, rds_calls):
        BiRefreshBcoursesServiceCd2Schemas().run()
        assert [uri for _, uri in rds_calls] == [EXPECTED_URI]
        # Tableau connects with this same login, so there is no separate role to grant access to.
        assert 'tableau' not in rds_calls[0][0].lower()
        assert 'GRANT USAGE' not in rds_calls[0][0]

    def test_bcourses_usage(self, rds_calls):
        RefreshBiBcoursesUsageSchemas().run()
        assert [uri for _, uri in rds_calls] == [EXPECTED_URI]

    def test_boa_advising(self, app, rds_calls):
        BiRefreshBoaAdvisingSchemas().create_schema()
        assert [uri for _, uri in rds_calls] == [EXPECTED_URI]
        sql = rds_calls[0][0]
        assert 'tableau' not in sql.lower()
        # The BOA advising role is still granted access, and it is the only grantee.
        role = app.config['BI_RDS_BOA_ADVISING_ROLE']
        assert f'GRANT USAGE ON SCHEMA {app.config["BI_RDS_SCHEMA_BOA_ADVISING"]} TO {role};' in sql
        assert f'GRANT SELECT ON TABLES TO {role};' in sql

    def test_missing_secret_fails_the_job_before_touching_the_database(self, app, monkeypatch):
        calls = []
        monkeypatch.setattr(redshift, 'execute_ddl_script', lambda _sql: True)
        monkeypatch.setattr(rds, 'execute', lambda *_args, **_kwargs: calls.append('rds') or True)
        overrides = {k: v for k, v in app.config['SECRETS_OVERRIDES'].items() if k != 'bi-rds-la-reports'}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            BiRefreshBcoursesServiceCd2Schemas().run()
        assert not calls
