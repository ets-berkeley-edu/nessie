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

import json

import boto3
import moto
import psycopg2.extensions
import pytest

from nessie.lib import bi_rds_secret
from nessie.lib.util import resolve_sql_template_string
from tests.util import override_config

SECRET = {
    'username': 'reports',
    'password': 'pw',
    'host': 'bi.example.com',
    'port': 5432,
    'dbname': 'reports',
    'tableau_user': 'tableau_ro',
}


def build_uri(app, secret):
    with override_config(app, 'SECRETS_OVERRIDES', {'bi-rds-la-reports': secret}):
        return bi_rds_secret.get_la_reports_uri()


class TestBiRdsSecret:

    def test_secret_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/bi-rds-la-reports."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/bi-rds-la-reports',
                SecretString=json.dumps(SECRET),
            )
            assert bi_rds_secret.get_la_reports_uri() == 'postgresql://reports:pw@bi.example.com:5432/reports'

    def test_config_no_longer_holds_uri_or_tableau_user(self, app):
        assert 'BI_RDS_URI_LA_REPORTS' not in app.config
        assert 'BI_RDS_TABLEAU_USER' not in app.config

    @pytest.mark.parametrize('port', [5432, '5432'])
    def test_port_as_int_or_string(self, app, port):
        assert build_uri(app, {**SECRET, 'port': port}).endswith('@bi.example.com:5432/reports')

    def test_special_characters_survive_a_round_trip(self, app):
        """Reserved characters in credentials are percent-encoded, so the URI parses back to the original values."""
        secret = {**SECRET, 'username': 'rep orts@x', 'password': 'p@ss:w/rd#?%&=+ \u00fc', 'dbname': 'rep/orts db'}
        parsed = psycopg2.extensions.parse_dsn(build_uri(app, secret))
        assert parsed == {
            'user': 'rep orts@x',
            'password': 'p@ss:w/rd#?%&=+ \u00fc',
            'host': 'bi.example.com',
            'port': '5432',
            'dbname': 'rep/orts db',
        }

    def test_ipv6_host_is_bracketed(self, app):
        uri = build_uri(app, {**SECRET, 'host': '2001:db8::1'})
        assert '@[2001:db8::1]:5432/' in uri
        assert psycopg2.extensions.parse_dsn(uri)['host'] == '2001:db8::1'

    @pytest.mark.parametrize('bad_secret', [
        None,
        {},
        {**SECRET, 'username': ''},
        {**SECRET, 'password': None},
        {**SECRET, 'dbname': 5},
        {**SECRET, 'host': ''},
        {**SECRET, 'host': 'evil.example.com/x?sslmode=disable'},
        {**SECRET, 'host': 'user@evil.example.com'},
        {**SECRET, 'host': 'bi.example.com '},
        {**SECRET, 'port': 'x'},
        {**SECRET, 'port': True},
        {k: v for k, v in SECRET.items() if k != 'port'},
    ])
    def test_unusable_secret_raises(self, app, bad_secret):
        overrides = {} if bad_secret is None else {'bi-rds-la-reports': bad_secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            bi_rds_secret.get_la_reports_uri()

    def test_error_never_contains_credentials(self, app):
        secret = {**SECRET, 'password': 'hunter2-sentinel', 'port': 'x'}
        with override_config(app, 'SECRETS_OVERRIDES', {'bi-rds-la-reports': secret}), pytest.raises(RuntimeError) as error:
            bi_rds_secret.get_la_reports_uri()
        assert 'hunter2-sentinel' not in str(error.value)
        assert 'reports' not in str(error.value).replace('bi-rds-la-reports', '')


class TestTableauUser:

    def test_tableau_user_from_secret(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'bi-rds-la-reports': SECRET}):
            assert bi_rds_secret.get_tableau_user() == 'tableau_ro'

    def test_tableau_user_needs_only_its_own_key(self, app):
        """A secret holding just the Tableau user is usable for it, though not for the connection URI."""
        with override_config(app, 'SECRETS_OVERRIDES', {'bi-rds-la-reports': {'tableau_user': 'tableau_ro'}}):
            assert bi_rds_secret.get_tableau_user() == 'tableau_ro'
            with pytest.raises(RuntimeError, match='unavailable'):
                bi_rds_secret.get_la_reports_uri()

    @pytest.mark.parametrize('tableau_user', [None, '', 'Tableau Username', 'x; DROP SCHEMA public', 'a-b', '1abc', 'x"y', 7])
    def test_unusable_tableau_user_raises(self, app, tableau_user):
        overrides = {'bi-rds-la-reports': {**SECRET, 'tableau_user': tableau_user}}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), pytest.raises(RuntimeError, match='tableau_user'):
            bi_rds_secret.get_tableau_user()

    def test_missing_secret_raises(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            bi_rds_secret.get_tableau_user()


class TestTemplateResolution:
    """Secret-backed template values are looked up only for templates that use them."""

    def test_template_gets_tableau_user_from_secret(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'bi-rds-la-reports': SECRET}):
            assert resolve_sql_template_string('GRANT SELECT ON t TO {bi_rds_tableau_user};') == 'GRANT SELECT ON t TO tableau_ro;'

    def test_unrelated_template_never_touches_the_secret(self, app, monkeypatch):
        lookups = []
        monkeypatch.setattr(bi_rds_secret.secrets_manager, 'get_secret', lambda secret_id, **_kwargs: lookups.append(secret_id))
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            assert resolve_sql_template_string('SELECT 1 FROM {rds_schema_asc}.students') == 'SELECT 1 FROM asc_test.students'
        assert 'bi-rds-la-reports' not in lookups

    def test_caller_supplied_value_wins_without_a_lookup(self, app, monkeypatch):
        lookups = []
        monkeypatch.setattr(bi_rds_secret.secrets_manager, 'get_secret', lambda secret_id, **_kwargs: lookups.append(secret_id))
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            assert resolve_sql_template_string('TO {bi_rds_tableau_user}', bi_rds_tableau_user='given') == 'TO given'
        assert not lookups

    def test_template_with_missing_secret_fails_clearly(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            resolve_sql_template_string('TO {bi_rds_tableau_user}')


class TestAwsStandardStructure:
    """The secret follows AWS's database secret structure, so that Secrets Manager rotation can be enabled on it."""

    def test_extra_aws_keys_are_ignored(self, app):
        secret = {**SECRET, 'engine': 'postgres', 'dbInstanceIdentifier': 'la-reports', 'masterarn': 'arn:aws:secretsmanager:x'}
        assert build_uri(app, secret) == 'postgresql://reports:pw@bi.example.com:5432/reports'

    def test_previous_key_name_is_not_accepted(self, app):
        """A secret still using the old 'database' name fails clearly, naming the standard key."""
        legacy = {k: v for k, v in SECRET.items() if k != 'dbname'} | {'database': 'reports'}
        with override_config(app, 'SECRETS_OVERRIDES', {'bi-rds-la-reports': legacy}), pytest.raises(RuntimeError) as error:
            bi_rds_secret.get_la_reports_uri()
        assert '"dbname" must be a non-empty string' in str(error.value)

