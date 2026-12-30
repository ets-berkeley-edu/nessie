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
import pytest

from nessie.lib import redshift_secret
from nessie.lib.util import resolve_sql_template_string
from tests.util import override_config

SECRET = {'dbname': 'nessie', 'host': 'rs.example.com', 'port': 5439, 'username': 'u1', 'password': 'pw1'}


class TestRedshiftSecret:

    def test_secret_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/redshift."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/redshift',
                SecretString=json.dumps(SECRET),
            )
            assert redshift_secret.get_connection_settings() == {
                'dbname': 'nessie',
                'host': 'rs.example.com',
                'port': 5439,
                'user': 'u1',
                'password': 'pw1',
            }

    @pytest.mark.parametrize('port', [5439, '5439'])
    def test_port_is_an_int(self, app, port):
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': {**SECRET, 'port': port}}):
            assert redshift_secret.get_connection_settings()['port'] == 5439

    @pytest.mark.parametrize('bad_secret', [
        None,
        {},
        {**SECRET, 'dbname': ''},
        {**SECRET, 'host': None},
        {**SECRET, 'username': 7},
        {**SECRET, 'password': ''},
        {**SECRET, 'port': 'five'},
        {**SECRET, 'port': True},
        {**SECRET, 'port': None},
        {k: v for k, v in SECRET.items() if k != 'port'},
    ])
    def test_unusable_secret_raises(self, app, bad_secret):
        overrides = {} if bad_secret is None else {'redshift': bad_secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            redshift_secret.get_connection_settings()

    def test_error_names_the_problem_not_the_values(self, app):
        bad_secret = {**SECRET, 'port': 'five', 'password': ''}
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': bad_secret}), pytest.raises(RuntimeError) as error:
            redshift_secret.get_connection_settings()
        assert '"port" must be an integer' in str(error.value)
        assert '"password" must be a non-empty string' in str(error.value)
        assert 'rs.example.com' not in str(error.value)

    def test_dblink_name_derived_from_database(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': SECRET}):
            assert redshift_secret.get_dblink_name() == 'nessie_redshift'

    def test_sql_template_params_use_secret_database(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': SECRET}):
            resolved = resolve_sql_template_string("SELECT * FROM dblink('{rds_dblink_to_redshift}', 'x')")
        assert resolved == "SELECT * FROM dblink('nessie_redshift', 'x')"

    def test_job_modules_do_not_read_secret_at_import(self, app):
        """Importing the jobs must not need Secrets Manager (they used to build the dblink name at import time)."""
        import importlib

        import nessie.jobs.create_coe_schema
        import nessie.jobs.generate_asc_profiles
        import nessie.jobs.generate_merged_student_feeds
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            for module in (nessie.jobs.create_coe_schema, nessie.jobs.generate_asc_profiles, nessie.jobs.generate_merged_student_feeds):
                importlib.reload(module)


class TestAwsStandardStructure:
    """The secret follows AWS's database secret structure, so that Secrets Manager rotation can be enabled on it."""

    def test_extra_aws_keys_are_ignored(self, app):
        secret = {**SECRET, 'engine': 'redshift', 'dbClusterIdentifier': 'nessie-cluster', 'masterarn': 'arn:aws:secretsmanager:x'}
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': secret}):
            assert redshift_secret.get_connection_settings() == {
                'dbname': 'nessie',
                'host': 'rs.example.com',
                'port': 5439,
                'user': 'u1',
                'password': 'pw1',
            }

    def test_previous_key_names_are_not_accepted(self, app):
        """A secret still using the old 'database' and 'user' names fails clearly, naming the standard keys."""
        legacy = {'database': 'nessie', 'host': 'rs.example.com', 'port': 5439, 'user': 'u1', 'password': 'pw1'}
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': legacy}), pytest.raises(RuntimeError) as error:
            redshift_secret.get_connection_settings()
        assert '"dbname" must be a non-empty string' in str(error.value)
        assert '"username" must be a non-empty string' in str(error.value)
        assert 'rs.example.com' not in str(error.value)


class TestTemplateResolution:
    """Secret-backed template values are looked up only for templates that use them."""

    def test_unrelated_template_never_touches_the_secret(self, app, monkeypatch):
        lookups = []
        monkeypatch.setattr(redshift_secret.secrets_manager, 'get_secret', lambda secret_id, **_kwargs: lookups.append(secret_id))
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            assert resolve_sql_template_string('SELECT 1 FROM {rds_schema_asc}.students') == 'SELECT 1 FROM asc_test.students'
        assert 'redshift' not in lookups

    def test_caller_supplied_value_wins_without_a_lookup(self, app, monkeypatch):
        lookups = []
        monkeypatch.setattr(redshift_secret.secrets_manager, 'get_secret', lambda secret_id, **_kwargs: lookups.append(secret_id))
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            assert resolve_sql_template_string('FROM {rds_dblink_to_redshift}', rds_dblink_to_redshift='given') == 'FROM given'
        assert not lookups

    def test_template_with_missing_secret_fails_clearly(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            resolve_sql_template_string('FROM {rds_dblink_to_redshift}')

