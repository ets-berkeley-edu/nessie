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
import threading
import time

import boto3
import moto
import psycopg2
import psycopg2.sql
import pytest

from nessie.externals import redshift, secrets_manager
from nessie.lib.util import resolve_sql_template
from tests.util import capture_app_logs, override_config


@pytest.fixture
def schema(app):
    schema = psycopg2.sql.Identifier(app.config['REDSHIFT_SCHEMA_BOAC'])
    redshift.execute('CREATE SCHEMA IF NOT EXISTS {schema}', schema=schema)
    yield
    redshift.execute('DROP SCHEMA IF EXISTS {schema} CASCADE', schema=schema)


@pytest.fixture
def ensure_drop_schema(app):
    yield
    schema = psycopg2.sql.Identifier(app.config['REDSHIFT_SCHEMA_BOAC'])
    redshift.execute('DROP SCHEMA IF EXISTS {schema} CASCADE', schema=schema)


class TestRedshift:
    """Redshift client."""

    def test_connection_error_handling(self, app, caplog):
        """Handles and logs connection errors."""
        unreachable = {**app.config['SECRETS_OVERRIDES']['redshift'], 'host': 'H.C. Earwicker'}
        with capture_app_logs(app), override_config(app, 'SECRETS_OVERRIDES', {'redshift': unreachable}):
            redshift.execute('SELECT 1')
            assert 'could not translate host name "H.C. Earwicker" to address' in caplog.text

    # TODO: @pytest.mark.testext
    @pytest.mark.skip(reason="Skipping tests that rely on NESSIE_ENV=testext")
    def test_schema_creation_drop(self, app, caplog, ensure_drop_schema):  # noqa: ARG002
        """Can create and drop schemata on a real Redshift instance."""
        schema_name = app.config['REDSHIFT_SCHEMA_BOAC']
        schema = psycopg2.sql.Identifier(schema_name)
        with capture_app_logs(app):
            result = redshift.execute('CREATE SCHEMA {schema}', schema=schema)
            assert result == 'CREATE SCHEMA'

            result = redshift.execute('CREATE SCHEMA {schema}', schema=schema)
            assert result is None
            assert f'Schema "{schema_name}" already exists' in caplog.text

            result = redshift.execute('DROP SCHEMA {schema}', schema=schema)
            assert result == 'DROP SCHEMA'

    # TODO: @pytest.mark.testext
    @pytest.mark.skip(reason="Skipping tests that rely on NESSIE_ENV=testext")
    def test_execute_ddl_script(self, app, ensure_drop_schema):  # noqa: ARG002
        """Executes filled SQL template files one statement at a time."""
        # TODO: Test CREATE EXTERNAL SCHEMA and CREATE EXTERNAL TABLE statements.
        resolved_ddl = resolve_sql_template('test_db.template.sql')
        redshift.execute_ddl_script(resolved_ddl)

        schema = psycopg2.sql.Identifier(app.config['REDSHIFT_SCHEMA_BOAC'])
        result = redshift.fetch('SELECT COUNT(*) FROM {schema}.students', schema=schema)
        assert len(result) == 1
        assert result[0]['count'] == 7


SECRET = {'dbname': 'db1', 'host': 'rs.example.com', 'port': 5439, 'username': 'u1', 'password': 'pw1'}


class TestRedshiftSecret:
    """Redshift connection settings come from Secrets Manager and are fetched once per process."""

    @pytest.fixture
    def secret_store(self, app, monkeypatch):
        """Mock Secrets Manager holding nessie/qa/redshift, yielding the list of fetches made."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        fetches = []
        real_get_client = secrets_manager.get_client

        def counting_client():
            client = real_get_client()
            real = client.get_secret_value

            def get_secret_value(**kwargs):
                fetches.append(kwargs['SecretId'])
                # Widen the window in which concurrent callers could all miss a cold cache.
                time.sleep(0.05)
                return real(**kwargs)

            client.get_secret_value = get_secret_value
            return client

        monkeypatch.setattr(secrets_manager, 'get_client', counting_client)
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            self.client = boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION'])
            self.client.create_secret(Name='nessie/qa/redshift', SecretString=json.dumps({**SECRET, 'password': 'first'}))
            yield fetches

    def test_connection_args_use_secret_not_config(self, app):
        for key in ('REDSHIFT_DATABASE', 'REDSHIFT_HOST', 'REDSHIFT_PORT', 'REDSHIFT_USER', 'REDSHIFT_PASSWORD'):
            assert key not in app.config
        with override_config(app, 'SECRETS_OVERRIDES', {'redshift': SECRET}):
            args = redshift._connection_args()
        assert args == {'dbname': 'db1', 'host': 'rs.example.com', 'port': 5439, 'user': 'u1', 'password': 'pw1'}

    def test_fetched_once_for_many_connections(self, secret_store):
        for _ in range(25):
            assert redshift._connection_args()['password'] == 'first'  # noqa: S105
        assert secret_store == ['nessie/qa/redshift']

    def test_fetched_once_across_threads(self, app, secret_store):
        """Job threads that all open their first connection together trigger a single fetch."""
        passwords = []
        barrier = threading.Barrier(10)

        def open_connection_args():
            with app.app_context():
                barrier.wait()
                passwords.append(redshift._connection_args()['password'])

        threads = [threading.Thread(target=open_connection_args) for _ in range(10)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert passwords == ['first'] * 10
        assert secret_store == ['nessie/qa/redshift']

    def test_refetched_after_authentication_failure(self, secret_store):
        assert redshift._connection_args()['password'] == 'first'  # noqa: S105
        self.client.put_secret_value(SecretId='nessie/qa/redshift', SecretString=json.dumps({**SECRET, 'password': 'rotated'}))
        # Without a failure, the cached value stays in use.
        assert redshift._connection_args()['password'] == 'first'  # noqa: S105
        redshift._handle_psycopg2_error(psycopg2.OperationalError('FATAL:  password authentication failed for user "x"'))
        assert redshift._connection_args()['password'] == 'rotated'  # noqa: S105
        assert len(secret_store) == 2

    def test_other_errors_keep_cache(self, secret_store):
        redshift._connection_args()
        redshift._handle_psycopg2_error(psycopg2.OperationalError('could not connect to server: Connection refused'))
        redshift._connection_args()
        assert len(secret_store) == 1

    def test_missing_secret_behaves_like_a_failed_connection(self, app, caplog):
        with capture_app_logs(app), override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            assert redshift.execute('SELECT 1') is None
            assert redshift.fetch('SELECT 1') is None
            assert redshift._get_streaming_cursor() is None
        assert 'Redshift connection settings unavailable' in caplog.text
