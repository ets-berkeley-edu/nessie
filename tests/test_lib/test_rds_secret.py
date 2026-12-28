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

import contextlib
import json

import boto3
import moto
import psycopg2
import psycopg2.extensions
import pytest

import config.default
import config.development
import config.test
import nessie.factory
from nessie import db
from nessie.externals import rds, secrets_manager
from nessie.jobs import scheduling
from nessie.lib import rds_secret
from tests.util import override_config

SECRET = {'username': 'nessie', 'password': 'pw', 'host': 'rds.example.com', 'port': 5432, 'database': 'nessie'}


def build_uri(app, secret):
    with override_config(app, 'SECRETS_OVERRIDES', {'rds': secret}):
        return rds_secret.get_database_uri()


class TestRdsSecret:

    def test_secret_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/rds."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/rds',
                SecretString=json.dumps(SECRET),
            )
            assert rds_secret.get_database_uri() == 'postgresql://nessie:pw@rds.example.com:5432/nessie'

    def test_special_characters_survive_a_round_trip(self, app):
        secret = {**SECRET, 'username': 'ne ssie@x', 'password': 'p@ss:w/rd#?%&=+ \u00fc', 'database': 'my/db'}
        assert psycopg2.extensions.parse_dsn(build_uri(app, secret)) == {
            'user': 'ne ssie@x',
            'password': 'p@ss:w/rd#?%&=+ \u00fc',
            'host': 'rds.example.com',
            'port': '5432',
            'dbname': 'my/db',
        }

    @pytest.mark.parametrize('bad_secret', [
        None,
        {},
        {**SECRET, 'username': ''},
        {**SECRET, 'password': None},
        {**SECRET, 'host': 'rds.example.com/x?sslmode=disable'},
        {**SECRET, 'port': 'x'},
        {k: v for k, v in SECRET.items() if k != 'database'},
    ])
    def test_unusable_secret_raises_without_leaking_values(self, app, bad_secret):
        overrides = {} if bad_secret is None else {'rds': bad_secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable') as error:
            rds_secret.get_database_uri()
        assert 'rds.example.com' not in str(error.value)

    def test_not_defined_in_config_files(self):
        assert not hasattr(config.default, 'SQLALCHEMY_DATABASE_URI')
        assert not hasattr(config.test, 'SQLALCHEMY_DATABASE_URI')
        assert not hasattr(config.development, 'SQLALCHEMY_DATABASE_URI')

    def test_local_development_default_is_a_fake_local_database(self):
        assert config.development.SECRETS_OVERRIDES['rds']['host'] == 'localhost'


class TestRdsSecretConsumers:

    def test_flask_sqlalchemy_engine_uses_secret(self, app):
        assert app.config['SQLALCHEMY_DATABASE_URI'] == rds_secret.get_database_uri()
        url = db.engine.url
        expected = config.test.SECRETS_OVERRIDES['rds']
        assert (url.username, url.host, url.port, url.database) == (expected['username'], expected['host'], expected['port'], expected['database'])

    def test_startup_fails_fast_without_secret(self, monkeypatch):
        real_load_configs = nessie.factory.load_configs

        def load_configs_without_overrides(app):
            real_load_configs(app)
            app.config['SECRETS_OVERRIDES'] = {}

        monkeypatch.setattr(nessie.factory, 'load_configs', load_configs_without_overrides)
        with moto.mock_aws(), pytest.raises(RuntimeError, match='RDS connection settings unavailable'):
            nessie.factory.create_app()

    def test_scheduler_job_store_uses_secret(self, app, monkeypatch):
        captured = {}

        class FakeJobStore:
            def __init__(self, url, tablename):
                captured.update(url=url, tablename=tablename)

        class FakeScheduler:
            def __init__(self, jobstores):
                self.jobstores = jobstores

            def start(self):
                pass

        monkeypatch.setattr(scheduling, 'SQLAlchemyJobStore', FakeJobStore)
        monkeypatch.setattr(scheduling, 'BackgroundScheduler', FakeScheduler)
        monkeypatch.setattr(scheduling, 'schedule_all_jobs', lambda _force=False: None)
        with override_config(app, 'JOB_SCHEDULING_ENABLED', True), override_config(app, 'SECRETS_OVERRIDES', {'rds': SECRET}):
            scheduling.initialize_job_schedules(app)
        assert captured == {'url': 'postgresql://nessie:pw@rds.example.com:5432/nessie', 'tablename': 'apscheduler_jobs'}

    def test_rds_client_connects_with_secret_uri(self, app, monkeypatch):
        uris = []

        @contextlib.contextmanager
        def fake_cursor(**kwargs):
            uris.append(kwargs['uri'])
            yield None

        monkeypatch.setattr(rds, 'get_psycopg_cursor', fake_cursor)
        with override_config(app, 'SECRETS_OVERRIDES', {'rds': SECRET}):
            with rds._get_cursor():
                pass
            with rds._get_cursor(rds_uri='postgresql://explicit'):
                pass
        assert uris == ['postgresql://nessie:pw@rds.example.com:5432/nessie', 'postgresql://explicit']

    def test_password_refetched_after_authentication_failure(self, app, monkeypatch):
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        fetches = []
        real_get_client = secrets_manager.get_client

        def counting_client():
            client = real_get_client()
            real = client.get_secret_value

            def get_secret_value(**kwargs):
                fetches.append(kwargs['SecretId'])
                return real(**kwargs)

            client.get_secret_value = get_secret_value
            return client

        monkeypatch.setattr(secrets_manager, 'get_client', counting_client)

        @contextlib.contextmanager
        def rejecting_cursor(**_kwargs):
            raise psycopg2.OperationalError('FATAL:  password authentication failed for user "nessie"')
            yield

        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            client = boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION'])
            client.create_secret(Name='nessie/qa/rds', SecretString=json.dumps(SECRET))
            assert 'pw' in rds_secret.get_database_uri()
            client.put_secret_value(SecretId='nessie/qa/rds', SecretString=json.dumps({**SECRET, 'password': 'rotated'}))
            assert 'pw' in rds_secret.get_database_uri()
            assert len(fetches) == 1
            monkeypatch.setattr(rds, 'get_psycopg_cursor', rejecting_cursor)
            with pytest.raises(psycopg2.OperationalError), rds._get_cursor():
                pass
            assert 'rotated' in rds_secret.get_database_uri()
            assert len(fetches) == 2
