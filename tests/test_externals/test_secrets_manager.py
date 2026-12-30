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

from nessie.externals import canvas_data_2, secrets_manager
from tests.util import override_config

CD2_SECRET = {'dap_client_id': 'id', 'dap_client_secret': 'secret', 'dap_api_url': 'https://dap.example.com'}


@pytest.fixture
def secrets_mock(app):
    """Mock Secrets Manager with a canvas-data-2 secret for each deployment env."""
    with moto.mock_aws():
        client = boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION'])
        for env in secrets_manager.DEPLOYMENT_ENVS:
            client.create_secret(Name=f'nessie/{env}/canvas-data-2', SecretString=json.dumps({**CD2_SECRET, 'ENV': env}))
        yield


class TestDeploymentEnv:

    def test_defaults_to_dev_outside_eb(self, monkeypatch):
        monkeypatch.delenv('EB_ENVIRONMENT', raising=False)
        assert secrets_manager.get_secret_name('canvas-data-2') == 'nessie/dev/canvas-data-2'

    @pytest.mark.parametrize(('eb_environment', 'expected'), [
        ('nessie-highlands-dev', 'dev'),
        ('nessie-lowlands-qa', 'qa'),
        ('nessie-highlands-prod', 'prod'),
    ])
    def test_inferred_from_eb_environment(self, monkeypatch, eb_environment, expected):
        monkeypatch.setenv('EB_ENVIRONMENT', eb_environment)
        assert secrets_manager.get_secret_name('canvas-data-2') == f'nessie/{expected}/canvas-data-2'

    def test_unrecognized_eb_environment_raises(self, monkeypatch):
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-bee')
        with pytest.raises(ValueError, match='Cannot infer'):
            secrets_manager.get_secret_name('canvas-data-2')


    def test_env_var_selects_environment(self, monkeypatch):
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        monkeypatch.delenv('EB_ENVIRONMENT', raising=False)
        assert secrets_manager.get_secret_name('canvas-data-2') == 'nessie/qa/canvas-data-2'

    def test_env_var_takes_precedence_over_eb_environment(self, monkeypatch):
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'dev')
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-prod')
        assert secrets_manager.get_secret_name('canvas-data-2') == 'nessie/dev/canvas-data-2'

    def test_invalid_env_var_raises(self, monkeypatch):
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'staging')
        with pytest.raises(ValueError, match='NESSIE_SECRETS_ENV'):
            secrets_manager.get_secret_name('canvas-data-2')


class TestGetSecret:

    def test_fetches_secret_for_deployment_env(self, app, secrets_mock, monkeypatch):  # noqa: ARG002
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-qa')
        secret = canvas_data_2.get_cd2_secret()
        assert secret['ENV'] == 'qa'
        assert secret['dap_api_url'] == 'https://dap.example.com'

    def test_missing_secret_returns_none(self, app, secrets_mock, monkeypatch):  # noqa: ARG002
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-qa')
        assert secrets_manager.get_secret('no-such-secret') is None

    def test_override_skips_aws(self, app, monkeypatch):
        """No moto here: an override must not make any AWS call."""
        monkeypatch.delenv('EB_ENVIRONMENT', raising=False)
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': {'dap_api_url': 'http://localhost:9999'}}):
            assert canvas_data_2.get_cd2_secret() == {'dap_api_url': 'http://localhost:9999'}

    def test_override_ignored_in_prod(self, app, secrets_mock, monkeypatch):  # noqa: ARG002
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-prod')
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': {'ENV': 'override'}}):
            assert canvas_data_2.get_cd2_secret()['ENV'] == 'prod'


class TestSecretCache:
    """Opt-in caching, for callers that read a secret on every web request."""

    @pytest.fixture
    def counted(self, app, secrets_mock, monkeypatch):  # noqa: ARG002
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        calls = []
        real_get_client = secrets_manager.get_client

        def counting_client():
            client = real_get_client()
            real = client.get_secret_value

            def get_secret_value(**kwargs):
                calls.append(kwargs['SecretId'])
                return real(**kwargs)

            client.get_secret_value = get_secret_value
            return client

        monkeypatch.setattr(secrets_manager, 'get_client', counting_client)
        return calls

    def test_not_cached_by_default(self, app, counted):
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            secrets_manager.get_secret('canvas-data-2')
            secrets_manager.get_secret('canvas-data-2')
        assert len(counted) == 2

    def test_cached_within_ttl_then_refetched(self, app, counted, monkeypatch):
        now = [1000.0]
        monkeypatch.setattr(secrets_manager.time, 'monotonic', lambda: now[0])
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            first = secrets_manager.get_secret('canvas-data-2', cache_seconds=60)
            now[0] += 59
            assert secrets_manager.get_secret('canvas-data-2', cache_seconds=60) == first
            assert len(counted) == 1
            now[0] += 2
            secrets_manager.get_secret('canvas-data-2', cache_seconds=60)
            assert len(counted) == 2

    def test_cache_returns_copies(self, app, counted):  # noqa: ARG002
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            secrets_manager.get_secret('canvas-data-2', cache_seconds=60)['dap_api_url'] = 'tampered'
            assert secrets_manager.get_secret('canvas-data-2', cache_seconds=60)['dap_api_url'] == 'https://dap.example.com'

    def test_failures_not_cached(self, app, counted):
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            assert secrets_manager.get_secret('no-such-secret', cache_seconds=60) is None
            assert secrets_manager.get_secret('no-such-secret', cache_seconds=60) is None
        assert len(counted) == 2

    def test_cache_is_per_environment(self, app, counted, monkeypatch):  # noqa: ARG002
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            assert secrets_manager.get_secret('canvas-data-2', cache_seconds=60)['ENV'] == 'qa'
            monkeypatch.setenv('NESSIE_SECRETS_ENV', 'dev')
            assert secrets_manager.get_secret('canvas-data-2', cache_seconds=60)['ENV'] == 'dev'

    def test_override_bypasses_cache(self, app, counted):
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': {'ENV': 'override'}}):
            assert secrets_manager.get_secret('canvas-data-2', cache_seconds=60) == {'ENV': 'override'}
        assert not counted

    def test_clear_single_secret(self, app, counted):
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            secrets_manager.get_secret('canvas-data-2', cache_seconds=60)
            secrets_manager.clear_cache('canvas-data-2')
            secrets_manager.get_secret('canvas-data-2', cache_seconds=60)
        assert len(counted) == 2

    def test_cache_forever(self, app, counted, monkeypatch):
        now = [1000.0]
        monkeypatch.setattr(secrets_manager.time, 'monotonic', lambda: now[0])
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            secrets_manager.get_secret('canvas-data-2', cache_seconds=secrets_manager.CACHE_FOREVER)
            now[0] += 10 ** 9
            secrets_manager.get_secret('canvas-data-2', cache_seconds=secrets_manager.CACHE_FOREVER)
        assert len(counted) == 1
