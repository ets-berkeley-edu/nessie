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

CD2_SECRET = {'DAP_CLIENT_ID': 'id', 'DAP_CLIENT_SECRET': 'secret', 'DAP_API_URL': 'https://dap.example.com'}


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
        assert secret['DAP_API_URL'] == 'https://dap.example.com'

    def test_missing_secret_returns_none(self, app, secrets_mock, monkeypatch):  # noqa: ARG002
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-qa')
        assert secrets_manager.get_secret('no-such-secret') is None

    def test_override_skips_aws(self, app, monkeypatch):
        """No moto here: an override must not make any AWS call."""
        monkeypatch.delenv('EB_ENVIRONMENT', raising=False)
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': {'DAP_API_URL': 'http://localhost:9999'}}):
            assert canvas_data_2.get_cd2_secret() == {'DAP_API_URL': 'http://localhost:9999'}

    def test_override_ignored_in_prod(self, app, secrets_mock, monkeypatch):  # noqa: ARG002
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-prod')
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': {'ENV': 'override'}}):
            assert canvas_data_2.get_cd2_secret()['ENV'] == 'prod'
