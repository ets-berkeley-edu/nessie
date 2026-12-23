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

import base64
import hashlib
import hmac
import json

import boto3
import moto
import pytest

from nessie.externals import canvas_data
from nessie.lib.mockingbird import MockResponse, register_mock
from tests.util import capture_app_logs, override_config


class TestCanvasData:
    """Canvas Data API client."""

    def test_get_snapshots(self, app):  # noqa: ARG002
        """Returns fixture data."""
        response = canvas_data.get_snapshots()
        assert response['incomplete'] is False
        assert response['schemaVersion'] == '2.0.0'
        assert len(response['files']) == 348
        assert response['files'][0]['filename'] == 'account_dim-00000-5eb7ee9e.gz'
        assert response['files'][0]['table'] == 'account_dim'
        assert response['files'][0]['partial'] is False
        assert response['files'][0]['url'].startswith('https://hosted-data-work.s3.amazonaws.com/20180320T160000.415/dw_split/12345600000054321')

    def test_server_error(self, app, caplog):
        """Logs unexpected server errors."""
        with capture_app_logs(app):
            canvas_error = MockResponse(429, {}, '{"message": "Easy, tiger."}')
            with register_mock(canvas_data.get_snapshots, canvas_error):
                response = canvas_data.get_snapshots()
                assert '429 Client Error: Too Many Requests' in caplog.text
                assert not response


class TestCanvasDataCredentials:
    """Canvas Data API credentials come from Secrets Manager."""

    def test_request_signed_with_secret(self, app, monkeypatch):
        """Sends the secret's key and an HMAC computed with the secret's api_secret."""
        sent = {}
        monkeypatch.setattr(canvas_data.http, 'request', lambda url, headers: sent.update(url=url, headers=headers))
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-api': {'api_key': 'key-1', 'api_secret': 'shh'}}):
            canvas_data.request('https://example.com/api/schema/latest?a=b')
        timestamp = sent['headers']['Date']
        message = '\n'.join(['GET', 'example.com', '', '', '/api/schema/latest', 'a=b', timestamp, 'shh'])
        digest = hmac.new(b'shh', message.encode(), hashlib.sha256).digest()
        assert sent['headers']['Authorization'] == f'HMACAuth key-1:{base64.b64encode(digest).decode()}'

    def test_credentials_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/canvas-data-api."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/canvas-data-api',
                SecretString=json.dumps({'api_key': 'qa-key', 'api_secret': 'qa-secret'}),
            )
            assert canvas_data.get_api_credentials() == ('qa-key', 'qa-secret')

    @pytest.mark.parametrize('secret', [None, {}, {'api_key': 'only-key'}, {'api_secret': 'only-secret'}])
    def test_unusable_secret_raises(self, app, secret):
        overrides = {} if secret is None else {'canvas-data-api': secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            canvas_data.get_api_credentials()

    def test_credentials_not_in_config(self, app):
        assert 'CANVAS_DATA_API_KEY' not in app.config
        assert 'CANVAS_DATA_API_SECRET' not in app.config
