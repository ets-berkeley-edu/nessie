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

from nessie.externals import asc_athletes_api
from tests.util import override_config

URL = 'https://asc.example.com/feed.php'


class TestAscAthletesApi:

    def test_fixture(self, app):  # noqa: ARG002
        raw_response = asc_athletes_api._get_asc_feed_response()
        assert raw_response.status_code == 200
        parsed_response = raw_response.json()
        assert parsed_response['1160.4']['SyncDate'] == '2018-01-31'

    def test_get_asc_feed(self, app):  # noqa: ARG002
        rows = asc_athletes_api.get_asc_feed()
        assert len(rows) == 9
        assert rows[0]['SyncDate'] == '2018-01-31'


class TestAscAthletesApiSettings:
    """The API URL and key come from Secrets Manager."""

    def test_key_sent_as_ets_key_param(self, app, monkeypatch):
        """Preserves the existing transport: ETSkey is passed as an auth param, which http.request keeps out of logs."""
        sent = []
        real_request = asc_athletes_api.http.request

        def spy(url, headers, auth_params):
            sent.append(auth_params)
            return real_request(url, headers, auth_params=auth_params)

        monkeypatch.setattr(asc_athletes_api.http, 'request', spy)
        with override_config(app, 'SECRETS_OVERRIDES', {'asc-athletes-api': {'api_key': 'key-from-secret', 'url': URL}}):
            assert asc_athletes_api._get_asc_feed_response().status_code == 200
        assert sent == [{'ETSkey': 'key-from-secret'}]

    def test_request_goes_to_url_from_secret(self, app, monkeypatch):
        urls = []
        real_request = asc_athletes_api.http.request

        def spy(url, headers, auth_params):
            urls.append(url)
            return real_request(url, headers, auth_params=auth_params)

        monkeypatch.setattr(asc_athletes_api.http, 'request', spy)
        with override_config(app, 'SECRETS_OVERRIDES', {'asc-athletes-api': {'api_key': 'k', 'url': 'https://asc.example.com/feed.php'}}):
            asc_athletes_api._get_asc_feed_response()
        assert len(urls) == 1
        assert urls[0].startswith('https://asc.example.com/feed.php?AcadYr=')

    def test_settings_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/asc-athletes-api."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/asc-athletes-api',
                SecretString=json.dumps({'api_key': 'qa-key', 'url': URL}),
            )
            assert asc_athletes_api._get_settings() == (URL, 'qa-key')

    @pytest.mark.parametrize('secret', [
        None,
        {},
        {'api_key': 'k'},
        {'url': URL},
        {'api_key': '', 'url': URL},
        {'api_key': 'k', 'url': ''},
        {'api_key': 'k', 'url': 7},
        {'api_key': 'k', 'url': 'http://asc.example.com/feed.php'},
        {'api_key': 'k', 'url': 'ftp://asc.example.com/feed.php'},
        {'api_key': 'k', 'url': 'https://user:pw@asc.example.com/feed.php'},
        {'api_key': 'k', 'url': ' https://asc.example.com/feed.php'},
        {'api_key': 'k', 'url': 'https:///feed.php'},
    ])
    def test_unusable_secret_raises(self, app, secret):
        overrides = {} if secret is None else {'asc-athletes-api': secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            asc_athletes_api._get_settings()

    @pytest.mark.parametrize('url', ['http://localhost:8080/feed', 'http://127.0.0.1/feed', 'http://[::1]:9000/feed'])
    def test_plain_http_allowed_for_a_local_mock_server(self, app, url):
        with override_config(app, 'SECRETS_OVERRIDES', {'asc-athletes-api': {'api_key': 'k', 'url': url}}):
            assert asc_athletes_api._get_settings() == (url, 'k')

    def test_error_never_contains_values(self, app):
        secret = {'api_key': 'sentinel-key', 'url': 'https://user:sentinel-pw@asc.example.com/feed'}
        with override_config(app, 'SECRETS_OVERRIDES', {'asc-athletes-api': secret}), pytest.raises(RuntimeError) as error:
            asc_athletes_api._get_settings()
        assert 'sentinel' not in str(error.value)
        assert 'asc.example.com' not in str(error.value)

    def test_not_in_config(self, app):
        assert 'ASC_ATHLETES_API_KEY' not in app.config
        assert 'ASC_ATHLETES_API_URL' not in app.config
