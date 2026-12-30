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

from nessie.externals import secrets_manager
from tests.util import login, override_config


class TestStatusController:
    """Status API."""

    def test_config(self, client):
        """Returns a well-formed response."""
        response = client.get('/api/config')
        assert response.status_code == 200
        api_json = response.json
        assert api_json['ebEnvironment'] is None
        assert api_json['jobSchedulingEnabled'] is True
        assert api_json['nessieEnv'] == 'test'

    def test_config_no_longer_reports_asc_athletes_api_url(self, client):
        """The ASC API URL lives in a secret, so this unauthenticated endpoint no longer serves it."""
        assert 'ascAthletesApiUrl' not in client.get('/api/config').json

    def test_config_exposes_no_cal1card_values(self, app, client):
        """The Cal1Card URL, username and password all live in a secret and none of them appears in the public config."""
        secret = {'url': 'https://url-sentinel.example.com', 'username': 'u-sentinel', 'password': 'p-sentinel'}
        with override_config(app, 'SECRETS_OVERRIDES', {'cal1card-photo-api': secret}):
            response = client.get('/api/config')
        assert 'cal1cardPhotoApiUrl' not in response.json
        body = response.get_data(as_text=True)
        for sentinel in ('url-sentinel', 'u-sentinel', 'p-sentinel', 'secretsOverrides', 'cal1cardPhotoApiUsername', 'cal1cardPhotoApiPassword'):
            assert sentinel not in body

    def test_ping(self, client):
        """Answers the phone when pinged."""
        response = client.get('/api/ping')
        assert response.status_code == 200
        assert response.json['app'] is True
        assert response.json['rds'] is True
        assert response.json['redshift'] is True

    def test_version(self, client):
        """Reports a version."""
        response = client.get('/api/version')
        assert response.status_code == 200
        assert response.json['version']


class TestConfigDisplayValues:
    """Secret-backed URLs appear on /api/config for signed-in users only."""

    SECRETS = {
        'asc-athletes-api': {'api_key': 'asc-key-sentinel', 'url': 'https://asc.example.com/feed.php'},
        'cal1card-photo-api': {'url': 'https://photos.example.com', 'username': 'u-sentinel', 'password': 'p-sentinel'},
        'canvas-http': {'url': 'https://canvas.example.com', 'account_id': 7, 'tokens': ['token-sentinel']},
        'canvas-data-api': {'host': 'canvas-data.example.com', 'api_key': 'dapi-key-sentinel', 'api_secret': 'dapi-secret-sentinel'},
        'ycbm': {
            'base_url': 'https://ycbm.example.com/v1/',
            'organization_uuid': 'org-sentinel',
            'username': 'ycbm-user-sentinel',
            'password': 'ycbm-pw-sentinel',
        },
    }

    def test_signed_in_user_sees_urls_and_nothing_else_from_the_secrets(self, app, client):
        login(client)
        with override_config(app, 'SECRETS_OVERRIDES', self.SECRETS):
            response = client.get('/api/config')
        assert response.json['ascAthletesApiUrl'] == 'https://asc.example.com/feed.php'
        assert response.json['cal1cardPhotoApiUrl'] == 'https://photos.example.com'
        assert response.json['canvasHttpUrl'] == 'https://canvas.example.com'
        assert response.json['canvasDataHost'] == 'canvas-data.example.com'
        assert response.json['ycbmBaseUrl'] == 'https://ycbm.example.com/v1/'
        body = response.get_data(as_text=True)
        secret_values = (
            'asc-key-sentinel', 'u-sentinel', 'p-sentinel', 'token-sentinel', 'dapi-key-sentinel', 'dapi-secret-sentinel',
            'org-sentinel', 'ycbm-user-sentinel', 'ycbm-pw-sentinel',
        )
        secret_field_names = ('apiKey', 'apiSecret', 'password', 'username', 'tokens', 'accountId', 'organizationUuid')
        for sentinel in secret_values + secret_field_names:
            assert sentinel not in body

    def test_anonymous_caller_gets_neither_url_nor_a_secret_lookup(self, app, client, monkeypatch):
        def fail(*_args, **_kwargs):
            raise AssertionError('secrets must not be read for an anonymous request')

        monkeypatch.setattr(secrets_manager, 'get_secret', fail)
        with override_config(app, 'SECRETS_OVERRIDES', self.SECRETS):
            response = client.get('/api/config')
        assert response.status_code == 200
        assert 'ascAthletesApiUrl' not in response.json
        assert 'cal1cardPhotoApiUrl' not in response.json
        assert 'canvasHttpUrl' not in response.json
        assert 'canvasDataHost' not in response.json
        assert 'ycbmBaseUrl' not in response.json

    def test_missing_secret_shows_null_and_does_not_fail(self, app, client):
        login(client)
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            response = client.get('/api/config')
        assert response.status_code == 200
        assert response.json['ascAthletesApiUrl'] is None
        assert response.json['cal1cardPhotoApiUrl'] is None

    def test_unexpected_lookup_failure_does_not_fail_the_endpoint(self, client, monkeypatch):
        def explode(*_args, **_kwargs):
            raise RuntimeError('boom')

        monkeypatch.setattr(secrets_manager, 'get_secret', explode)
        login(client)
        response = client.get('/api/config')
        assert response.status_code == 200
        assert response.json['ascAthletesApiUrl'] is None
        assert response.json['jobSchedulingEnabled'] is True

    def test_non_string_value_is_not_displayed(self, app, client):
        login(client)
        secrets = {**self.SECRETS, 'asc-athletes-api': {'api_key': 'k', 'url': {'nested': 'value'}}}
        with override_config(app, 'SECRETS_OVERRIDES', secrets):
            response = client.get('/api/config')
        assert response.json['ascAthletesApiUrl'] is None

    def test_lookups_are_cached(self, client, monkeypatch):
        calls = []

        def record(secret_id, cache_seconds=0):
            calls.append((secret_id, cache_seconds))
            return {'url': 'https://x.example.com'}

        monkeypatch.setattr(secrets_manager, 'get_secret', record)
        login(client)
        client.get('/api/config')
        assert calls == [('asc-athletes-api', 300), ('cal1card-photo-api', 300), ('canvas-http', 300), ('canvas-data-api', 300), ('ycbm', 300)]
