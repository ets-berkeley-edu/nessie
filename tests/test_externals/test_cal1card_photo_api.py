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

from nessie.externals import cal1card_photo_api
from nessie.lib.mockingbird import MockResponse, register_mock
from tests.util import override_config

URL = 'https://photos.example.com'


class TestCal1CardPhotoApi:
    """Cal1Card Photo API query."""

    def test_get_photo(self):
        """Returns fixture data."""
        oski_response = cal1card_photo_api.get_cal1card_photo(61889)
        assert isinstance(oski_response, bytes)
        assert len(oski_response) == 3559

    def test_user_not_found(self, caplog):
        """Logs error and returns False when user not found."""
        response = cal1card_photo_api.get_cal1card_photo(9999999)
        assert '404 Client Error' in caplog.text
        assert response is False

    def test_server_error(self, caplog):
        """Logs unexpected server errors and returns informative message."""
        api_error = MockResponse(500, {}, '{"message": "Internal server error."}')
        with register_mock(cal1card_photo_api._get_cal1card_photo, api_error):
            response = cal1card_photo_api._get_cal1card_photo(61889)
            assert '500 Server Error' in caplog.text
            assert not response
            assert response.raw_response.status_code == 500
            assert response.raw_response.json()['message']

    def test_request_uses_url_and_credentials_from_secret(self, app, monkeypatch):
        """Requests go to <secret url>/v1/thumbnail/<uid> with basic auth from the secret; a trailing slash on the URL is harmless."""
        sent = []
        real_request = cal1card_photo_api.http.request

        def spy(url, auth, timeout):
            sent.append((url, auth.username, auth.password))
            return real_request(url, auth=auth, timeout=timeout)

        monkeypatch.setattr(cal1card_photo_api.http, 'request', spy)
        secret = {'url': 'https://photos.example.com/base/', 'username': 'u-from-secret', 'password': 'p-from-secret'}
        with override_config(app, 'SECRETS_OVERRIDES', {'cal1card-photo-api': secret}):
            cal1card_photo_api._get_cal1card_photo(61889)
        assert sent == [('https://photos.example.com/base/v1/thumbnail/61889?id-type=campus-uid', 'u-from-secret', 'p-from-secret')]

    def test_settings_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/cal1card-photo-api."""
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-qa')
        secret = {'url': 'https://photos.example.com', 'username': 'qa-user', 'password': 'qa-pass'}
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/cal1card-photo-api',
                SecretString=json.dumps(secret),
            )
            assert cal1card_photo_api.get_settings() == secret

    @pytest.mark.parametrize('secret', [
        None,
        {},
        {'url': URL, 'username': 'u'},
        {'url': URL, 'password': 'p'},
        {'username': 'u', 'password': 'p'},
        {'url': URL, 'username': '', 'password': 'p'},
        {'url': URL, 'username': 'u', 'password': 7},
        {'url': '', 'username': 'u', 'password': 'p'},
        {'url': 'http://photos.example.com', 'username': 'u', 'password': 'p'},
        {'url': 'https://user:pw@photos.example.com', 'username': 'u', 'password': 'p'},
    ])
    def test_unusable_secret_raises(self, app, secret):
        overrides = {} if secret is None else {'cal1card-photo-api': secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            cal1card_photo_api.get_settings()

    def test_error_never_contains_values(self, app):
        secret = {'url': 'http://sentinel-host.example.com', 'username': 'sentinel-user', 'password': ''}
        with override_config(app, 'SECRETS_OVERRIDES', {'cal1card-photo-api': secret}), pytest.raises(RuntimeError) as error:
            cal1card_photo_api.get_settings()
        assert 'sentinel' not in str(error.value)

    def test_supplied_settings_skip_secret_lookup(self, monkeypatch):
        """Does not fetch the secret again when the caller passes settings."""
        def fail(_secret_id, **_kwargs):
            raise AssertionError('secret should not be fetched')
        monkeypatch.setattr(cal1card_photo_api.secrets_manager, 'get_secret', fail)
        settings = {'url': URL, 'username': 'u', 'password': 'p'}
        assert isinstance(cal1card_photo_api.get_cal1card_photo(61889, settings=settings), bytes)

    def test_url_not_in_config(self, app):
        assert 'CAL1CARD_PHOTO_API_URL' not in app.config
