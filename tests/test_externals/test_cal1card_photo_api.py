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
from requests.auth import HTTPBasicAuth

from nessie.externals import cal1card_photo_api
from nessie.lib.mockingbird import MockResponse, register_mock
from tests.util import override_config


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

    def test_request_uses_credentials_from_secret(self, app):
        """Builds basic auth from the Secrets Manager secret."""
        with override_config(app, 'SECRETS_OVERRIDES', {'cal1card-photo-api': {'username': 'u-from-secret', 'password': 'p-from-secret'}}):
            auth = cal1card_photo_api.cal1card_api_auth()
        assert (auth.username, auth.password) == ('u-from-secret', 'p-from-secret')

    def test_credentials_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/cal1card-photo-api."""
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/cal1card-photo-api',
                SecretString=json.dumps({'username': 'qa-user', 'password': 'qa-pass'}),
            )
            auth = cal1card_photo_api.cal1card_api_auth()
        assert (auth.username, auth.password) == ('qa-user', 'qa-pass')

    def test_missing_secret_raises(self, app, monkeypatch):
        monkeypatch.setenv('EB_ENVIRONMENT', 'nessie-highlands-qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            cal1card_photo_api.cal1card_api_auth()

    def test_supplied_auth_skips_secret_lookup(self, monkeypatch):
        """Does not fetch the secret again when the caller passes auth."""
        def fail(_secret_id):
            raise AssertionError('secret should not be fetched')
        monkeypatch.setattr(cal1card_photo_api.secrets_manager, 'get_secret', fail)
        auth = HTTPBasicAuth('u', 'p')
        assert isinstance(cal1card_photo_api.get_cal1card_photo(61889, auth=auth), bytes)
