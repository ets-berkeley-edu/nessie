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
from datetime import datetime

import boto3
import moto
import pytest

from nessie.externals import ycbm_api
from nessie.lib.mockingbird import MockResponse, register_mock
from tests.util import override_config


class TestYcbmApi:
    """YouCanBookMe API client."""

    def test_bookings(self, app):  # noqa: ARG002
        """Returns course enrollments."""
        feed = ycbm_api.get_bookings_for_date(datetime.strptime('2021-06-04', '%Y-%m-%d'))
        assert feed
        assert len(feed) == 2
        assert feed[0]['title'] == 'L&S Advising Appt:  Laverne DeFazio/Lenny Kosnowski'
        assert feed[0]['teamMember']['name'] == 'Laverne DeFazio'
        assert feed[1]['title'] == 'L&S Advising Appt:  Shirley Feeney/Andrew Squiggman'
        assert feed[1]['teamMember']['name'] == 'Shirley Feeney'

    def test_server_error(self, app, caplog):  # noqa: ARG002
        """Logs unexpected server errors."""
        ycbm_error = MockResponse(500, {}, '{"message": "Internal server error."}')
        with register_mock(ycbm_api.get_authorized_response, ycbm_error):
            response = ycbm_api.get_bookings_for_date(datetime.strptime('2021-06-04', '%Y-%m-%d'))
            assert '500 Server Error' in caplog.text
            assert not response


class TestYcbmSecret:
    """Credentials and organization UUID come from Secrets Manager."""

    SECRET = {'base_url': 'https://api.youcanbook.me/v1/', 'username': 'u', 'password': 'p', 'organization_uuid': 'org-123'}

    def test_request_url_and_auth_from_secret(self, app, monkeypatch):  # noqa: ARG002
        """Builds <base>/<organization_uuid>/bookings and sends the secret's credentials on every page."""
        calls = []

        class FakeResponse:
            def __init__(self, page):
                self.links = {'next': {'url': 'http://next-page'}} if page == 1 else {}

            def json(self):
                return [{'startsAt': '2021-06-04T09:00:00Z'}]

        def fake_response(url, auth=None):
            calls.append((url, auth.username, auth.password))
            return FakeResponse(len(calls))

        monkeypatch.setattr(ycbm_api, 'get_authorized_response', fake_response)
        lookups = []
        monkeypatch.setattr(ycbm_api.secrets_manager, 'get_secret', lambda secret_id: lookups.append(secret_id) or self.SECRET)
        bookings = ycbm_api.get_bookings_for_date(datetime.strptime('2021-06-04', '%Y-%m-%d'))
        assert len(bookings) == 2
        assert calls[0][0].startswith('https://api.youcanbook.me/v1/org-123/bookings?')
        assert calls[1][0] == 'http://next-page'
        assert {(c[1], c[2]) for c in calls} == {('u', 'p')}
        assert lookups == ['ycbm']

    def test_base_url_tolerates_missing_trailing_slash(self, app, monkeypatch):
        urls = []
        monkeypatch.setattr(ycbm_api, 'get_authorized_response', lambda url, auth=None: urls.append(url))  # noqa: ARG005
        secret = {**self.SECRET, 'base_url': 'https://api.youcanbook.me/v1'}
        with override_config(app, 'SECRETS_OVERRIDES', {'ycbm': secret}):
            ycbm_api.get_bookings_for_date(datetime.strptime('2021-06-04', '%Y-%m-%d'))
        assert urls[0].startswith('https://api.youcanbook.me/v1/org-123/bookings?')

    def test_authorized_response_defaults_to_secret_auth(self, app, monkeypatch):
        """Without explicit auth, get_authorized_response looks the credentials up itself."""
        sent = []
        real_request = ycbm_api.http.request

        def spy(url, auth=None):
            sent.append((auth.username, auth.password))
            return real_request(url, auth=auth)

        monkeypatch.setattr(ycbm_api.http, 'request', spy)
        with override_config(app, 'SECRETS_OVERRIDES', {'ycbm': self.SECRET}):
            assert ycbm_api.get_authorized_response('https://api.youcanbook.me/v1/org-123/bookings')
        assert sent == [('u', 'p')]

    def test_secret_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/ycbm."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/ycbm',
                SecretString=json.dumps(self.SECRET),
            )
            assert ycbm_api.get_secret() == self.SECRET

    def test_requests_go_to_the_base_url_in_the_secret(self, app, monkeypatch):
        urls = []
        monkeypatch.setattr(ycbm_api, 'get_authorized_response', lambda url, auth=None: urls.append(url))  # noqa: ARG005
        secret = {**self.SECRET, 'base_url': 'https://ycbm.example.com/api/v2/'}
        with override_config(app, 'SECRETS_OVERRIDES', {'ycbm': secret}):
            ycbm_api.get_bookings_for_date(datetime.strptime('2021-06-04', '%Y-%m-%d'))
        assert urls[0].startswith('https://ycbm.example.com/api/v2/org-123/bookings?')

    @pytest.mark.parametrize('bad', [
        None,
        {'base_url': None},
        {'base_url': ''},
        {'base_url': 'http://api.youcanbook.me/v1/'},
        {'base_url': 'https://user:pw@api.youcanbook.me/v1/'},
        {'base_url': ' https://api.youcanbook.me/v1/'},
        {'username': ''},
        {'password': None},
        {'organization_uuid': ''},
        {'organization_uuid': 'org/../evil'},
        {'organization_uuid': 'org?x=1'},
        {'organization_uuid': 'org#frag'},
        {'organization_uuid': 'org 123'},
        {'organization_uuid': 123},
    ])
    def test_unusable_secret_raises_without_leaking_values(self, app, bad):
        overrides = {} if bad is None else {'ycbm': {**self.SECRET, **bad}}
        with (
            override_config(app, 'SECRETS_OVERRIDES', overrides),
            moto.mock_aws(),
            pytest.raises(RuntimeError, match='unavailable') as error,
        ):
            ycbm_api.get_secret()
        assert 'api.youcanbook.me' not in str(error.value)
        assert 'org-123' not in str(error.value)

    def test_empty_secret_raises(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'ycbm': {}}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            ycbm_api.get_secret()

    @pytest.mark.parametrize('missing_key', ['base_url', 'username', 'password', 'organization_uuid'])
    def test_each_missing_key_is_named(self, app, missing_key):
        secret = {k: v for k, v in self.SECRET.items() if k != missing_key}
        with override_config(app, 'SECRETS_OVERRIDES', {'ycbm': secret}), pytest.raises(RuntimeError, match=missing_key):
            ycbm_api.get_secret()

    def test_nothing_about_the_account_is_in_config(self, app):
        for key in ('YCBM_API_USERNAME', 'YCBM_API_PASSWORD', 'YCBM_BASE_URL'):
            assert key not in app.config
