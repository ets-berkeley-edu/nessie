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
from contextlib import nullcontext

import boto3
import moto
import pytest

from nessie.externals import canvas_api
from nessie.lib.mockingbird import MockResponse, register_mock
from tests.util import capture_app_logs, override_config


class TestCanvasApi:
    """Canvas API client."""

    def test_course_enrollments(self, app):  # noqa: ARG002
        """Returns course enrollments."""
        feed = canvas_api.get_course_enrollments(7654321)
        assert feed
        assert len(feed) == 44
        assert feed[0]['user_id'] == 9000100
        assert feed[0]['last_activity_at'] == '2017-11-28T23:01:51Z'
        assert feed[43]['user_id'] == 5432100
        assert feed[43]['last_activity_at'] == '2017-11-29T22:15:26Z'

    def test_course_not_found(self, app, caplog):
        """Logs 404 for unknown course."""
        with capture_app_logs(app):
            response = canvas_api.get_course_enrollments(9999999)
            assert '404 Client Error' in caplog.text
            assert not response

    def test_server_error(self, app, caplog):  # noqa: ARG002
        """Logs unexpected server errors."""
        canvas_error = MockResponse(500, {}, '{"message": "Internal server error."}')
        with register_mock(canvas_api.get_course_enrollments, canvas_error):
            response = canvas_api.get_course_enrollments(7654320)
            assert '500 Server Error' in caplog.text
            assert not response


SETTINGS = {'url': 'https://canvas.example.com', 'account_id': 7, 'tokens': ['a', 'b']}


class TestCanvasSettings:
    """The Canvas URL, account id and API tokens come from Secrets Manager."""

    def test_token_chosen_at_random_from_secret(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-http': SETTINGS}):
            assert {canvas_api._get_token() for _ in range(100)} == {'a', 'b'}

    def test_settings_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/canvas-http."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        secret = {'url': 'https://qa.example.com', 'account_id': '12', 'tokens': ['qa-token']}
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/canvas-http',
                SecretString=json.dumps(secret),
            )
            assert canvas_api.get_settings() == {'url': 'https://qa.example.com', 'account_id': 12, 'tokens': ['qa-token']}

    @pytest.mark.parametrize('secret', [
        None,
        {},
        {'account_id': 7, 'tokens': ['a']},
        {'url': 'https://canvas.example.com', 'tokens': ['a']},
        {'url': 'https://canvas.example.com', 'account_id': 7},
        {**SETTINGS, 'tokens': []},
        {**SETTINGS, 'tokens': 'not-a-list'},
        {**SETTINGS, 'tokens': ['a', '']},
        {**SETTINGS, 'tokens': ['a', 3]},
        {**SETTINGS, 'url': ''},
        {**SETTINGS, 'url': 'http://canvas.example.com'},
        {**SETTINGS, 'url': 'https://user:pw@canvas.example.com'},
        {**SETTINGS, 'account_id': 'seven'},
        {**SETTINGS, 'account_id': 0},
        {**SETTINGS, 'account_id': True},
        {**SETTINGS, 'account_id': None},
    ])
    def test_unusable_secret_raises(self, app, secret):
        overrides = {} if secret is None else {'canvas-http': secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            canvas_api.get_settings()

    def test_error_never_contains_values(self, app):
        secret = {'url': 'http://sentinel-host.example.com', 'account_id': 'x', 'tokens': ['sentinel-token', '']}
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-http': secret}), pytest.raises(RuntimeError) as error:
            canvas_api.get_settings()
        assert 'sentinel' not in str(error.value)

    def test_paged_request_uses_url_from_secret_and_fetches_it_once(self, app, monkeypatch):  # noqa: ARG002
        """One lookup per paged request, the URL comes from the secret, and a random token is still chosen for each page."""
        lookups = []
        monkeypatch.setattr(canvas_api.secrets_manager, 'get_secret', lambda secret_id: lookups.append(secret_id) or {**SETTINGS, 'url': 'https://canvas.example.com/'})
        pages = iter(['http://canvas/page2', 'http://canvas/page3', None])
        monkeypatch.setattr(canvas_api.http, 'get_next_page', lambda _response: next(pages))
        sent = []

        class FakeResponse:
            def json(self):
                return [1]

        def fake_request(url, auth_headers):
            sent.append((url, auth_headers['Authorization'].removeprefix('Bearer ')))
            return FakeResponse()

        monkeypatch.setattr(canvas_api.http, 'request', fake_request)
        results = canvas_api.paged_request('/api/v1/anything', lambda _url: nullcontext())
        assert results == [1, 1, 1]
        assert lookups == ['canvas-http']
        assert sent[0][0] == 'https://canvas.example.com/api/v1/anything?per_page=100'
        assert {token for _, token in sent} <= {'a', 'b'}
        assert len(sent) == 3

    def test_csv_report_uses_url_account_and_token_from_secret(self, app, monkeypatch):
        """get_csv_report builds its Canvas client from the secret and asks for the secret's account."""
        calls = {}

        class FakeAccount:
            def create_report(self, *_args, **_kwargs):
                return None

        class FakeCanvas:
            def __init__(self, base_url, access_token):
                calls.update(base_url=base_url, access_token=access_token)

            def get_account(self, account_id):
                calls['account_id'] = account_id
                return FakeAccount()

        monkeypatch.setattr(canvas_api, 'Canvas', FakeCanvas)
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-http': {**SETTINGS, 'tokens': ['only-token']}}):
            assert canvas_api.get_csv_report('users') is None
        assert calls == {'base_url': 'https://canvas.example.com', 'access_token': 'only-token', 'account_id': 7}

    def test_values_not_in_config(self, app):
        assert 'CANVAS_HTTP_TOKENS' not in app.config
        assert 'CANVAS_HTTP_URL' not in app.config
        assert 'CANVAS_BERKELEY_ACCOUNT_ID' not in app.config
