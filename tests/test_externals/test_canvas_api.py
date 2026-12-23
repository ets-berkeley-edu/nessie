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


class TestCanvasTokens:
    """Canvas HTTP tokens come from Secrets Manager."""

    def test_token_chosen_at_random_from_secret(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-http': {'tokens': ['a', 'b']}}):
            assert {canvas_api._get_token() for _ in range(100)} == {'a', 'b'}

    def test_tokens_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/canvas-http."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/canvas-http',
                SecretString=json.dumps({'tokens': ['qa-token']}),
            )
            assert canvas_api._get_tokens() == ['qa-token']

    @pytest.mark.parametrize('secret', [None, {}, {'tokens': []}, {'tokens': 'not-a-list'}])
    def test_unusable_secret_raises(self, app, secret):
        overrides = {} if secret is None else {'canvas-http': secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            canvas_api._get_tokens()

    def test_paged_request_fetches_secret_once(self, app, monkeypatch):  # noqa: ARG002
        """One lookup per paged request, with a random token still chosen for each page."""
        lookups = []
        monkeypatch.setattr(canvas_api.secrets_manager, 'get_secret', lambda secret_id: lookups.append(secret_id) or {'tokens': ['a', 'b']})
        pages = iter(['http://canvas/page2', 'http://canvas/page3', None])
        monkeypatch.setattr(canvas_api.http, 'get_next_page', lambda _response: next(pages))
        sent_tokens = []

        class FakeResponse:
            def json(self):
                return [1]

        def fake_request(_url, auth_headers):
            sent_tokens.append(auth_headers['Authorization'].removeprefix('Bearer '))
            return FakeResponse()

        monkeypatch.setattr(canvas_api.http, 'request', fake_request)
        results = canvas_api.paged_request('/api/v1/anything', lambda _url: nullcontext())
        assert results == [1, 1, 1]
        assert lookups == ['canvas-http']
        assert set(sent_tokens) <= {'a', 'b'}
        assert len(sent_tokens) == 3
