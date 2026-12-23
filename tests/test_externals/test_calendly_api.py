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
from datetime import datetime, timedelta

import boto3
import moto
import pytest
import pytz

from nessie.externals import calendly_api
from nessie.jobs.background_job import BackgroundJobError
from nessie.lib.mockingbird import MockResponse, register_mock
from tests.util import override_config


class TestCalendlyApi:
    """Calendly API client."""

    def test_calendly_server_error_with_retry(self, app):
        """Retry Calendly API if error."""
        with app.app_context():
            calendly_error = MockResponse(500, {}, '{"message": "Internal server error."}')
            with (
                register_mock(calendly_api._get_authorized_response, calendly_error),
                override_config(app, 'CALENDLY_RETRY_IF_API_ERROR', True),
            ):
                with pytest.raises(BackgroundJobError) as error:
                    calendly_api.get_scheduled_events(
                        min_start_time=datetime.now(pytz.utc),
                        max_start_time=datetime.now(pytz.utc) + timedelta(days=1),
                    )
                # Verify that retry DID happen.
                for snippet in (
                    'Calendly API call failed (twice with retry)',
                    'URL: https://api.calendly.com/organizations',
                ):
                    assert snippet in str(error.value)

    def test_calendly_server_error_without_retry(self, app):
        """Do NOT retry Calendly API if error."""
        with app.app_context():
            calendly_error = MockResponse(500, {}, '{"message": "Internal server error."}')
            with (
                register_mock(calendly_api._get_authorized_response, calendly_error),
                override_config(app, 'CALENDLY_RETRY_IF_API_ERROR', False),
            ):
                with pytest.raises(BackgroundJobError) as error:
                    calendly_api.get_scheduled_events(
                        min_start_time=datetime.now(pytz.utc),
                        max_start_time=datetime.now(pytz.utc) + timedelta(days=1),
                    )
                # Verify that retry DID NOT happen.
                for snippet in (
                    'Calendly API call failed',
                    'URL: https://api.calendly.com/organizations',
                ):
                    assert snippet in str(error.value)


class TestCalendlyAuthToken:
    """The bearer token comes from Secrets Manager."""

    def test_token_sent_as_bearer(self, app, monkeypatch):
        sent = []
        real_get = calendly_api.requests.get

        def spy(headers, url):
            sent.append(headers['Authorization'])
            return real_get(headers=headers, url=url)

        monkeypatch.setattr(calendly_api.requests, 'get', spy)
        with override_config(app, 'SECRETS_OVERRIDES', {'calendly': {'auth_token': 'token-from-secret'}}):
            assert calendly_api._get_authorized_response('https://api.calendly.com/organizations/abc').status_code == 200
        assert sent == ['Bearer token-from-secret']

    def test_token_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/calendly."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/calendly',
                SecretString=json.dumps({'auth_token': 'qa-token', 'organization_uuid': 'qa-org'}),
            )
            assert calendly_api.get_auth_token() == 'qa-token'
            assert calendly_api.get_organization_uuid() == 'qa-org'

    @pytest.mark.parametrize('secret', [None, {}, {'auth_token': ''}, {'organization_uuid': 'org-only'}])
    def test_unusable_secret_raises(self, app, secret):
        overrides = {} if secret is None else {'calendly': secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            calendly_api.get_auth_token()

    @pytest.mark.parametrize('secret', [None, {}, {'organization_uuid': ''}, {'auth_token': 'token-only'}])
    def test_unusable_secret_raises_for_organization_uuid(self, app, secret):
        overrides = {} if secret is None else {'calendly': secret}
        with (
            override_config(app, 'SECRETS_OVERRIDES', overrides),
            moto.mock_aws(),
            pytest.raises(RuntimeError, match='organization_uuid unavailable'),
        ):
            calendly_api.get_organization_uuid()

    def test_organization_request_uses_secret_uuid(self, app, monkeypatch):
        class FakeResponse:
            def json(self):
                return {}

        paths = []

        def fake_request(path, **_kwargs):
            paths.append(path)
            return FakeResponse()

        monkeypatch.setattr(calendly_api, '_make_calendly_api_request', fake_request)
        with override_config(app, 'SECRETS_OVERRIDES', {'calendly': {'organization_uuid': 'org-from-secret', 'auth_token': 't'}}):
            calendly_api._get_organization_object('t')
        assert paths == ['/organizations/org-from-secret']

    def test_paged_invitees_fetch_secret_once(self, app, monkeypatch):  # noqa: ARG002
        lookups = []
        monkeypatch.setattr(calendly_api.secrets_manager, 'get_secret', lambda secret_id: lookups.append(secret_id) or {'auth_token': 't'})
        pages = iter([(['a'], 'p2'), (['b'], 'p3'), (['c'], None)])
        tokens = []

        def fake_page(event_uuid, page_token=None, auth_token=None):
            tokens.append(auth_token)
            return next(pages)

        monkeypatch.setattr(calendly_api, '_get_event_invitees', fake_page)
        assert calendly_api.get_event_invitees('uuid') == ['a', 'b', 'c']
        assert lookups == ['calendly']
        assert tokens == ['t', 't', 't']

    def test_supplied_token_skips_lookup(self, monkeypatch):
        def fail(_secret_id):
            raise AssertionError('secret should not be fetched')

        monkeypatch.setattr(calendly_api.secrets_manager, 'get_secret', fail)
        monkeypatch.setattr(calendly_api, '_get_event_invitees', lambda *_args, **_kwargs: (['x'], None))
        assert calendly_api.get_event_invitees('uuid', auth_token='given') == ['x']  # noqa: S106

    def test_secrets_not_in_config(self, app):
        assert 'CALENDLY_AUTH_TOKEN' not in app.config
        assert 'CALENDLY_ORGANIZATION_UUID' not in app.config
