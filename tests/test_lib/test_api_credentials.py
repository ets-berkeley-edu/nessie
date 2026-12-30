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
import json

import boto3
import moto
import pytest

from nessie.api import auth_helper
from nessie.lib import api_credentials, dispatcher
from tests.util import override_config

SECRET = {'username': 'worker', 'password': 'pw', 'upload_keys': ['key-1', 'key-2'], 'worker_host': 'worker.example.com'}


@pytest.fixture
def secret(app):
    with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': SECRET}):
        yield SECRET


class TestApiCredentials:

    def test_secret_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/nessie-api."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/nessie-api',
                SecretString=json.dumps(SECRET),
            )
            assert api_credentials.get_api_credentials() == ('worker', 'pw')
            assert api_credentials.get_upload_keys() == ['key-1', 'key-2']

    def test_empty_upload_keys_allowed(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': {**SECRET, 'upload_keys': []}}):
            assert api_credentials.get_upload_keys() == []

    @pytest.mark.parametrize('bad_secret', [
        None,
        {},
        {**SECRET, 'username': ''},
        {**SECRET, 'password': None},
        {'upload_keys': [], 'worker_host': 'worker.example.com'},
    ])
    def test_unusable_credentials_raise(self, app, bad_secret):
        overrides = {} if bad_secret is None else {'nessie-api': bad_secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            api_credentials.get_api_credentials()

    @pytest.mark.parametrize('bad_secret', [
        None,
        {},
        {**SECRET, 'upload_keys': 'key-1'},
        {**SECRET, 'upload_keys': ['ok', '']},
        {'username': 'u', 'password': 'p'},
    ])
    def test_unusable_upload_keys_raise(self, app, bad_secret):
        overrides = {} if bad_secret is None else {'nessie-api': bad_secret}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            api_credentials.get_upload_keys()

    def test_each_accessor_needs_only_its_own_keys(self, app):
        """A worker instance has no worker_host, and a highlands-only secret need not carry upload keys, so keys are checked per use."""
        with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': {'username': 'u', 'password': 'p'}}):
            assert api_credentials.get_api_credentials() == ('u', 'p')
            with pytest.raises(RuntimeError, match='worker_host'):
                api_credentials.get_worker_host()
        with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': {'worker_host': 'worker.example.com'}}):
            assert api_credentials.get_worker_host() == 'worker.example.com'
            with pytest.raises(RuntimeError, match='username'):
                api_credentials.get_api_credentials()

    @pytest.mark.parametrize('host', ['worker.example.com', 'worker.example.com:8443', 'localhost', 'localhost:5001', '127.0.0.1:5001'])
    def test_worker_host_accepted(self, app, host):
        with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': {**SECRET, 'worker_host': host}}):
            assert api_credentials.get_worker_host() == host

    @pytest.mark.parametrize('host', [
        None,
        '',
        7,
        'https://worker.example.com',
        'worker.example.com/path',
        'worker.example.com:',
        'worker.example.com:port',
        'worker.example.com:0',
        'worker.example.com:70000',
        'user@worker.example.com',
        'worker example.com',
        ' worker.example.com',
    ])
    def test_worker_host_rejected_without_leaking_it(self, app, host):
        overrides = {'nessie-api': {**SECRET, 'worker_host': host}}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), pytest.raises(RuntimeError, match='worker_host') as error:
            api_credentials.get_worker_host()
        assert 'worker.example.com' not in str(error.value)

    def test_config_no_longer_holds_credentials(self, app):
        for key in ('API_USERNAME', 'API_PASSWORD', 'API_UPLOAD_KEYS', 'WORKER_HOST'):
            assert key not in app.config


class TestSharedBySecret:
    """Inbound auth and outbound dispatch must read the same secret."""

    def test_auth_helper_accepts_secret_credentials(self, secret):  # noqa: ARG002
        assert auth_helper.valid_worker_credentials('worker', 'pw')

    @pytest.mark.parametrize(('username', 'password'), [
        ('worker', 'wrong'),
        ('wrong', 'pw'),
        ('', ''),
        (None, None),
        ('worker', None),
        ('wörker', 'pw'),
    ])
    def test_auth_helper_rejects_others(self, secret, username, password):  # noqa: ARG002
        assert not auth_helper.valid_worker_credentials(username, password)

    def test_dispatcher_sends_secret_credentials(self, secret, monkeypatch):  # noqa: ARG002
        sent = {}
        monkeypatch.setattr(dispatcher.http, 'request', lambda _url, headers, **_kwargs: sent.update(headers=headers))
        dispatcher.request('https://worker.example.com/api/job/x', {})
        expected = base64.b64encode(b'worker:pw').decode()
        assert sent['headers']['Authorization'] == f'Basic {expected}'

    def test_dispatcher_credentials_pass_auth_helper(self, secret, monkeypatch):  # noqa: ARG002
        """What the dispatcher sends is exactly what auth_helper accepts, because both read one secret."""
        sent = {}
        monkeypatch.setattr(dispatcher.http, 'request', lambda _url, headers, **_kwargs: sent.update(headers=headers))
        dispatcher.request('https://worker.example.com/api/job/x', {})
        encoded = sent['headers']['Authorization'].removeprefix('Basic ')
        username, password = base64.b64decode(encoded).decode().split(':', 1)
        assert auth_helper.valid_worker_credentials(username, password)

    def test_rotation_reaches_both_paths(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': {**SECRET, 'password': 'rotated'}}):
            assert auth_helper.valid_worker_credentials('worker', 'rotated')
            assert not auth_helper.valid_worker_credentials('worker', 'pw')


class TestEndpointAuth:

    def test_worker_credentials_via_endpoint(self, app, client, secret):  # noqa: ARG002
        from tests.util import get_basic_auth
        ok = get_basic_auth(client=client, path='/api/admin/runnable_jobs', credentials=('worker', 'pw'))
        assert ok.status_code == 200
        bad = get_basic_auth(client=client, path='/api/admin/runnable_jobs', credentials=('worker', 'nope'))
        assert bad.status_code == 401

    def test_upload_key_via_endpoint(self, app, client, secret):  # noqa: ARG002
        accepted = client.post('/api/upload/coe_advisees', headers={'app-key': 'key-2'})
        refused = client.post('/api/upload/coe_advisees', headers={'app-key': 'key-3'})
        missing = client.post('/api/upload/coe_advisees')
        assert accepted.status_code != 401
        assert refused.status_code == 401
        assert missing.status_code == 401

    def test_unavailable_secret_fails_closed_without_leaking(self, app, client):
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            from tests.util import get_basic_auth
            response = get_basic_auth(client=client, path='/api/admin/runnable_jobs', credentials=('worker', 'pw'))
        assert response.status_code == 500
        assert 'nessie-api' not in response.get_data(as_text=True)


class TestDispatcherUrl:
    """Jobs are dispatched to the worker host named in the secret."""

    def test_url_uses_the_secret_host_over_https(self, secret):  # noqa: ARG002
        assert dispatcher.build_url('sync_file_to_s3') == 'https://worker.example.com/api/job/sync_file_to_s3'

    @pytest.mark.parametrize(('host', 'scheme'), [
        ('localhost', 'http'),
        ('localhost:5001', 'http'),
        ('127.0.0.1:5001', 'http'),
        ('worker.example.com', 'https'),
        ('worker.example.com:8443', 'https'),
        ('localhost.example.com', 'https'),
        ('localhost.example.com:5001', 'https'),
        ('localhostile', 'https'),
    ])
    def test_plain_http_only_for_this_machine(self, app, host, scheme):
        """Only an exact local host gets plain http, since the request carries credentials."""
        with override_config(app, 'SECRETS_OVERRIDES', {'nessie-api': {**SECRET, 'worker_host': host}}):
            assert dispatcher.build_url('x').startswith(f'{scheme}://{host}/')

    def test_dispatch_requests_go_to_the_secret_host_with_the_secret_credentials(self, secret, monkeypatch):  # noqa: ARG002
        sent = {}
        monkeypatch.setattr(dispatcher.http, 'request', lambda url, headers, **_kwargs: sent.update(url=url, headers=headers) or None)
        dispatcher.request(dispatcher.build_url('sync_file_to_s3'), {})
        assert sent['url'] == 'https://worker.example.com/api/job/sync_file_to_s3'
        assert sent['headers']['Authorization'] == 'Basic ' + base64.b64encode(b'worker:pw').decode()

    def test_missing_worker_host_fails_clearly(self, app):
        overrides = {'nessie-api': {'username': 'u', 'password': 'p'}}
        with override_config(app, 'SECRETS_OVERRIDES', overrides), pytest.raises(RuntimeError, match='worker_host'):
            dispatcher.build_url('x')

