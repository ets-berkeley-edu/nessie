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

from nessie.externals import b_connected
from tests.util import override_config

RECIPIENT = {'name': 'Oski Bear', 'email': 'oski@example.com'}
SECRET = {'host': 'smtp.example.com', 'port': 587, 'username': 'smtp-user', 'password': 'smtp-pass'}


class FakeSmtp:
    """Records the calls made by BConnected.send."""

    instances = []

    def __init__(self, server, port=None):
        self.server = server
        self.port = port
        self.calls = []
        FakeSmtp.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def noop(self):
        self.calls.append(('noop',))

    def starttls(self):
        self.calls.append(('starttls',))

    def set_debuglevel(self, level):
        self.calls.append(('set_debuglevel', level))

    def login(self, username, password):
        self.calls.append(('login', username, password))

    def sendmail(self, **kwargs):
        self.calls.append(('sendmail', kwargs['to_addrs']))

    def quit(self):
        self.calls.append(('quit',))


@pytest.fixture
def fake_smtp(monkeypatch):
    FakeSmtp.instances = []
    monkeypatch.setattr(b_connected, 'SMTP', FakeSmtp)
    return FakeSmtp


class TestBConnected:

    def test_send_logs_without_touching_secrets_when_email_disabled(self, app, monkeypatch, fake_smtp):
        def fail(_secret_id):
            raise AssertionError('secret should not be fetched')

        monkeypatch.setattr(b_connected.secrets_manager, 'get_secret', fail)
        with override_config(app, 'EMAIL_FEATURE_ENABLED', False):
            assert b_connected.BConnected().send('hello', RECIPIENT, 'Subject')
        assert not fake_smtp.instances

    def test_send_logs_in_with_secret_credentials(self, app, fake_smtp):
        with (
            override_config(app, 'EMAIL_FEATURE_ENABLED', True),
            override_config(app, 'SECRETS_OVERRIDES', {'bcop-smtp': SECRET}),
        ):
            assert b_connected.BConnected().send('hello', RECIPIENT, 'Subject')
        smtp = fake_smtp.instances[0]
        assert (smtp.server, smtp.port) == ('smtp.example.com', 587)
        steps = [call[0] for call in smtp.calls]
        assert steps.index('starttls') < steps.index('login') < steps.index('sendmail')
        assert ('login', 'smtp-user', 'smtp-pass') in smtp.calls

    def test_secret_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/bcop-smtp."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/bcop-smtp',
                SecretString=json.dumps(SECRET),
            )
            assert b_connected.get_smtp_settings() == SECRET

    @pytest.mark.parametrize('missing_key', [None, 'host', 'port', 'username', 'password'])
    def test_incomplete_secret_fails_before_connecting(self, app, fake_smtp, missing_key):
        secret = None if missing_key is None else {k: v for k, v in SECRET.items() if k != missing_key}
        overrides = {} if secret is None else {'bcop-smtp': secret}
        with (
            override_config(app, 'EMAIL_FEATURE_ENABLED', True),
            override_config(app, 'SECRETS_OVERRIDES', overrides),
            moto.mock_aws(),
            pytest.raises(RuntimeError, match='unavailable'),
        ):
            b_connected.BConnected().send('hello', RECIPIENT, 'Subject')
        assert not fake_smtp.instances

    def test_ping_needs_only_the_host_and_port(self, app, fake_smtp):
        with override_config(app, 'SECRETS_OVERRIDES', {'bcop-smtp': {'host': 'smtp.example.com', 'port': '2525'}}):
            assert b_connected.BConnected().ping()
        smtp = fake_smtp.instances[0]
        assert (smtp.server, smtp.port) == ('smtp.example.com', 2525)
        assert smtp.calls == [('noop',)]

    def test_constructing_the_client_never_touches_secrets(self, app, monkeypatch):
        def fail(_secret_id, **_kwargs):
            raise AssertionError('secret should not be fetched')

        monkeypatch.setattr(b_connected.secrets_manager, 'get_secret', fail)
        with override_config(app, 'SECRETS_OVERRIDES', {}):
            b_connected.BConnected()

    @pytest.mark.parametrize('port', [587, '587', 25, 65535])
    def test_port_is_returned_as_an_int(self, app, port):
        with override_config(app, 'SECRETS_OVERRIDES', {'bcop-smtp': {**SECRET, 'port': port}}):
            assert b_connected.get_smtp_settings()['port'] == int(port)

    @pytest.mark.parametrize('bad', [
        {'host': ''},
        {'host': None},
        {'host': 'smtp.example.com:587'},
        {'host': 'smtp://smtp.example.com'},
        {'host': 'smtp.example.com/x'},
        {'host': 'user@smtp.example.com'},
        {'host': 'smtp example.com'},
        {'port': 0},
        {'port': 65536},
        {'port': -1},
        {'port': 'smtp'},
        {'port': True},
        {'port': None},
    ])
    def test_invalid_host_or_port_raises_without_leaking_values(self, app, bad):
        with override_config(app, 'SECRETS_OVERRIDES', {'bcop-smtp': {**SECRET, **bad}}), pytest.raises(RuntimeError, match='unavailable') as error:
            b_connected.get_smtp_settings()
        assert 'smtp-pass' not in str(error.value)
        assert 'smtp.example.com' not in str(error.value)

    def test_nothing_about_the_server_or_account_is_in_config(self, app):
        for key in ('BCOP_SMTP_SERVER', 'BCOP_SMTP_PORT', 'BCOP_SMTP_USERNAME', 'BCOP_SMTP_PASSWORD'):
            assert key not in app.config
