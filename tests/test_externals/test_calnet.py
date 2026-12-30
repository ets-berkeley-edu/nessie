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

from nessie.externals import calnet
from tests.util import override_config

SETTINGS = {'host': 'ldap.example.com', 'bind': 'uid=nessie,ou=applications,dc=example,dc=edu', 'password': 'from-secret'}


class TestCalnetSettings:
    """LDAP host, bind DN and password all come from the 'ldap' secret."""

    def test_settings_from_secret_for_both_clients(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'ldap': SETTINGS}):
            for client in (calnet.Client(app), calnet.MockClient(app)):
                assert (client.host, client.bind, client.password) == (SETTINGS['host'], SETTINGS['bind'], SETTINGS['password'])

    def test_settings_fetched_from_secrets_manager(self, app, monkeypatch):
        """With no override, reads nessie/<env>/ldap."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION']).create_secret(
                Name='nessie/qa/ldap',
                SecretString=json.dumps(SETTINGS),
            )
            client = calnet.Client(app)
        assert (client.host, client.bind, client.password) == (SETTINGS['host'], SETTINGS['bind'], SETTINGS['password'])

    def test_missing_secret_raises(self, app, monkeypatch):
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            calnet.Client(app)

    @pytest.mark.parametrize('bad_key', ['host', 'bind', 'password'])
    @pytest.mark.parametrize('bad_value', [None, '', 7])
    def test_incomplete_secret_names_the_key_not_the_values(self, app, bad_key, bad_value):
        secret = {**SETTINGS, bad_key: bad_value}
        with override_config(app, 'SECRETS_OVERRIDES', {'ldap': secret}), pytest.raises(RuntimeError) as error:
            calnet.MockClient(app)
        assert bad_key in str(error.value)
        assert 'ldap.example.com' not in str(error.value)
        assert 'from-secret' not in str(error.value)

    def test_not_in_config(self, app):
        for key in ('LDAP_HOST', 'LDAP_BIND', 'LDAP_PASSWORD'):
            assert key not in app.config
