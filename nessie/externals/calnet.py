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


import ssl

import ldap3

from nessie.externals import secrets_manager
from nessie.lib import mockingbird

SCHEMA_DICT = {
    'berkeleyEduAffiliations': 'affiliations',
    'berkeleyEduAlternateID': 'campus_email',
    'berkeleyEduCSID': 'csid',
    'berkeleyEduPrimaryDeptUnit': 'primary_dept_code',
    'cn': 'sortable_name',
    'departmentNumber': 'dept_code',
    'displayName': 'name',
    'mail': 'email',
    'givenName': 'first_name',
    'sn': 'last_name',
    'title': 'title',
    'uid': 'uid',
}

BATCH_QUERY_MAXIMUM = 500

LDAP_SECRET_ID = 'ldap'  # noqa: S105


def get_ldap_settings():
    """Return the LDAP server host, bind DN and bind password, or raise RuntimeError if the secret is missing or incomplete."""
    secret = secrets_manager.get_secret(LDAP_SECRET_ID)
    keys = ('host', 'bind', 'password')
    missing = keys if not secret else [key for key in keys if not (isinstance(secret.get(key), str) and secret[key])]
    if missing:
        raise RuntimeError(f'LDAP settings unavailable (secret id {LDAP_SECRET_ID}, missing or invalid keys {list(missing)})')
    return {key: secret[key] for key in keys}


def client(app):
    if mockingbird._environment_supports_mocks():
        c = MockClient(app)
    else:
        c = Client(app)
    return c


class Client:
    def __init__(self, app):
        self.app = app
        settings = get_ldap_settings()
        self.host = settings['host']
        self.bind = settings['bind']
        self.password = settings['password']
        tls = ldap3.Tls(validate=ssl.CERT_REQUIRED)
        server = ldap3.Server(self.host, port=636, use_ssl=True, get_info=ldap3.ALL, tls=tls)
        self.server = server

    def connect(self):
        return ldap3.Connection(
            self.server,
            user=self.bind,
            password=self.password,
            client_strategy=ldap3.SAFE_SYNC,
            auto_bind=ldap3.AUTO_BIND_TLS_BEFORE_BIND,
        )

    def search_csids(self, csids):
        return self._search(csids, 'berkeleyeducsid', 'csid')

    def search_uids(self, uids):
        return self._search(uids, 'uid', 'uid')

    def search_emails(self, emails):
        return self._search(emails, 'berkeleyEduAlternateID', 'campus_email')

    def _search(self, ids, ldap_id_type, id_key_in_ldap_result):
        all_out = []
        for i in range(0, len(ids), BATCH_QUERY_MAXIMUM):
            batch = ids[i:i + BATCH_QUERY_MAXIMUM]
            with self.connect() as conn:
                matches = self._ldap_search(conn, batch, ldap_id_type)
                all_out += matches
                ids_of_persons_found = [p[id_key_in_ldap_result] for p in matches]
                ids_not_found = [person_id for person_id in batch if person_id not in ids_of_persons_found]
                if ids_not_found:
                    # Next, with no-match ids, search for 'expired users' in LDAP.
                    expired_users = self._ldap_search(conn, ids_not_found, ldap_id_type, search_expired=True)
                    all_out += expired_users
                    for p in expired_users:
                        ids_not_found.remove(p[id_key_in_ldap_result])
                    if ids_not_found:
                        self.app.logger.warning(f'Did not find: {ids_not_found}')
        return all_out

    @classmethod
    def _ldap_search(cls, conn, ids, ldap_id_type, search_expired=False):
        search_filter = cls._ldap_search_filter(ids, ldap_id_type, search_expired)
        status, result, response, _ = conn.search('dc=berkeley,dc=edu', search_filter, attributes=ldap3.ALL_ATTRIBUTES)
        return [_attributes_to_dict(entry) for entry in response]

    @classmethod
    def _ldap_search_filter(cls, ids, ldap_id_type, search_expired=False):
        ids_filter = ''.join(f'({ldap_id_type}={_id})' for _id in ids)
        ou_scope = '(ou=expired people)' if search_expired else '(ou=people) (ou=advcon people)'
        return f"""(&
            (objectclass=person)
            (|
                {ids_filter}
            )
            (|
                { ou_scope }
            )
        )"""


class MockClient(Client):

    def __init__(self, app):
        self.app = app
        settings = get_ldap_settings()
        self.host = settings['host']
        self.bind = settings['bind']
        self.password = settings['password']
        server = ldap3.Server.from_definition(self.host, _fixture_path('server_info'), _fixture_path('server_schema'))
        self.server = server

    def connect(self):
        conn = ldap3.Connection(self.server, user=self.bind, password=self.password, client_strategy=ldap3.MOCK_SYNC)
        conn.strategy.entries_from_json(_fixture_path('search_entries'))
        return conn


def get_attribute(p, key):
    if not p:
        return None
    elif isinstance(p[key], list):
        return p[key][0]
    else:
        return p[key]


def get_dept_code(p):
    return p and (p['primary_dept_code'] or p['dept_code'])


def split_sortable_name(entry):
    if 'sortable_name' not in entry:
        name_split = []
    elif isinstance(entry['sortable_name'], list):
        name_split = entry['sortable_name'][0].split(',')
    else:
        name_split = entry['sortable_name'].split(',')
    full_name = [name.strip() for name in reversed(name_split)]
    first_name = full_name[0] if len(full_name) else ''
    last_name = full_name[1] if len(full_name) > 1 else ''
    return first_name, last_name


def _attributes_to_dict(entry):
    out = dict.fromkeys(SCHEMA_DICT.values(), None)
    for attr in SCHEMA_DICT:
        if attr in entry.get('attributes', {}):
            attr_value = entry['attributes'][attr]
            if type(attr_value) is list and attr != 'berkeleyEduAffiliations':
                if len(attr_value):
                    attr_value = attr_value[0]
                else:
                    attr_value = None
            out[SCHEMA_DICT[attr]] = attr_value
    return out


def _fixture_path(pattern):
    fixtures_path = mockingbird._get_fixtures_path()
    return f'{fixtures_path}/calnet_{pattern}.json'
