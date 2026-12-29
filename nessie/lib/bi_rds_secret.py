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

import re
from urllib.parse import quote

from nessie.externals import secrets_manager

"""Connection URI for the BI Reports (LA Reports) RDS database, built at runtime from a Secrets Manager secret.

Connection settings use the key names of the standard AWS database secret structure (username, password, host, port, dbname, plus
engine and the cluster or instance identifier, which Nessie ignores), so that Secrets Manager rotation can be enabled on these
secrets later. Extra keys are allowed. See https://docs.aws.amazon.com/secretsmanager/latest/userguide/reference_secret_json_structure.html
The secret also holds tableau_user, a Nessie-specific extra.
"""

BI_RDS_LA_REPORTS_SECRET_ID = 'bi-rds-la-reports'  # noqa: S105

# A hostname, IPv4 address or bare IPv6 address; nothing that could alter the structure of the URI.
HOST_PATTERN = re.compile(r'^[A-Za-z0-9._:-]+$')


# Unquoted SQL identifier: the Tableau user is interpolated into GRANT statements as-is.
SQL_IDENTIFIER_PATTERN = re.compile(r'^[A-Za-z_][A-Za-z0-9_$]*$')


def get_la_reports_uri():
    """Return a postgresql:// URI, or raise RuntimeError if the secret is missing or malformed. The URI contains the password."""
    secret = _get_secret(connection=True)
    host = secret['host']
    if ':' in host:
        host = f'[{host}]'
    username = quote(secret['username'], safe='')
    password = quote(secret['password'], safe='')
    database = quote(secret['dbname'], safe='')
    return f"postgresql://{username}:{password}@{host}:{int(secret['port'])}/{database}"


def get_tableau_user():
    """Return the name of the database role to which BI schemas are granted access for Tableau."""
    return _get_secret(tableau_user=True)['tableau_user']


def _get_secret(connection=False, tableau_user=False):
    secret = secrets_manager.get_secret(BI_RDS_LA_REPORTS_SECRET_ID)
    problems = []
    if not secret:
        problems.append('secret not found')
    else:
        if connection:
            string_keys = ('username', 'password', 'host', 'dbname')
            problems += [f'"{key}" must be a non-empty string' for key in string_keys if not _non_empty_string(secret.get(key))]
            if _non_empty_string(secret.get('host')) and not HOST_PATTERN.match(secret['host']):
                problems.append('"host" must be a hostname or IP address')
            if not _valid_port(secret.get('port')):
                problems.append('"port" must be an integer')
        if tableau_user and not (_non_empty_string(secret.get('tableau_user')) and SQL_IDENTIFIER_PATTERN.match(secret['tableau_user'])):
            problems.append('"tableau_user" must be an unquoted SQL identifier (letters, digits, underscore, dollar sign)')
    if problems:
        raise RuntimeError(f'BI RDS settings unavailable (secret id {BI_RDS_LA_REPORTS_SECRET_ID}): {"; ".join(problems)}')
    return secret


def _non_empty_string(value):
    return isinstance(value, str) and bool(value)


def _valid_port(value):
    return (isinstance(value, int) and not isinstance(value, bool)) or (isinstance(value, str) and value.isdigit())
