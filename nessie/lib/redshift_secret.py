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

from nessie.externals import secrets_manager

"""Redshift connection settings, kept in Secrets Manager and shared by the Redshift client and by code that needs the database name.

Connection settings use the key names of the standard AWS database secret structure (username, password, host, port, dbname, plus
engine and the cluster or instance identifier, which Nessie ignores), so that Secrets Manager rotation can be enabled on these
secrets later. Extra keys are allowed. See https://docs.aws.amazon.com/secretsmanager/latest/userguide/reference_secret_json_structure.html
"""

REDSHIFT_SECRET_ID = 'redshift'  # noqa: S105

# Keep the settings for the life of the process: connections are opened constantly, often from several job threads at once.
# They are refetched if the database rejects the password (see redshift._handle_psycopg2_error).
CACHE_SECONDS = secrets_manager.CACHE_FOREVER


def get_connection_settings():
    """Return psycopg2 connection arguments, or raise RuntimeError if the secret is missing or malformed."""
    secret = _get_secret()
    return {
        'dbname': secret['dbname'],
        'host': secret['host'],
        'port': int(secret['port']),
        'user': secret['username'],
        'password': secret['password'],
    }


def get_database_name():
    return _get_secret()['dbname']


def get_dblink_name():
    """Name of the RDS dblink server that points at Redshift."""
    return get_database_name() + '_redshift'


def _get_secret():
    secret = secrets_manager.get_secret(REDSHIFT_SECRET_ID, cache_seconds=CACHE_SECONDS)
    problems = []
    if not secret:
        problems.append('secret not found')
    else:
        string_keys = ('dbname', 'host', 'username', 'password')
        problems += [f'"{key}" must be a non-empty string' for key in string_keys if not _non_empty_string(secret.get(key))]
        if not _valid_port(secret.get('port')):
            problems.append('"port" must be an integer')
    if problems:
        raise RuntimeError(f'Redshift connection settings unavailable (secret id {REDSHIFT_SECRET_ID}): {"; ".join(problems)}')
    return secret


def _non_empty_string(value):
    return isinstance(value, str) and bool(value)


def _valid_port(value):
    return (isinstance(value, int) and not isinstance(value, bool)) or (isinstance(value, str) and value.isdigit())
