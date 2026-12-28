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

from nessie.externals import secrets_manager
from nessie.lib import db_uri

"""Connection URI for the BI Reports (LA Reports) RDS database, built at runtime from a Secrets Manager secret."""

BI_RDS_LA_REPORTS_SECRET_ID = 'bi-rds-la-reports'  # noqa: S105

# Unquoted SQL identifier: the Tableau user is interpolated into GRANT statements as-is.
SQL_IDENTIFIER_PATTERN = re.compile(r'^[A-Za-z_][A-Za-z0-9_$]*$')


def get_la_reports_uri():
    """Return a postgresql:// URI, or raise RuntimeError if the secret is missing or malformed. The URI contains the password."""
    return db_uri.build_uri(_get_secret(connection=True))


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
            problems += db_uri.connection_problems(secret)
        if tableau_user and not (db_uri.non_empty_string(secret.get('tableau_user')) and SQL_IDENTIFIER_PATTERN.match(secret['tableau_user'])):
            problems.append('"tableau_user" must be an unquoted SQL identifier (letters, digits, underscore, dollar sign)')
    if problems:
        raise RuntimeError(f'BI RDS settings unavailable (secret id {BI_RDS_LA_REPORTS_SECRET_ID}): {"; ".join(problems)}')
    return secret
