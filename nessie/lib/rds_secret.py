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
from nessie.lib import db_uri

"""URI for Nessie's own RDS database, built at runtime from a Secrets Manager secret."""

RDS_SECRET_ID = 'rds'  # noqa: S105

# Connections are opened constantly, often from several job threads at once, so keep the secret for the life of the process.
# It is refetched if the database rejects the password (see rds._handle_authentication_failure). Engines that Flask-SQLAlchemy
# and the job scheduler create at startup hold the URI they were built with until the process restarts.
CACHE_SECONDS = secrets_manager.CACHE_FOREVER


def get_database_uri():
    """Return a postgresql:// URI, or raise RuntimeError if the secret is missing or malformed. The URI contains the password."""
    secret = secrets_manager.get_secret(RDS_SECRET_ID, cache_seconds=CACHE_SECONDS)
    problems = ['secret not found'] if not secret else db_uri.connection_problems(secret)
    if problems:
        raise RuntimeError(f'RDS connection settings unavailable (secret id {RDS_SECRET_ID}): {"; ".join(problems)}')
    return db_uri.build_uri(secret)
