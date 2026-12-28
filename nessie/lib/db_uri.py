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

"""Validation of a Secrets Manager database secret, and construction of a postgresql:// URI from it."""

# A hostname, IPv4 address or bare IPv6 address; nothing that could alter the structure of the URI.
HOST_PATTERN = re.compile(r'^[A-Za-z0-9._:-]+$')

CONNECTION_STRING_KEYS = ('username', 'password', 'host', 'database')


def connection_problems(secret):
    """Describe what is wrong with a secret that should hold username, password, host, port and database. Never includes values."""
    problems = [f'"{key}" must be a non-empty string' for key in CONNECTION_STRING_KEYS if not non_empty_string(secret.get(key))]
    if non_empty_string(secret.get('host')) and not HOST_PATTERN.match(secret['host']):
        problems.append('"host" must be a hostname or IP address')
    if not valid_port(secret.get('port')):
        problems.append('"port" must be an integer')
    return problems


def build_uri(secret):
    """Return a postgresql:// URI for a secret that has passed connection_problems. The URI contains the password."""
    host = secret['host']
    if ':' in host:
        host = f'[{host}]'
    username = quote(secret['username'], safe='')
    password = quote(secret['password'], safe='')
    database = quote(secret['database'], safe='')
    return f"postgresql://{username}:{password}@{host}:{int(secret['port'])}/{database}"


def non_empty_string(value):
    return isinstance(value, str) and bool(value)


def valid_port(value):
    return (isinstance(value, int) and not isinstance(value, bool)) or (isinstance(value, str) and value.isdigit())
