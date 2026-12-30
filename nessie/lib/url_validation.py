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
from urllib.parse import urlparse

"""Validation of API URLs that come from Secrets Manager."""

LOCAL_HOSTS = ('localhost', '127.0.0.1', '::1')

# A plain DNS hostname: no scheme, port, path or credentials.
HOSTNAME_PATTERN = re.compile(r'^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?)*$')


def is_secure_api_url(value):
    """Accept an https URL, or http for a mock server on this machine, since credentials travel with every request.

    URLs with embedded credentials, stray whitespace or no host are rejected.
    """
    if not isinstance(value, str) or value != value.strip():
        return False
    parsed = urlparse(value)
    if not parsed.hostname or parsed.username or parsed.password:
        return False
    return parsed.scheme == 'https' or (parsed.scheme == 'http' and parsed.hostname in LOCAL_HOSTS)


def is_hostname(value):
    """Accept a plain DNS hostname, which can only ever name the host of a URL or a socket connection."""
    return isinstance(value, str) and bool(HOSTNAME_PATTERN.match(value))


def is_host_with_optional_port(value):
    """Accept a hostname with an optional :port, such as 'worker.example.com' or 'localhost:5001'."""
    if not isinstance(value, str):
        return False
    host, separator, port = value.partition(':')
    if not is_hostname(host):
        return False
    return not separator or (port.isdigit() and 0 < int(port) < 65536)

