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
import hashlib
import hmac
import re
from datetime import datetime
from urllib.parse import urlparse, urlunparse

from nessie.externals import secrets_manager
from nessie.lib import http
from nessie.lib.mockingbird import fixture

"""Client code to connect to the Canvas Data API."""

CANVAS_DATA_API_SECRET_ID = 'canvas-data-api'  # noqa: S105

# A plain DNS hostname: no scheme, port, path or credentials, so it can only ever name the host of an https URL.
HOSTNAME_PATTERN = re.compile(r'^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?)*$')


@fixture('canvas_data_file_sync')
def get_snapshots(mock=None):
    settings = get_settings()
    url = build_url('account/self/file/sync', settings['host'])
    with mock(url):
        response = request(url, settings)
        if response:
            return response.json()


@fixture('canvas_data_schema_latest')
def get_canvas_data_schema(mock=None):
    settings = get_settings()
    url = build_url('schema/latest', settings['host'])
    with mock(url):
        response = request(url, settings)
        if response:
            return response.json()


def get_settings():
    """Return the secret's host, api_key and api_secret, or raise RuntimeError if it is missing or malformed. Messages never include values."""
    secret = secrets_manager.get_secret(CANVAS_DATA_API_SECRET_ID)
    problems = []
    if not secret:
        problems.append('secret not found')
    else:
        credential_keys = ('api_key', 'api_secret')
        problems += [f'"{key}" must be a non-empty string' for key in credential_keys if not (isinstance(secret.get(key), str) and secret[key])]
        host = secret.get('host')
        if not (isinstance(host, str) and HOSTNAME_PATTERN.match(host)):
            problems.append('"host" must be a hostname, without a scheme, port or path')
    if problems:
        raise RuntimeError(f'Canvas Data API settings unavailable (secret id {CANVAS_DATA_API_SECRET_ID}): {"; ".join(problems)}')
    return {key: secret[key] for key in ('host', 'api_key', 'api_secret')}


def request(url, settings=None):
    settings = settings or get_settings()
    timestamp = datetime.utcnow().isoformat()[:-3] + 'Z'
    signature = generate_hmac_signature(url, timestamp, settings['api_secret'])
    authorization = 'HMACAuth ' + settings['api_key'] + ':' + signature
    headers = {
        'Authorization': authorization,
        'Date': timestamp,
    }
    return http.request(url, headers=headers)


def build_url(path, host=None):
    return urlunparse(['https', host or get_settings()['host'], f'/api/{path}', '', '', ''])


def generate_hmac_signature(url, timestamp, secret, method='GET', content_type='', content_md5=''):
    parsed = urlparse(url)
    message = '\n'.join([
        method,
        parsed.netloc,
        content_type,
        content_md5,
        parsed.path,
        parsed.query,
        timestamp,
        secret,
    ])
    m = hmac.new(secret.encode('utf-8'), digestmod=hashlib.sha256)
    m.update(message.encode('utf-8'))
    return base64.b64encode(m.digest()).decode('utf-8')
