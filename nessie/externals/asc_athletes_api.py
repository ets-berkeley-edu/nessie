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

from datetime import datetime

from flask import current_app as app

from nessie.externals import secrets_manager
from nessie.lib import http
from nessie.lib.mockingbird import fixture
from nessie.lib.url_validation import is_secure_api_url

ASC_ATHLETES_API_SECRET_ID = 'asc-athletes-api'  # noqa: S105


def get_asc_feed():
    response = _get_asc_feed_response()
    if not response or not hasattr(response, 'json'):
        error = f'ASC API unexpected response: {response}'
        app.logger.error(error)
        return {'error': error}
    # The API responds with a hash whose values correspond to the rows of a CSV or TSV.
    asc_hash = response.json()
    return [r for r in asc_hash.values()]


def get_asc_academic_year():
    now = datetime.now()
    if now.timetuple().tm_yday < app.config['ASC_ACAD_YR_CUTOVER']:
        return f'{now.year - 1}-{now.year % 100}'
    else:
        return f'{now.year}-{now.year % 100 + 1}'


@fixture('asc_athletes')
def _get_asc_feed_response(mock=None):
    api_url, api_key = _get_settings()
    url = http.build_url(api_url, {'AcadYr': get_asc_academic_year()})
    with mock(url):
        headers = {
            'Accept': 'application/json',
        }
        auth_params = {
            'ETSkey': api_key,
        }
        return http.request(url, headers, auth_params=auth_params)


def _get_settings():
    """Return (url, api_key) from the secret, or raise RuntimeError if it is missing or malformed. Messages never include values."""
    secret = secrets_manager.get_secret(ASC_ATHLETES_API_SECRET_ID)
    problems = []
    if not secret:
        problems.append('secret not found')
    else:
        if not (isinstance(secret.get('api_key'), str) and secret['api_key']):
            problems.append('"api_key" must be a non-empty string')
        if not is_secure_api_url(secret.get('url')):
            problems.append('"url" must be an https URL (http only for a local mock server) with no embedded credentials')
    if problems:
        raise RuntimeError(f'ASC Athletes API settings unavailable (secret id {ASC_ATHLETES_API_SECRET_ID}): {"; ".join(problems)}')
    return secret['url'], secret['api_key']
