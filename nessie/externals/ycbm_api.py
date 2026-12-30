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

from requests.auth import HTTPBasicAuth

from nessie.externals import secrets_manager
from nessie.lib import http
from nessie.lib.mockingbird import fixture
from nessie.lib.url_validation import is_secure_api_url

"""YouCanBookMe API."""

YCBM_SECRET_ID = 'ycbm'  # noqa: S105

# The organization id becomes a segment of the request path, so allow only characters that cannot alter the URL's structure.
ORGANIZATION_ID_PATTERN = re.compile(r'^[A-Za-z0-9._-]+$')


def get_secret():
    """Return the secret's base_url, organization_uuid, username and password, or raise RuntimeError. Messages never include values."""
    secret = secrets_manager.get_secret(YCBM_SECRET_ID)
    problems = []
    if not secret:
        problems.append('secret not found')
    else:
        credential_keys = ('username', 'password')
        problems += [f'"{key}" must be a non-empty string' for key in credential_keys if not (isinstance(secret.get(key), str) and secret[key])]
        organization = secret.get('organization_uuid')
        if not (isinstance(organization, str) and ORGANIZATION_ID_PATTERN.match(organization)):
            problems.append('"organization_uuid" must be letters, digits, dots, hyphens or underscores')
        if not is_secure_api_url(secret.get('base_url')):
            problems.append('"base_url" must be an https URL (http only for a local mock server) with no embedded credentials')
    if problems:
        raise RuntimeError(f'YCBM settings unavailable (secret id {YCBM_SECRET_ID}): {"; ".join(problems)}')
    return secret


def get_basic_auth(secret=None):
    secret = secret or get_secret()
    return HTTPBasicAuth(secret['username'], secret['password'])


def get_bookings_for_date(date):
    bookings = []
    date_str = date.strftime('%Y-%m-%d')
    # Fetch the secret once per call, not once per page of results.
    secret = get_secret()
    auth = get_basic_auth(secret)
    base_url = secret['base_url'].rstrip('/')
    url = http.build_url(
        f"{base_url}/{secret['organization_uuid']}/bookings",
        {
            'fields': ','.join([
                'id',
                'title',
                'startsAt',
                'endsAt',
                'answers',
                'answers.code',
                'answers.string',
                'cancelled',
                'calendars',
                'calendars.calendarId',
                'calendars.targetCalendar',
                'cancellationReason',
                'teamMember',
                'teamMember.name',
                'teamMember.id',
                'teamMember.email',
            ]),
            'jumpToDate': date_str,
        },
    )
    response = get_authorized_response(url, auth=auth)
    # YCBM API pagination seems a little wobbly as far as how it orders bookings, so we cast a wide net and request more pages
    # as long as any bookings on the current page have the date of interest. This conservative approach means we'll end up with
    # extra appointments outside our date range, so higher-level code should use booking ids to screen out duplicates.
    while response and hasattr(response, 'json'):
        feed = response.json()
        if not len(feed) or next((b for b in feed if b.get('startsAt', '').startswith(date_str)), None) is None:
            break
        bookings += feed
        next_url = response.links.get('next', {}).get('url')
        if not next_url:
            break
        response = get_authorized_response(next_url, auth=auth)
    return bookings


@fixture('ycbm_bookings')
def get_authorized_response(url, auth=None, mock=None):
    with mock(url):
        return http.request(url, auth=auth or get_basic_auth())
