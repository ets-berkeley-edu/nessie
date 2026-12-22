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


from flask import current_app as app
from requests.auth import HTTPBasicAuth

from nessie.externals import secrets_manager
from nessie.lib import http
from nessie.lib.mockingbird import fixture

"""Official access to Cal1Card photos."""

CAL1CARD_SECRET_ID = 'cal1card-photo-api'  # noqa: S105


def get_cal1card_photo(uid, auth=None):
    """Fetch a photo. Callers making many requests should build auth once with cal1card_api_auth() and pass it in."""
    response = _get_cal1card_photo(uid, auth=auth)
    if response:
        return response.content
    else:
        if hasattr(response, 'raw_response') and hasattr(response.raw_response, 'status_code') and response.raw_response.status_code == 404:
            return False
        else:
            return None


@fixture('cal1card_photo_{uid}.jpg')
def _get_cal1card_photo(uid, auth=None, mock=None):
    url = http.build_url(f"{app.config['CAL1CARD_PHOTO_API_URL']}/v1/thumbnail/{uid}", {'id-type': 'campus-uid'})
    with mock(url):
        return http.request(url, auth=auth or cal1card_api_auth(), timeout=app.config['CAL1CARD_PHOTO_API_TIMEOUT'])


def cal1card_api_auth():
    secret = secrets_manager.get_secret(CAL1CARD_SECRET_ID)
    if not secret:
        raise RuntimeError(f'Cal1Card photo API credentials unavailable (secret id {CAL1CARD_SECRET_ID})')
    return HTTPBasicAuth(secret['username'], secret['password'])
