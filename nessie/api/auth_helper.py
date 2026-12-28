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

import hmac
from functools import wraps

from flask import request
from flask_login import current_user

from nessie.api.errors import UnauthorizedRequestError
from nessie.lib import api_credentials


def auth_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not current_user.is_authenticated:
            auth = request.authorization
            if not auth or not valid_worker_credentials(auth.username, auth.password):
                raise UnauthorizedRequestError('Invalid credentials.')
        return f(*args, **kwargs)
    return decorated


def api_key_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if not _api_key_ok():
            raise UnauthorizedRequestError('Invalid credentials.')
        return f(*args, **kwargs)
    return decorated


def valid_worker_credentials(username, password):
    expected_username, expected_password = api_credentials.get_api_credentials()
    # Evaluate both comparisons so that timing does not reveal whether the username was right.
    username_ok = _constant_time_equal(username, expected_username)
    password_ok = _constant_time_equal(password, expected_password)
    return username_ok and password_ok


def _api_key_ok():
    api_key = request.headers.get('app-key')
    if not api_key:
        return False
    # Compare against every key (no short-circuit) so that timing does not reveal which key matched.
    matches = [_constant_time_equal(api_key, key) for key in api_credentials.get_upload_keys()]
    return any(matches)


def _constant_time_equal(supplied, expected):
    return isinstance(supplied, str) and hmac.compare_digest(supplied.encode('utf-8'), expected.encode('utf-8'))
