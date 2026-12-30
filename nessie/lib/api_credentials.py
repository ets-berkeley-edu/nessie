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
from nessie.lib.url_validation import is_host_with_optional_port

"""Credentials for Nessie's own API, and the address of the worker instances, shared by inbound auth (api/auth_helper) and outbound dispatch
(lib/dispatcher). Each accessor requires only the keys it uses, so, for example, a worker instance needs no worker_host."""

NESSIE_API_SECRET_ID = 'nessie-api'  # noqa: S105

# These are read on every API request, so cache briefly. A rotated secret takes up to this long to take effect.
CACHE_SECONDS = 300


def get_api_credentials():
    secret = _get_secret(credentials=True)
    return secret['username'], secret['password']


def get_upload_keys():
    return _get_secret(upload_keys=True)['upload_keys']


def get_worker_host():
    """Return the host (with optional :port) to which a highlands instance dispatches jobs."""
    return _get_secret(worker_host=True)['worker_host']


def _get_secret(credentials=False, upload_keys=False, worker_host=False):
    secret = secrets_manager.get_secret(NESSIE_API_SECRET_ID, cache_seconds=CACHE_SECONDS)
    problems = []
    if not secret:
        problems.append('secret not found')
    else:
        if credentials:
            problems += [f'"{key}" must be a non-empty string' for key in ('username', 'password') if not _non_empty_string(secret.get(key))]
        if upload_keys:
            keys = secret.get('upload_keys')
            if not isinstance(keys, list) or not all(_non_empty_string(k) for k in keys):
                problems.append('"upload_keys" must be a list of non-empty strings')
        if worker_host and not is_host_with_optional_port(secret.get('worker_host')):
            problems.append('"worker_host" must be a hostname with an optional port')
    if problems:
        raise RuntimeError(f'Nessie API settings unavailable (secret id {NESSIE_API_SECRET_ID}): {"; ".join(problems)}')
    return secret


def _non_empty_string(value):
    return isinstance(value, str) and bool(value)
