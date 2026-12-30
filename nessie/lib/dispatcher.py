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
from urllib.parse import urlunparse

from nessie.lib import api_credentials, http
from nessie.lib.mockingbird import fixture
from nessie.lib.url_validation import LOCAL_HOSTS

"""Client code allowing a 'highlands' instance to dispatch requests to the 'lowlands'."""


@fixture('dispatch_{command}')
def dispatch(command, data=None, mock=None):
    url = build_url(command)
    with mock(url, method='post'):
        response = request(url, data)
        if response:
            return response.json()
        else:
            # We may have gotten a falsey ResponseExceptionWrapper; pass upstream for logging.
            return response


def build_url(command, worker_host=None):
    worker_host = worker_host or api_credentials.get_worker_host()
    # Dispatch goes over https unless testing against this machine. The match is exact, since the request carries credentials.
    scheme = 'http' if worker_host.partition(':')[0] in LOCAL_HOSTS else 'https'
    return urlunparse([scheme, worker_host, f'/api/job/{command}', '', '', ''])


def request(url, data=None):
    username, password = api_credentials.get_api_credentials()
    credentials = f'{username}:{password}'
    authorization = 'Basic ' + base64.b64encode(credentials.encode('utf-8')).decode('utf-8')
    headers = {
        'Authorization': authorization,
        'Content-Type': 'application/json',
    }
    return http.request(url, headers=headers, method='post', data=data)
