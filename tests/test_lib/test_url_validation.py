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

import pytest

from nessie.lib.url_validation import is_secure_api_url


class TestIsSecureApiUrl:

    @pytest.mark.parametrize('url', [
        'https://api.example.com',
        'https://api.example.com/path/feed.php?x=1',
        'https://api.example.com:8443/base',
        'http://localhost',
        'http://localhost:8080/feed',
        'http://127.0.0.1:9000',
        'http://[::1]:9000/feed',
    ])
    def test_accepted(self, url):
        assert is_secure_api_url(url)

    @pytest.mark.parametrize('url', [
        None,
        7,
        '',
        'api.example.com',
        'http://api.example.com',
        'http://localhost.example.com',
        'ftp://api.example.com',
        'https:///feed',
        'https://user:pw@api.example.com',
        'https://user@api.example.com',
        ' https://api.example.com',
        'https://api.example.com ',
    ])
    def test_rejected(self, url):
        assert not is_secure_api_url(url)
