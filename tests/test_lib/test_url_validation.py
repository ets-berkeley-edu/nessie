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

from nessie.lib.url_validation import is_host_with_optional_port, is_hostname, is_secure_api_url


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


class TestIsHostname:

    @pytest.mark.parametrize('host', ['localhost', 'smtp.example.com', 'a-b.example.com', 'host1', '1.2.3.4', 'x' * 63 + '.example.com'])
    def test_accepted(self, host):
        assert is_hostname(host)

    @pytest.mark.parametrize('host', [
        None,
        7,
        '',
        ' ',
        'host name',
        'smtp.example.com ',
        'smtp.example.com:587',
        'https://smtp.example.com',
        'smtp.example.com/path',
        'user@smtp.example.com',
        '-leading.example.com',
        'trailing-.example.com',
        'double..dot.example.com',
        '.leading-dot.example.com',
        'under_score.example.com',
    ])
    def test_rejected(self, host):
        assert not is_hostname(host)


class TestIsHostWithOptionalPort:

    @pytest.mark.parametrize('value', ['worker.example.com', 'worker.example.com:8443', 'localhost:5001', '127.0.0.1:1', 'a.b:65535'])
    def test_accepted(self, value):
        assert is_host_with_optional_port(value)

    @pytest.mark.parametrize('value', [
        None,
        7,
        '',
        ':80',
        'host:',
        'host:0',
        'host:65536',
        'host:-1',
        'host:80:80',
        'host:http',
        'ho st:80',
        'https://host',
        'host/path:80',
    ])
    def test_rejected(self, value):
        assert not is_host_with_optional_port(value)

