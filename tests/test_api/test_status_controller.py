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

from tests.util import override_config


class TestStatusController:
    """Status API."""

    def test_config(self, client):
        """Returns a well-formed response."""
        response = client.get('/api/config')
        assert response.status_code == 200
        api_json = response.json
        assert api_json['ebEnvironment'] is None
        assert api_json['jobSchedulingEnabled'] is True
        assert api_json['nessieEnv'] == 'test'

    def test_config_reports_url_but_no_secrets(self, app, client):
        """Exposes the Cal1Card URL and none of the secret values or config names."""
        secret = {'username': 'u-sentinel', 'password': 'p-sentinel'}
        with override_config(app, 'SECRETS_OVERRIDES', {'cal1card-photo-api': secret}):
            response = client.get('/api/config')
        assert response.json['cal1cardPhotoApiUrl'] == app.config['CAL1CARD_PHOTO_API_URL']
        body = response.get_data(as_text=True)
        for sentinel in ('u-sentinel', 'p-sentinel', 'secretsOverrides', 'cal1cardPhotoApiUsername', 'cal1cardPhotoApiPassword'):
            assert sentinel not in body

    def test_ping(self, client):
        """Answers the phone when pinged."""
        response = client.get('/api/ping')
        assert response.status_code == 200
        assert response.json['app'] is True
        assert response.json['rds'] is True
        assert response.json['redshift'] is True

    def test_version(self, client):
        """Reports a version."""
        response = client.get('/api/version')
        assert response.status_code == 200
        assert response.json['version']
