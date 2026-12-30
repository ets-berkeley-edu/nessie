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

import json
import os

from flask import current_app as app
from flask_login import current_user

from nessie import __version__ as version
from nessie import db
from nessie.externals import redshift, secrets_manager
from nessie.lib.berkeley import current_term_id, current_term_name, future_term_id
from nessie.lib.http import tolerant_jsonify

PUBLIC_CONFIGS = [
    'CALENDLY_BASE_API_URL',
    'CALENDLY_FETCH_DAYS_AHEAD',
    'CALENDLY_FETCH_DAYS_BEHIND',
    'CAS_SERVER',
    'CURRENT_TERM',
    'EARLIEST_ACADEMIC_HISTORY_TERM_ID',
    'EARLIEST_LEGACY_TERM',
    'EARLIEST_TERM',
    'EB_ENVIRONMENT',
    'EMAIL_SYSTEM_ERRORS_TO',
    'FUTURE_TERM',
    'HISTORY_DEPT_NOTES_DEFAULT_ADVISOR_UID',
    'JOB_SCHEDULING_ENABLED',
    'LOGGING_LEVEL',
    'LOGGING_PROPAGATION_LEVEL',
    'NESSIE_ENV',
    'WORKER_QUEUE_ENABLED',
    'WORKER_THREADS',
    'YCBM_FETCH_DAYS_AHEAD',
    'YCBM_FETCH_DAYS_BEHIND',
]


# Non-secret values that live inside a secret but that signed-in operators should still see on the Configs page, as
# (secret id, key within the secret, config name that determines the response key). Only the named key is ever read out.
SECRET_DISPLAY_FIELDS = [
    ('asc-athletes-api', 'url', 'ASC_ATHLETES_API_URL'),
    ('cal1card-photo-api', 'url', 'CAL1CARD_PHOTO_API_URL'),
    ('canvas-http', 'url', 'CANVAS_HTTP_URL'),
    ('canvas-data-api', 'host', 'CANVAS_DATA_HOST'),
    ('ycbm', 'base_url', 'YCBM_BASE_URL'),
]
SECRET_DISPLAY_CACHE_SECONDS = 300


def _to_api_key(key):
    chunks = key.split('_')
    return f"{chunks[0].lower()}{''.join(chunk.title() for chunk in chunks[1:])}"


def _secret_display_values():
    """Return {response key: value} for each display field, with None where a value cannot be read. Never raises."""
    values = {}
    for secret_id, key, config_name in SECRET_DISPLAY_FIELDS:
        value = None
        try:
            secret = secrets_manager.get_secret(secret_id, cache_seconds=SECRET_DISPLAY_CACHE_SECONDS)
            candidate = secret.get(key) if secret else None
            value = candidate if isinstance(candidate, str) else None
        except Exception:
            # The Configs page is not worth failing the app's start-up over.
            app.logger.exception(f'Failed to read {key} from secret {secret_id} for the config display')
        values[_to_api_key(config_name)] = value
    return values


@app.route('/api/config')
def app_config():
    return tolerant_jsonify(
        {
            **dict((_to_api_key(key), app.config[key] if key in app.config else None) for key in PUBLIC_CONFIGS),
            # Visible only to signed-in users; anonymous callers never trigger a secret lookup.
            **(_secret_display_values() if current_user.is_authenticated else {}),
            **{
                'currentEnrollmentTerm': current_term_name(),
                'currentEnrollmentTermId': int(current_term_id()),
                'ec2InstanceId': os.environ.get('EC2_INSTANCE_ID'),
                'futureTermId': int(future_term_id()),
            },
        },
    )


@app.route('/api/ping')
def app_status():
    def db_status():
        try:
            db.session.execute('SELECT 1')
            return True
        except Exception:
            app.logger.exception('Failed to connect to RDS database')
            return False

    redshift_row = redshift.fetch('SELECT 1', silent=True)
    resp = {
        'app': True,
        'rds': db_status(),
        'redshift': redshift_row is not None,
    }
    return tolerant_jsonify(resp)


@app.route('/api/version')
def app_version():
    v = {
        'version': version,
    }
    build_stats = load_json('config/build-summary.json')
    if build_stats:
        v.update(build_stats)
    else:
        v.update({
            'build': None,
        })
    return tolerant_jsonify(v)


def load_json(relative_path):
    try:
        file = open(app.config['BASE_DIR'] + '/' + relative_path)
        return json.load(file)
    except (FileNotFoundError, KeyError, TypeError):
        return None
