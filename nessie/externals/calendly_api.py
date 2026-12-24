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

import time

import pytz
import requests
from flask import current_app as app

from nessie.externals import secrets_manager
from nessie.jobs.background_job import BackgroundJobError
from nessie.lib import http
from nessie.lib.mockingbird import fixture

"""Calendly API."""

CALENDLY_API_DATE_FORMAT = '%Y-%m-%dT%H:%M:%S.%fZ'
RESULT_SET_LIMIT_PER_REQUEST = 100
CALENDLY_SECRET_ID = 'calendly'  # noqa: S105


def get_auth_token():
    return _get_secret_value('auth_token')


def get_organization_uuid():
    return _get_secret_value('organization_uuid')


def _get_secret_value(key):
    secret = secrets_manager.get_secret(CALENDLY_SECRET_ID)
    if not secret or not secret.get(key):
        raise RuntimeError(f'Calendly {key} unavailable (secret id {CALENDLY_SECRET_ID}, key "{key}")')
    return secret[key]


def get_event_invitees(event_uuid, auth_token=None):
    """Callers making many requests should fetch the token once with get_auth_token() and pass it in."""
    auth_token = auth_token or get_auth_token()
    events, next_page_token = _get_event_invitees(event_uuid, auth_token=auth_token)
    while next_page_token is not None:
        more_events, next_page_token = _get_event_invitees(
            event_uuid=event_uuid,
            page_token=next_page_token,
            auth_token=auth_token,
        )
        events.extend(more_events)
    return events


def get_scheduled_events(min_start_time, max_start_time, auth_token=None):
    auth_token = auth_token or get_auth_token()
    organization = _get_organization_object(auth_token)
    organization_uri = organization['resource']['uri']
    events, next_page_token = _get_scheduled_events(
        min_start_time=min_start_time,
        max_start_time=max_start_time,
        organization_uri=organization_uri,
        auth_token=auth_token,
    )
    while next_page_token is not None:
        more_events, next_page_token = _get_scheduled_events(
            min_start_time=min_start_time,
            max_start_time=max_start_time,
            organization_uri=organization_uri,
            page_token=next_page_token,
            auth_token=auth_token,
        )
        events.extend(more_events)
    return events


def _get_scheduled_events(
        min_start_time,
        max_start_time,
        organization_uri,
        page_token=None,
        auth_token=None,
):
    # Calendly API docs: https://developer.calendly.com/api-docs/2d5ed9bbd2952-list-events
    query = {
        'count': RESULT_SET_LIMIT_PER_REQUEST,
        'max_start_time': _to_calendly_date_format(max_start_time),
        'min_start_time': _to_calendly_date_format(min_start_time),
        'organization': organization_uri,
        'sort': 'start_time',
    }
    if page_token:
        query['page_token'] = page_token
    feed = _make_calendly_api_request(path='/scheduled_events', query=query, auth_token=auth_token).json()
    return feed['collection'], feed['pagination']['next_page_token']


def _get_event_invitees(event_uuid, page_token=None, auth_token=None):
    # Calendly API docs: https://developer.calendly.com/api-docs/eb8ee72701f99-list-event-invitees
    query = {
        'count': RESULT_SET_LIMIT_PER_REQUEST,
        'sort': 'created_at',
    }
    if page_token:
        query['page_token'] = page_token
    feed = _make_calendly_api_request(path=f'/scheduled_events/{event_uuid}/invitees', query=query, auth_token=auth_token).json()
    return feed['collection'], feed['pagination']['next_page_token']


def _get_organization_object(auth_token=None):
    # Calendly API docs: https://developer.calendly.com/api-docs/9738aea27ba80-get-organization
    uuid = get_organization_uuid()
    return _make_calendly_api_request(path=f'/organizations/{uuid}', auth_token=auth_token).json()


def _make_calendly_api_request(path, query=None, auth_token=None):
    base_url = app.config['CALENDLY_BASE_API_URL']
    url = http.build_url(url=f'{base_url}{path}', query=query)
    app.logger.info(f'Calendly API request: {url}')
    return _get_authorized_response(url, auth_token=auth_token)


@fixture('calendly_scheduled_events')
def _get_authorized_response(url, auth_token=None, mock=None):
    with mock(url):
        auth_token = auth_token or get_auth_token()
        # If 'RETRY' is enabled then we pause and retry one time.
        retry_if_api_error = app.config['CALENDLY_RETRY_IF_API_ERROR']
        api_attempts = 2 if retry_if_api_error else 1
        response_status_code = None
        for attempt in range(api_attempts):
            response = requests.get(  # noqa: S113
                headers={
                    'Authorization': f'Bearer {auth_token}',
                    'Content-Type': 'application/json',
                },
                url=url,
            )
            response_status_code = response.status_code
            retry_the_api_call = response_status_code != 200 and retry_if_api_error and attempt < api_attempts - 1
            if retry_the_api_call:
                time.sleep(2)
                app.logger.warning(f'Retrying Calendly API request: {url}')

        if response_status_code != 200:
            app.logger.warning(f'Calendly API call failed: {url}')
            raise BackgroundJobError(f"""
                Calendly API call failed {'(twice with retry)' if retry_if_api_error else ''}
                URL: {url}
                HTTP status code: {response_status_code}
                {response.text}
            """)
        return response


def _to_calendly_date_format(value):
    return value.astimezone(pytz.utc).strftime(CALENDLY_API_DATE_FORMAT)
