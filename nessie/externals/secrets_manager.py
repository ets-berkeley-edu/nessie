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


import copy
import json
import math
import os
import re
import threading
import time

import boto3
from botocore.exceptions import ClientError as BotoClientError
from botocore.exceptions import ConnectionError as BotoConnectionError
from flask import current_app as app


def get_sts_credentials():
    sts_client = boto3.client('sts')
    role_arn = app.config['AWS_APP_ROLE_ARN']
    assumed_role_object = sts_client.assume_role(
        RoleArn=role_arn,
        RoleSessionName='AssumeAppRoleSession',
        DurationSeconds=app.config['AWS_S3_SESSION_DURATION'],
    )
    return assumed_role_object['Credentials']


def get_session():
    credentials = get_sts_credentials()
    return boto3.Session(
        aws_access_key_id=credentials['AccessKeyId'],
        aws_secret_access_key=credentials['SecretAccessKey'],
        aws_session_token=credentials['SessionToken'],
    )


def get_client():
    session = get_session()
    return session.client('secretsmanager', region_name=app.config['LOCH_S3_REGION'])


DEPLOYMENT_ENVS = ('dev', 'qa', 'prod')

# {secret name: (expiry on the monotonic clock, secret)}. Only populated by callers that opt in with cache_seconds.
_cache = {}
_cache_lock = threading.Lock()

# Pass as cache_seconds to keep a secret for the life of the process.
CACHE_FOREVER = math.inf


def get_deployment_env():
    """Return 'dev', 'qa' or 'prod'.

    Precedence: NESSIE_SECRETS_ENV; else the suffix of EB_ENVIRONMENT (e.g., 'nessie-highlands-qa'); else 'dev'.
    """
    if os.environ.get('NESSIE_SECRETS_ENV'):
        source, deployment_env = 'NESSIE_SECRETS_ENV', os.environ['NESSIE_SECRETS_ENV']
    elif os.environ.get('EB_ENVIRONMENT'):
        source = 'EB_ENVIRONMENT'
        deployment_env = re.sub(r'^nessie-(highlands|lowlands)-', '', os.environ['EB_ENVIRONMENT'])
    else:
        return 'dev'
    if deployment_env not in DEPLOYMENT_ENVS:
        raise ValueError(f'Cannot infer secrets environment from {source}; expected value or suffix in {DEPLOYMENT_ENVS}')
    return deployment_env


def get_secret_name(secret_id):
    """Return the full Secrets Manager name, e.g., 'nessie/qa/canvas-data-2'."""
    return f'nessie/{get_deployment_env()}/{secret_id}'


def get_secret_override(secret_id):
    """Return a locally configured stand-in for a secret, if any.

    Overrides come from the SECRETS_OVERRIDES config dict ({secret_id: {...}}), for fake or non-sensitive values such as
    a local mock server URL. Real secrets belong in Secrets Manager, not in local files. An override replaces the whole
    secret and is never honored in prod.
    """
    override = (app.config.get('SECRETS_OVERRIDES') or {}).get(secret_id)
    if override is not None and get_deployment_env() == 'prod':
        app.logger.error(f'Ignoring SECRETS_OVERRIDES entry for {secret_id} in prod')
        return None
    return override


def clear_cache(secret_id=None):
    """Forget cached secrets: every one, or (for the current environment) just secret_id."""
    if secret_id is None:
        _cache.clear()
    else:
        _cache.pop(get_secret_name(secret_id), None)


def get_secret(secret_id, cache_seconds=0):
    """Return the secret, or None if it cannot be retrieved.

    Callers that run per web request or per database connection, rather than per job run, can pass cache_seconds to avoid
    a Secrets Manager round trip each time; a rotated secret then takes up to that long to be picked up. Concurrent callers
    on a cold cache wait for a single fetch. Failures are never cached.
    """
    override = get_secret_override(secret_id)
    if override is not None:
        app.logger.info(f'Using local override for secret {secret_id}')
        return override

    secret_name = get_secret_name(secret_id)
    if not cache_seconds:
        return _fetch_secret(secret_name)

    cached = _get_cached(secret_name)
    if cached is not None:
        return cached
    with _cache_lock:
        # Another thread may have filled the cache while this one waited for the lock.
        cached = _get_cached(secret_name)
        if cached is not None:
            return cached
        secret = _fetch_secret(secret_name)
        if secret is not None:
            _cache[secret_name] = (time.monotonic() + cache_seconds, copy.deepcopy(secret))
        return secret


def _get_cached(secret_name):
    cached = _cache.get(secret_name)
    if cached and cached[0] > time.monotonic():
        return copy.deepcopy(cached[1])
    return None


def _fetch_secret(secret_name):
    client = get_client()
    try:
        get_secret_value_response = client.get_secret_value(SecretId=secret_name)
        app.logger.info(f'Secret retrieved for {secret_name}')
    except (BotoClientError, BotoConnectionError) as e:
        app.logger.exception('Error retrieving secret', exc_info=e)
        return None

    secret = json.loads(get_secret_value_response['SecretString'])
    app.logger.info(f'Secret retrieved for {secret_name} with length {len(secret)}')
    return secret
