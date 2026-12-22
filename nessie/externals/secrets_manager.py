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
import re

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


def get_deployment_env():
    """Infer 'dev', 'qa' or 'prod' from EB_ENVIRONMENT (e.g., 'nessie-highlands-qa'); default to 'dev' outside Elastic Beanstalk."""
    eb_environment = os.environ.get('EB_ENVIRONMENT')
    if not eb_environment:
        return 'dev'
    deployment_env = re.sub(r'^nessie-(highlands|lowlands)-', '', eb_environment)
    if deployment_env not in DEPLOYMENT_ENVS:
        raise ValueError(f'Cannot infer secrets environment from EB_ENVIRONMENT "{eb_environment}"; expected suffix in {DEPLOYMENT_ENVS}')
    return deployment_env


def get_secret_name(secret_id):
    """Return the full Secrets Manager name, e.g., 'nessie/qa/canvas-data-2'."""
    return f'nessie/{get_deployment_env()}/{secret_id}'


def get_secret_override(secret_id):
    """Return a locally configured stand-in for a secret, if any.

    Overrides come from the SECRETS_OVERRIDES config dict ({secret_id: {...}}), typically set in a gitignored
    {NESSIE_ENV}-local.py file. An override replaces the whole secret. Overrides are never honored in prod.
    """
    override = (app.config.get('SECRETS_OVERRIDES') or {}).get(secret_id)
    if override is not None and get_deployment_env() == 'prod':
        app.logger.error(f'Ignoring SECRETS_OVERRIDES entry for {secret_id} in prod')
        return None
    return override


def get_secret(secret_id):
    override = get_secret_override(secret_id)
    if override is not None:
        app.logger.info(f'Using local override for secret {secret_id}')
        return override

    secret_name = get_secret_name(secret_id)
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
