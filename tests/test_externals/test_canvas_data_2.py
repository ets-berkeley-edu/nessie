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
import json

import boto3
import moto
import pytest

from nessie.externals import canvas_data_2, lambda_service
from nessie.jobs.query_canvas_data_2_snapshot import QueryCanvasData2Snapshot
from nessie.jobs.retrieve_and_dispatch_cd2_file_urls import RetrieveAndDispatchCD2FileUrls
from nessie.jobs.trigger_cd2_query_jobs import TriggerCD2QueryJobs
from nessie.lib import cd2_metadata
from tests.util import override_config

NAMES = {'ingest_lambda_name': 'cd2-ingest', 'dynamodb_metadata_table': 'cd2-metadata', 'metadata_table_env_index': 'cd2-env-index'}
SECRET = {'dap_api_url': 'https://dap.example.com', 'dap_client_id': 'id', 'dap_client_secret': 'shh', **NAMES}


class TestCd2ResourceNames:
    """The CD2 ingest Lambda and DynamoDB metadata table names come from the canvas-data-2 secret."""

    def test_names_from_secret(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': SECRET}):
            assert canvas_data_2.get_cd2_resource_names() == NAMES

    def test_names_fetched_from_secrets_manager_and_cached(self, app, monkeypatch):
        """With no override, reads nessie/<env>/canvas-data-2, and asks for a 5-minute cache."""
        monkeypatch.setenv('NESSIE_SECRETS_ENV', 'qa')
        fetches = []
        real_get_secret = canvas_data_2.secrets_manager.get_secret

        def spy(secret_id, **kwargs):
            fetches.append(kwargs.get('cache_seconds'))
            return real_get_secret(secret_id, **kwargs)

        monkeypatch.setattr(canvas_data_2.secrets_manager, 'get_secret', spy)
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            client = boto3.client('secretsmanager', region_name=app.config['LOCH_S3_REGION'])
            client.create_secret(Name='nessie/qa/canvas-data-2', SecretString=json.dumps(SECRET))
            assert canvas_data_2.get_cd2_resource_names() == NAMES
        assert fetches == [300]

    @pytest.mark.parametrize('bad_key', list(NAMES))
    @pytest.mark.parametrize('bad_value', [None, '', ' ', 'has space', 'trailing\n', 7])
    def test_invalid_value_names_the_key_not_the_value(self, app, bad_key, bad_value):
        secret = {**SECRET, bad_key: bad_value}
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': secret}), pytest.raises(RuntimeError) as error:
            canvas_data_2.get_cd2_resource_names()
        assert bad_key in str(error.value)
        assert 'cd2-ingest' not in str(error.value)

    @pytest.mark.parametrize('missing_key', list(NAMES))
    def test_missing_key_raises(self, app, missing_key):
        secret = {k: v for k, v in SECRET.items() if k != missing_key}
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': secret}), pytest.raises(RuntimeError, match=missing_key):
            canvas_data_2.get_cd2_resource_names()

    def test_missing_secret_raises(self, app):
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws(), pytest.raises(RuntimeError, match='unavailable'):
            canvas_data_2.get_cd2_resource_names()

    def test_not_in_config(self, app):
        for key in ('CD2_INGEST_LAMBDA_NAME', 'CD2_DYNAMODB_METADATA_TABLE', 'CD2_METADATA_TABLE_ENV_INDEX'):
            assert key not in app.config

    def test_credential_lookup_is_unaffected(self, app):
        """The secret's DAP credentials are still read fresh, and still include the extra keys harmlessly."""
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': SECRET}):
            assert canvas_data_2.get_cd2_secret()['dap_client_id'] == 'id'


class TestCd2ResourceNamesInUse:
    """Each place that used to read these names from config now uses the secret's values."""

    @pytest.fixture
    def table(self, app):
        """Create a moto DynamoDB table and environment index named as the secret says."""
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': SECRET}), moto.mock_aws():
            dynamodb = boto3.resource('dynamodb', region_name=app.config['LOCH_S3_REGION'])
            table = dynamodb.create_table(
                TableName=NAMES['dynamodb_metadata_table'],
                KeySchema=[{'AttributeName': 'cd2_query_job_id', 'KeyType': 'HASH'}],
                AttributeDefinitions=[
                    {'AttributeName': 'cd2_query_job_id', 'AttributeType': 'S'},
                    {'AttributeName': 'environment', 'AttributeType': 'S'},
                    {'AttributeName': 'created_at', 'AttributeType': 'S'},
                ],
                GlobalSecondaryIndexes=[{
                    'IndexName': NAMES['metadata_table_env_index'],
                    'KeySchema': [{'AttributeName': 'environment', 'KeyType': 'HASH'}, {'AttributeName': 'created_at', 'KeyType': 'RANGE'}],
                    'Projection': {'ProjectionType': 'ALL'},
                }],
                BillingMode='PAY_PER_REQUEST',
            )
            table.put_item(Item={'cd2_query_job_id': 'job-1', 'environment': 'env-a', 'created_at': '2026-12-30T10:00:00+00:00'})
            yield table

    def test_metadata_query_uses_table_and_index_from_secret(self, table):  # noqa: ARG002
        jobs = cd2_metadata.get_cd2_query_jobs_by_date_and_environment('2026-12-30', 'env-a')
        assert [job['cd2_query_job_id'] for job in jobs] == ['job-1']

    def test_metadata_update_uses_table_from_secret(self, table):
        assert cd2_metadata.update_cd2_metadata('cd2_query_job_id', 'job-1', metadata_updates={'overall': 'done'})
        assert table.get_item(Key={'cd2_query_job_id': 'job-1'})['Item']['overall'] == 'done'

    def test_trigger_job_inserts_into_table_from_secret(self, table):
        assert TriggerCD2QueryJobs().insert_cd2_metadata('canvas', ['q1'], 'job-2')
        assert table.get_item(Key={'cd2_query_job_id': 'job-2'})['Item']['namespace'] == 'canvas'

    def test_metadata_functions_report_a_missing_secret_in_the_log_and_do_not_raise(self, app, caplog):
        with override_config(app, 'SECRETS_OVERRIDES', {}), moto.mock_aws():
            assert cd2_metadata.get_cd2_query_jobs_by_date_and_environment('2026-12-30', 'env-a') == []
        assert 'Canvas Data 2 resource names unavailable' in caplog.text

    @pytest.mark.parametrize('job_class', [QueryCanvasData2Snapshot, RetrieveAndDispatchCD2FileUrls])
    def test_dispatch_invokes_the_lambda_named_in_the_secret(self, app, monkeypatch, job_class):
        invoked = []
        monkeypatch.setattr(lambda_service, 'invoke_lambda_function', lambda name, _payload, mode: invoked.append((name, mode)) or 'ok')
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': SECRET}):
            job_class().dispatch_for_download([{'table': 't1'}, {'table': 't2'}])
        assert invoked == [('cd2-ingest', 'Event'), ('cd2-ingest', 'Event')]


class TestCd2DapCredentialKeys:
    """The DAP connection settings are read from lower-case keys in the canvas-data-2 secret."""

    @staticmethod
    def fake_post(captured):
        class FakeResponse:
            def json(self):
                return {'access_token': 'token-1'}

        def post(url, headers=None, data=None, **_kwargs):
            captured.update(url=url, headers=headers, data=data)
            return FakeResponse()

        return post

    def test_access_token_request_uses_lower_case_keys(self, app, monkeypatch):
        captured = {}
        monkeypatch.setattr(canvas_data_2.requests, 'post', self.fake_post(captured))
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': SECRET}):
            assert canvas_data_2.get_cd2_access_token() == 'token-1'
        assert captured['url'] == 'https://dap.example.com/ids/auth/login'
        assert captured['headers']['Authorization'] == 'Basic ' + base64.b64encode(b'id:shh').decode()

    def test_secret_that_also_keeps_upper_case_keys_for_other_readers_still_works(self, app, monkeypatch):
        """During the changeover the secret can carry both spellings, since the ingest Lambda also reads this secret."""
        captured = {}
        monkeypatch.setattr(canvas_data_2.requests, 'post', self.fake_post(captured))
        both = {**SECRET, 'DAP_API_URL': 'https://stale.example.com', 'DAP_CLIENT_ID': 'old-id', 'DAP_CLIENT_SECRET': 'old-secret'}
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': both}):
            canvas_data_2.get_cd2_access_token()
        assert captured['url'].startswith('https://dap.example.com/')
        assert captured['headers']['Authorization'] == 'Basic ' + base64.b64encode(b'id:shh').decode()

    @pytest.mark.parametrize('missing', ['dap_api_url', 'dap_client_id', 'dap_client_secret'])
    def test_secret_with_only_the_old_upper_case_keys_fails_with_the_missing_key_named(self, app, monkeypatch, missing):
        monkeypatch.setattr(canvas_data_2.requests, 'post', self.fake_post({}))
        secret = {k: v for k, v in SECRET.items() if k != missing}
        secret[missing.upper()] = 'value'
        with override_config(app, 'SECRETS_OVERRIDES', {'canvas-data-2': secret}), pytest.raises(KeyError) as error:
            canvas_data_2.get_cd2_access_token()
        assert missing in str(error.value)

