# Nessie

![Picture of Loch Ness, Scotland](public/loch-ness.jpg)

Networked engines supply statistics in education.

## Installation

* Install Python 3.8
* Create your virtual environment (venv)
* Install dependencies
```
pip3 install virtualenv
virtualenv venv
source venv/bin/activate

pip3 install -r requirements.txt [--upgrade]
```

**Tip:** [pyenv](https://github.com/pyenv/pyenv) is a good tool for managing Python versions locally.

### Front-end dependencies

[Vue CLI 3](https://cli.vuejs.org/) was used to provision the front-end.
```
nvm use
npm install
```

### Postgres user and databases

```
createuser nessie --no-createdb --no-superuser --no-createrole --pwprompt
createdb nessie --owner=nessie
createdb nessie_metadata_test --owner=nessie
createdb nessie_redshift_test --owner=nessie
createdb nessie_test --owner=nessie
```

Seed the metadata schema that `tox -e test` expects to already exist:
```
psql -h localhost -U nessie -d nessie_test -f fixtures/metadata.sql
```

### Create local configurations

If you plan to use any resources outside localhost, put your configurations in a separately encrypted area:
```
mkdir /Volumes/XYZ/nessie_config
export NESSIE_LOCAL_CONFIGS=/Volumes/XYZ/nessie_config
```

### Secrets

Credentials live in AWS Secrets Manager under `nessie/<env>/<secret-id>` (e.g., `nessie/dev/canvas-data-2`); do not copy
real credentials into local config files. Nessie fetches them by assuming the role in `AWS_APP_ROLE_ARN` (a role ARN is
not a secret, so it may go in your local config), using the AWS credentials in your shell. `<env>` is `dev` unless you set
`NESSIE_SECRETS_ENV` to `qa` or `prod`; on Elastic Beanstalk it is inferred from the `EB_ENVIRONMENT` suffix.

To point a secret at a local mock server or other fake value, set `SECRETS_OVERRIDES` (secret id -> dict) in your local
config. An override replaces the whole secret and is ignored in prod.

The app's own RDS connection is built from the `rds` secret (`username`, `password`, `host`, `port`, `database`). In the
`development` environment `config/development.py` overrides it to point at the local `nessie` database. A `SECRETS_OVERRIDES` in
your local config replaces that whole dict, so include the `rds` entry there as well.

## Fire it up!

1. Open up a terminal and start the Python app:
```
python3 application.py
```
2. Nessie back-end APIs now available at http://localhost:5001
3. If you are doing front-end development then open a second terminal and
use the underlying `vue-cli-service` to start Vue.js app. Compile and hot-reloads for dev:
```
npm run serve-vue
```
4. Finally, [open Nessie in a browser](http://localhost:8080).

## Run tests, lint the code

We use [Tox](https://tox.readthedocs.io) for continuous integration.
Under the hood, you'll find [PyTest](https://docs.pytest.org), [Ruff](https://github.com/astral-sh/ruff) and [ESLint](https://eslint.org/).

```
# Run all tests and linters
tox

# Pytest
tox -e test

# Run specific test(s)
tox -e test -- tests/test_models/test_authorized_user.py
tox -e test -- tests/test_externals/

# Lint
tox -e lint-py
tox -e lint-vue

# Lint specific file(s)
tox -e lint-py -- scripts/cohort_fixtures.py

# Run testext tests

Tests marked `@pytest.mark.testext` require actual connections to external services, and are not run as part of a normal tox execution. They can be run by directly invoking PyTest with the 'testext' environment specified.

NESSIE_ENV=testext pytest

Configuration for testext runs can be placed in a testext-local.py file under your NESSIE_LOCAL_CONFIGS directory. See config/testext.py for a model.
```
