.DEFAULT_GOAL := up
MODE ?= docker
COMPOSE ?= docker compose
UV ?= uv
ARGS ?=
TEST_WORKERS ?=
NAME ?=
FILE ?=
# The Compose service's role and database.
POSTGRES_ARGS := --username=dank --dbname=dank

ifeq ($(MODE),docker)
CONFIG_TEMPLATE := config.example.toml
RUN := $(COMPOSE) run --rm -T dank
# Use the selected, already-running database without starting ClickHouse.
SOURCE_RUN = $(COMPOSE) $(if $(SOURCE_PROJECT),-p "$$SOURCE_PROJECT") run --rm --no-deps -T dank
SCRAPE := bash src/dank/run_x_login.sh --scrape $(COMPOSE) --
WEB := $(COMPOSE) up --build --wait
X_LOGIN := bash src/dank/run_x_login.sh $(COMPOSE) --
REDDIT_LOGIN := bash src/dank/run_x_login.sh --reddit $(COMPOSE) --
YOUTUBE_LOGIN := python3 src/dank/run_youtube_login.py $(COMPOSE) --
else ifeq ($(MODE),native)
CONFIG_TEMPLATE := config.native.example.toml
RUN := $(UV) run
SOURCE_RUN := $(RUN)
SCRAPE := $(RUN) scrape
WEB := $(RUN) web --no-reload
X_LOGIN := $(RUN) x-login
REDDIT_LOGIN := $(RUN) reddit-login
YOUTUBE_LOGIN := $(RUN) youtube-login
else
$(error MODE must be docker or native)
endif

.PHONY: help config up web down logs scrape scrub process train query archive embed download-model x-login reddit-login youtube-login youtube-compare postgres-dump postgres-restore db-upgrade db-current db-create db-check db-diff db-atlas atlas sources-import sources-export sources-restore copy-sources openapi test test-login-pages lint

help:
	@printf '%s\n' \
		'Usage: make <target> [MODE=docker|native] [ARGS=...]' \
		'Docker is the default. Native mode uses uv on the host.' \
		'' \
		'  up, web         Start the viewer (Docker stack or native foreground)' \
		'  scrape          Collect sources; save output under logs/scrape/' \
		'  scrub           Remove old raw captures/media; pass ARGS="--age 30d"' \
		'  x-login         Sign in to X and verify the saved session' \
		'  reddit-login    Sign in to Reddit and verify the saved session' \
		'  youtube-login   Sign in to YouTube and verify the saved session' \
		'  youtube-compare Compare browser and yt-dlp recommendations' \
		'  process         Process posts/assets; save output under logs/process/' \
		'  train           Label category examples with Decisions' \
		'  query           Run clickhouse-query; pass -q and SQL through ARGS' \
		'  archive         Save ClickHouse Native data, assets and logs as a ZIP under backups/' \
		'  embed           Run embed-text; pass quoted text through ARGS' \
		'  download-model  Cache an embedding model' \
		'  config          Create missing config.toml and postgres-password' \
		'  down, logs      Stop or view logs for the Docker stack' \
		'  postgres-dump   Save the Docker Postgres database under backups/' \
		'  postgres-restore  Restore a dump into it; pass FILE=backups/<name>.dump' \
		'  db-upgrade      Apply pending Postgres migrations' \
		'  db-current      Show whether the Postgres schema is at head' \
		'  db-create       Create the configured Postgres database if missing' \
		'  db-check        On the host: check migrations are valid and match models' \
		'  db-diff         On the host: generate a migration; pass NAME=<name>' \
		'  db-atlas        On the host: run an Atlas command with telemetry off; pass ARGS' \
		'  atlas           On the host: install the pinned Atlas binary; ARGS=--dir=DIR shares one' \
		'  sources-import  Copy the sources in config.toml into Postgres' \
		'  sources-export  Save Postgres sources as JSON; pass FILE=<backup>' \
		'  sources-restore Replace all Postgres sources; pass FILE=<backup>' \
		'  copy-sources    Replace TO sources with FROM; Docker also needs FROM_PROJECT and TO_PROJECT' \
		'  openapi         On the host: regenerate the API schema and the reader'\''s types' \
		'  test            On the host: use all CPUs for pytest; pass paths or options through ARGS' \
		'  test-login-pages  Check synthetic sign-in pages in local Chromium' \
		'  lint            On the host: run all linters, which can fix files' \
		'' \
		'ARGS goes to the application command, or to Compose for Docker up/web.' \
		'Existing configuration is preserved; MODE does not convert it.'

config:
	@set -e; if [ ! -e config.toml ]; then \
		(umask 077; cp -n $(CONFIG_TEMPLATE) config.toml); \
		printf '%s\n' 'Created config.toml for $(MODE). Edit sources there before scraping.'; \
	fi; \
	if [ ! -e postgres-password ]; then \
		(umask 077; head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' > postgres-password); \
		printf '%s\n' 'Created postgres-password with a random password.'; \
	fi

# Preserve literal dollar signs in arguments, including regex end anchors.
up web: config
	$(WEB) $(value ARGS)

scrape: config
	@bash src/dank/run_logged.sh scrape $(MODE) $(SCRAPE) $(value ARGS)

scrub: config
	$(RUN) scrub $(value ARGS)

x-login: config
	$(X_LOGIN) $(value ARGS)

reddit-login: config
	$(REDDIT_LOGIN) $(value ARGS)

youtube-login: config
	$(YOUTUBE_LOGIN) $(value ARGS)

youtube-compare: config
	$(RUN) youtube-compare $(value ARGS)

process: config
	@bash src/dank/run_logged.sh process $(MODE) $(RUN) process $(value ARGS)

train: config
	$(RUN) train $(value ARGS)

query: config
	$(RUN) clickhouse-query $(value ARGS)

archive:
ifeq ($(MODE),docker)
	@mkdir -p backups logs
	$(COMPOSE) run --rm -T -v ./backups:/app/backups -v ./logs:/app/logs:ro dank archive $(value ARGS)
else
	$(RUN) archive $(value ARGS)
endif

embed: config
	$(RUN) embed-text $(value ARGS)

download-model: config
	$(RUN) download-embedding-model $(value ARGS)

ifeq ($(MODE),docker)
down:
	$(COMPOSE) down $(value ARGS)

logs:
	$(COMPOSE) logs --follow $(value ARGS)

# Write beside the final name so a failed dump can't pass for a backup.
postgres-dump:
	@set -e; umask 077; mkdir -p backups; \
	dump="backups/postgres-$$(date -u '+%Y%m%dT%H%M%SZ').dump"; \
	$(COMPOSE) exec -T postgres pg_dump $(POSTGRES_ARGS) --format=custom > "$$dump.partial"; \
	mv "$$dump.partial" "$$dump"; \
	printf 'Saved %s\n' "$$dump"

postgres-restore:
	@if [ -z '$(value FILE)' ]; then \
		printf '%s\n' 'Pass the dump to restore: make postgres-restore FILE=backups/<name>.dump' >&2; \
		exit 2; \
	fi
	$(COMPOSE) exec -T postgres pg_restore $(POSTGRES_ARGS) --clean --if-exists --no-owner --single-transaction < '$(value FILE)'
else
down logs:
	@printf '%s\n' '$@ manages Docker services; use MODE=docker.' >&2
	@printf '%s\n' 'For native runs, stop the viewer with Ctrl+C and use its configured log file.' >&2
	@exit 2

postgres-dump postgres-restore:
	@printf '%s\n' '$@ manages the Docker Postgres. For your own server, use pg_dump and pg_restore; see docs/setup.md.' >&2
	@exit 2
endif

db-upgrade db-current db-create: db-%:
	$(RUN) dank-db $*

# These need the dev dependencies and Atlas, so they always run on the host.
db-check:
	$(UV) run dank-db check

db-diff:
	@if [ -z '$(NAME)' ]; then \
		printf '%s\n' 'Name the migration: make db-diff NAME=<name>' >&2; \
		exit 2; \
	fi
	$(UV) run dank-db diff '$(NAME)'

db-atlas:
	@if [ -z '$(value ARGS)' ]; then \
		printf '%s\n' "Pass the Atlas command: make db-atlas ARGS='migrate hash --env dank'" >&2; \
		exit 2; \
	fi
	$(UV) run dank-db atlas $(ARGS)

atlas:
	$(UV) run dank-db install-atlas $(ARGS)

sources-import:
	$(RUN) dank-db import-sources

# Paths are passed through the environment, so checkout names can contain
# spaces and shell punctuation. The host handles files in both modes.
export FILE FROM TO FROM_PROJECT TO_PROJECT SOURCE_PROJECT

sources-export:
	@set -eu; : "$${FILE:?Pass FILE=path/to/backup.json}"; \
	[ ! -d "$$FILE" ] || { echo "Choose a backup filename." >&2; exit 2; }; \
	umask 077; tmp=$$(mktemp "$$FILE.XXXXXX"); \
	trap 'rm -f "$$tmp"' EXIT; \
	$(SOURCE_RUN) dank-db $(value ARGS) export-sources > "$$tmp"; \
	mv -f "$$tmp" "$$FILE"

sources-restore:
	@set -eu; : "$${FILE:?Pass FILE=path/to/backup.json}"; \
	$(SOURCE_RUN) dank-db $(value ARGS) restore-sources < "$$FILE"

copy-sources:
ifneq ($(strip $(ARGS)),)
	@echo 'For custom config paths, export and restore with ARGS for each checkout.' >&2; exit 2
endif
ifeq ($(MODE),docker)
	@set -eu; : "$${FROM_PROJECT:?Pass FROM_PROJECT=source-compose-project}" "$${TO_PROJECT:?Pass TO_PROJECT=destination-compose-project}"; \
	if [ "$$FROM_PROJECT" = "$$TO_PROJECT" ]; then echo 'Choose two different Compose projects.' >&2; exit 2; fi
endif
	@set -eu; : "$${FROM:?Pass FROM=source-checkout}" "$${TO:?Pass TO=destination-checkout}"; \
	from=$$(cd "$$FROM" && pwd -P); to=$$(cd "$$TO" && pwd -P); \
	if [ "$$from" = "$$to" ]; then echo 'Choose two different checkouts.' >&2; exit 2; fi; \
	tmp=$$(mktemp "$${TMPDIR:-/tmp}/dank-sources.XXXXXX"); \
	trap 'rm -f "$$tmp"' EXIT; \
	$(MAKE) -C "$$from" sources-export FILE="$$tmp" SOURCE_PROJECT="$${FROM_PROJECT:-}"; \
	$(MAKE) -C "$$to" sources-restore FILE="$$tmp" SOURCE_PROJECT="$${TO_PROJECT:-}"

# The reader's types follow the schema, so regenerate both together.
openapi:
	$(UV) run dank-openapi
	npm --prefix reader run api:generate

test:
	$(UV) run pytest $(if $(TEST_WORKERS),-n $(TEST_WORKERS)) $(value ARGS)

test-login-pages:
	$(UV) run python -m tests.login_pages

lint:
	./run-linters.sh
