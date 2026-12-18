SCRIPTS_DIRECTORY ?= $(abspath $(CURDIR)/../scripts)

PY_PRETTY ?= python3 -m json.tool

.PHONY: setup help deps test dialyzer coverage check format clean release publish-release setup-hooks setup-db reset-db logs push-and-publish deploy-bot journal parked

_FIND_MONOREPO_ROOT = \
	if [ -n "$(MONOREPO_ROOT)" ]; then \
		echo "$(MONOREPO_ROOT)"; \
		exit 0; \
	fi; \
	CURRENT_DIR=$$(pwd); \
	while [ "$$CURRENT_DIR" != "/" ]; do \
		for CAND in "$$CURRENT_DIR" "$$CURRENT_DIR/../elixir_bots" "$$CURRENT_DIR/bots"; do \
			if [ -f "$$CAND/Makefile" ] && { grep -q "verify-bot-nats:" "$$CAND/Makefile" || grep -rqs "verify-bot-nats:" "$$CAND/make" 2>/dev/null; }; then \
				if [ -d "$$CAND/bots" ] || [ -d "$$CAND/bot_army_infra" ]; then \
					echo "$$(cd "$$CAND" && pwd)"; \
					exit 0; \
				fi; \
			fi; \
		done; \
		CURRENT_DIR=$$(dirname "$$CURRENT_DIR"); \
	done; \
	echo ""; \
	exit 1


##@ Setup commands
setup: init deps setup-hooks setup-db ## Set up project (deps.get + install git hooks + setup database)
	@echo "✓ Setup complete!"
	@echo ""
	@echo "Next steps:"
	@echo "  1. Configure .env with your database settings (if needed)"
	@echo "  2. Run: make test"
	@echo "  3. Start developing!"
	@echo ""

setup-db: ## Create and migrate test database (required for testing)
	@echo "Setting up test database..."
	@MIX_ENV=test $(MIX) ecto.create || true
	@MIX_ENV=test $(MIX) ecto.migrate
	@echo "✓ Test database created and migrations applied"

reset-db: ## Drop and recreate test database (useful for troubleshooting)
	@echo "⚠️  Resetting test database (dropping and recreating)..."
	@MIX_ENV=test $(MIX) ecto.drop || true
	@MIX_ENV=test $(MIX) ecto.create
	@MIX_ENV=test $(MIX) ecto.migrate
	@echo "✓ Test database reset complete"

init:
	@if [ ! -d .git ]; then git init; echo "Git initialized."; else echo "Git already initialized."; fi

_compile-impl:
	@LOG_FILE="/tmp/compile-para-$$(date +%s).log"; \
	echo "Compiling para and logging to $$LOG_FILE..."; \
	set -o pipefail; \
	$(MIX) compile 2>&1 | tee "$$LOG_FILE"; \
	rc=$$?; \
	echo "✓ Compilation log: $$LOG_FILE"; \
	exit $$rc

deps:
	$(MIX) deps.get

##@ Development commands
test: ## Run all tests
	$(MIX) test

dialyzer: deps ## Run static analysis
	$(MIX) dialyzer

coverage: ## Run tests with coverage
	$(MIX) coveralls

check: test credo dialyzer ## Run all checks (test, credo, dialyzer)
	@echo "All checks passed!"

format: ## Format Elixir code
	$(MIX) format

clean: ## Clean build artifacts
	$(MIX) clean
	rm -rf _build cover

##@ Release commands
release: check ## Build OTP release locally
	@echo "==============================================="
	@echo "Building OTP release"
	@echo "==============================================="
	rm -rf _build/prod/rel/para_bot
	MIX_ENV=prod $(MIX) release
	@echo ""
	@echo "✓ Release built successfully"
	@echo "Location: _build/prod/rel/para_bot/"
	@echo ""

test-release-smoke:
	@echo "==============================================="
	@echo "Running release smoke test"
	@echo "==============================================="
	@RELEASE_NAME=para_bot NATS_SERVERS=nats://localhost:4224 \
		bash $(SCRIPTS_DIRECTORY)/test_release_smoke.sh

sync-release-version:
	@VERSION=$$(sed -n 's/^[[:space:]]*version:[[:space:]]*"\([^"]*\)".*/\1/p' mix.exs | head -n 1); \
	if [ -z "$$VERSION" ]; then \
		echo "❌ Failed to resolve version from mix.exs"; exit 1; \
	fi; \
	TIMESTAMP=$$(date -u +"%Y-%m-%dT%H:%M:%SZ"); \
	echo "$$VERSION" > .release-published; \
	echo "✅ Synced release version: v$$VERSION ($$TIMESTAMP)"

publish-release: release ## Build, package, and publish to GitHub
	@set -e; \
	VERSION=$$(sed -n 's/^[[:space:]]*version:[[:space:]]*"\([^"]*\)".*/\1/p' mix.exs | head -n 1); \
	if [ -z "$$VERSION" ]; then \
		echo "Failed to resolve version from mix.exs"; \
		exit 1; \
	fi; \
	TARBALL="para_bot-$$VERSION.tar.gz"; \
	echo "Version: $$VERSION"; \
	echo ""; \
	if [ -f "$$TARBALL" ]; then \
		echo "✓ Tarball already exists locally: $$TARBALL (skipping rebuild)"; \
	else \
		echo "📦 Building release (tarball not found locally)..."; \
		$(MAKE) test-release-smoke || echo "⚠️  Smoke test warnings (non-blocking) - continuing"; \
		echo "Creating release tarball..."; \
		tar -czf "$$TARBALL" -C _build/prod/rel para_bot/; \
		echo "✓ Tarball created: $$TARBALL"; \
	fi; \
	echo ""; \
	echo "==============================================="; \
	echo "Publishing release to GitHub"; \
	echo "==============================================="; \
	echo ""; \
	echo "Creating GitHub release v$$VERSION..."; \
	if gh release view "v$$VERSION" >/dev/null 2>&1; then \
		gh release upload "v$$VERSION" "$$TARBALL" --clobber; \
	else \
		gh release create "v$$VERSION" "$$TARBALL" \
			--title "Release v$$VERSION" \
			--notes "Para Bot Elixir release v$$VERSION. Download and deploy with Salt." \
			--draft=false; \
	fi; \
	echo "✓ Release published to GitHub"; \
	$(MAKE) sync-release-version; \
	echo ""


	@$(MAKE) publish-deploy-event TARGET=both
##@ Normal workflow
push-and-publish: git-push publish-release ## Push then publish release asset

##@ Operations (deployed server logs)
logs: ## Tail server log with grc (auto-detected by repo name; make -C .. install-grc)
	@$(SCRIPTS_DIRECTORY)/tail_bot_log.sh

# --- Journal diagnostics (read-only) -----------------------------------------
# The queue that applies writes is only useful if a stall is visible. These two
# targets ask the bot itself: nothing is written, acked or deleted.

NATS_ASK = nats --server "nats://$${NATS_HOST:-127.0.0.1}:$${NATS_PORT:-4222}"

##@ Journal diagnostics (read-only, asks the running bot)
journal: ## Is the write queue draining? (pending / delivered / ack floor)
	@$(NATS_ASK) request para.diagnostics.journal '{}' --raw 2>/dev/null | head -1 | $(PY_PRETTY)

parked: ## Which writes were parked instead of replayed? LIMIT=5
	@$(NATS_ASK) request para.diagnostics.journal.parked '{"limit":$(or $(LIMIT),5)}' --raw 2>/dev/null | head -1 | $(PY_PRETTY)

## Deploy bot via bot_army_infra (called by: make deploy-bot BOT=para from monorepo)
## This target is invoked by bot_army_infra's deploy-bot target
deploy-bot: publish-release
	@MONOREPO_ROOT=$$($(call _FIND_MONOREPO_ROOT)) || { \
		echo "❌ Could not find monorepo root"; \
		echo "   Expected to find Makefile with 'deploy-bot' target"; \
		echo "   Current directory: $$(pwd)"; \
		exit 1; \
	}; \
	BOT_NAME=$$(basename $$(pwd) | sed 's/bot_army_//'); \
	echo "Deploying from: $$(pwd)"; \
	echo "Bot name: $${BOT_NAME}"; \
	echo "Monorepo root: $$MONOREPO_ROOT"; \
	echo ""; \
	$(MAKE) -C "$$MONOREPO_ROOT" deploy-bot BOT=$${BOT_NAME} TARGET=mini

# Shared targets (push, credo, pre-push-cleanup, bump-version, git-push).
# Defined once in bot_army_infra so they cannot drift per repo.
BOT_ARMY_COMMON_MK := $(abspath $(CURDIR)/../bot_army_infra/make/common.mk)
ifeq ($(wildcard $(BOT_ARMY_COMMON_MK)),)
$(warning bot_army_infra not found at $(BOT_ARMY_COMMON_MK) - shared targets unavailable)
else
include $(BOT_ARMY_COMMON_MK)
endif
HELP_TITLE := Para Bot
