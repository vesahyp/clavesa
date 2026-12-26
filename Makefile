.PHONY: setup dev build build-bin gsc-oauth-check gsc-client-to-ssm gsc-google-setup gsc-web-check release-bin test-bots-spark build-ui build-runner push-runner sync-runner sync-modules test test-go test-go-race fuzz-segments test-cli test-runner test-runner-py smoke-cloud smoke-cloud-setup verify-readme verify-cookbook gsc-e2e release-gates release-check release-public sync-public validate-examples docs-cli shadow-compare test-stream smoke-kinesis ui-phone-shots ui-icons ui-app-check ui-nav-shots ui-dashboard-shots ui-chart-motion ui-segments-shots hosted-local hosted-init hosted-plan hosted-apply hosted-outputs hosted-deploy-spa hosted-add-user hosted-viewer hosted-build-lambda hosted-tracking-check hosted-column-check hosted-local-ws-check hosted-live-check hosted-nav-rows-check hosted-ws-check hosted-segment-steps-check hosted-segment-cloud-check segment-steps-reference hosted-segment-props-check segment-props-reference ui-day-windows-check ui-chart-logic-check ui-time-range-check errors segment-language-check tracker-scroll-check segment-people-check segment-members-check ui-heatmap-check ui-picker-check

# Where a dev build goes. In clavesa-dev (the tree with site/), bin/clavesa
# is the released binary that the nightly jobs of clavesa.dev and the other
# sites run from cron, so a dev build must never write it: dev builds go to
# bin/dev/clavesa and only `make release-bin` writes bin/clavesa
# (2026-12-16: an unreleased build sat where the 04:00 jobs would run it).
# The public clone has no nightly jobs and builds bin/clavesa as its docs
# say. Every script finds the dev build through CLAVESA_BIN.
DEV_BIN := $(if $(wildcard site/),bin/dev/clavesa,bin/clavesa)
CLAVESA_BIN ?= $(CURDIR)/$(DEV_BIN)
export CLAVESA_BIN

RUNNER_IMAGE   ?= clavesa/transform-runner
RUNNER_VERSION ?= $(shell grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' internal/version/version.go | head -1)

# What a fresh clone needs before the other targets (and, in clavesa-dev,
# the nightly site/analytics job) work. Safe to rerun: each step runs only when its
# marker is missing. bin/clavesa is git-ignored and the nightly job puts it
# first on PATH, so a clone without it runs the Homebrew clavesa instead. In
# clavesa-dev it is the last release (release-bin), never a dev build.
setup: ## After a fresh clone: mise tools, Go modules, npm packages, bin/clavesa, site infra init
	mise install
	go mod download
	@test -d ui/node_modules || $(MAKE) ui/node_modules
	@test -x $(DEV_BIN) || $(MAKE) build
	@if [ -d site ]; then test -x bin/clavesa || $(MAKE) release-bin; fi
	@$(MAKE) -s .venv-tools
	@# site/ is private: the public clavesa snapshot has no site/.
	@if [ -d site ]; then \
	  test -d site/web/node_modules || (cd site/web && npm ci --no-fund --no-audit); \
	  $(MAKE) -s -C site infra/.terraform; \
	fi

# The Python tools verify-cookbook needs (moto's local S3, boto3, pyarrow),
# in a git-ignored venv of this repo rather than the machine's Python: a
# fresh Mac has none of them, and Homebrew's Python refuses global pip
# installs.
.venv-tools:
	python3 -m venv .venv-tools
	.venv-tools/bin/pip install --quiet --disable-pip-version-check 'moto[server]' boto3 pyarrow

dev: ## Start backend (:8080) and frontend (:5173)
	@./scripts/dev.sh

sync-runner: ## Copy runner/ → internal/runner/files/ so the embedded copy used by `clavesa workspace init` stays in sync
	cp runner/Dockerfile runner/runner.py runner/run_lock.py runner/stream_query.py runner/spark_conf.py runner/unity_catalog.py runner/search_console.py runner/bundle_task.py runner/notebook_supervisor.py runner/notebook_repl.py runner/clavesa_bots.py runner/clavesa_bots_ranges_v4.txt runner/requirements.txt runner/extra-requirements.txt runner/entrypoint.sh runner/spark-class runner/download_jars.sh internal/runner/files/
	mkdir -p internal/runner/files/patches && cp runner/patches/*.patch internal/runner/files/patches/

datacenter-ranges: ## Refresh runner/clavesa_bots_ranges_v4.txt (the bot classifier's datacenter IPv4 ranges) from the X4BNet list; commit the result
	python3 scripts/datacenter-ranges.py

sync-modules: ## Copy modules/ → internal/modules/files/ (tracked .tf/.py/.md/.hcl files only) so `terraform init` resolves embedded modules locally
	@rm -rf internal/modules/files
	@mkdir -p internal/modules/files
	@git ls-files modules/ | while IFS= read -r f; do \
	  dst="internal/modules/files/$${f#modules/}"; \
	  mkdir -p "$$(dirname "$$dst")"; \
	  cp "$$f" "$$dst"; \
	done
	@echo "synced $$(find internal/modules/files -type f | wc -l | tr -d ' ') files"

build-runner: sync-runner ## Build the transform runner container image locally
	docker build --build-arg CLAVESA_MODULE_VERSION=$(RUNNER_VERSION) \
		-t $(RUNNER_IMAGE):$(RUNNER_VERSION) -t $(RUNNER_IMAGE):latest runner/

push-runner: ## Push runner image to your ECR (requires ECR_REPO=<account>.dkr.ecr.<region>.amazonaws.com/<name>)
	@test -n "$(ECR_REPO)" || (echo "Error: set ECR_REPO=<account>.dkr.ecr.<region>.amazonaws.com/<name>" && exit 1)
	aws ecr get-login-password --region $(shell echo $(ECR_REPO) | cut -d. -f4) \
	  | docker login --username AWS --password-stdin $(shell echo $(ECR_REPO) | cut -d/ -f1)
	docker tag $(RUNNER_IMAGE):$(RUNNER_VERSION) $(ECR_REPO):$(RUNNER_VERSION)
	docker tag $(RUNNER_IMAGE):$(RUNNER_VERSION) $(ECR_REPO):latest
	docker push $(ECR_REPO):$(RUNNER_VERSION)
	docker push $(ECR_REPO):latest

build-bin: sync-modules sync-runner ## Build binary only → bin/dev/clavesa in clavesa-dev, bin/clavesa in the public clone (embeds modules + runner files)
	go build -o $(DEV_BIN) ./cmd/clavesa

ui/node_modules: ui/package.json ui/package-lock.json
	cd ui && npm install
	@touch ui/node_modules

build-ui: ui/node_modules ## Build the React frontend → internal/ui/dist/
	cd ui && npm run build
	@touch internal/ui/dist/.gitkeep

build: build-ui sync-modules sync-runner ## Build everything → bin/dev/clavesa in clavesa-dev, bin/clavesa in the public clone (UI + modules + runner files embedded)
	go build -o $(DEV_BIN) ./cmd/clavesa

release-bin: ## bin/clavesa = the build of the latest "Release vX.Y.Z" commit, in a clean worktree, once its tag is on the public repo (REF= an older release commit). The only step that writes bin/clavesa in clavesa-dev; run it after the tag push
	@./scripts/release-bin.sh

# SKIP_BUILD is INTERNAL to release-gates, which runs `make build` once and
# then launches the gates with SKIP_BUILD=1 so three concurrent sub-makes
# don't race each other rewriting the dev binary. NEVER set it manually — the
# build dep is what keeps every gate off a stale binary.
test: stamp-begin-test test-go test-runner-py test-bots-spark test-cli test-runner ui-new-pipeline-check ui-day-windows-check ui-chart-logic-check ui-time-range-check tracker-scroll-check ## Run all tests (incl. docker-gated runner suite — GH #27)
	@./scripts/green-stamp.sh write test

# The first prerequisite of a stamped gate: records the tree it starts on, and
# green-stamp.sh write refuses the stamp if the tree changed meanwhile.
stamp-begin-%:
	@./scripts/green-stamp.sh begin $*

test-go: ## Go unit tests (fast, no binary)
	go test -v ./...

fuzz-segments: ## Fuzz the cloud segment path (ADR-038, update 2026-12-10): hostile request bodies and leaf values never change the SQL that reaches Athena, a catalog name changes only its quoted self, and no answer carries a raw id or a page or referrer query string (ADR-039); FUZZTIME=60s per target
	go test ./internal/api -run '^$$' -fuzz FuzzCloudSegmentsHTTP -fuzztime $(or $(FUZZTIME),60s)
	go test ./internal/service -run '^$$' -fuzz FuzzCloudSegmentSQL -fuzztime $(or $(FUZZTIME),60s)
	go test ./internal/service -run '^$$' -fuzz FuzzReadyAthenaSQLName -fuzztime $(or $(FUZZTIME),60s)

test-go-race: ## The CLI package's unit tests three times under the race detector: parallel tests must not share state (the current-workspace file); PKG=./internal/cli COUNT=3
	go test -race -count=$(or $(COUNT),3) $(or $(PKG),./internal/cli/)

# -count=1 on the integration suites: they exercise bin/clavesa and the
# runner image — external artifacts Go's test cache can't see — so a
# cached PASS can predate the binary it claims to verify. test-cli has
# 60m: under swap its bundle runs alone took over 20 min, and twice the
# whole package passed 30m (2026-12-20, 2026-12-21).
test-cli: $(if $(SKIP_BUILD),,build-bin) ## Build binary + CLI pipeline cycle (Go-driven); RUN=<regex> runs only the matching tests
	go test -v -count=1 -timeout 60m -tags integration $(if $(RUN),-run '$(RUN)') ./tests/cli/...

test-bots-spark: build-runner ## clavesa_bots.flag_bots on real Spark in the runner image: raw logs without sid/e, the session rule, missing columns (docker)
	docker run --rm --entrypoint python3 -v $(CURDIR):/w -w /w $(RUNNER_IMAGE):$(RUNNER_VERSION) tests/runner/spark_clavesa_bots.py

test-runner: ## Docker-gated runner integration tests (preview + handler)
	@docker info >/dev/null 2>&1 || { \
	  echo "✗ docker is required for test-runner (GH #27 — it is part of the release gate);"; \
	  echo "  start Docker or run the individual suites (test-go / test-runner-py / test-cli)."; \
	  exit 1; \
	}
	go test -v -count=1 -timeout 30m -tags integration ./tests/runner/...

test-runner-py: ## Pure-Python runner unit tests (stdlib only, no docker, no Spark)
	@for f in tests/runner/test_*.py; do \
	  echo "→ $$f"; \
	  python3 $$f || exit $$?; \
	done

docs-cli: ## Regenerate the CLI reference (docs/reference/cli/) from the Cobra tree; test-go fails if it drifts
	go run ./cmd/docsgen docs/reference/cli

validate-examples: ## terraform validate every modules/*/aws/examples/* (catches example drift before tagging)
	@set -e; \
	 status=0; \
	 for ex in modules/*/aws/examples/*/; do \
	   echo "→ $$ex"; \
	   ( cd "$$ex" && \
	     rm -rf .terraform .terraform.lock.hcl && \
	     terraform init -backend=false -input=false >/dev/null && \
	     terraform validate ) || status=$$?; \
	   rm -rf "$$ex/.terraform" "$$ex/.terraform.lock.hcl"; \
	 done; \
	 exit $$status

release-check: validate-examples ## Pre-tag guard: confirm CHANGELOG entry, cloud-smoke stamp, tree-exact test/verify-readme stamps, examples validate, tag not yet created
	@VERSION=$$(grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' internal/version/version.go | head -1); \
	 echo "→ ModuleVersion: $$VERSION"; \
	 grep -qE "^## \[$$VERSION\]" CHANGELOG.md || { \
	   echo "✗ CHANGELOG.md is missing a section for $$VERSION."; \
	   echo "  Add: ## [$$VERSION] — $$(date +%Y-%m-%d)"; \
	   exit 1; \
	 }; \
	 echo "✓ CHANGELOG.md has an entry for $$VERSION"; \
	 if [ "$$CLAVESA_SKIP_SMOKE" = "1" ]; then \
	   echo "##############################################################"; \
	   echo "## WARNING: CLAVESA_SKIP_SMOKE=1 — cloud smoke gate BYPASSED."; \
	   echo "## $$VERSION ships without cloud verification. Document why"; \
	   echo "## in the release commit message."; \
	   echo "##############################################################"; \
	 else \
	   if [ ! -f .cloud-smoke-green.json ]; then \
	     echo "✗ .cloud-smoke-green.json is missing — the cloud smoke gate has not passed."; \
	     echo "  run 'make smoke-cloud' (or CLAVESA_SKIP_SMOKE=1 to bypass — document why in the release commit)"; \
	     exit 1; \
	   fi; \
	   if command -v jq >/dev/null 2>&1; then \
	     STAMP=$$(jq -r .version .cloud-smoke-green.json); \
	   else \
	     STAMP=$$(grep -oE '"version"[[:space:]]*:[[:space:]]*"v[0-9]+\.[0-9]+\.[0-9]+"' .cloud-smoke-green.json | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+'); \
	   fi; \
	   if [ "$$STAMP" != "$$VERSION" ]; then \
	     echo "✗ cloud smoke stamp is for $$STAMP, but releasing $$VERSION."; \
	     echo "  run 'make smoke-cloud' (or CLAVESA_SKIP_SMOKE=1 to bypass — document why in the release commit)"; \
	     exit 1; \
	   fi; \
	   echo "✓ cloud smoke stamp matches $$VERSION ($$(grep -oE '"timestamp"[^,}]*' .cloud-smoke-green.json))"; \
	 fi; \
	 if [ "$$CLAVESA_SKIP_LOCAL_GATES" = "1" ]; then \
	   echo "##############################################################"; \
	   echo "## WARNING: CLAVESA_SKIP_LOCAL_GATES=1 — local gates BYPASSED."; \
	   echo "## $$VERSION ships without tree-exact test / verify-readme"; \
	   echo "## verification. Document why in the release commit message."; \
	   echo "##############################################################"; \
	 else \
	   for g in test verify-readme verify-cookbook; do \
	     ./scripts/green-stamp.sh check $$g || { \
	       echo "  run 'make release-gates' (or CLAVESA_SKIP_LOCAL_GATES=1 to bypass — document why in the release commit)"; \
	       exit 1; \
	     }; \
	   done; \
	 fi; \
	 if git tag --list | grep -qx "$$VERSION"; then \
	   echo "✗ git tag $$VERSION already exists locally — bump ModuleVersion or delete the stale tag."; \
	   exit 1; \
	 fi; \
	 echo "✓ tag $$VERSION not yet created (next step: git tag -a $$VERSION ...)"; \
	 echo "release-check passed for $$VERSION."

release-public: release-check ## Snapshot the dev tree into the public clavesa repo, commit + tag, then prompt before push
	@./scripts/release-public.sh

sync-public: ## Publish docs/source updates to the public repo on main, NO version bump or tag (cookbook / README / web-tracker). No build, no gates. Version-bearing changes use release-public.
	@./scripts/sync-public.sh

test-stream: $(if $(SKIP_BUILD),,build) ## Stream mode (ADR-028 slice 1) on this machine: LocalStack Kinesis + Kafka containers, exact row counts after kill -9 cycles, a shard split, producer duplicates and a checkpoint reset. Docker-gated, ~25 min, no AWS
	@./scripts/test-stream.sh

# The persistent cloud smoke workspace (the old ~/clavesa-workspaces/smoke
# is gone; smoke2 replaced it).
SMOKE_WS ?= $(HOME)/clavesa-workspaces/smoke2
export SMOKE_WS

smoke-cloud: $(if $(SKIP_BUILD),,build) ## Per-release cloud gate: drive bin/clavesa against the deployed smoke workspace (SMOKE_WS, default ~/clavesa-workspaces/smoke2; SMOKE_PIPELINE env-overridable)
	@./scripts/cloud-smoke.sh run

smoke-databricks: $(if $(SKIP_BUILD),,build) ## Unity Catalog gate (ADR-027): run a published pipeline on a connected, deployed workspace and assert the table, lineage and downstream Databricks run in Databricks (UC_SMOKE_WS / UC_SMOKE_PIPELINE)
	bash scripts/uc-smoke.sh

e2e-bundle: $(if $(SKIP_BUILD),,build) ## ADR-031 end-to-end: Databricks' default-sql example deployed as a Databricks job and as a clavesa job, tables compared, and a mixed run (E2E_WS= E2E_WAREHOUSE= E2E_SOURCE_BUCKET= E2E_PROFILE= [E2E_DEPLOY_WORKSPACE=1] [E2E_TEARDOWN=1]); cents of DBUs and AWS
	bash scripts/bundle-e2e.sh

smoke-kinesis: $(if $(SKIP_BUILD),,build) ## Kinesis gate (ADR-028): a 1-shard stream, a pipeline that reads it on Fargate then Lambda, counts and samples checked in Databricks, a run stopped mid-drain; deletes the stream on exit (KIN_SMOKE_* env, see the script). Under 1 USD
	bash scripts/kinesis-smoke.sh

smoke-databricks-shadow: $(if $(SKIP_BUILD),,build) ## Shadow-mode gate: preflight, a shadow run and a passing comparison on the test workspace (UC_SHADOW_* env, see the script); no DBUs
	bash scripts/uc-shadow-smoke.sh

# Shadow mode's daily check (docs/cookbook/replace-a-databricks-step.md).
# Runs against a deployed, connected workspace; exit status 1 on FAIL, so
# cron (or jeeves' cronrun) can alert on it. DAYS=n limits both tables to
# the last n days of PARTITION; WHERE=<predicate> instead for any filter.
SHADOW_CLAVESA ?= $(CLAVESA_BIN)
shadow-compare: ## Shadow mode: compare the Databricks step's table with clavesa's per partition (WS= PIPELINE= EXISTING= SHADOW= PARTITION= SUMS=a,b [DAYS=7 | WHERE=...] [JSON=1]); exit 1 on fail
	@test -n "$(WS)" -a -n "$(PIPELINE)" -a -n "$(EXISTING)" -a -n "$(SHADOW)" -a -n "$(PARTITION)" || \
	  { echo "usage: make shadow-compare WS=<workspace dir> PIPELINE=<pipeline> EXISTING=<c.s.t> SHADOW=<c.s.t> PARTITION=<column> SUMS=<a,b> [DAYS=7 | WHERE=<predicate>] [JSON=1]"; exit 2; }
	cd "$(WS)" && "$(SHADOW_CLAVESA)" pipeline databricks-compare "$(PIPELINE)" \
	  --existing "$(EXISTING)" --shadow "$(SHADOW)" --partition "$(PARTITION)" \
	  $(if $(SUMS),--sum "$(SUMS)") \
	  $(if $(WHERE),--where "$(WHERE)",$(if $(DAYS),--where "$(PARTITION) >= date_sub(current_date(), $(DAYS))")) \
	  $(if $(JSON),--json)

ui-day-windows-check: ## The UI counts the same 14 and 30 days as the CLI at 00:10 Helsinki time (internal/service/testdata/day_windows_0010.json; the Go half is TestDayWindowsAt0010; part of make test)
	node ui/scripts/day-windows-check.mjs

ui-time-range-check: ## Dashboard periods in node: the picker offers 1h, 24h, 7d, 30d, 90d, a retired period (5 min, 3 h) takes the nearest one left, a control with no default takes it from its SQL's grain; same fixture as the Go TestPeriodFixture (internal/service/testdata/time_range_defaults.json; part of make test)
	node ui/scripts/time-range-check.mjs

ui-chart-logic-check: ## Dashboard chart rules in node: hidden series never blank a chart, timestamps in local time (no 00:00 on daily values), pie colours stay with their names (ui/src/components/dashboards/chartLogic.ts; part of make test)
	node ui/scripts/chart-logic-check.mjs

ui-new-pipeline-check: $(if $(SKIP_BUILD),,build) ## Editing UI: create a pipeline from the Pipelines page with the list already cached, its page opens the editor at once and after a reload, never "No pipeline with this name" (part of make test)
	cd ui && npx playwright install chromium
	node ui/scripts/new-pipeline-check.mjs

ui-dashboard-shots: build ## Shots of dashboards and of every widget on an iPhone 16 and a 1440 px desktop, with y-axis, one-per-row, cut-text and series on/off (legend) checks → .shots/dashboards/<LABEL>/{phone,desktop}/ (LABEL=before|after, VIEWS=phone,desktop, WS_DIR=~/Repositories/monorepo/analytics WS_NAME=web-traffic DASHBOARDS=heineli,heineli-technical; BASE_URL for a running server; AWS_PROFILE=webbaa for web-traffic)
	cd ui && npx playwright install chromium
	node ui/scripts/dashboard-phone-shots.mjs

ui-segments-shots: $(if $(or $(LIVE),$(BASE_URL)),,build) ## Segments page (ADR-038) on an iPhone 16: EMPTY_WS=<a workspace with no event source> its empty state (admins: Choose a table; EMPTY_MAP=1 maps a table, MAP_TABLE=<name> picks it, and removes it again; EMPTY_ONLY=1 stops there), then start, came from, read pages, an event, compare with all, compare; checks the summary sentence, the chips, the size and Add a condition on the first screen, sizes change, no sideways scroll, no console error, no failed API call → .shots/segments/<WS>/ (WS=clavesa WS_DIR=~/Repositories/clavesa-dev/site/analytics; LIVE=1 the deployed hosted UI as the check user, WS=site-traffic, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/segments-shots.mjs

tracker-scroll-check: ## web-tracker/tracker.js in real chromium: an anchor jump on load, a script scroll and a dispatched wheel send no "scroll" beacon; a mouse wheel, the End key and a touch swipe send 25/50/75/100; a script click sends no "click"; under navigator.webdriver nothing is sent without window.__TRACKER_TEST__, and with it every beacon carries wd=1 (TRACKER=<file> runs it on another copy)
	cd ui && npx playwright install chromium
	node ui/scripts/tracker-scroll-check.mjs

segment-language-check: build ## ADR-040 end to end: real chromium sends beacons from fi-FI, en-US and sv-SE visitors, a temp workspace turns them into fact_events and events_typed, and the Segments page lists Browser languages (3, 2, 1) and filters to fi-FI (3) → .shots/segment-language/ (WAIT_MS, KEEP=1 keeps the workspace)
	cd ui && npx playwright install chromium
	node ui/scripts/segment-language-check.mjs

known-users-check: build ## ADR-041 end to end: a local test site signs in against a real Cognito test pool in the smoke-cloud account (clavesa-known-users-check, made on first use), three browsers (iPhone 16 guest then A, desktop A, shared A then B) send beacons, written as CloudFront logs to s3://$(or $(BUCKET),smoke2-clavesa)/known-users-check/<run>/; a temp workspace builds the cloudfront-web-analytics recipe with Known users; asserts person_id, dim_identity, people 3 with C apart as no visit, paid and not signed in 0 people and 1 with no visit (CLI, API, Segments page) → .shots/known-users/ (AWS_PROFILE=personal, KEEP=1)
	cd ui && npx playwright install chromium
	node ui/scripts/known-users-check.mjs

segment-people-check: build ## Segments on a real workspace: People (known users only) is not more than Visitors nor MAX_PEOPLE=10 over the last 30 days, on the page (iPhone 16) and in the API, with the accounts with no visit on their own line, also under Plan is $$PLAN and Not signed in (ADR-041) → .shots/people-count/counts.json (WS_DIR=~/Repositories/omatienoo/analytics/clavesa, SOURCE=map-events, PLAN=paid, OUT, BASE_URL); HOSTED=1 checks https://ui.clavesa.dev/w/$$WS/segments as the check user in group all for the run only (WS=omatienoo-traffic, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/people-count-check.mjs

segment-members-check: build ## The member list of a segment (ADR-042) on a real workspace: in scope People under Plan is $$PLAN the page lists one server-side page (50) of the members of that plan with a visit, the API sends no no-visit account and refuses members_limit 5001, the accounts with no visit are one count line that says since when sign-ins are seen (sign_in_start) with no rows, counts equal to the size and its no-visit count, a column sorts in the server order, Download CSV has the members with a visit (iPhone 16 and desktop) → .shots/segment-members/ (WS_DIR=~/Repositories/omatienoo/analytics/clavesa, SOURCE=map-events, PLAN=paid, OUT, BASE_URL; SHOTS_ONLY=1 for screenshots of a build without the list; the screenshots black out MASK_COLS=email, MASK_COLS= shows all); HOSTED=1 checks https://ui.clavesa.dev/w/$$WS/segments as the check user in group all for the run only (WS=omatienoo-traffic, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/segment-members-check.mjs

ui-chart-motion: build ## Dashboard chart motion on an iPhone 16: first draw, a pie slice and bar_line series off and on, a period change, each sampled per frame (must move), and one step under prefers-reduced-motion; records .shots/motion/<DASHBOARD>-phone.webm (+ .mp4 with ffmpeg) and frames/ (WS_DIR, WS_NAME, DASHBOARD=heineli, PERIOD="Last 7 days", BASE_URL, AWS_PROFILE=webbaa for web-traffic)
	cd ui && npx playwright install chromium
	node ui/scripts/chart-motion.mjs

ui-nav-shots: ## Navigation design (docs/ideas/hosted-navigation.md): every page of its prototype at iPhone 16 and 1440x900, fails when a phone page scrolls sideways → .shots/nav/after/; BEFORE=1 the deployed hosted UI as the check user → .shots/nav/before/ (WS=smoke2, TABLE=<catalog>/<schema>/<table>, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/nav-shots.mjs

ui-icons: ui/node_modules ## Draw the PNG icons in ui/public (favicon.png, apple-touch-icon, manifest icons) from ui/public/favicon.svg; commit the result
	cd ui && npx playwright install chromium
	node ui/scripts/make-icons.mjs

ui-app-check: $(if $(LIVE),,build) ## The UI as an iPhone home-screen app: manifest, icons and meta answer 200 with no session, the top and bottom bars clear the safe areas at iPhone 16 → .shots/app/ (WS=smoke2 WS_DIR=~/clavesa-workspaces; BASE_URL=<running server>; LIVE=1 the deployed hosted UI as the check user, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/app-install-check.mjs

ui-phone-shots: build ## iPhone 16 shots of the four hosted pages (ADR-032), one per page (the app has one dark theme), with console-error and horizontal-scroll checks → .shots/phone/ (WS_DIR=~/clavesa-workspaces WS_NAME=smoke2 PIPELINE=taxi RUN=<id>; BASE_URL=<a running server, e.g. make hosted-local> instead of starting clavesa ui; AWS_PROFILE passes through)
	cd ui && npx playwright install chromium
	node ui/scripts/phone-shots.mjs

# The hosted Lambda's API over summary files on disk, with the SPA in
# front (cmd/clavesa-hosted-local): the test bench for local-warehouse
# workspaces, served from their published summary (ADR-032 slice 8).
# SUMMARIES is a directory of <name>.json; ADDR defaults to 127.0.0.1:8090.
hosted-local: build-ui ## Serve <SUMMARIES>/<name>.json the way the hosted Lambda serves a local workspace, with the SPA (ADDR=127.0.0.1:8090)
	@test -n "$(SUMMARIES)" || { echo "usage: make hosted-local SUMMARIES=<dir of <name>.json>"; exit 2; }
	go run ./cmd/clavesa-hosted-local -summaries "$(SUMMARIES)" -addr "$(or $(ADDR),127.0.0.1:8090)"

# Hosted read-only UI (ADR-032): hosted/infra/ and its SPA deploy. A copy
# in another account passes its backend with HOSTED_BACKEND_FLAGS and its
# names with -var flags in HOSTED_TF_VARS; see hosted/README.md.
HOSTED_TF            = terraform -chdir=hosted/infra
HOSTED_BACKEND_FLAGS ?=
HOSTED_TF_VARS       ?=

hosted-init: ## Hosted UI: terraform init for hosted/infra (HOSTED_BACKEND_FLAGS for your own state bucket)
	$(HOSTED_TF) init -input=false $(HOSTED_BACKEND_FLAGS)

hosted-plan: hosted-build-lambda hosted/infra/.terraform ## Hosted UI: build the Lambda, plan into hosted/infra/tfplan (review it, then make hosted-apply). The provider profile is the Terraform variable aws_profile, not AWS_PROFILE, and the saved plan keeps it: for the admin role plan with HOSTED_TF_VARS="-var aws_profile=personal-admin"
	$(HOSTED_TF) plan -input=false -out=tfplan $(HOSTED_TF_VARS)

hosted-apply: ## Hosted UI: apply the saved plan hosted/infra/tfplan
	$(HOSTED_TF) apply -input=false tfplan

hosted-outputs: hosted/infra/.terraform ## Hosted UI: print the stack outputs
	@$(HOSTED_TF) output

# The hosted Lambda (cmd/clavesa-hosted): linux/arm64 for provided.al2023,
# -tags nodist so the SPA is not embedded (CloudFront serves it from S3).
# hosted-plan zips hosted/infra/.build/lambda/ (archive_file in api.tf), so
# plan after a build.
HOSTED_LAMBDA_DIR = hosted/infra/.build/lambda

hosted-build-lambda: ## Hosted UI: build the Lambda's bootstrap binary into hosted/infra/.build/lambda/ (zipped by make hosted-plan)
	mkdir -p $(HOSTED_LAMBDA_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -tags nodist,lambda.norpc -trimpath -ldflags="-s -w" -o $(HOSTED_LAMBDA_DIR)/bootstrap ./cmd/clavesa-hosted

hosted-deploy-spa: build-ui hosted/infra/.terraform ## Hosted UI: the ui/ build with the hosted config → the SPA bucket, invalidate /index.html
	bash hosted/scripts/deploy-spa.sh

hosted-add-user: hosted/infra/.terraform ## Hosted UI: create a confirmed user that signs in with emailed codes, no mail sent now (EMAIL=<address>)
	@test -n "$(EMAIL)" || { echo "usage: make hosted-add-user EMAIL=<address>"; exit 2; }
	bash hosted/scripts/add-user.sh "$(EMAIL)"

hosted-viewer: hosted/infra/.terraform ## Hosted UI: make a user a viewer of one workspace or all (ADR-035), REMOVE=1 takes it away; no mail (EMAIL=<address> WS=<workspace>|all)
	@test -n "$(EMAIL)" -a -n "$(WS)" || { echo "usage: make hosted-viewer EMAIL=<address> WS=<workspace>|all [REMOVE=1]"; exit 2; }
	bash hosted/scripts/viewer.sh "$(EMAIL)" "$(WS)" $(if $(REMOVE),remove,)

hosted/infra/.terraform:
	$(HOSTED_TF) init -input=false $(HOSTED_BACKEND_FLAGS)

hosted-tracking-check: build-ui ## Hosted UI: a ?__throw=1 build sends the e=error type=boundary beacon (sanitized), no beacon carries the session, the local UI loads no tracker, a page with window.__PRERENDER__ sends nothing (LIVE_URL=https://ui.clavesa.dev checks the deployed site)
	cd ui && npx playwright install chromium
	node ui/scripts/hosted-tracking-check.mjs

hosted-column-check: ## Hosted UI: what the check user sees of a table with column tags (EXPECT=hidden as a viewer, EXPECT=shown as an admin in group all; WS=smoke2 TABLE=clavesa_smoke2.taxi.trips COLUMN=trip_distance) → .shots/columns/
	cd ui && npx playwright install chromium
	node ui/scripts/column-access-check.mjs

hosted-local-ws-check: ## Hosted UI: a local-warehouse workspace as an admin on an iPhone 16 (check user in group all for the run only): Catalog > schema > TABLE shows columns, row count, commits; MAP=1 maps TABLE for Segments (ROLES); SEGMENTS=1 the chart, a condition changes the size; AGG_TABLE (default daily) can be chosen with every column for every role; UNMAP=1 removes the mapping of TABLE; then OTHERS' tables → OUT (default .shots/local-ws/; WS=omatienoo-traffic TABLE=traffic/events, BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/local-ws-live-check.mjs

hosted-segment-cloud-check: ## Hosted UI: Segments of a cloud workspace on an iPhone 16 as the check user, a viewer of WS for the run only: the source's visitors, Device is DEVICE, then the same query for START..END → OUT/counts.json (WS=web-traffic, SOURCE=heineli, DEVICE=mobile, START=2026-11-05, END=2026-12-04, OUT=docs/reviews/2026-12-10-segment-cloud/, BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/segment-cloud-live-check.mjs

hosted-segment-within-check: ## Hosted UI: the When chip of Segments as an admin on an iPhone 16 (check user in group all for the run only): two conditions, same session, within 7 days, Save, reload; sizes → OUT/counts.json (WS=ecarbrowser-traffic, PAGES=3, EVENT=url_interest, OUT=docs/reviews/2026-12-08-segment-within/, BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/segment-within-live-check.mjs

segment-within-reference: ## The sizes of make hosted-segment-within-check counted by DuckDB on the published extract, for the range in OUT/counts.json (WS, OUT, ZONE=UTC, PROFILE=personal)
	@set -e; ws="$(or $(WS),ecarbrowser-traffic)"; out="$(or $(OUT),docs/reviews/2026-12-08-segment-within/)"; tmp="$$(mktemp -d)"; \
	aws s3 cp "s3://clavesa-ui-data-$$(aws sts get-caller-identity --profile $(or $(PROFILE),personal) --query Account --output text)/summaries/$$ws.json" "$$tmp/s.json" --profile $(or $(PROFILE),personal) --only-show-errors; \
	python3 -I scripts/segment-extract-csv.py "$$tmp/s.json" "$$tmp/e.csv"; \
	duckdb -no-agent -c "SET VARIABLE csv='$$tmp/e.csv'; SET VARIABLE start_day='$$(jq -r .steps.any.range.start $$out/counts.json)'; SET VARIABLE end_day='$$(jq -r .steps.any.range.end $$out/counts.json)'; SET VARIABLE zone='$(or $(ZONE),UTC)'; SET VARIABLE pages=$$(jq -r .pages $$out/counts.json); SET VARIABLE event='$$(jq -r .event $$out/counts.json)';" -c ".read scripts/segment-within-reference.sql"; \
	jq -c '{ui_all: .steps.any.total, ui_any_time: .steps.any.visitors, ui_same_session: .steps.session.visitors, ui_within_7d: .steps.within7d.visitors, range: .steps.any.range}' $$out/counts.json; rm -rf "$$tmp"

hosted-segment-steps-check: ## Hosted UI: the narrowing steps of Segments as an admin on an iPhone 16 (check user in group all for the run only): three steps from the Add a step sheet with their counts, In this order, within 7 days, Save, reload, an older saved segment; OTHERS get the steps only; funnels → OUT/counts.json (WS=omatienoo-traffic, OTHERS="ecarbrowser-traffic site-traffic", STEPS="label|label|label", OUT=docs/reviews/2026-12-09-segment-steps/, BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/segment-steps-live-check.mjs

segment-steps-reference: ## The funnels of make hosted-segment-steps-check counted independently in Python on the published extracts (OUT, PROFILE=personal)
	@set -e; out="$(or $(OUT),docs/reviews/2026-12-09-segment-steps/)"; tmp="$$(mktemp -d)"; acct="$$(aws sts get-caller-identity --profile $(or $(PROFILE),personal) --query Account --output text)"; \
	for ws in $$(jq -r '.workspaces | keys[]' $$out/counts.json); do aws s3 cp "s3://clavesa-ui-data-$$acct/summaries/$$ws.json" "$$tmp/$$ws.json" --profile $(or $(PROFILE),personal) --only-show-errors; done; \
	python3 -I scripts/segment-steps-reference.py "$$tmp" "$$out/counts.json"; rm -rf "$$tmp"

hosted-segment-props-check: ## Hosted UI: event-property where filters on Segments steps as an admin on an iPhone 16 (check user in group all for the run only): Add a step > Did screen > its values with counts > signin, then signin, then screen where name is map, In this order, starts with, Save, reload → OUT/counts.json (WS=omatienoo-traffic, EVENT, KEY, FIRST, MIDDLE, LAST, OUT=docs/reviews/2026-12-09-event-props/, BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/segment-props-live-check.mjs

segment-props-reference: ## The counts of make hosted-segment-props-check counted independently in Python on the published extract, properties included (OUT, PROFILE=personal)
	@set -e; out="$(or $(OUT),docs/reviews/2026-12-09-event-props/)"; tmp="$$(mktemp -d)"; acct="$$(aws sts get-caller-identity --profile $(or $(PROFILE),personal) --query Account --output text)"; \
	for ws in $$(jq -r '.workspaces | keys[]' $$out/counts.json); do aws s3 cp "s3://clavesa-ui-data-$$acct/summaries/$$ws.json" "$$tmp/$$ws.json" --profile $(or $(PROFILE),personal) --only-show-errors; done; \
	python3 -I scripts/segment-props-reference.py "$$tmp" "$$out/counts.json"; rm -rf "$$tmp"

hosted-ws-check: ## One workspace on an iPhone 16 as an admin (ADR-046): listed, then overview, inputs (the registry), pipelines, the pipeline's Steps and a step's code, its newest run, outputs (tables with row counts) and a table's rows, dashboards, a dashboard, the More sheet and each More page; the bottom bar is the five sections and More on every page; hosted with the check user in group all for the run only, LOCAL=1 WS_DIR=<root> on `clavesa ui --workspaces` with the dev build → .shots/ws/<WS>/ (WS=<name>, PIPELINE, DASHBOARD, TABLE, OUT, BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/hosted-ws-check.mjs

hosted-home-check: ## The home page (ADR-046: workspace health only) on an iPhone 16: every listed workspace has a health card and no widget, a card opens its workspace, HEADLINES workspaces show headlines on their own overview; hosted as an admin (check user in group all for the run only) and as the check user with only its own groups (no other workspace listed, 404 on another's headlines); LOCAL=1 WS_DIR=<root> runs it on `clavesa ui --workspaces` with the dev build → OUT (default .shots/home/; HEADLINES="site-traffic", BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/hosted-home-check.mjs

hosted-nav-rows-check: ## Hosted UI: the two-row phone top bar on an iPhone 16 as an admin (check user in group all for the run only): overview, pipelines, catalog, a table, dashboards, segments of every workspace matching MATCH (default -traffic$; WANT=<n> fails on another count) → OUT (default docs/reviews/2026-12-09-nav-rows/; BASE_URL, PROFILE=personal)
	cd ui && npx playwright install chromium
	node ui/scripts/nav-rows-live-check.mjs

hosted-live-check: ## Hosted UI: iPhone 16 run of the five pages against the deployed site as the check user from SSM (/clavesa-ui/check-user), no console error, no failed API call, no horizontal scroll → .shots/live/ (BASE_URL, WS=smoke2, LOCAL_WS=site-traffic, PIPELINE, RUN, PROFILE=personal; needs make hosted-init once). Desktop: every sidebar entry of WS and LOCAL_WS opens with no console error and no failed API call (ADR-033)
	cd ui && npx playwright install chromium
	node ui/scripts/live-phone-check.mjs

# The hosted UI's errors of the last 7 days from the data bucket's
# stats/ui.json (written by the site-traffic traffic pipeline, node
# ui_json): one line per msg + path + type, with the count.
ERRORS_BUCKET ?= clavesa-ui-data-699166197771
ERRORS_DAYS   ?= 7

errors: ## Hosted UI: the last 7 days of client errors from s3://<data bucket>/stats/ui.json, one line per msg+path with counts (ERRORS_DAYS, ERRORS_BUCKET; AWS_PROFILE default personal)
	@bash hosted/scripts/errors.sh "$(ERRORS_BUCKET)" "$(ERRORS_DAYS)"

screenshots-unity-catalog: ## Screenshot + assert the Unity Catalog page and a run's Databricks card (needs a running `clavesa ui` on a connected workspace; UC_RUN=<run id>, see the script)
	bash scripts/uc-screenshots.sh

verify-readme: stamp-begin-verify-readme $(if $(SKIP_BUILD),,build) ## Walk the README quick-start literally (UI via playwright-cli) and assert the mandatory pages (CLAVESA_VERIFY_ADDR to override the :8080 UI port)
	@./scripts/verify-readme.sh
	@./scripts/green-stamp.sh write verify-readme

verify-cookbook: stamp-begin-verify-cookbook $(if $(SKIP_BUILD),,build) .venv-tools ## Walk the cookbook recipes literally against a fresh tempdir workspace (local S3 via moto) and assert outcomes — release-gates / nightly, NOT per-commit (GH #86)
	@PATH="$(CURDIR)/.venv-tools/bin:$$PATH" ./scripts/verify-cookbook.sh
	@./scripts/green-stamp.sh write verify-cookbook

gsc-e2e: $(if $(SKIP_BUILD),,build) .venv-tools ## Run only the search-console cookbook recipe against scripts/fake-google.py (no stamp)
	@CLAVESA_COOKBOOK_RECIPES=search-console PATH="$(CURDIR)/.venv-tools/bin:$$PATH" ./scripts/verify-cookbook.sh

dashboard-shots: ## Desktop + iPhone 16 shots of one dashboard, each widget must draw a chart, 0 console errors → .shots/dashboard/<slug>/ (BASE_URL=<a running clavesa ui> SLUG=<dashboard>)
	cd ui && npx playwright install chromium
	node ui/scripts/dashboard-shots.mjs

ui-heatmap-check: ## Heatmaps of one dashboard on an iPhone 16, by touch: a tap names the cell's column, row and value and marks it and only it, a second tap keeps it, cells at least 24 by 28 px, no sideways page scroll → .shots/heatmap/<slug>/ (BASE_URL=<a running clavesa ui or make hosted-local> SLUG=<dashboard> WS=<workspace>, only behind hosted-local)
	cd ui && npx playwright install chromium
	node ui/scripts/heatmap-tap-check.mjs

ui-picker-check: ## A dashboard's select filter by touch on small phones, upright and on the side: the open list stays inside the screen, and its first, middle and last option can be scrolled to and picked (BASE_URL=<a running clavesa ui or make hosted-local> SLUG=<dashboard> LABEL=<filter label> WS=<workspace>, only behind hosted-local)
	cd ui && npx playwright install chromium
	node ui/scripts/picker-touch-check.mjs

gsc-oauth-check: ## Ask Google whether the OAuth client (CLAVESA_GOOGLE_CLIENT_ID, a Desktop app client) accepts the loopback redirect http://127.0.0.1:53682/callback; GSC_REDIRECTS adds more addresses
	@./scripts/gsc-oauth-check.sh

gsc-client-to-ssm: ## Move the downloaded Desktop app client JSON (client_secret_*.json in ~/Downloads, "installed" key only) into SSM SecureString GSC_CLIENT_PARAM (default /clavesa/google-search-console-client) and delete the download; never prints the secret
	@./scripts/gsc-client-to-ssm.sh

gsc-google-setup: ## In a Chrome window: create the Google project clavesa, enable the Search Console API, set up the consent screen, create the Desktop client into SSM, then connect-google (GSC_WORKSPACE, default ~/clavesa-workspaces/gsc-tienoo). Hand steps: the sign-in and Allow
	AWS_PROFILE=$${AWS_PROFILE:-personal} AWS_REGION=$${AWS_REGION:-eu-north-1} node ui/scripts/google-setup.mjs

gsc-web-check: ## Search Console web page vs the imported site grain, with a screenshot, in the signed-in window of gsc-google-setup (GSC_SITE, GSC_DAYS, GSC_WORKSPACE, GSC_TABLE), one day at a time; exit 1 when a day differs
	AWS_PROFILE=$${AWS_PROFILE:-personal} AWS_REGION=$${AWS_REGION:-eu-north-1} node ui/scripts/gsc-web-check.mjs

release-gates: build ## Run the four release gates (memory-gated serial/concurrent) + stamps; logs in .gates/, heartbeat in .gates/progress.log (GH #84)
	@./scripts/release-gates.sh
smoke-cloud-setup: build ## One-time: create + deploy the persistent cloud smoke workspace (SMOKE_WS / SMOKE_PROFILE env-overridable)
	@./scripts/cloud-smoke.sh setup

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
