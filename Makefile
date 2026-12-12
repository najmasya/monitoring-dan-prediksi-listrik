.RECIPEPREFIX := >
# Pemakaian:  make up           (1 laptop / semua service sekaligus)
#             make up NODE=a    (opsional: jalankan per-node lama a|b|c|d)
NODE ?= local
DIR_a := node-a-ingest
DIR_b := node-b-medallion
DIR_c := node-c-train
DIR_d := node-d-serve
ifeq ($(NODE),local)
COMPOSE = docker compose --env-file .env -f docker-compose.yml
else
COMPOSE = docker compose --env-file .env -f deploy/$(DIR_$(NODE))/docker-compose.yml
endif

.PHONY: config up down logs ps check-net secrets
config:     ## validasi compose + env
> $(COMPOSE) config -q && echo "compose OK (node $(NODE))"
up:         ## build & jalankan node
> $(COMPOSE) up -d --build
down:       ## stop node (volume tetap aman)
> $(COMPOSE) down
logs:
> $(COMPOSE) logs -f --tail=100
ps:
> $(COMPOSE) ps
check-net:  ## cek koneksi Tailscale ke node lain
> bash infra/scripts/check-connectivity.sh $(NODE)
secrets:    ## cetak secret acak untuk .env
> bash infra/scripts/gen-secrets.sh
