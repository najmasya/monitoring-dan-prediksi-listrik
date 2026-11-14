.PHONY: setup config up down ps logs tools reset failover
setup:
	test -f .env || cp .env.example .env
	@echo "Edit .env (ganti semua change_me_*), lalu jalankan: make up"
config:
	docker compose config -q && echo "compose valid"
up:
	docker compose up -d --build
down:
	docker compose down
ps:
	docker compose ps
logs:
	docker compose logs -f --tail=100 $(s)
tools:
	docker compose --profile tools up -d
failover:
	bash scripts/minio_failover_demo.sh
reset:
	@echo "PERINGATAN: menghapus semua volume (data hilang)"; read -p "Lanjut? [y/N] " a; [ "$$a" = "y" ] && docker compose down -v
