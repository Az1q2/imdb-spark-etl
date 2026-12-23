.PHONY: up up-build down restart-worker ps logs silver gold psql hdfs-ls hdfs-du hdfs-fsck

SPARK_SUBMIT := docker compose exec spark-master /opt/spark/bin/spark-submit
path ?= /imdb

up:
	docker compose up -d

up-build:
	docker compose up -d --build

down:
	docker compose down

restart-worker:
	docker compose restart spark-worker

ps:
	docker compose ps

# асе сервисы: make logs, а конкретный сервис: make logs s=spark-master
logs:
	docker compose logs -f --tail=50 $(s)

# чтобы не писать огромную команду
silver:
	$(SPARK_SUBMIT) /opt/spark/jobs/bronze_to_silver.py

gold:
	$(SPARK_SUBMIT) /opt/spark/jobs/silver_to_gold.py

# По умолчанию /imdb, но можно передать путь: make hdfs-ls path=/imdb/silver/movies
hdfs-ls:
	docker compose exec namenode hdfs dfs -ls $(path)

hdfs-du:
	docker compose exec namenode hdfs dfs -du -h /imdb

hdfs-fsck:
	docker compose exec namenode hdfs fsck /imdb

psql:
	docker compose exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'
