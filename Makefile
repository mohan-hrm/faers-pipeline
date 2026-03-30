.PHONY: help setup infra ingest load transform all docker-run clean

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

setup:  ## Install Python dependencies
	pip install -r requirements.txt

infra:  ## Provision GCP infrastructure with Terraform
	cd terraform && terraform init && terraform apply -var="project_id=$(GCP_PROJECT)"

ingest:  ## Run data ingestion from FDA API → local Parquet
	python ingestion/ingest_faers.py

load:  ## Load Parquet files → BigQuery
	python warehouse/load_to_bigquery.py

transform:  ## Run dbt transformations
	cd transform && dbt run && dbt test

all: ingest load transform  ## Run full pipeline end-to-end

docker-run:  ## Run pipeline in Docker
	docker compose up --build pipeline

docker-transform:  ## Run dbt in Docker
	docker compose --profile transform up dbt

clean:  ## Remove local data files
	rm -rf data/raw/*.parquet
