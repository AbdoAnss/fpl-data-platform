FROM golang:1.26-alpine@sha256:d8fb4fff81351d1107e8cf6e1e542e556dcb78bb55e70631c65813e4a4e685dd AS ingestion
WORKDIR /src
COPY ingestion/go.mod ingestion/go.sum ./
RUN go mod download
COPY ingestion/cmd ./cmd
COPY ingestion/internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -o /out/fpl-ingest ./cmd/fpl-ingest

FROM apache/airflow:3.4.1-python3.12@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7
COPY --from=ingestion /out/fpl-ingest /usr/local/bin/fpl-ingest
RUN mkdir /opt/airflow/state
COPY infrastructure/bronze.py /opt/airflow/project/infrastructure/bronze.py
COPY infrastructure/ingest_player_histories.py /opt/airflow/project/infrastructure/ingest_player_histories.py
COPY spark/bronze_snapshots.py /opt/airflow/project/spark/bronze_snapshots.py
ENV PYTHONPATH=/opt/airflow/project
