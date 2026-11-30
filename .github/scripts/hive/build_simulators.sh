#!/usr/bin/env bash
set -eo pipefail

# The workflow resolves latest once and keys the cache with that same digest.
reorg_tag="${REORG_IMAGE_TAG:-latest}"

mkdir -p hive_assets/
cd hivetests

echo "Building consume-reorg and Hive proxy images"
docker build --tag hive/hiveproxy:latest hiveproxy/
docker build --tag hive/simulators/ethereum/eels/consume-reorg:latest \
    --build-arg "tag=${reorg_tag}" simulators/ethereum/eels/consume-reorg/

echo "Saving images"
saving_pids=( )
docker save hive/hiveproxy:latest -o ../hive_assets/hiveproxy.tar & saving_pids+=( $! )
docker save hive/simulators/ethereum/eels/consume-reorg:latest -o ../hive_assets/eels_reorg.tar & saving_pids+=( $! )
for pid in "${saving_pids[@]}"; do
    wait "$pid" || exit
done

# The test job loads these images rather than rebuilding them.
git apply ../.github/scripts/hive/no_sim_build.diff
go build .
mv ./hive ../hive_assets/
