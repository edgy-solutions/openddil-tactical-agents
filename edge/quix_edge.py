"""OpenDDIL Quix edge host: declared algorithm units on Quix Streams.

Runs the units named by ALGORITHMS_ENABLED in this process, on Quix Streams,
beside the Faust host (faust_edge.py). The units, their declarations and their
outputs are the same; only the host differs. A deployment moves a unit from one
host to the other by dropping it from the Faust process's ALGORITHMS_ENABLED
and adding it to this process's. A unit must be on exactly one host, or its
outputs are written twice.

Environment, with the names faust_edge reads where they are shared:
  KAFKA_BROKERS         broker list (default redpanda-edge:9092)
  OPENDDIL_EDGE_ID      the tier stamped on outputs; names the consumer group
                        openddil-quix-<OPENDDIL_EDGE_ID> (required)
  ALGORITHMS_ENABLED, ALGORITHMS_DIR, ALGORITHM_PARAMS_JSON,
  ALGORITHMS_MEMORY_LIMIT_MI, ALGORITHMS_CPU_LIMIT_M   as for the Faust host

Offsets start at the earliest record when the group has none, as the Faust
host does. State is memory-only: a restart starts each unit empty.
"""
import logging
import os

from quixstreams import Application

from algorithm_runtime import quix_runner
from algorithm_runtime.units import StartupRefusal

# Element snapshots run to several MB per record; the per-partition fetch
# default (1 MiB) is below that. Same bound the Faust host sets.
_MAX_FETCH = 16 * 1024 * 1024


def make_app() -> Application:
    edge_id = os.environ.get("OPENDDIL_EDGE_ID", "")
    if not edge_id:
        raise StartupRefusal("OPENDDIL_EDGE_ID is unset: every output is stamped with its tier, "
                             "and the consumer group is named from it")
    return Application(
        broker_address=os.getenv("KAFKA_BROKERS", "redpanda-edge:9092"),
        consumer_group=f"openddil-quix-{edge_id}",
        auto_offset_reset="earliest",
        # Topics are created by the deployment with their real partition
        # counts. A missing topic must stop the start, not be created here
        # with the library defaults (1 partition, replication factor 1).
        auto_create_topics=False,
        consumer_extra_config={"max.partition.fetch.bytes": _MAX_FETCH},
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    app = make_app()
    quix_runner.build(app)
    app.run()


if __name__ == "__main__":
    main()
