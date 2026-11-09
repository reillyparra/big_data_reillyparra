import argparse

from spark_utils import SparkUtils


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--skip-write", action="store_true")
    return p.parse_args()


def main():
    args = parse_args()
    su = SparkUtils("overture-buildings-batch")

    # First read inputs
    raw = su.read_parquet(args.input)
    su.print_schema(raw)
    su.count(raw, "registros crudos")

    # Transformations
    clean = su.clean_buildings(raw)
    derived = su.derive_columns(clean)
    joined = su.join_sources(derived, su.build_source_lookup())
    filtered = su.filter_relevant(joined)

    # Aggregations and orders
    agg_by_cell = su.aggregate_by_cell(filtered)
    agg_by_region = su.aggregate_by_region(filtered)

    # verifying
    su.count(filtered, "edificaciones tras limpieza y filtrado")
    su.show(su.sort_by(agg_by_cell, "building_count"), 20, "Top 20 celdas mas densas")
    su.show(su.sort_by(agg_by_region, "building_count"), 50, "Resumen por region y fuente")

    # Persistence
    if not args.skip_write:
        su.write_parquet(agg_by_cell, args.output, partition_col="region")
        su.read_back(args.output)

    su.stop()


if __name__ == "__main__":
    main()
